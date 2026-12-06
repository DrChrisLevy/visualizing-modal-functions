"""Watch a Modal Function work at scale: inputs queue up, containers start, inputs run.

    modal deploy --strategy recreate viz.py
    python open.py

Deploy with `--strategy recreate` so that every container runs the same version.
The default strategy leaves the previous version's containers taking inputs, and
a feeder and a worker from different versions do not understand each other.
The page needs a Modal proxy token, which `open.py` adds: see that file.

`Worker` is the Function on show. Each of its containers keeps a connection to
the hub and reports the inputs it starts and finishes. `feed` creates inputs for
`Worker` at the rate the hub tells it to. `web` is the hub: it serves the page,
passes the page's settings on to `feed` and to `Worker`'s autoscaler, and streams
what the containers report to the page.
"""

import asyncio
import json
import secrets
import time
from contextlib import asynccontextmanager
from pathlib import Path

import modal

from feeder import Feeder
from hub import Connection, Feeders, Hub
from pools import Pools, pool
from reporter import Reporter, hub_address

AUTOSCALER = {
    "min_containers": 0,
    "max_containers": 100,
    "buffer_containers": 0,
    "scaledown_window": 10,
}
HUB_PORT = 9000
HUB_WAIT = 3  # seconds a new worker container waits to hear from the hub before taking inputs
FEEDERS = 4  # containers creating inputs; one manages roughly 500 a second
FEEDER_START_ALLOWANCE = 30  # seconds new feeders get to connect before more are started
FRAME_INTERVAL = 1 / 30  # seconds between updates sent to the page
STATS_INTERVAL = 0.25  # seconds between questions to Modal about queue length and container count
UNWATCHED_LIMIT = 10  # seconds with no page open before the steady arrival rate is set to zero
STREAM_BACKLOG = 300  # updates a page may fall behind before its stream is restarted

app = modal.App("visualizing-functions")
image = (
    modal.Image.debian_slim()
    .pip_install("fastapi[standard]")
    .add_local_python_source("feeder", "hub", "pools", "reporter")
    .add_local_file(Path(__file__).parent / "index.html", "/root/index.html")
)


@app.cls(image=image, **AUTOSCALER)
class Worker:
    @modal.enter()
    def connect(self):
        self.reporter = Reporter()
        self.reporter.wait_for_hub(HUB_WAIT)

    @modal.method()
    async def work(self, seconds: float, stamp: float):
        """Run for `seconds`. `stamp` is when the queue had last been cleared as the input was created."""
        if stamp < self.reporter.cleared_at:
            return  # the queue was cleared after this input was created
        self.reporter.input_started()
        try:
            await asyncio.sleep(seconds)
        finally:
            self.reporter.input_finished()

    @modal.exit()
    def disconnect(self):
        self.reporter.close()


@app.function(image=image, max_containers=FEEDERS, timeout=24 * 60 * 60)
async def feed():
    address = await hub_address.get.aio("address")
    feeder = Feeder(lambda max_inputs, target_inputs: pool(Worker, max_inputs, target_inputs))
    await feeder.serve(address["host"], address["port"], address["token"])


# The hub's state lives in one container's memory and workers report to whichever hub
# started last, so there must never be two.
@app.function(image=image, max_containers=1, timeout=3600, cpu=2)
@modal.concurrent(max_inputs=1000)
@modal.asgi_app(requires_proxy_auth=True)
def web():
    from fastapi import FastAPI, HTTPException
    from fastapi.responses import HTMLResponse, StreamingResponse
    from pydantic import BaseModel, Field

    hub = Hub()
    pools = Pools(Worker, AUTOSCALER)
    feeders = Feeders()
    connections: set[Connection] = set()  # workers and feeders
    pages: set[asyncio.Queue] = set()  # one queue of updates per open page
    # Modal's count of waiting inputs, and how far ahead of the containers the feeder was at that moment.
    last_count = {"backlog": 0, "lead": 0}

    def queued() -> int:
        """Modal's last count of waiting inputs, moved on by what has been created and started since."""
        return max(0, last_count["backlog"] + feeders.created - hub.started - last_count["lead"])

    def totals() -> dict:
        return {
            "created": feeders.created,
            "started": hub.started,
            "finished": hub.finished,
            "waiting": feeders.waiting,
            "queued": queued(),
            "runners": pools.runners,
            "rate": feeders.rate,
            "seconds": feeders.seconds,
            "autoscaler": pools.autoscaler,
            "concurrency": pools.concurrency,
        }

    def event(data: dict) -> str:
        return f"data: {json.dumps(data, separators=(',', ':'))}\n\n"

    async def accept_connections():
        token = secrets.token_hex(16)
        hub.cleared_at = feeders.stamp = await hub_address.get.aio("cleared_at", 0.0)
        loop = asyncio.get_running_loop()
        await loop.create_server(lambda: Connection(hub, feeders, token, connections), "0.0.0.0", HUB_PORT)
        async with modal.forward(HUB_PORT) as tunnel:
            host, port = tunnel.tls_socket
            await hub_address.put.aio("address", {"host": host, "port": port, "token": token})
            feeder_started = -FEEDER_START_ALLOWANCE
            while True:
                if feeders.count < FEEDERS and time.monotonic() - feeder_started > FEEDER_START_ALLOWANCE:
                    for _ in range(FEEDERS - feeders.count):
                        await feed.spawn.aio()
                    feeder_started = time.monotonic()
                for connection in list(connections):
                    connection.close_if_silent(time.monotonic())
                await asyncio.sleep(2)

    async def ask_modal():
        await pools.set_autoscaler()
        while True:
            await pools.refresh()
            last_count.update(backlog=pools.backlog, lead=feeders.created - hub.started)
            await asyncio.sleep(STATS_INTERVAL)

    async def publish():
        last_watched = time.monotonic()
        while True:
            await asyncio.sleep(FRAME_INTERVAL)
            update = hub.changes()
            if pages:
                last_watched = time.monotonic()
                message = event({**update, **totals()})
                for page in pages:
                    page.put_nowait(message)
            elif feeders.rate and time.monotonic() - last_watched > UNWATCHED_LIMIT:
                feeders.set_rate(0)  # nobody is watching, so stop creating inputs

    @asynccontextmanager
    async def lifespan(api):
        jobs = [accept_connections(), ask_modal(), publish()]
        tasks = [asyncio.create_task(job) for job in jobs]
        yield
        for task in tasks:
            task.cancel()

    api = FastAPI(lifespan=lifespan)

    class Load(BaseModel):
        rate: float | None = Field(None, ge=0)  # inputs per second
        seconds: float | None = Field(None, gt=0)  # how long each new input runs
        burst: int | None = Field(None, ge=1)  # inputs to create right now

    class Autoscaler(BaseModel):
        min_containers: int | None = Field(None, ge=0)
        max_containers: int | None = Field(None, ge=1)
        buffer_containers: int | None = Field(None, ge=0)
        scaledown_window: int | None = Field(None, ge=2)

    class Concurrency(BaseModel):
        max_inputs: int = Field(ge=1)
        target_inputs: int | None = Field(None, ge=1)

    @api.get("/")
    def page():
        return HTMLResponse(Path("/root/index.html").read_text())

    @api.post("/load")
    def load(body: Load):
        if body.rate is not None:
            feeders.set_rate(body.rate)
        if body.seconds is not None:
            feeders.set_seconds(body.seconds)
        if body.burst:
            if not feeders.count:
                raise HTTPException(503, "The feeder is still starting. Try again in a few seconds.")
            feeders.burst(body.burst)

    @api.post("/autoscaler")
    async def autoscaler(body: Autoscaler):
        try:
            await pools.set_autoscaler(**body.model_dump(exclude_none=True))
        except modal.exception.Error as error:
            raise HTTPException(400, str(error))

    @api.post("/concurrency")
    async def concurrency(body: Concurrency):
        try:
            await pools.set_concurrency(body.max_inputs, body.target_inputs)
        except modal.exception.Error as error:
            raise HTTPException(400, str(error))
        feeders.set_pool(body.max_inputs, body.target_inputs)

    @api.post("/done/clear")
    def clear_done():
        """Count finished inputs from zero again."""
        hub.finished = 0

    @api.post("/stop")
    async def stop():
        """Stop creating inputs, clear the queue, and let every container scale down."""
        hub.cleared_at = time.time()
        feeders.set_rate(0)
        feeders.clear(hub.cleared_at)
        for connection in connections:
            connection.tell_cleared()
        await hub_address.put.aio("cleared_at", hub.cleared_at)
        await pools.set_autoscaler(min_containers=0, buffer_containers=0)

    @api.get("/frames")
    def frames():
        async def stream():
            inbox: asyncio.Queue = asyncio.Queue()
            first = event({"everything": hub.everything(), **totals()})
            pages.add(inbox)
            try:
                yield "retry: 100\n\n"
                yield first
                while inbox.qsize() < STREAM_BACKLOG:
                    yield await inbox.get()
            finally:
                pages.discard(inbox)

        return StreamingResponse(stream(), media_type="text/event-stream")

    return api
