"""Creates inputs for the worker Function: a steady rate, plus bursts on request.

The feeder runs in its own container so that creating inputs never slows the hub.
It keeps a connection to the hub, obeys the lines the hub sends ("rate 200",
"seconds 1.5", "burst 1000", "pool 1 none", "stamp 0.0", "clear"), and sends back
"created waiting" lines: inputs Modal accepted since the last line, and inputs
still to be handed over.
"""

import asyncio
import time

import modal

CHUNK = 100  # most inputs handed to Modal in one spawn_map call
SENDERS = 32  # spawn_map calls that may be in flight at once
TICK = 0.1  # seconds between top-ups from the steady rate
REPORT_INTERVAL = 0.05  # seconds between reports to the hub while numbers change
HEARTBEAT = 5  # seconds between reports while nothing changes


class Feeder:
    def __init__(self, pool_for):
        """`pool_for(max_inputs, target_inputs)` returns the worker method that takes inputs."""
        self._pool_for = pool_for
        self.work = None  # set when the hub names the pool
        self.rate = 0.0  # inputs per second
        self.seconds = 1.0  # how long each new input takes to run
        self.stamp = 0.0  # marks each new input, so workers can tell it from ones cleared earlier
        self.waiting = 0  # inputs asked for that Modal has not yet accepted
        self.created = 0  # inputs Modal has accepted since the last report
        self._wake = asyncio.Event()

    async def serve(self, host: str, port: int, token: str) -> None:
        """Take orders from the hub until it hangs up."""
        reader, writer = await asyncio.open_connection(host, port, ssl=True)
        writer.write(f"{token} feeder\n".encode())
        jobs = [self._top_up(), self._report(writer), *(self._send() for _ in range(SENDERS))]
        tasks = [asyncio.create_task(job) for job in jobs]
        try:
            async for line in reader:
                self._obey(line.decode().split())
        finally:
            for task in tasks:
                task.cancel()
            writer.close()

    def _obey(self, words: list[str]) -> None:
        order, *values = words
        if order == "rate":
            self.rate = float(values[0])
        elif order == "seconds":
            self.seconds = float(values[0])
        elif order == "burst":
            self.waiting += int(values[0])
            self._wake.set()
        elif order == "stamp":
            self.stamp = float(values[0])
        elif order == "clear":
            self.waiting = 0
        elif order == "pool":
            self.work = self._pool_for(int(values[0]), None if values[1] == "none" else int(values[1]))

    async def _top_up(self) -> None:
        owed, last = 0.0, time.monotonic()
        while True:
            await asyncio.sleep(TICK)
            now = time.monotonic()
            owed += self.rate * (now - last)
            last = now
            if owed >= 1:
                self.waiting += int(owed)
                owed -= int(owed)
                self._wake.set()

    async def _report(self, writer: asyncio.StreamWriter) -> None:
        sent, silent_since = None, time.monotonic()
        while True:
            await asyncio.sleep(REPORT_INTERVAL)
            now = (self.created, self.waiting)
            if now != (0, sent) or time.monotonic() - silent_since > HEARTBEAT:
                writer.write(f"{self.created} {self.waiting}\n".encode())
                self.created, sent, silent_since = 0, self.waiting, time.monotonic()

    async def _send(self) -> None:
        while True:
            await self._wake.wait()
            count = min(self.waiting, CHUNK)
            if not count or self.work is None:
                self._wake.clear()
                continue
            self.waiting -= count
            try:
                await self.work.spawn_map.aio([self.seconds] * count, [self.stamp] * count)
            except modal.exception.Error:
                self.waiting += count  # Modal refused them, most likely a rate limit; try again
                await asyncio.sleep(0.5)
                continue
            self.created += count
