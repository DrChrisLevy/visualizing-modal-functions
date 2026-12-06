"""The hub's record of every worker container, built from what the containers report."""

import asyncio
import heapq
import secrets
import time

SILENCE_LIMIT = 20  # seconds without a word before a container is taken to be gone
LINE_LIMIT = 200  # bytes; every line the hub is sent is far shorter, so a longer one is not from one of ours


class Hub:
    """Gives each connected container a slot on the page and tracks its inputs.

    `changes()` returns what happened since it was last called, so the page can
    be sent small updates instead of the whole picture.
    """

    def __init__(self):
        self.containers: dict[int, dict] = {}  # slot -> {"task", "running"}
        self.cleared_at = 0.0  # when the queue was last cleared; workers skip inputs stamped earlier
        self.started = 0  # inputs started, all containers, all time
        self.finished = 0
        self._free_slots: list[int] = []
        self._next_slot = 0
        self._joined: list[list] = []  # [slot, task] since the last changes()
        self._changed: dict[int, list[int]] = {}  # slot -> [started, finished] since the last changes()

    def join(self, task: str) -> int:
        """A container connected. Returns its slot: the lowest one not in use."""
        if self._free_slots:
            slot = heapq.heappop(self._free_slots)
        else:
            slot = self._next_slot
            self._next_slot += 1
        self.containers[slot] = {"task": task, "running": 0}
        self._joined.append([slot, task])
        self._changed.setdefault(slot, [0, 0])
        return slot

    def report(self, slot: int, started: int, finished: int, running: int) -> None:
        """A container started and finished this many inputs and now runs `running`."""
        self.containers[slot]["running"] = running
        self.started += started
        self.finished += finished
        counts = self._changed.setdefault(slot, [0, 0])
        counts[0] += started
        counts[1] += finished

    def leave(self, slot: int) -> None:
        """A container disconnected. Its slot becomes free for the next one."""
        del self.containers[slot]
        heapq.heappush(self._free_slots, slot)
        self._changed.setdefault(slot, [0, 0])

    def everything(self) -> list[list]:
        """Every container as [slot, task, running]."""
        return [[slot, c["task"], c["running"]] for slot, c in self.containers.items()]

    def changes(self) -> dict:
        """What happened since the last call.

        `joined` lists [slot, task] for new containers. `changes` lists
        [slot, running, started, finished] for every slot that did anything;
        running is -1 for a slot whose container left.
        """
        joined, changed = self._joined, self._changed
        self._joined, self._changed = [], {}
        return {
            "joined": joined,
            "changes": [
                [
                    slot,
                    self.containers[slot]["running"] if slot in self.containers else -1,
                    started,
                    finished,
                ]
                for slot, (started, finished) in changed.items()
            ],
        }


class Feeders:
    """The hub's end of its connections to the feeders, which create the inputs.

    Several feeders share the work: each gets an equal part of the arrival rate
    and of every burst. Settings are remembered here and sent again whenever a
    feeder connects or leaves.
    """

    def __init__(self):
        self.rate = 0.0  # inputs per second, all feeders together
        self.seconds = 1.0  # how long each new input takes to run
        self.pool: tuple[int, int | None] = (1, None)  # max_inputs, target_inputs of the pool to feed
        self.stamp = 0.0  # the mark feeders put on new inputs: when the queue was last cleared
        self.created = 0  # inputs Modal has accepted, all time
        self._waiting: dict = {}  # feeder's transport -> inputs it has not yet handed to Modal

    @property
    def count(self) -> int:
        return len(self._waiting)

    @property
    def waiting(self) -> int:
        """Inputs asked for that Modal has not yet accepted."""
        return sum(self._waiting.values())

    def set_rate(self, rate: float) -> None:
        self.rate = rate
        self._order(f"rate {rate / max(1, self.count)}")

    def set_seconds(self, seconds: float) -> None:
        self.seconds = seconds
        self._order(f"seconds {seconds}")

    def set_pool(self, max_inputs: int, target_inputs: int | None) -> None:
        self.pool = (max_inputs, target_inputs)
        self._order(f"pool {max_inputs} {'none' if target_inputs is None else target_inputs}")

    def clear(self, stamp: float) -> None:
        """Drop the inputs not yet handed to Modal and mark new ones as created after `stamp`."""
        self.stamp = stamp
        self._order("clear")
        self._order(f"stamp {stamp}")

    def burst(self, count: int) -> None:
        share, extra = divmod(count, self.count)
        for index, transport in enumerate(self._waiting):
            transport.write(f"burst {share + (index < extra)}\n".encode())

    def attach(self, transport) -> None:
        self._waiting[transport] = 0
        self._send_settings()

    def detach(self, transport) -> None:
        del self._waiting[transport]
        self._send_settings()

    def report(self, transport, created: int, waiting: int) -> None:
        self.created += created
        self._waiting[transport] = waiting

    def _send_settings(self) -> None:
        self.set_pool(*self.pool)
        self._order(f"stamp {self.stamp}")
        self.set_seconds(self.seconds)
        self.set_rate(self.rate)

    def _order(self, line: str) -> None:
        for transport in self._waiting:
            transport.write(f"{line}\n".encode())


class Connection(asyncio.Protocol):
    """One connection to the hub: a worker container (see reporter.py) or a feeder (see feeder.py).

    The first line is "<token> <task id>" from a worker and "<token> feeder" from a feeder.
    A worker is told when the queue was last cleared, on connecting and at every clear.
    """

    def __init__(self, hub: Hub, feeders: Feeders, token: str, connections: set):
        self.hub, self.feeders, self.token, self.connections = hub, feeders, token, connections
        self.slot: int | None = None  # set for a worker
        self.is_feeder = False
        self.buffer = b""
        self.last_heard = time.monotonic()

    def connection_made(self, transport):
        self.transport = transport
        self.connections.add(self)

    def data_received(self, data: bytes):
        self.last_heard = time.monotonic()
        *lines, self.buffer = (self.buffer + data).split(b"\n")
        try:
            if len(self.buffer) > LINE_LIMIT:
                raise ValueError("line too long")
            for line in lines:
                self._handle(line.decode().split())
        except ValueError:
            self.buffer = b""
            self.transport.close()  # not one of ours

    def _handle(self, words: list[str]):
        if self.is_feeder:
            created, waiting = map(int, words)
            self.feeders.report(self.transport, created, waiting)
        elif self.slot is not None:
            started, finished, running = map(int, words)
            self.hub.report(self.slot, started, finished, running)
        else:
            token, name = words
            if not secrets.compare_digest(token.encode(), self.token.encode()):
                raise ValueError("wrong token")
            if name == "feeder":
                self.is_feeder = True
                self.feeders.attach(self.transport)
            else:
                self.slot = self.hub.join(name)
                self.tell_cleared()

    def connection_lost(self, error):
        self.connections.discard(self)
        if self.is_feeder:
            self.feeders.detach(self.transport)
        elif self.slot is not None:
            self.hub.leave(self.slot)

    def tell_cleared(self):
        if self.slot is not None:
            self.transport.write(f"cleared {self.hub.cleared_at}\n".encode())

    def close_if_silent(self, now: float):
        if now - self.last_heard > SILENCE_LIMIT:
            self.transport.abort()
