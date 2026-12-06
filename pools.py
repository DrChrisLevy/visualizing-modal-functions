"""The worker's container pools and their live settings."""


def pool(worker_cls, max_inputs: int, target_inputs: int | None):
    """The `work` method of the pool whose containers each take this many inputs at once."""
    return worker_cls.with_concurrency(max_inputs=max_inputs, target_inputs=target_inputs)().work


class Pools:
    """Autoscaler settings apply to a pool of containers and can change at any time.

    Input concurrency is fixed for a pool, so changing it sends new inputs to a
    different pool. The earlier pool keeps working through its own queue.
    """

    def __init__(self, worker_cls, autoscaler: dict):
        self.autoscaler = dict(autoscaler)  # min_containers, max_containers, buffer_containers, scaledown_window
        self.concurrency = {"max_inputs": 1, "target_inputs": None}
        self.backlog = 0  # inputs waiting, summed over pools, as Modal last reported
        self.runners = 0  # containers running or starting, summed over pools
        self._worker_cls = worker_cls
        self._pools = {}  # (max_inputs, target_inputs) -> the pool's `work` method
        self.current = self._pool()

    async def set_autoscaler(self, **changes) -> None:
        settings = {**self.autoscaler, **changes}
        await self.current.autoscaler.update.aio(**settings)
        self.autoscaler = settings

    async def set_concurrency(self, max_inputs: int, target_inputs: int | None) -> None:
        self.concurrency = {"max_inputs": max_inputs, "target_inputs": target_inputs}
        self.current = self._pool()
        await self.set_autoscaler()

    async def refresh(self) -> None:
        """Ask Modal how many inputs are waiting and how many containers exist."""
        backlog = runners = 0
        for key, work in list(self._pools.items()):
            stats = await work.get_current_stats.aio()
            backlog += stats.backlog
            runners += stats.num_total_runners
            if work is not self.current and not stats.backlog and not stats.num_total_runners:
                del self._pools[key]  # an earlier pool that has finished its queue
        self.backlog, self.runners = backlog, runners

    def _pool(self):
        key = (self.concurrency["max_inputs"], self.concurrency["target_inputs"])
        if key not in self._pools:
            self._pools[key] = pool(self._worker_cls, *key)
        return self._pools[key]
