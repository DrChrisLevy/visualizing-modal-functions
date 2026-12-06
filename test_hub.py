from hub import Connection, Feeders, Hub


class FakeTransport:
    def __init__(self):
        self.closed = False
        self.written = b""

    def close(self):
        self.closed = True

    def write(self, data):
        self.written += data


def connect(hub, feeders=None, token="secret"):
    connection = Connection(hub, feeders or Feeders(), token, set())
    connection.connection_made(FakeTransport())
    return connection


def test_container_reports_reach_the_page_as_changes():
    hub = Hub()
    worker = connect(hub)
    worker.data_received(b"secret ta-1\n2 0 2\n")
    assert hub.changes() == {"joined": [[0, "ta-1"]], "changes": [[0, 2, 2, 0]]}
    assert worker.transport.written == b"cleared 0.0\n"

    worker.data_received(b"0 1 1\n1 1 1\n")
    assert hub.changes() == {"joined": [], "changes": [[0, 1, 1, 2]]}
    assert (hub.started, hub.finished) == (3, 2)
    assert hub.changes() == {"joined": [], "changes": []}


def test_report_split_across_packets_is_read_once_whole():
    hub = Hub()
    worker = connect(hub)
    worker.data_received(b"secret ta-1\n1 0")
    worker.data_received(b" 1\n")
    assert hub.everything() == [[0, "ta-1", 1]]


def test_closed_connection_frees_the_slot_for_the_next_container():
    hub = Hub()
    first, second = connect(hub), connect(hub)
    first.data_received(b"secret ta-1\n")
    second.data_received(b"secret ta-2\n")
    hub.changes()

    first.connection_lost(None)
    assert hub.changes()["changes"] == [[0, -1, 0, 0]]

    third = connect(hub)
    third.data_received(b"secret ta-3\n")
    assert sorted(hub.everything()) == [[0, "ta-3", 0], [1, "ta-2", 0]]


def test_connection_with_the_wrong_token_is_closed_and_never_shown():
    hub = Hub()
    stranger = connect(hub)
    stranger.data_received(b"guess ta-1\n")
    assert stranger.transport.closed
    assert hub.everything() == []


def test_connection_sending_an_endless_line_is_closed():
    hub = Hub()
    stranger = connect(hub)
    for _ in range(3):
        stranger.data_received(b"x" * 100)
    assert stranger.transport.closed
    assert hub.everything() == []


def test_feeders_share_the_rate_and_bursts_and_their_counts_add_up():
    hub, feeders = Hub(), Feeders()
    feeders.set_rate(300)
    feeders.set_pool(8, 4)

    first = connect(hub, feeders)
    first.data_received(b"secret feeder\n")
    assert first.transport.written == b"pool 8 4\nstamp 0.0\nseconds 1.0\nrate 300.0\n"

    second = connect(hub, feeders)
    second.data_received(b"secret feeder\n")
    assert first.transport.written.endswith(b"rate 150.0\n")
    assert second.transport.written.endswith(b"rate 150.0\n")

    feeders.burst(5)
    assert first.transport.written.endswith(b"burst 3\n")
    assert second.transport.written.endswith(b"burst 2\n")

    first.data_received(b"30 20\n")
    second.data_received(b"10 5\n")
    assert (feeders.created, feeders.waiting) == (40, 25)

    second.connection_lost(None)
    assert feeders.count == 1
    assert first.transport.written.endswith(b"rate 300.0\n")


def test_clearing_tells_workers_what_to_skip_and_feeders_to_drop_unsent_inputs():
    hub, feeders = Hub(), Feeders()
    worker, feeder = connect(hub, feeders), connect(hub, feeders)
    worker.data_received(b"secret ta-1\n")
    feeder.data_received(b"secret feeder\n")

    hub.cleared_at = 1700.5
    feeders.clear(hub.cleared_at)
    worker.tell_cleared()
    feeder.tell_cleared()

    assert worker.transport.written.endswith(b"cleared 1700.5\n")
    assert feeder.transport.written.endswith(b"clear\nstamp 1700.5\n")

    late = connect(hub, feeders)
    late.data_received(b"secret ta-2\n")
    assert late.transport.written == b"cleared 1700.5\n"
