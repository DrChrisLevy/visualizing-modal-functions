"""Runs inside a worker container and tells the hub what the container is doing.

The container keeps one TLS connection to the hub. The first line identifies it;
after that it sends "started finished running" whenever those numbers change.
The hub takes a closed connection to mean the container is gone. The hub sends
"cleared <time>" lines: inputs stamped earlier than that time are to be skipped.
"""

import os
import select
import socket
import ssl
import threading
import time

import modal

FLUSH_INTERVAL = 0.05  # seconds between reports while the numbers are changing
RETRY_INTERVAL = 2  # seconds between attempts to reach a hub that is not answering
SEND_TIMEOUT = 10  # seconds a report may take to leave before the connection is given up
HEARTBEAT = 5  # seconds between reports while nothing changes, so the hub knows the container is alive

hub_address = modal.Dict.from_name("visualizing-functions-hub", create_if_missing=True)


class Reporter:
    def __init__(self):
        self._lock = threading.Lock()
        self._started = 0  # inputs started since the last report
        self._finished = 0  # inputs finished since the last report
        self._running = 0
        # Written to whenever there is something to report, which wakes the reporting thread.
        self._woken, self._waker = socket.socketpair()
        self._waker.setblocking(False)
        self._closed = False
        self._heard_from_hub = threading.Event()
        self.cleared_at = 0.0  # inputs stamped before this were cleared from the queue
        threading.Thread(target=self._run, daemon=True).start()

    def input_started(self) -> None:
        with self._lock:
            self._started += 1
            self._running += 1
        self._wake()

    def input_finished(self) -> None:
        with self._lock:
            self._finished += 1
            self._running -= 1
        self._wake()

    def wait_for_hub(self, timeout: float) -> None:
        """Wait until the hub has said what was cleared, or give up if no hub answers."""
        self._heard_from_hub.wait(timeout)

    def close(self) -> None:
        self._closed = True
        self._wake()

    def _wake(self) -> None:
        try:
            self._waker.send(b"1")
        except BlockingIOError:
            pass  # the thread has plenty of wake-ups waiting already

    def _run(self) -> None:
        while not self._closed:
            try:
                self._report_until_disconnected()
            except (OSError, KeyError):
                time.sleep(RETRY_INTERVAL)  # no hub is running, or it just restarted

    def _report_until_disconnected(self) -> None:
        address = hub_address["address"]
        host = address["host"]
        with (
            socket.create_connection((host, address["port"]), timeout=SEND_TIMEOUT) as plain,
            ssl.create_default_context().wrap_socket(plain, server_hostname=host) as connection,
        ):
            connection.sendall(f"{address['token']} {os.environ['MODAL_TASK_ID']}\n".encode())
            self._wake()  # tell a new hub how many inputs are already running
            unread = b""
            while not self._closed:
                ready, _, _ = select.select([connection, self._woken], [], [], HEARTBEAT)
                if self._woken in ready:
                    self._woken.recv(4096)
                if connection in ready:
                    unread = self._listen(connection, unread)
                self._report(connection)
                time.sleep(FLUSH_INTERVAL)

    def _report(self, connection: ssl.SSLSocket) -> None:
        with self._lock:
            line = f"{self._started} {self._finished} {self._running}\n"
            started, finished = self._started, self._finished
            self._started = self._finished = 0
        try:
            connection.sendall(line.encode())
        except OSError:
            with self._lock:  # keep the counts for the next hub connection
                self._started += started
                self._finished += finished
            raise

    def _listen(self, connection: ssl.SSLSocket, unread: bytes) -> bytes:
        """Take in what the hub has sent so far. Returns the part of a line that has not all arrived."""
        connection.setblocking(False)
        try:
            while True:
                try:
                    data = connection.recv(4096)
                except ssl.SSLWantReadError:
                    return unread  # nothing more has arrived
                if not data:
                    raise ConnectionError("the hub hung up")
                *lines, unread = (unread + data).split(b"\n")
                for line in lines:
                    word, value = line.split()
                    if word == b"cleared":
                        self.cleared_at = float(value)
                        self._heard_from_hub.set()
        finally:
            connection.settimeout(SEND_TIMEOUT)
