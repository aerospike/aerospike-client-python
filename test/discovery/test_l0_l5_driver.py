"""L0 tests of the L5 driver, l5_driver.py, at contract version 3. They need no server.

The driver's contract is in l5-aws/DRIVER.md of aerospike-client-conformance.
"""

import argparse
import io
import json
import socket
import threading
import time
from typing import Any, Iterator, Optional
from unittest import mock

import pytest

import l5_driver
from aerospike import exception as e

LOOPBACK_V4 = "127.0.0.1"
LOOPBACK_V6 = "::1"
TEND_INTERVAL_MS = 50


class FailingClient:
    """Fails its first commands with a timeout, then succeeds, and records the errors it raised."""

    def __init__(self, failures: int) -> None:
        self.failures = failures
        self.raised: list[e.TimeoutError] = []
        self.lock = threading.Lock()

    def put(self, key: tuple[str, str, str], bins: dict[str, int], policy: dict[str, int]) -> None:
        self.run()

    def get(self, key: tuple[str, str, str], policy: dict[str, int]) -> None:
        self.run()

    def run(self) -> None:
        with self.lock:
            if self.failures == 0:
                return
            self.failures -= 1
            error = e.TimeoutError("Client timeout", -9)
            self.raised.append(error)
        raise error


def load_options() -> argparse.Namespace:
    return argparse.Namespace(workers=1, keys=1, namespace="test", set="l5-driver", tend_interval=TEND_INTERVAL_MS,
                              timeout=1000)


def written_lines(stream: io.StringIO) -> list[dict[str, Any]]:
    return [json.loads(line) for line in stream.getvalue().splitlines()]


def test_failed_attempts_write_a_failure_with_the_start_of_the_attempt() -> None:
    stream = io.StringIO()
    out = l5_driver.Output(stream)
    out.open({"type": "ready"})
    client = FailingClient(failures=2)
    load = l5_driver.Load(client, load_options(), out, on_first_success=lambda: None)

    load.start()
    deadline = time.monotonic() + 10
    while load.counters()["succeeded"] == 0 and time.monotonic() < deadline:
        time.sleep(0.01)
    load.stop(time.monotonic() + 10)

    counters = load.counters()
    assert counters["failed"] == 2
    failures = [line for line in written_lines(stream) if line["type"] == "failure"]
    assert len(failures) == 2
    first, second = failures
    assert first["startedAt"] <= first["t"]
    assert second["startedAt"] <= second["t"]
    # The second attempt starts after the first failed, not at the start of the command.
    assert second["startedAt"] >= first["t"]
    assert counters["lastError"] == second["message"] == l5_driver.error_message(client.raised[1])


def test_a_failure_before_ready_is_counted_and_not_written_to_stdout(capsys: pytest.CaptureFixture[str]) -> None:
    stream = io.StringIO()
    out = l5_driver.Output(stream)
    load = l5_driver.Load(FailingClient(failures=0), load_options(), out, on_first_success=lambda: None)

    load.record_failure(e.TimeoutError("Client timeout", -9), started_at=0)

    assert load.counters()["failed"] == 1
    assert stream.getvalue() == ""
    assert "before ready" in capsys.readouterr().err


@pytest.fixture
def listeners() -> Iterator[dict[str, socket.socket]]:
    """Listening sockets of the loopback addresses by address, all on one port. The port is the one the
    IPv4 listener gets, and the IPv6 listener is added by the test."""
    sockets = {}
    sockets[LOOPBACK_V4] = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sockets[LOOPBACK_V4].bind((LOOPBACK_V4, 0))
    sockets[LOOPBACK_V4].listen()
    yield sockets
    for listener in sockets.values():
        listener.close()


def listen_on_v6(listeners: dict[str, socket.socket]) -> None:
    port = listeners[LOOPBACK_V4].getsockname()[1]
    listener = socket.socket(socket.AF_INET6, socket.SOCK_STREAM)
    try:
        listener.bind((LOOPBACK_V6, port))
    except OSError:
        listener.close()
        pytest.skip("the IPv6 loopback is not available")
    listener.listen()
    listeners[LOOPBACK_V6] = listener


def watch_of(listeners: dict[str, socket.socket], monkeypatch: pytest.MonkeyPatch) -> l5_driver.Watch:
    """A watch whose host resolves to the IPv6 and then the IPv4 loopback address, at the port of listeners."""
    port = listeners[LOOPBACK_V4].getsockname()[1]
    resolved = [
        (socket.AF_INET6, socket.SOCK_STREAM, 6, "", (LOOPBACK_V6, port, 0, 0)),
        (socket.AF_INET, socket.SOCK_STREAM, 6, "", (LOOPBACK_V4, port)),
    ]
    monkeypatch.setattr(socket, "getaddrinfo", lambda *args, **kwargs: resolved)
    return l5_driver.Watch(mock.Mock(), f"endpoint:{port}", "endpoint", port, "1A0")


def test_a_round_needs_every_address_to_connect(listeners: dict[str, socket.socket],
                                                monkeypatch: pytest.MonkeyPatch) -> None:
    watch = watch_of(listeners, monkeypatch)

    # One address refuses, so the round fails, and only the other address has connected.
    assert not watch.connect_all(t=100)
    assert list(watch.addresses.items()) == [(LOOPBACK_V6, None), (LOOPBACK_V4, 100)]

    # An address keeps the time of the first round in which it connected.
    listen_on_v6(listeners)
    assert watch.connect_all(t=200)
    assert list(watch.addresses.items()) == [(LOOPBACK_V6, 200), (LOOPBACK_V4, 100)]
    assert watch.connect_all(t=300)
    assert list(watch.addresses.items()) == [(LOOPBACK_V6, 200), (LOOPBACK_V4, 100)]


def test_a_round_fails_when_the_host_does_not_resolve(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(*args: Any, **kwargs: Any) -> list[Any]:
        raise socket.gaierror("no such host")

    monkeypatch.setattr(socket, "getaddrinfo", refuse)
    watch = l5_driver.Watch(mock.Mock(), "endpoint:1", "endpoint", 1, "1A0")

    assert not watch.connect_all(t=100)
    assert watch.addresses == {}


def test_serving_starts_at_the_first_of_three_rounds_in_a_row(monkeypatch: pytest.MonkeyPatch) -> None:
    results = iter([True, True, False, True, True, True])
    times = iter([10, 20, 30, 40, 50, 60])
    watch = l5_driver.Watch(mock.Mock(), "endpoint:1", "endpoint", 1, "1A0")
    monkeypatch.setattr(l5_driver, "now", lambda: next(times))
    monkeypatch.setattr(watch, "connect_all", lambda t: next(results))
    serving_at: list[Optional[int]] = []

    for _ in range(6):
        watch.probe_round()
        serving_at.append(watch.serving_at)

    # Two rounds in a row are not enough, and the failed round at 30 restarts the count.
    assert serving_at == [None, None, None, None, None, 40]
    assert watch.last_closed_at == 30


def test_the_reply_lists_every_address_with_when_it_first_connected() -> None:
    driver = mock.Mock()
    watch = l5_driver.Watch(driver, "endpoint:3000", "endpoint", 3000, "1A0")
    watch.serving_at = 40
    watch.last_closed_at = 30
    watch.addresses = {LOOPBACK_V6: 20, LOOPBACK_V4: None}

    watch.reply(usable_at=55)

    driver.out.write.assert_called_once_with({
        "type": "watch",
        "address": "endpoint:3000",
        "node": "1A0",
        "servingAt": 40,
        "lastClosedAt": 30,
        "addresses": [
            {"address": LOOPBACK_V6, "firstConnectedAt": 20},
            {"address": LOOPBACK_V4, "firstConnectedAt": None},
        ],
        "usableAt": 55,
        "usableMs": 15,
        "ownershipChecked": False,
    })
    driver.end_watch.assert_called_once_with(watch)
