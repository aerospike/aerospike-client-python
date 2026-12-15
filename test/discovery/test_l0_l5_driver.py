"""L0 tests of the L5 driver, l5_driver.py, at contract version 5. They need no server.

The driver's contract is in l5-aws/DRIVER.md of aerospike-client-conformance.
"""

import argparse
import io
import json
import socket
import threading
import time
from typing import Any, Collection, Iterator, Optional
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


BASE_FLAGS = ["--seed", "db.example:3000", "--shape", "pass-through", "--tend-interval", "250", "--timeout", "1000",
              "--namespace", "test", "--set", "l5-driver"]


def tls_flags(ca_file: str) -> list[str]:
    return ["--tls-name", "tls.example", "--tls-ca-file", ca_file]


def test_tls_flags_seed_the_client_with_the_tls_name_and_the_ca_file(tmp_path: Any) -> None:
    ca_file = tmp_path / "ca.pem"
    ca_file.write_text("")

    config = l5_driver.client_config(l5_driver.parse_options(BASE_FLAGS + tls_flags(str(ca_file))))

    assert config["hosts"] == [("db.example", 3000, "tls.example")]
    assert config["tls"] == {"enable": True, "cafile": str(ca_file)}


def test_without_tls_flags_the_client_connects_in_the_clear() -> None:
    config = l5_driver.client_config(l5_driver.parse_options(BASE_FLAGS))

    assert config["hosts"] == [("db.example", 3000)]
    assert "tls" not in config


def test_tls_flags_that_do_not_go_together_are_bad_flags(tmp_path: Any, capsys: pytest.CaptureFixture[str]) -> None:
    ca_file = tmp_path / "ca.pem"
    ca_file.write_text("")
    missing = str(tmp_path / "missing.pem")
    bad = [
        (["--tls-name", "tls.example"], "--tls-name needs --tls-ca-file"),
        (["--tls-ca-file", str(ca_file)], "--tls-ca-file only with --tls-name"),
        (tls_flags(missing), f"cannot read --tls-ca-file: {missing}"),
    ]

    for flags, reason in bad:
        with pytest.raises(SystemExit) as exit_info:
            l5_driver.parse_options(BASE_FLAGS + flags)
        assert exit_info.value.code == 2
        assert reason in capsys.readouterr().err


def test_port_map_keys_are_passed_as_given_whether_an_address_or_a_node_name() -> None:
    flags = ["--seed", "db.example:3000", "--shape", "port-map", "--tend-interval", "250", "--timeout", "1000",
             "--namespace", "test", "--set", "l5-driver", "--port-map",
             "10.0.0.1:3000=203.0.113.1:4000,[2001:db8::1]:3000=[2001:db8::2]:4000,1A0=203.0.113.3:4000"]

    config = l5_driver.client_config(l5_driver.parse_options(flags))

    assert config["translation"]["port_map"] == {
        "10.0.0.1:3000": "203.0.113.1:4000",
        "[2001:db8::1]:3000": "[2001:db8::2]:4000",
        "1A0": "203.0.113.3:4000",
    }


class RecordingClient:
    """Stores the values it is given. The named keys fail to put or to get, are missing, or read back
    another value."""

    def __init__(self, fail_put: Collection[str] = (), fail_get: Collection[str] = (), missing: Collection[str] = (),
                 wrong: Collection[str] = ()) -> None:
        self.fail_put = fail_put
        self.fail_get = fail_get
        self.missing = missing
        self.wrong = wrong
        self.error = e.TimeoutError("Client timeout", -9)
        self.records: dict[str, str] = {}
        self.puts: list[str] = []
        self.gets: list[str] = []

    def get_key_partition_id(self, namespace: str, set_name: str, key: str) -> int:
        """The key's number modulo the partitions, so the first PARTITIONS keys cover each once."""
        return int(key.rpartition("-")[2]) % l5_driver.PARTITIONS

    def put(self, key: tuple[str, str, str], bins: dict[str, str], policy: dict[str, int]) -> None:
        name = key[2]
        self.puts.append(name)
        if name in self.fail_put:
            raise self.error
        self.records[name] = bins["v"]

    def get(self, key: tuple[str, str, str], policy: dict[str, int]) -> tuple[Any, Any, dict[str, str]]:
        name = key[2]
        self.gets.append(name)
        if name in self.fail_get:
            raise self.error
        if name in self.missing:
            raise e.RecordNotFound("Record not found", 2)
        value = self.records[name]
        if name in self.wrong:
            value += "!"
        return key, {}, {"v": value}


def driver_of(client: RecordingClient) -> tuple[l5_driver.Driver, io.StringIO]:
    stream = io.StringIO()
    out = l5_driver.Output(stream)
    out.open({"type": "ready"})
    return l5_driver.Driver(load_options(), out, client), stream


def replies_of(stream: io.StringIO, kind: str) -> list[dict[str, Any]]:
    return [line for line in written_lines(stream) if line["type"] == kind]


def test_large_writes_and_reads_every_key_with_a_string_of_exactly_the_size() -> None:
    client = RecordingClient()
    driver, stream = driver_of(client)

    assert driver.command("large mtu 100 3\n")

    assert client.puts == client.gets == ["mtu-0", "mtu-1", "mtu-2"]
    for name, value in client.records.items():
        assert len(value) == 100
        assert value.startswith(name)
    reply = replies_of(stream, "large")[0]
    assert {key: reply[key] for key in reply if key not in ("t", "maxMs", "elapsedMs")} == {
        "type": "large", "step": "mtu", "bytes": 100, "keys": 3, "written": 3, "read": 3, "mismatched": 0,
        "failures": 0, "firstFailure": None,
    }
    assert reply["maxMs"] <= reply["elapsedMs"]


def test_large_counts_each_failed_put_and_get_and_each_wrong_value() -> None:
    client = RecordingClient(fail_put={"big-0"}, fail_get={"big-1"}, missing={"big-2"}, wrong={"big-3"})
    driver, stream = driver_of(client)

    driver.command("large big 50 5\n")

    # A failed put skips its get.
    assert client.gets == ["big-1", "big-2", "big-3", "big-4"]
    reply = replies_of(stream, "large")[0]
    assert (reply["written"], reply["read"], reply["mismatched"], reply["failures"]) == (4, 1, 2, 2)
    assert reply["firstFailure"] == f"key big-0 put: {l5_driver.error_message(client.error)}"


def test_large_with_arguments_that_cannot_work_is_a_malformed_command() -> None:
    client = RecordingClient()
    driver, stream = driver_of(client)
    lines = [
        "large mtu 5 100",  # six characters of the longest key name, mtu-99, do not fit in 5
        "large mtu 0 3",
        "large mtu 100 0",
        "large mtu x 3",
        "large mtu 100",
    ]

    for line in lines:
        assert driver.command(line + "\n")

    errors = replies_of(stream, "error")
    assert [error["message"] for error in errors] == [f"malformed command: {line}" for line in lines]
    assert client.puts == []


def test_serve_writes_and_reads_one_key_per_partition() -> None:
    client = RecordingClient(fail_put={"after-7"}, missing={"after-8"})
    driver, stream = driver_of(client)

    driver.command("serve after\n")

    reply = replies_of(stream, "served")[0]
    assert reply["partitions"] == l5_driver.PARTITIONS
    assert (reply["written"], reply["read"], reply["mismatched"], reply["failures"]) == (4095, 4094, 1, 1)
    assert reply["firstFailure"] == f"partition 7 put: {l5_driver.error_message(client.error)}"
    assert client.records["after-9"] == "after-9"


def test_serve_fails_a_partition_that_no_key_falls_in(monkeypatch: pytest.MonkeyPatch) -> None:
    client = RecordingClient()
    driver, stream = driver_of(client)
    monkeypatch.setattr(l5_driver, "KEY_SEARCH_LIMIT", l5_driver.PARTITIONS - 1)

    driver.command("serve after\n")

    reply = replies_of(stream, "served")[0]
    last = l5_driver.PARTITIONS - 1
    assert (reply["written"], reply["failures"]) == (last, 1)
    assert reply["firstFailure"] == f"partition {last}: no key in {last} candidates"


def test_the_tally_keeps_the_longest_single_command() -> None:
    tally = l5_driver.Tally()

    with mock.patch.object(l5_driver.time, "monotonic_ns", side_effect=[30, 50]):
        tally.slowest(started_ns=10)
        tally.slowest(started_ns=45)

    assert tally.max_ns == 20


def test_ready_reports_contract_version_5() -> None:
    client = RecordingClient()
    stream = io.StringIO()
    driver = l5_driver.Driver(load_options(), l5_driver.Output(stream), client)
    options = driver.options
    options.shape = "pass-through"
    driver.routing = mock.Mock()

    driver.ready()

    assert replies_of(stream, "ready")[0]["contract"] == 5
