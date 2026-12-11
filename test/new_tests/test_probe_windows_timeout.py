# Scratch probe, not for merge: how long a 1 ms timeout lasts on this platform.
import platform
import select
import socket
import time

import pytest

import aerospike
from aerospike import exception as e
from aerospike_helpers.batch import records as br
from aerospike_helpers.operations import operations

BIN = "score"


def describe(label: str, values_ms: list[float]) -> None:
    ordered = sorted(values_ms)
    count = len(ordered)
    if count == 0:
        print(f"PROBE {label}: n=0", flush=True)
        return
    print(
        f"PROBE {label}: n={count} min={ordered[0]:.2f} median={ordered[count // 2]:.2f} "
        f"p90={ordered[int(count * 0.9)]:.2f} max={ordered[-1]:.2f} ms",
        flush=True,
    )


def test_select_timeout_duration() -> None:
    print(f"PROBE platform: {platform.platform()}, Python {platform.python_version()}", flush=True)
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    idle_client = socket.create_connection(listener.getsockname())
    accepted, _ = listener.accept()
    for timeout_ms in (1, 2, 5, 10, 16, 20):
        durations_ms = []
        for _ in range(100):
            start = time.perf_counter()
            ready, _, _ = select.select([idle_client], [], [], timeout_ms / 1000)
            durations_ms.append((time.perf_counter() - start) * 1000)
            assert not ready
        describe(f"select() on an idle socket, timeout {timeout_ms} ms", durations_ms)
    accepted.close()
    idle_client.close()
    listener.close()


@pytest.mark.usefixtures("as_connection")
class TestProbeQueryTimeout:
    SET_NAME = "probe-windows-timeout"
    RECORD_COUNT = 20000
    RUNS = 50

    def run_top_k_query(self, socket_timeout: int) -> tuple[float, bool]:
        query = self.as_connection.query("test", self.SET_NAME)
        query.order_by(BIN, aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.DESC)
        query.top_k = 10
        policy = {"socket_timeout": socket_timeout, "connect_timeout": 1000, "total_timeout": 5000, "max_retries": 0}
        start = time.perf_counter()
        timed_out = False
        try:
            query.results(policy)
        except e.TimeoutError:
            timed_out = True
        elapsed_ms = (time.perf_counter() - start) * 1000
        return elapsed_ms, timed_out

    def test_top_k_query_durations(self) -> None:
        keys = [("test", self.SET_NAME, i) for i in range(self.RECORD_COUNT)]
        writes = [br.Write(key, [operations.write(BIN, key[2])]) for key in keys]
        self.as_connection.batch_write(br.BatchRecords(writes))
        try:
            for socket_timeout in (30000, 1, 5, 10, 20):
                timed_out_ms = []
                finished_ms = []
                for _ in range(self.RUNS):
                    elapsed_ms, timed_out = self.run_top_k_query(socket_timeout)
                    if timed_out:
                        timed_out_ms.append(elapsed_ms)
                    else:
                        finished_ms.append(elapsed_ms)
                    time.sleep(0.1)
                label = f"Top-K query, socket_timeout {socket_timeout} ms"
                print(f"PROBE {label}: {len(timed_out_ms)} timed out, {len(finished_ms)} finished", flush=True)
                describe(f"{label}, elapsed of the runs that timed out", timed_out_ms)
                describe(f"{label}, elapsed of the runs that finished", finished_ms)
        finally:
            self.as_connection.batch_remove(keys)
