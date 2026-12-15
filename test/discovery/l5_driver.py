"""Driver for the l5-aws harness in aerospike-client-conformance (l5-aws/DRIVER.md there, contract version 5,
with the TLS flags of version 4).

Builds a client from the flags, runs a retrying load, and writes what the client sees to stdout as JSON
lines while it answers the commands it reads from stdin. It measures and reports; the harness asserts.
With --client-log info or debug, the client's messages below warning level go to stderr as
"client-log t=T LEVEL message" lines, so stdout keeps the contract's warning and error log lines only.

The client exposes neither its partition map nor a node's active flag, so snapshots leave out
unowned, owners and longestUnownedMs, a node is usable once the client holds it, and every node the
client holds is reported active: the C client deactivates a node in the same tend that drops it.
"""

import argparse
import errno
import importlib.metadata
import json
import os
import select
import socket
import sys
import threading
import time
from typing import Any, Callable, Optional, TextIO, Union

import aerospike
from aerospike import exception as e

CONTRACT = 5
PARTITIONS = 4096
POLL_MS = 10
HEARTBEAT_MS = 100
REACH_INTERVAL_MS = 500
REACH_TIMEOUT_MS = 1000
PROBE_INTERVAL_MS = 10
PROBE_CONNECT_MS = 50
SERVING_ROUNDS = 3
WATCH_BOUND_MS = 60000
QUIT_MS = 30000
KEY_SEARCH_LIMIT = 1000000
LOG_LEVELS = {
    aerospike.LOG_LEVEL_ERROR: "ERROR",
    aerospike.LOG_LEVEL_WARN: "WARN",
    aerospike.LOG_LEVEL_INFO: "INFO",
    aerospike.LOG_LEVEL_DEBUG: "DEBUG",
}
CLIENT_LOG = {"warn": aerospike.LOG_LEVEL_WARN, "info": aerospike.LOG_LEVEL_INFO, "debug": aerospike.LOG_LEVEL_DEBUG}
ON_MISS = {"strict": "strict", "pass-through": "pass_through"}

START_NS = time.monotonic_ns()


def now() -> int:
    """Milliseconds on the monotonic clock since the driver started."""
    return (time.monotonic_ns() - START_NS) // 1000000


def error_message(error: BaseException) -> str:
    message = getattr(error, "msg", None) or str(error)
    return f"{type(error).__name__}: {message}"


def every(interval_ms: int, stop: threading.Event, step: Callable[[], None]) -> None:
    """Call step every interval_ms, at a fixed rate, until stop is set."""
    interval = interval_ms / 1000
    deadline = time.monotonic()
    while not stop.is_set():
        step()
        deadline += interval
        delay = deadline - time.monotonic()
        if delay < 0:
            deadline = time.monotonic()
            delay = 0
        stop.wait(delay)


class Output:
    """Stdout, one JSON object per line, each flushed, with ready first. Each line's t field (milliseconds
    since the driver started) is set under the lock, so it never decreases on stdout. Lines written before
    ready go to stderr."""

    def __init__(self, stream: TextIO) -> None:
        self.stream = stream
        self.lock = threading.Lock()
        self.ready = False

    def write(self, message: dict[str, Any]) -> None:
        with self.lock:
            line = self.stamp(message)
            if self.ready:
                self.print(line)
            else:
                print(f"before ready: {line}", file=sys.stderr, flush=True)

    def write_now(self, message: dict[str, Any]) -> None:
        with self.lock:
            line = self.stamp(message)
            self.print(line)

    def open(self, ready: dict[str, Any]) -> None:
        with self.lock:
            line = self.stamp({**ready, "epochMs": time.time_ns() // 1000000})
            self.print(line)
            self.ready = True

    @staticmethod
    def stamp(message: dict[str, Any]) -> str:
        stamped = {"type": message["type"], "t": now(), **message}
        return json.dumps(stamped, separators=(",", ":"))

    def print(self, line: str) -> None:
        self.stream.write(line + "\n")
        self.stream.flush()


def host_port(value: str) -> tuple[str, int]:
    """Parse HOST:PORT, the host optionally in brackets."""
    host, colon, port = value.rpartition(":")
    if host.startswith("[") and host.endswith("]"):
        host = host[1:-1]
    if not colon or not host or not port.isdigit() or not 0 < int(port) <= 65535:
        raise argparse.ArgumentTypeError(f"must be HOST:PORT: {value}")
    return host, int(port)


def positive(value: str) -> int:
    if not value.isdigit() or int(value) <= 0:
        raise argparse.ArgumentTypeError(f"must be a positive integer: {value}")
    return int(value)


def port_map(value: str) -> dict[str, tuple[str, int]]:
    mapping = {}
    for entry in value.split(","):
        node, equals, address = entry.partition("=")
        if not node or not equals:
            raise argparse.ArgumentTypeError(f"entry must be NODE=HOST:PORT: {entry}")
        if node in mapping:
            raise argparse.ArgumentTypeError(f"names {node} twice")
        mapping[node] = host_port(address)
    return mapping


def parse_options(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="l5_driver.py", allow_abbrev=False)
    parser.add_argument("--seed", required=True, type=host_port)
    parser.add_argument("--shape", required=True, choices=("pass-through", "port-map"))
    parser.add_argument("--port-map", type=port_map)
    parser.add_argument("--on-miss", choices=("strict", "pass-through"), default="strict")
    parser.add_argument("--user")
    parser.add_argument("--tend-interval", required=True, type=positive)
    parser.add_argument("--timeout", required=True, type=positive)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--set", required=True)
    parser.add_argument("--workers", type=positive, default=4)
    parser.add_argument("--keys", type=positive, default=1000)
    parser.add_argument("--tls-name")
    parser.add_argument("--tls-ca-file")
    parser.add_argument("--client-log", choices=CLIENT_LOG, default="warn")
    options = parser.parse_args(argv)

    if options.shape == "port-map" and options.port_map is None:
        parser.error("--shape port-map needs --port-map")
    if options.shape != "port-map" and options.port_map is not None:
        parser.error("--port-map only with --shape port-map")
    if options.tls_ca_file is not None and options.tls_name is None:
        parser.error("--tls-ca-file only with --tls-name")
    if options.tls_name is not None and options.tls_ca_file is None:
        # The client loads no default trust store, so TLS without a CA file never connects.
        parser.error("--tls-name needs --tls-ca-file")
    if options.tls_ca_file is not None and not os.access(options.tls_ca_file, os.R_OK):
        parser.error(f"cannot read --tls-ca-file: {options.tls_ca_file}")
    options.password = os.environ.get("AEROSPIKE_ADMIN_PASSWORD")
    if options.user is not None and options.password is None:
        parser.error("--user needs AEROSPIKE_ADMIN_PASSWORD in the environment")
    return options


def command_policy(options: argparse.Namespace) -> dict[str, int]:
    return {"socket_timeout": options.timeout, "total_timeout": options.timeout, "max_retries": 0}


def endpoint(host: str, port: int) -> str:
    if ":" in host:
        return f"[{host}]:{port}"
    return f"{host}:{port}"


def translation_config(options: argparse.Namespace) -> dict[str, Any]:
    translation = {"provider": options.shape, "on_miss": ON_MISS[options.on_miss]}
    if options.port_map is not None:
        translation["port_map"] = {node: endpoint(host, port) for node, (host, port) in options.port_map.items()}
    return translation


def client_config(options: argparse.Namespace) -> dict[str, Any]:
    config = {
        "hosts": [options.seed],
        "use_services_alternate": options.shape == "pass-through",
        "translation": translation_config(options),
        "tend_interval": options.tend_interval,
        "connect_timeout": options.timeout,
        "policies": {"read": command_policy(options), "write": command_policy(options)},
    }
    if options.tls_name is not None:
        # The seed is validated against tls_name; each peer against the tls-name the cluster lists for it.
        config["hosts"] = [(*options.seed, options.tls_name)]
        config["tls"] = {"enable": True, "cafile": options.tls_ca_file}
    if options.user is not None:
        config["user"] = options.user
        config["password"] = options.password
    return config


class Load:
    """Each worker runs one command at a time, and issues a failed command again after one tend interval
    until it succeeds. Each failed attempt writes a failure with the time its attempt started, so the
    harness can tell an attempt sent before a routing change from one sent after it."""

    def __init__(self, client: aerospike.Client, options: argparse.Namespace, out: "Output",
                 on_first_success: Callable[[], None]) -> None:
        self.client = client
        self.options = options
        self.out = out
        self.on_first_success = on_first_success
        self.policy = command_policy(options)
        self.lock = threading.Lock()
        self.stop_event = threading.Event()
        self.workers = []
        self.started = False
        self.succeeded = 0
        self.failed = 0
        self.last_error = None
        self.reset_at_ns = START_NS
        self.max_latency_ns = 0

    def start(self) -> None:
        for worker in range(self.options.workers):
            thread = threading.Thread(target=self.run, args=(worker,), name=f"l5-load-{worker}", daemon=True)
            self.workers.append(thread)
            thread.start()

    def run(self, worker: int) -> None:
        i = 0
        while not self.stop_event.is_set():
            k = (worker + i * self.options.workers) % self.options.keys
            key = (self.options.namespace, self.options.set, f"load-{k}")
            first_ns = time.monotonic_ns()
            while True:
                started_at = now()
                try:
                    if i % 2 == 0:
                        self.client.put(key, {"v": i}, policy=self.policy)
                    else:
                        self.client.get(key, policy=self.policy)
                    break
                except e.RecordNotFound:
                    break
                except e.AerospikeError as error:
                    self.record_failure(error, started_at)
                if self.stop_event.wait(self.options.tend_interval / 1000):
                    return
            end_ns = time.monotonic_ns()
            self.record_success(first_ns, end_ns)
            i += 1

    def record_failure(self, error: e.AerospikeError, started_at: int) -> None:
        message = error_message(error)
        with self.lock:
            self.failed += 1
            self.last_error = message
        self.out.write({"type": "failure", "startedAt": started_at, "message": message})

    def record_success(self, first_ns: int, end_ns: int) -> None:
        with self.lock:
            self.succeeded += 1
            if first_ns >= self.reset_at_ns:
                self.max_latency_ns = max(self.max_latency_ns, end_ns - first_ns)
            first = not self.started
            self.started = True
        if first:
            self.on_first_success()

    def reset(self) -> None:
        with self.lock:
            self.reset_at_ns = time.monotonic_ns()
            self.max_latency_ns = 0

    def counters(self) -> dict[str, Optional[Union[int, str]]]:
        with self.lock:
            return {
                "succeeded": self.succeeded,
                "failed": self.failed,
                "maxLatencyMs": self.max_latency_ns // 1000000,
                "lastError": self.last_error,
            }

    def stop(self, deadline: float) -> None:
        """Let each worker finish its current attempt, giving up at deadline."""
        self.stop_event.set()
        for thread in self.workers:
            remaining = deadline - time.monotonic()
            if remaining > 0:
                thread.join(remaining)


class Watch:
    """Connect to every address HOST resolves to, at PORT, every PROBE_INTERVAL_MS until SERVING_ROUNDS
    rounds in a row connect to all of them, then check every PROBE_INTERVAL_MS whether the node is usable,
    and reply."""

    def __init__(self, driver: "Driver", address: str, host: str, port: int, node: str) -> None:
        self.driver = driver
        self.address = address
        self.host = host
        self.port = port
        self.node = node
        self.stop_event = threading.Event()
        self.thread = threading.Thread(target=every, args=(PROBE_INTERVAL_MS, self.stop_event, self.tick),
                                       name="l5-watch", daemon=True)
        self.serving_rounds = 0
        self.serving_start: Optional[int] = None
        self.serving_at = None
        self.last_closed_at = None
        self.addresses: dict[str, Optional[int]] = {}

    def start(self) -> None:
        self.thread.start()

    def stop(self) -> None:
        self.stop_event.set()
        if self.thread.is_alive() and self.thread is not threading.current_thread():
            self.thread.join(1)

    def tick(self) -> None:
        try:
            if self.serving_at is None:
                self.probe_round()
                if self.serving_at is None:
                    return
            t = now()
            if self.driver.usable(self.node):
                self.reply(t)
            elif t - self.serving_at >= WATCH_BOUND_MS:
                self.reply(None)
        except Exception as error:
            self.driver.error(f"watch {self.address} {self.node}: {error_message(error)}")
            self.finish()

    def probe_round(self) -> None:
        """Run one round. The listener serves from the start of the first of SERVING_ROUNDS rounds in a row
        in which every address connected, and a round in which one did not restarts the count."""
        t = now()
        if not self.connect_all(t):
            self.serving_rounds = 0
            self.last_closed_at = t
            return
        if self.serving_rounds == 0:
            self.serving_start = t
        self.serving_rounds += 1
        if self.serving_rounds == SERVING_ROUNDS:
            self.serving_at = self.serving_start

    def connect_all(self, t: int) -> bool:
        """Resolve HOST and connect to every address at once, each within PROBE_CONNECT_MS, since the client
        may connect to any of them, then close them. An address that connects for the first time is recorded
        at t. Return whether every address connected."""
        try:
            resolved = socket.getaddrinfo(self.host, self.port, type=socket.SOCK_STREAM)
        except OSError:
            return False

        probes: dict[str, socket.socket] = {}
        waiting: dict[socket.socket, str] = {}
        connected: set[str] = set()
        try:
            for family, kind, proto, _, sockaddr in resolved:
                ip = sockaddr[0]
                if ip in probes:
                    continue
                self.addresses.setdefault(ip, None)
                probe = socket.socket(family, kind, proto)
                probes[ip] = probe
                probe.setblocking(False)
                code = probe.connect_ex(sockaddr)
                if code == 0:
                    connected.add(ip)
                elif code == errno.EINPROGRESS:
                    waiting[probe] = ip

            deadline = time.monotonic() + PROBE_CONNECT_MS / 1000
            while waiting:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                sockets = list(waiting)
                _, writable, _ = select.select([], sockets, [], remaining)
                for probe in writable:
                    ip = waiting.pop(probe)
                    if probe.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR) == 0:
                        connected.add(ip)
        finally:
            for probe in probes.values():
                probe.close()

        for ip in connected:
            if self.addresses[ip] is None:
                self.addresses[ip] = t
        return len(probes) > 0 and len(connected) == len(probes)

    def reply(self, usable_at: Optional[int]) -> None:
        usable_ms = None
        if usable_at is not None:
            usable_ms = usable_at - self.serving_at
        addresses = [{"address": ip, "firstConnectedAt": at} for ip, at in self.addresses.items()]
        self.driver.out.write({
            "type": "watch",
            "address": self.address,
            "node": self.node,
            "servingAt": self.serving_at,
            "lastClosedAt": self.last_closed_at,
            "addresses": addresses,
            "usableAt": usable_at,
            "usableMs": usable_ms,
            "ownershipChecked": False,
        })
        self.finish()

    def finish(self) -> None:
        self.stop_event.set()
        self.driver.end_watch(self)


class Tally:
    """The outcomes of the puts and gets of one serve or large command."""

    def __init__(self) -> None:
        self.written = 0
        self.read = 0
        self.mismatched = 0
        self.failures = 0
        self.first_failure: Optional[str] = None
        self.max_ns = 0

    def fail(self, message: str) -> None:
        self.failures += 1
        if self.first_failure is None:
            self.first_failure = message

    def slowest(self, started_ns: int) -> None:
        """Keep the time since started_ns if it is the longest of any single put or get."""
        self.max_ns = max(self.max_ns, time.monotonic_ns() - started_ns)

    def counts(self) -> dict[str, Optional[Union[int, str]]]:
        return {
            "written": self.written,
            "read": self.read,
            "mismatched": self.mismatched,
            "failures": self.failures,
            "firstFailure": self.first_failure,
        }


class Driver:
    def __init__(self, options: argparse.Namespace, out: Output, client: aerospike.Client) -> None:
        self.options = options
        self.out = out
        self.client = client
        self.policy = command_policy(options)
        self.load = Load(client, options, out, self.ready)
        self.stop_event = threading.Event()
        self.routing = threading.Thread(target=every, args=(POLL_MS, self.stop_event, self.poll), name="l5-routing",
                                        daemon=True)
        self.reach = threading.Thread(target=every, args=(REACH_INTERVAL_MS, self.stop_event, self.check_reachable),
                                      name="l5-reach", daemon=True)
        self.lock = threading.Lock()
        self.reachable = {}
        self.checks = {}
        self.watch = None
        self.last_signature = None
        self.next_heartbeat = 0

    def run(self) -> None:
        self.reach.start()
        self.load.start()
        for line in sys.stdin:
            if not self.command(line):
                break
        self.quit()

    def ready(self) -> None:
        self.out.open({
            "type": "ready",
            "contract": CONTRACT,
            "client": "python",
            "clientVersion": importlib.metadata.version("aerospike"),
            "shape": self.options.shape,
        })
        self.routing.start()

    def command(self, line: str) -> bool:
        """Run one command line and return False on quit."""
        words = line.split()
        name = ""
        if words:
            name = words[0]

        if name == "serve" and len(words) == 2:
            self.serve(words[1])
        elif name == "reset" and len(words) == 1:
            self.load.reset()
            self.out.write({"type": "reset"})
        elif name == "watch" and len(words) == 3:
            self.start_watch(words[1], words[2])
        elif name == "large" and len(words) == 4:
            self.large(words[1], words[2], words[3])
        elif name == "quit" and len(words) == 1:
            return False
        elif name in ("serve", "reset", "watch", "large", "quit"):
            self.error(f"malformed command: {line.strip()}")
        else:
            self.error(f"unknown command: {line.strip()}")
        return True

    def error(self, message: str) -> None:
        self.out.write({"type": "error", "message": message})

    def quit(self) -> None:
        """Stop the load within QUIT_MS, then close the client once nothing else uses it."""
        deadline = time.monotonic() + QUIT_MS / 1000
        self.load.stop(deadline)
        with self.lock:
            watch = self.watch
        if watch is not None:
            watch.stop()
        self.stop_event.set()
        for thread in (self.routing, self.reach):
            if thread.is_alive():
                thread.join(1)
        with self.lock:
            checks = list(self.checks.values())
        for thread in checks:
            thread.join(2 * REACH_TIMEOUT_MS / 1000)
        self.client.close()

    def start_watch(self, address: str, node: str) -> None:
        try:
            host, port = host_port(address)
        except argparse.ArgumentTypeError:
            self.error(f"malformed command: watch {address} {node}")
            return
        watch = Watch(self, address, host, port, node)
        with self.lock:
            running = self.watch
            if running is None:
                self.watch = watch
        if running is not None:
            self.error(f"a watch is already running: watch {address} {node}")
            return
        watch.start()

    def end_watch(self, watch: Watch) -> None:
        with self.lock:
            if self.watch is watch:
                self.watch = None

    def nodes(self) -> list[tuple[str, str, int]]:
        """Every node the client holds as (name, address, port), sorted by name."""
        try:
            nodes = self.client.get_node_names()
        except e.ClusterError:
            return []
        held = [(node["node_name"], node["address"], node["port"]) for node in nodes]
        return sorted(held)

    def usable(self, name: str) -> bool:
        held = self.nodes()
        return any(node[0] == name for node in held)

    def poll(self) -> None:
        """Write a change snapshot when the routing differs from the last poll, and a heartbeat every
        HEARTBEAT_MS."""
        try:
            t = now()
            nodes = self.nodes()
            if self.last_signature is None:
                self.next_heartbeat = t
            elif nodes != self.last_signature:
                self.snapshot("change", nodes)
            self.last_signature = nodes

            if t >= self.next_heartbeat:
                self.snapshot("heartbeat", nodes)
                self.next_heartbeat = max(self.next_heartbeat + HEARTBEAT_MS, t + 1)
        except Exception as error:
            print(f"routing poll: {error_message(error)}", file=sys.stderr)

    def snapshot(self, reason: str, nodes: list[tuple[str, str, int]]) -> None:
        with self.lock:
            reachable = dict(self.reachable)
        listed = []
        for name, address, port in nodes:
            listed.append({
                "name": name,
                "host": address,
                "port": port,
                "address": address,
                "active": True,
                "reachable": reachable.get((name, address, port)),
            })
        snapshot = {"type": "snapshot", "reason": reason, "nodes": listed}
        snapshot.update(self.client_counts(nodes))
        snapshot.update(self.load.counters())
        self.out.write(snapshot)

    def client_counts(self, nodes: list[tuple[str, str, int]]) -> dict[str, int]:
        """The client's error and timeout counts, summed over the nodes it holds."""
        names = {node[0] for node in nodes}
        stats = self.client.get_stats()
        errors = 0
        timeouts = 0
        for node in stats.nodes:
            if node.name in names:
                errors += node.error_count
                timeouts += node.timeout_count
        return {"clientErrors": errors, "clientTimeouts": timeouts}

    def check_reachable(self) -> None:
        """Start a reachability check for each node that has none running, each on its own thread."""
        nodes = self.nodes()
        with self.lock:
            for key in list(self.reachable):
                if key not in nodes:
                    del self.reachable[key]
            for node in nodes:
                if node in self.checks:
                    continue
                thread = threading.Thread(target=self.check_one, args=(node,), name="l5-reach-check", daemon=True)
                self.checks[node] = thread
                thread.start()

    def check_one(self, node: tuple[str, str, int]) -> None:
        """Record whether the node answers an info request for its name within REACH_TIMEOUT_MS."""
        name = node[0]
        try:
            reply = self.client.info_single_node("node", name, policy={"timeout": REACH_TIMEOUT_MS})
            value = reply.partition("\t")[2].strip()
            answered = value == name
        except e.AerospikeError:
            answered = False
        with self.lock:
            self.reachable[node] = answered
            del self.checks[node]

    def serve(self, step: str) -> None:
        """Write and read one key in every partition: the first of STEP-0, STEP-1, ... in each."""
        keys = [None] * PARTITIONS
        found = 0
        for i in range(KEY_SEARCH_LIMIT):
            if found == PARTITIONS:
                break
            key = f"{step}-{i}"
            partition = self.client.get_key_partition_id(self.options.namespace, self.options.set, key)
            if keys[partition] is None:
                keys[partition] = (self.options.namespace, self.options.set, key)
                found += 1

        start_ns = time.monotonic_ns()
        tally = Tally()
        for partition, key in enumerate(keys):
            if key is None:
                tally.fail(f"partition {partition}: no key in {KEY_SEARCH_LIMIT} candidates")
                continue
            self.put_get(key, f"{step}-{partition}", f"partition {partition}", tally)

        elapsed_ms = (time.monotonic_ns() - start_ns) // 1000000
        self.out.write({
            "type": "served",
            "step": step,
            "partitions": PARTITIONS,
            **tally.counts(),
            "elapsedMs": elapsed_ms,
        })

    def large(self, step: str, size_text: str, keys_text: str) -> None:
        """Write and read keys STEP-0 to STEP-<keys - 1>, each with a string of exactly size characters that
        starts with the key's name."""
        malformed = f"malformed command: large {step} {size_text} {keys_text}"
        try:
            size = positive(size_text)
            keys = positive(keys_text)
        except argparse.ArgumentTypeError:
            self.error(malformed)
            return
        if size < len(f"{step}-{keys - 1}"):
            self.error(malformed)
            return

        start_ns = time.monotonic_ns()
        tally = Tally()
        for i in range(keys):
            name = f"{step}-{i}"
            key = (self.options.namespace, self.options.set, name)
            self.put_get(key, name.ljust(size, "x"), f"key {name}", tally)

        elapsed_ms = (time.monotonic_ns() - start_ns) // 1000000
        self.out.write({
            "type": "large",
            "step": step,
            "bytes": size,
            "keys": keys,
            **tally.counts(),
            "maxMs": tally.max_ns // 1000000,
            "elapsedMs": elapsed_ms,
        })

    def put_get(self, key: tuple[str, str, str], value: str, what: str, tally: Tally) -> None:
        """Put value in bin v of key, then get it, one attempt each, and count the outcome in tally. A failed
        put skips the get."""
        started_ns = time.monotonic_ns()
        try:
            self.client.put(key, {"v": value}, policy=self.policy)
            tally.written += 1
        except e.AerospikeError as error:
            tally.fail(f"{what} put: {error_message(error)}")
            return
        finally:
            tally.slowest(started_ns)

        started_ns = time.monotonic_ns()
        try:
            _, _, bins = self.client.get(key, policy=self.policy)
            if bins.get("v") == value:
                tally.read += 1
            else:
                tally.mismatched += 1
        except e.RecordNotFound:
            tally.mismatched += 1
        except e.AerospikeError as error:
            tally.fail(f"{what} get: {error_message(error)}")
        finally:
            tally.slowest(started_ns)


def main(argv: list[str]) -> int:
    options = parse_options(argv)
    out = Output(sys.stdout)
    sys.stdout = sys.stderr

    def log(level: int, function: str, path: str, line: int, message: str) -> None:
        level_name = LOG_LEVELS.get(level, "TRACE")
        if level > aerospike.LOG_LEVEL_WARN:
            # One stderr line per message: the harness copies stderr line by line.
            single_line = message.replace("\r", " ").replace("\n", " ")
            print(f"client-log t={now()} {level_name} {single_line}", file=sys.stderr, flush=True)
            return
        out.write({"type": "log", "level": level_name, "message": message})

    aerospike.set_log_handler(log)
    aerospike.set_log_level(CLIENT_LOG[options.client_log])

    config = client_config(options)
    try:
        client = aerospike.client(config)
    except e.AerospikeError as error:
        message = error_message(error)
        return client_not_created(out, message)

    Driver(options, out, client).run()
    return 0


def client_not_created(out: Output, message: str) -> int:
    out.write_now({"type": "error", "message": f"client not created: {message}"})
    print(f"ERROR: client not created: {message}", file=sys.stderr)
    return 3


if __name__ == "__main__":
    status = main(sys.argv[1:])
    sys.exit(status)
