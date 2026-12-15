##########################################################################
# Copyright 2026 Aerospike, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
##########################################################################

"""The Python probe for the aws-tags real AWS harness in aerospike-client-conformance (aws-real/README.md there),
run by test/discovery/aws-real.manifest as AWS_REAL_PROBE. It creates a client from a Python config with the
aws-tags provider as its only source of seeds, against real AWS, in one of three modes, and prints one JSON object
on one line of stdout:

- latency: a client is created, and the object holds the hosts of the nodes it found;
- denied: the same, with the credentials in the environment, which the harness takes from a role that has no
  policy, so the object holds the error that creating the client raised;
- join: a client joins the tagged nodes, then AWS_REAL_REFRESHES tend refreshes are counted.

Unlike the probes of the C and Node.js clients, this probe can't time a refresh or count the partitions that the
nodes own. Python has no way to call the provider that "aws-tags" selects, only to create a client with it, and the
client has no API for its partition map. So latency has no cold_us and no warm_us, and the nodes that the client
holds stand for the hosts of the provider. A seed that the provider returned and that the client couldn't connect
to, such as an untagged or stopped instance, is an entry of seed_failures.

Environment: AWS_REAL_REGION, AWS_REAL_TAG (key=value), and for join AWS_REAL_EXPECTED_NODES and optionally
AWS_REAL_REFRESHES (default 30). The harness sets other variables for the other probes, which this one ignores. An
empty variable counts as unset. AWS_REAL_ENDPOINT, not part of the harness, points the provider at another EC2
endpoint for a local check against a stub.

Exits with 2, printing nothing on stdout, on bad usage or a missing or invalid variable; otherwise exits with 0
once the JSON object is printed, also when it carries an error. The log messages of the C client give the credentials
source and the refresh counts, as in the other probes.
"""

import json
import os
import sys
import time
from typing import Any, Callable, Optional

import aerospike
from aerospike import exception as e

AWS_PREFIX = "AWS EC2 seed provider "
CREDENTIALS_PREFIX = f"{AWS_PREFIX}credentials from "
REFRESH_FAILED = "Seed provider aws-tags refresh failed"
SEED_FAILED = "Failed to connect to seed"
OVERRUN = "exceeding refresh_timeout_ms"
TRIPPED = "exceeded tend_refresh_deadline_ms"
TEND_INTERVAL_MS = 1000
JOIN_WAIT_SEC = 60
POLL_SEC = 0.1
MODES = ("latency", "denied", "join")


class Usage(Exception):
    pass


def value(name: str) -> Optional[str]:
    """Return the environment variable, or None if it is unset or empty."""
    text = os.environ.get(name)
    if text == "":
        return None
    return text


def required(name: str) -> str:
    text = value(name)
    if text is None:
        raise Usage(f"{name} is required")
    return text


def count(name: str, fallback: Optional[str] = None) -> int:
    text = value(name)
    if text is None:
        text = fallback
    if text is None:
        raise Usage(f"{name} is required")
    if not text.isdigit() or int(text) == 0:
        raise Usage(f"{name} must be a positive integer, got '{text}'")
    return int(text)


def aws_options() -> dict[str, Any]:
    tag = required("AWS_REAL_TAG")
    key, separator, tag_value = tag.partition("=")
    if separator == "" or key == "" or tag_value == "":
        raise Usage("AWS_REAL_TAG must be key=value")
    options: dict[str, Any] = {
        "region": required("AWS_REAL_REGION"),
        "filters": [{"name": f"tag:{key}", "values": [tag_value]}],
    }
    endpoint = value("AWS_REAL_ENDPOINT")
    if endpoint is not None:
        options["endpoint"] = endpoint
    return options


class Log:
    """The messages of the C client, from the log handler."""

    def __init__(self) -> None:
        self.messages: list[str] = []
        self.offset = 0

    def start(self, level: int) -> None:
        aerospike.set_log_level(level)
        aerospike.set_log_handler(self.handle)

    def handle(self, level: int, func: str, path: str, line: int, message: str) -> None:
        self.messages.append(message)

    def since_clear(self) -> list[str]:
        return self.messages[self.offset:]

    def clear(self) -> None:
        self.offset = len(self.messages)

    def matching(self, text: str) -> list[str]:
        return [message for message in self.since_clear() if text in message]

    def refreshes(self) -> int:
        returned = [m for m in self.since_clear() if m.startswith(AWS_PREFIX) and " returned " in m]
        return len(returned)

    def credentials_source(self) -> Optional[str]:
        for message in self.since_clear():
            if message.startswith(CREDENTIALS_PREFIX):
                return message[len(CREDENTIALS_PREFIX):].strip()
        return None


def print_object(fields: dict[str, Any]) -> None:
    sys.stdout.write(json.dumps(fields) + "\n")
    sys.stdout.flush()


def client_config(**discovery: Any) -> dict[str, Any]:
    return {
        "hosts": [],
        "tend_interval": TEND_INTERVAL_MS,
        "discovery": {"provider": "aws-tags", "aws": aws_options(), **discovery},
    }


def nodes_of(client: aerospike.Client) -> list[str]:
    addresses = []
    for host, port in client.get_nodes():
        addresses.append(f"{host}:{port}")
    return addresses


def create_client(log: Log, mode: str) -> None:
    """Create a client for latency or denied, and print the hosts it found or the error it raised."""
    result: dict[str, Any] = {"mode": mode}
    try:
        client = aerospike.client(client_config())
    except e.AerospikeError as error:
        result["error"] = error.msg
        result["credentials_source"] = log.credentials_source()
        print_object(result)
        return
    try:
        result["hosts"] = nodes_of(client)
    finally:
        client.close()
    result["credentials_source"] = log.credentials_source()
    result["seed_failures"] = log.matching(SEED_FAILED)
    print_object(result)


def wait_for(condition: Callable[[], bool], seconds: float) -> bool:
    deadline = time.monotonic() + seconds
    while not condition():
        if time.monotonic() > deadline:
            return False
        time.sleep(POLL_SEC)
    return True


def join(log: Log, expected: int, refreshes: int) -> None:
    result: dict[str, Any] = {"mode": "join"}
    try:
        client = aerospike.client(client_config(execution_mode="thread", refresh_interval_ms=TEND_INTERVAL_MS))
    except e.AerospikeError as error:
        result["error"] = error.msg
        print_object(result)
        return
    try:
        joined = wait_for(lambda: len(nodes_of(client)) >= expected, JOIN_WAIT_SEC)
        if joined:
            log.clear()
            wait_seconds = refreshes * TEND_INTERVAL_MS / 1000 + JOIN_WAIT_SEC
            counted = wait_for(lambda: log.refreshes() >= refreshes or len(log.matching(TRIPPED)) > 0, wait_seconds)
            if not counted:
                result["error"] = f"only {log.refreshes()} refreshes in {wait_seconds:.0f} s"
        else:
            result["error"] = f"{len(nodes_of(client))} nodes after {JOIN_WAIT_SEC} s"
        result["nodes"] = len(nodes_of(client))
        result["refreshes"] = log.refreshes()
        result["overruns"] = len(log.matching(OVERRUN))
        result["failures"] = log.matching(REFRESH_FAILED)
        result["tripped"] = len(log.matching(TRIPPED)) > 0
    finally:
        client.close()
    print_object(result)


def main(arguments: list[str]) -> int:
    log = Log()
    try:
        if len(arguments) != 1 or arguments[0] not in MODES:
            raise Usage(f"usage: aws_real_probe.py {'|'.join(MODES)}")
        mode = arguments[0]
        if mode != "join":
            log.start(aerospike.LOG_LEVEL_INFO)
            create_client(log, mode)
        else:
            expected = count("AWS_REAL_EXPECTED_NODES")
            refreshes = count("AWS_REAL_REFRESHES", fallback="30")
            log.start(aerospike.LOG_LEVEL_DEBUG)
            join(log, expected=expected, refreshes=refreshes)
    except Usage as error:
        sys.stderr.write(f"{error}\n")
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
