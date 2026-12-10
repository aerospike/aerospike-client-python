"""Tests of the aws-tags provider against the aws-tags environment of aerospike-client-conformance
(envs/README.md there): a two node cluster whose nodes advertise private addresses, which ip_map maps to
the addresses the nodes are reachable on, and a stub EC2 endpoint that lists both nodes as running
instances tagged aerospike-cluster=prod-a. The environment's values file is loaded into the environment.

The clients have no static seed, so the provider is their only source of seeds, and they take their
credentials from the environment, the first source of the C client's credentials chain. The C client
runs the provider's own fixtures (discovery/providers/aws-tags.yaml there); these tests run the provider
through the binding against a live cluster.
"""

import json
import os
import re
import time
import urllib.request
from dataclasses import dataclass
from typing import Any, Iterator, Optional

import pytest

import aerospike
from aerospike import exception as e
import discovery_info as di

pytestmark = pytest.mark.skipif(
    os.environ.get("ENV_NAME") != "aws-tags", reason="needs the conformance aws-tags environment"
)

NAMESPACE = "test"
SET_NAME = "env-aws-tags"
TEND_INTERVAL_MS = 250
JOIN_TIMEOUT_SEC = 30
# The request id of every error response of the stub
ERROR_REQUEST_ID = "ea966190-f9aa-478e-9ede-example"


@dataclass
class Node:
    """A node of the environment, reached on host:port, which advertises the private address advertised."""

    name: str
    host: str
    port: int
    advertised: str

    def info(self, command: str) -> str:
        return di.request(self.host, self.port, command)[command]


def node(prefix: str) -> Node:
    return Node(
        name=os.environ[f"{prefix}_NAME"],
        host=os.environ[f"{prefix}_HOST"],
        port=int(os.environ[f"{prefix}_PORT"]),
        advertised=os.environ[f"{prefix}_ADVERTISED_HOST"],
    )


@pytest.fixture(scope="module")
def nodes() -> list[Node]:
    return [node("NODE_A"), node("NODE_B")]


def stub_requests() -> list[dict[str, Any]]:
    """Return every request the stub EC2 endpoint received since its last reset."""
    with urllib.request.urlopen(os.environ["EC2_STUB_CONTROL"] + "/requests", timeout=10) as response:
        return json.load(response)


def stub_post(path: str, body: Optional[dict[str, Any]] = None) -> None:
    """Send a POST to the stub's control API, which answers 'ok' and no JSON."""
    data = None
    if body is not None:
        data = json.dumps(body).encode()
    request = urllib.request.Request(os.environ["EC2_STUB_CONTROL"] + path, data=data, method="POST")
    urllib.request.urlopen(request, timeout=10).close()


@pytest.fixture(autouse=True)
def reset_stub() -> Iterator[None]:
    """Give every test the stub with both nodes, answering, and release requests it holds."""
    stub_post("/reset")
    yield
    stub_post("/reset")


def client_config(nodes: list[Node], aws: Optional[dict[str, Any]] = None, **discovery: Any) -> dict[str, Any]:
    """Return the config of a client that finds the nodes only through the stub endpoint, with the options
    of aws and discovery added to the defaults of the environment."""
    options = {
        "region": os.environ["AWS_REGION"],
        "filters": [{"name": "tag:aerospike-cluster", "values": ["prod-a"]}],
        "address_field": "private_ip",
        "port": nodes[0].port,
        "endpoint": os.environ["EC2_ENDPOINT"],
    }
    if aws:
        options.update(aws)
    ip_map = {}
    for env_node in nodes:
        ip_map[env_node.advertised] = env_node.host
    return {
        "hosts": [],
        "use_services_alternate": True,
        "ip_map": ip_map,
        "tend_interval": TEND_INTERVAL_MS,
        "discovery": {"provider": "aws-tags", "aws": options, **discovery},
    }


def wait_for_nodes(client: aerospike.Client, nodes: list[Node]) -> None:
    di.wait_for_nodes(client, [env_node.name for env_node in nodes], JOIN_TIMEOUT_SEC, TEND_INTERVAL_MS)


def assert_nodes_serve(client: aerospike.Client, nodes: list[Node], row: str) -> None:
    """Assert that the client holds exactly the nodes, each at the address it is reachable on, and that
    each serves the keys it is master of."""
    held = di.client_nodes(client)
    names = [env_node.name for env_node in nodes]
    assert sorted(held) == sorted(names)
    for env_node in nodes:
        di.assert_at(held[env_node.name], f"{env_node.host}:{env_node.port}")
    infos = {env_node.name: env_node.info for env_node in nodes}
    di.assert_served_by_owners(client, NAMESPACE, SET_NAME, row, infos)


def filters(request: dict[str, Any]) -> dict[str, list[str]]:
    """Return the filters of a DescribeInstances request, from its Filter.N.Name and Filter.N.Value.M
    parameters, as a dict of filter name to values."""
    params = request["params"]
    found = {}
    for key, name in params.items():
        match = re.fullmatch(r"Filter\.(\d+)\.Name", key)
        if match is None:
            continue
        prefix = f"Filter.{match[1]}.Value."
        values = {}
        for value_key, value in params.items():
            if value_key.startswith(prefix):
                values[int(value_key.removeprefix(prefix))] = value
        found[name] = [values[index] for index in sorted(values)]
    return found


def test_both_nodes_found_with_credentials_from_environment(nodes: list[Node]) -> None:
    client = aerospike.client(client_config(nodes))
    try:
        wait_for_nodes(client, nodes)
        assert_nodes_serve(client, nodes, "ENV-AWS-FOUND")
    finally:
        client.close()

    requests = stub_requests()
    assert requests, "The stub received no request"
    for request in requests:
        # The stub checks the SigV4 header for the access key and region of the environment
        assert request["authorization_valid"], request
        assert "x-amz-security-token" in request["authorization"], "The request is not signed with the session token"
        assert request["params"]["Action"] == "DescribeInstances", request
        assert filters(request) == {"tag:aerospike-cluster": ["prod-a"], "instance-state-name": ["running"]}, request


def test_every_page_is_read(nodes: list[Node]) -> None:
    stub_post("/settings", {"page_size": 1})
    client = aerospike.client(client_config(nodes))
    try:
        wait_for_nodes(client, nodes)
    finally:
        client.close()

    next_pages = [request for request in stub_requests() if "NextToken" in request["params"]]
    assert next_pages, "The provider read the first page of two and asked for no other"


def test_refused_refresh_without_seeds_fails_naming_the_error(nodes: list[Node]) -> None:
    stub_post("/settings", {"mode": "unauthorized"})
    with pytest.raises(e.SeedDiscoveryFailed) as raised:
        aerospike.client(client_config(nodes))

    message = raised.value.msg
    for fact in ("403", "UnauthorizedOperation", ERROR_REQUEST_ID):
        assert fact in message, message
    for secret in ("AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"):
        assert os.environ[secret] not in message, "The message holds a credential"


def test_unanswered_refresh_without_seeds_fails_within_its_timeout(nodes: list[Node]) -> None:
    stub_post("/settings", {"mode": "hang"})
    start = time.monotonic()
    with pytest.raises(e.SeedDiscoveryFailed) as raised:
        aerospike.client(client_config(nodes, aws={"timeout_ms": 1000}))
    elapsed = time.monotonic() - start

    assert stub_requests(), "The stub received no request"
    # The default timeout_ms of the provider is 5000, so this shows the option reached it
    message = raised.value.msg
    assert "timed out after 1000ms" in message, message
    assert elapsed < 3, f"The client took {elapsed:.1f} s to fail with a timeout of 1 s"


def test_failed_periodic_refresh_keeps_the_nodes(nodes: list[Node], warnings: list[str]) -> None:
    def refreshed_twice() -> bool:
        # The default interval is 30 s, so a request after the first is a periodic refresh
        return len(stub_requests()) >= 3

    def refusal_logged() -> bool:
        return any("UnauthorizedOperation" in message for message in warnings)

    client = aerospike.client(client_config(nodes, refresh_interval_ms=500))
    try:
        wait_for_nodes(client, nodes)
        refreshed = di.wait_for(refreshed_twice, JOIN_TIMEOUT_SEC)
        assert refreshed, f"No periodic refresh in {JOIN_TIMEOUT_SEC} s"

        stub_post("/settings", {"mode": "unauthorized"})
        logged = di.wait_for(refusal_logged, JOIN_TIMEOUT_SEC)
        assert logged, f"No warning names the refused refresh: {warnings}"

        assert_nodes_serve(client, nodes, "ENV-AWS-REFRESH")
    finally:
        client.close()
