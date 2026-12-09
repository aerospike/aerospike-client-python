"""L0 discovery tests of the seed provider and address translation settings. They need no server.

A client whose seeds are unreachable is created with fail_if_not_connected false, so it starts its
threads without a cluster. Tests are in the order of their IDs in the testing strategy; tests
without an ID are last.
"""

import gc
import os
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any, Callable, Optional

import pytest

import aerospike
from aerospike import exception as e
from aerospike_helpers.discovery import SeedCandidateContext, SeedCandidateProvider, SeedHost

UNREACHABLE = ("127.0.0.1", 1)
TEND_INTERVAL_MS = 250
OFFLINE = {"hosts": [UNREACHABLE], "fail_if_not_connected": False, "tend_interval": TEND_INTERVAL_MS}
# What the C client adds to the message of SeedDiscoveryFailed for a client with the default merge policy and no hosts
NO_SEED_LEFT_DETAILS = "Merge policy: merge, configured seeds: 0"

# The options of the aws-tags provider. The endpoint is one that nothing listens on and the credentials
# are static, so a refresh never sends a request to AWS or looks for credentials.
AWS = {
    "region": "us-east-1",
    "filters": [{"name": "tag:Cluster", "values": ["test"]}],
    "endpoint": f"http://{UNREACHABLE[0]}:{UNREACHABLE[1]}",
    "access_key_id": "AKIAEXAMPLE",
    "secret_access_key": "secret",
}
# A self-signed certificate, because the C client parses the ca_file when it creates the provider. It is
# only ever loaded, so the runner needs no CA bundle of its own.
CA_CERTIFICATE = """\
-----BEGIN CERTIFICATE-----
MIIBfDCCASKgAwIBAgIUTPaZ4zgvErRbzQoZ7AxaCq9KxScwCgYIKoZIzj0EAwIw
IzEhMB8GA1UEAwwYYWVyb3NwaWtlLXB5dGhvbi10ZXN0LWNhMCAXDTI2MTIwNDIx
NTkzMFoYDzIxMjYxMTEwMjE1OTMwWjAjMSEwHwYDVQQDDBhhZXJvc3Bpa2UtcHl0
aG9uLXRlc3QtY2EwWTATBgcqhkjOPQIBBggqhkjOPQMBBwNCAATd+Aro8XOv8Y1a
TyD7/KORzGIo/GEnNk0ktYB3g+Cn0sIiLZkTh7eeb2b/Yb/6XIZwWYDoBx+3vhpk
H/0/1UknozIwMDAdBgNVHQ4EFgQUYSYBmj2SGX5GjNWbPwaX8TJfXSgwDwYDVR0T
AQH/BAUwAwEB/zAKBggqhkjOPQQDAgNIADBFAiAOKAcdLfuE5tLJgvsRrwNGCnaB
fDQNugDN/cG5SsAUZwIhAOolu6gIeh9u4j4MsqzyXGQ3zVeifNDyu+wKULygOcS1
-----END CERTIFICATE-----
"""


class SeedProvider(SeedCandidateProvider):
    """Returns hosts and periodic, or raises error and periodic_error instead when they are set, and
    records every refresh."""

    def __init__(
        self,
        hosts: Optional[list[SeedHost]] = None,
        periodic: bool = False,
        error: Optional[Exception] = None,
        periodic_error: Optional[Exception] = None,
    ) -> None:
        if hosts is None:
            hosts = []
        self.hosts = hosts
        self.periodic = periodic
        self.error = error
        self.periodic_error = periodic_error
        self.contexts: list[SeedCandidateContext] = []
        self.closed = 0

    def refresh_seed_candidates(self, context: SeedCandidateContext) -> list[SeedHost]:
        self.contexts.append(context)
        if self.error:
            raise self.error
        return self.hosts

    def needs_periodic_refresh(self) -> bool:
        if self.periodic_error:
            raise self.periodic_error
        return self.periodic

    def close(self) -> None:
        self.closed += 1


class BlockedSeedProvider(SeedCandidateProvider):
    """Blocks every refresh until released."""

    def __init__(self) -> None:
        self.released = threading.Event()
        self.closed = threading.Event()

    def refresh_seed_candidates(self, context: SeedCandidateContext) -> list[SeedHost]:
        self.released.wait()
        return [UNREACHABLE]

    def needs_periodic_refresh(self) -> bool:
        return True

    def close(self) -> None:
        self.closed.set()


def thread_count() -> int:
    """Return the number of OS threads in this process, including the C client's."""
    if os.path.isdir("/proc/self/task"):
        return len(os.listdir("/proc/self/task"))
    reply = subprocess.run(["ps", "-M", "-p", str(os.getpid())], capture_output=True, text=True, check=True)
    return len(reply.stdout.strip().splitlines()) - 1


def client_threads(config: dict[str, Any]) -> int:
    """Return how many threads a client created from config adds."""
    before = thread_count()
    client = aerospike.client(config)
    try:
        time.sleep(2 * TEND_INTERVAL_MS / 1000)
        return thread_count() - before
    finally:
        client.close()
        del client
        gc.collect()


def client_raises(exception: type[e.AerospikeError], config: dict[str, Any]) -> Optional[str]:
    """Assert that creating a client from config raises exception, and return its message."""
    with pytest.raises(exception) as error:
        aerospike.client(config)
    return error.value.msg


def wait_until(condition: Callable[[], bool], timeout_seconds: float) -> bool:
    """Return whether condition is true within timeout_seconds."""
    deadline = time.monotonic() + timeout_seconds
    while not condition() and time.monotonic() < deadline:
        time.sleep(0.05)
    return condition()


# U-1: the SeedCandidateProvider contract through the binding

@pytest.mark.parametrize("cluster_name", [None, "c1"])
def test_u1_provider_context(cluster_name: Optional[str]) -> None:
    provider = SeedProvider()
    hosts = [UNREACHABLE, ("127.0.0.2", 2, "tls-name")]
    config = {**OFFLINE, "hosts": hosts, "discovery": {"provider": provider}}
    if cluster_name:
        config["cluster_name"] = cluster_name
    client = aerospike.client(config)
    client.close()
    expected = SeedCandidateContext(cluster_name=cluster_name, configured_seeds=tuple(hosts), tend_iteration=0)
    assert provider.contexts == [expected]


# The C client's warning when the first tend cannot reach the configured seed. The provider never
# returns that host, so the warning shows the configured seeds are in use.
SEED_CONNECT_WARNING = f"Failed to connect to seed {UNREACHABLE[0]} {UNREACHABLE[1]}."


# A provider that returns no hosts, raises or blocks past refresh_timeout_ms leaves the client on its
# configured seeds, and no Python exception reaches the caller
@pytest.mark.parametrize("provider_args", [{"hosts": []}, {"error": RuntimeError("no seeds today")}])
def test_u1_failed_refresh_keeps_configured_seeds(provider_args: dict[str, Any], warnings: list[str]) -> None:
    provider = SeedProvider(**provider_args)
    client = aerospike.client({**OFFLINE, "discovery": {"provider": provider}})
    client.close()
    assert len(provider.contexts) == 1
    assert any(message.startswith(SEED_CONNECT_WARNING) for message in warnings), warnings


def test_u1_blocked_refresh_keeps_configured_seeds(warnings: list[str]) -> None:
    provider = BlockedSeedProvider()
    start = time.monotonic()
    client = aerospike.client({**OFFLINE, "discovery": {"provider": provider, "refresh_timeout_ms": 100}})
    elapsed = time.monotonic() - start
    provider.released.set()
    client.close()
    assert elapsed < 1, f"Client construction waited {elapsed:.1f} s for a blocked refresh"
    timed_out = "Seed provider BlockedSeedProvider failed: AEROSPIKE_ERR_TIMEOUT Initial refresh did not complete"
    assert any(message.startswith(timed_out) for message in warnings), warnings
    assert any(message.startswith(SEED_CONNECT_WARNING) for message in warnings), warnings


def test_u1_periodic_refresh_continues_after_errors() -> None:
    provider = SeedProvider(periodic=True, error=RuntimeError("no seeds today"))
    client = aerospike.client({**OFFLINE, "discovery": {"provider": provider, "refresh_interval_ms": TEND_INTERVAL_MS}})
    try:
        deadline = time.monotonic() + 10 * TEND_INTERVAL_MS / 1000
        while len(provider.contexts) < 3 and time.monotonic() < deadline:
            time.sleep(0.05)
    finally:
        client.close()
    assert len(provider.contexts) >= 3


def test_u1_provider_error_without_seeds() -> None:
    provider = SeedProvider(error=RuntimeError("no seeds today"))
    message = client_raises(e.SeedDiscoveryFailed, {"hosts": [], "discovery": {"provider": provider}})
    assert message.startswith("Seed provider SeedProvider failed and no seed host is left")
    assert "RuntimeError: no seeds today" in message
    assert message.endswith(f". {NO_SEED_LEFT_DETAILS}")
    gc.collect()
    assert provider.closed == 1


def test_u1_empty_result_without_seeds() -> None:
    provider = SeedProvider(hosts=[])
    message = client_raises(e.SeedDiscoveryFailed, {"hosts": [], "discovery": {"provider": provider}})
    assert message == f"Seed provider SeedProvider returned no hosts and no seed host is left. {NO_SEED_LEFT_DETAILS}"
    gc.collect()
    assert provider.closed == 1


INVALID_HOST = (
    "refresh_seed_candidates() returned an invalid host at index {}. Each host must be an (address, port) or "
    "(address, port, tls_name) tuple with a str address, an int port from 1 to 65535 and a str or None tls_name"
)


@pytest.mark.parametrize(
    "hosts, reason",
    [
        ([("127.0.0.1", 0)], INVALID_HOST.format(0)),
        ([("127.0.0.1",)], INVALID_HOST.format(0)),
        ([["127.0.0.1", 3000]], INVALID_HOST.format(0)),
        ([UNREACHABLE, ("127.0.0.1", "3000")], INVALID_HOST.format(1)),
        (("127.0.0.1", 3000), "refresh_seed_candidates() must return a list, but a tuple was returned"),
        ([("", 3000)], "Unable to add seed candidate :3000"),
        (
            [UNREACHABLE, ("a" * 256, 3000)],
            "Seed provider returned a candidate host name over 255 bytes at index 1",
        ),
    ],
)
def test_u1_provider_invalid_hosts(hosts: Any, reason: str) -> None:
    message = client_raises(e.SeedDiscoveryFailed, {"hosts": [], "discovery": {"provider": SeedProvider(hosts)}})
    assert message == f"Seed provider SeedProvider failed and no seed host is left: {reason}. {NO_SEED_LEFT_DETAILS}"


@pytest.mark.parametrize(
    "provider_args, message",
    [
        ({"periodic_error": RuntimeError("unsure")},
         "discovery.provider.needs_periodic_refresh() raised: RuntimeError: unsure"),
        ({"periodic": 1}, "discovery.provider.needs_periodic_refresh() must return a bool"),
    ],
)
def test_u1_needs_periodic_refresh_must_return_a_bool(provider_args: dict[str, Any], message: str) -> None:
    provider = SeedProvider([UNREACHABLE], **provider_args)
    assert client_raises(e.ParamError, {**OFFLINE, "discovery": {"provider": provider}}) == message
    gc.collect()
    assert provider.contexts == []
    assert provider.closed == 0


def test_u1_provider_rejected_in_tend_mode() -> None:
    provider = SeedProvider([UNREACHABLE])
    references = sys.getrefcount(provider)
    message = client_raises(e.ParamError, {**OFFLINE, "discovery": {"provider": provider, "execution_mode": "tend"}})
    gc.collect()
    assert message == "Binding seed provider requires thread execution mode"
    assert provider.contexts == []
    assert provider.closed == 0
    assert sys.getrefcount(provider) == references


# Client.close() destroys the C client's instance of the provider and connect() builds a new one, so
# the client can connect again, and close() runs once when the client object is destroyed
def test_u1_provider_closed_when_client_destroyed() -> None:
    provider = SeedProvider([UNREACHABLE])
    client = aerospike.client({**OFFLINE, "hosts": [], "discovery": {"provider": provider}})
    for _ in range(2):
        client.close()
        client.connect()
    client.close()
    assert len(provider.contexts) == 3
    assert provider.closed == 0
    del client
    gc.collect()
    assert provider.closed == 1


# The instance that connect() builds after Client.close() refreshes periodically too
def test_u1_periodic_refresh_continues_after_reconnect() -> None:
    provider = SeedProvider([UNREACHABLE], periodic=True)
    client = aerospike.client(
        {**OFFLINE, "hosts": [], "discovery": {"provider": provider, "refresh_interval_ms": TEND_INTERVAL_MS}}
    )
    try:
        client.close()
        client.connect()
        refreshes_at_connect = len(provider.contexts)
        deadline = time.monotonic() + 10 * TEND_INTERVAL_MS / 1000
        while len(provider.contexts) < refreshes_at_connect + 2 and time.monotonic() < deadline:
            time.sleep(0.05)
    finally:
        client.close()
    assert len(provider.contexts) >= refreshes_at_connect + 2


# A refresh still running when the client is destroyed closes the provider when it returns, even
# while the main thread waits outside Python code and so runs no pending calls
def test_u1_provider_closed_after_refresh_outlives_client() -> None:
    provider = BlockedSeedProvider()
    config = {**OFFLINE, "hosts": [], "discovery": {"provider": provider, "refresh_timeout_ms": 100}}
    client_raises(e.SeedDiscoveryFailed, config)
    gc.collect()
    assert not provider.closed.is_set()
    provider.released.set()
    assert provider.closed.wait(2), "The provider was not closed when its refresh returned"


# A provider object that several clients are given is closed by each of them, as in the other clients:
# close() runs once for each client, when that client object is destroyed, while the other client
# still refreshes through the provider
def test_u1_shared_provider_closed_once_per_client() -> None:
    provider = SeedProvider([UNREACHABLE], periodic=True)
    config = {**OFFLINE, "hosts": [], "discovery": {"provider": provider, "refresh_interval_ms": TEND_INTERVAL_MS}}
    first = aerospike.client(config)
    second = aerospike.client(config)
    first.close()
    assert provider.closed == 0
    del first
    gc.collect()
    assert wait_until(lambda: provider.closed == 1, timeout_seconds=2), "The first client did not close the provider"

    refreshes_after_first_closed = len(provider.contexts)
    assert wait_until(
        lambda: len(provider.contexts) >= refreshes_after_first_closed + 2, timeout_seconds=10 * TEND_INTERVAL_MS / 1000
    ), "The second client stopped refreshing"

    second.close()
    del second
    gc.collect()
    assert wait_until(lambda: provider.closed == 2, timeout_seconds=2), "The second client did not close the provider"


# U-3: the default config is the static provider and the static-map translator, which run no
# thread. A periodic provider adds exactly one, which shows the count would see a discovery thread.
def test_u3_default_construction_adds_no_thread() -> None:
    default = client_threads(OFFLINE)
    static = client_threads({**OFFLINE, "discovery": {"provider": "static"}, "translation": {"provider": "static-map"}})
    provider = client_threads({**OFFLINE, "discovery": {"provider": SeedProvider([UNREACHABLE], periodic=True)}})
    print(f"U-3 threads default={default} static={static} provider={provider}")
    assert static == default
    assert provider == default + 1


def aws_config(**changes: Any) -> dict[str, Any]:
    """Return a discovery config for the aws-tags provider, with the options of AWS changed by changes."""
    return {"discovery": {"provider": "aws-tags", "aws": {**AWS, **changes}}}


# U-4: the binding accepts the dns provider's config. The C client tests resolution.
def test_u4_dns_provider_config_accepted() -> None:
    dns = {"names": ["provider.test"], "record_type": "SRV", "port": 3100, "tls_name": "db", "timeout_ms": 50,
           "servers": ["127.0.0.1:1"]}
    client = aerospike.client({**OFFLINE, "validate_keys": True, "discovery": {"provider": "dns", "dns": dns}})
    client.close()


@pytest.mark.parametrize("record_type", ["a", "A", "srv", "SRV"])
def test_u4_dns_record_type_accepts_either_case(record_type: str) -> None:
    dns = {"names": ["provider.test"], "record_type": record_type, "servers": ["127.0.0.1:1"]}
    client = aerospike.client({**OFFLINE, "discovery": {"provider": "dns", "dns": dns}})
    client.close()


# U-4 for the aws-tags provider: the binding accepts its config and passes every option to the C client,
# which tests the provider itself. The option errors show each option reaches its field, because the
# C client names the value it rejected.
def test_u4_aws_provider_config_accepted(tmp_path: Path) -> None:
    aws = {
        "region": "eu-west-2",
        "filters": [{"name": "tag:Cluster", "values": ["a", "b"]}, {"name": "tag:Role", "values": ["db"]}],
        "address_field": "public_dns",
        "port": 3100,
        "tls_name": "db",
        "timeout_ms": 50,
        "endpoint": AWS["endpoint"],
        "ca_path": str(tmp_path),
        "access_key_id": "AKIAEXAMPLE",
        "secret_access_key": "secret",
        "session_token": "token",
    }
    client = aerospike.client({**OFFLINE, "validate_keys": True, **aws_config(**aws)})
    client.close()


@pytest.mark.parametrize("address_field", ["private_ip", "public_ip", "private_dns", "public_dns"])
def test_u4_aws_address_field_accepts_every_name(address_field: str) -> None:
    client = aerospike.client({**OFFLINE, **aws_config(address_field=address_field)})
    client.close()


def test_u4_aws_ca_file_accepted(tmp_path: Path) -> None:
    ca_file = tmp_path / "ca.pem"
    ca_file.write_text(CA_CERTIFICATE)
    client = aerospike.client({**OFFLINE, **aws_config(ca_file=str(ca_file))})
    client.close()


def test_u4_aws_ca_file_unreadable(tmp_path: Path) -> None:
    message = client_raises(e.TLSError, {**OFFLINE, **aws_config(ca_file=str(tmp_path / "missing.pem"))})
    assert "ca_file" in message


# The refresh of aws_config() fails because the endpoint of AWS is unreachable. A refresh that fails keeps
# the configured seeds. Without any, the failure names the provider and the endpoint, which shows the
# refresh ran with the options of the config.
def test_u4_aws_failed_refresh_without_seeds() -> None:
    message = client_raises(e.SeedDiscoveryFailed, {"hosts": [], **aws_config()})
    assert "AWS EC2 seed provider:" in message


# With a configured seed, the warning of the failed refresh shows the refresh ran, and the warning for the
# seed shows the client then used it.
def test_u4_aws_failed_refresh_keeps_configured_seeds(warnings: list[str]) -> None:
    client = aerospike.client({**OFFLINE, **aws_config()})
    client.close()
    refresh_failed = "Seed provider aws-tags failed:"
    assert any(message.startswith(refresh_failed) for message in warnings), warnings
    assert any(message.startswith(SEED_CONNECT_WARNING) for message in warnings), warnings


@pytest.mark.parametrize(
    "changes, message",
    [
        ({"region": None}, "Invalid AWS EC2 seed provider region: '(null)'"),
        ({"region": ""}, "Invalid AWS EC2 seed provider region: ''"),
        ({"region": "US_EAST"}, "Invalid AWS EC2 seed provider region: 'US_EAST'"),
        ({"region": 5}, "discovery.aws.region: TypeError"),
        ({"filters": None}, "Invalid AWS EC2 seed provider filters: at least one filter is required"),
        ({"filters": []}, "Invalid AWS EC2 seed provider filters: at least one filter is required"),
        ({"filters": "tag:Cluster"}, "discovery.aws.filters must be a list"),
        ({"filters": ["tag:Cluster"]}, "discovery.aws.filters[0] must be a dict"),
        ({"filters": [{"name": "a", "values": ["b"], "bogus": 1}]},
         '"bogus" is an invalid client config dictionary key'),
        ({"filters": [{"values": ["b"]}]}, "Invalid AWS EC2 seed provider filter name: '(null)'"),
        ({"filters": [{"name": "", "values": ["b"]}]}, "Invalid AWS EC2 seed provider filter name: ''"),
        ({"filters": [{"name": 5, "values": ["b"]}]}, "discovery.aws.filters[0].name: TypeError"),
        ({"filters": [{"name": "instance-state-name", "values": ["stopped"]}]},
         "Invalid AWS EC2 seed provider filter name: 'instance-state-name'"),
        ({"filters": [{"name": "a", "values": ["b"]}, {"name": "a", "values": ["c"]}]},
         "Invalid AWS EC2 seed provider filter name: 'a': duplicate"),
        ({"filters": [{"name": "a"}]}, "Invalid AWS EC2 seed provider filter 'a' values: empty"),
        ({"filters": [{"name": "a", "values": []}]}, "Invalid AWS EC2 seed provider filter 'a' values: empty"),
        ({"filters": [{"name": "a", "values": [""]}]}, "Invalid AWS EC2 seed provider filter 'a' value: ''"),
        ({"filters": [{"name": "a", "values": "b"}]}, "discovery.aws.filters[0].values must be a list"),
        ({"filters": [{"name": "a", "values": [5]}]}, "discovery.aws.filters[0].values: TypeError"),
        ({"address_field": "dns"}, "discovery.aws.address_field must be"),
        ({"address_field": "PRIVATE_IP"}, "discovery.aws.address_field must be"),
        ({"port": 0}, "Invalid AWS EC2 seed provider port: 0"),
        ({"port": 70000}, "discovery.aws.port: ValueError"),
        ({"tls_name": ""}, "Invalid AWS EC2 seed provider tls_name: empty"),
        ({"tls_name": 5}, "discovery.aws.tls_name: TypeError"),
        ({"timeout_ms": 0}, "Invalid AWS EC2 seed provider timeout_ms: 0"),
        ({"timeout_ms": 2**32}, "discovery.aws.timeout_ms: ValueError"),
        ({"endpoint": "ftp://127.0.0.1"}, "Invalid AWS EC2 seed provider endpoint: 'ftp://127.0.0.1'"),
        ({"endpoint": "http://127.0.0.1:1?a=b"}, "Invalid AWS EC2 seed provider endpoint: 'http://127.0.0.1:1?a=b'"),
        ({"ca_file": ""}, "Invalid AWS EC2 seed provider ca_file: empty"),
        ({"ca_path": ""}, "Invalid AWS EC2 seed provider ca_path: empty"),
        ({"secret_access_key": None}, "Invalid AWS EC2 seed provider credentials: secret_access_key is empty"),
        ({"access_key_id": None}, "Invalid AWS EC2 seed provider credentials: access_key_id is empty"),
        ({"access_key_id": None, "secret_access_key": None, "session_token": "token"},
         "Invalid AWS EC2 seed provider credentials: session_token requires access_key_id and secret_access_key"),
        ({"access_key_id": "AKIA-EXAMPLE"}, "Invalid AWS EC2 seed provider access_key_id: expected letters and digits"),
        ({"secret_access_key": "se cret\n"}, "Invalid AWS EC2 seed provider secret_access_key: invalid character"),
        ({"session_token": "to\x01ken"}, "Invalid AWS EC2 seed provider session_token: invalid character"),
    ],
)
def test_u4_aws_invalid_option(changes: dict[str, Any], message: str) -> None:
    actual = client_raises(e.ParamError, {**OFFLINE, "validate_keys": True, **aws_config(**changes)})
    assert message in actual


def test_u4_aws_must_be_a_dict() -> None:
    message = client_raises(e.ParamError, {**OFFLINE, "discovery": {"provider": "aws-tags", "aws": []}})
    assert "discovery.aws must be a dict" in message


# U-5 and every other option that takes a name: each documented name is accepted
@pytest.mark.parametrize(
    "config",
    [{"discovery": {"merge_policy": name}} for name in ("merge", "replace", "discovery_only")]
    + [{"discovery": {"execution_mode": name}} for name in ("thread", "tend")]
    + [{"discovery": {"provider": "static"}}]
    + [{"discovery": {"provider": "aws-tags", "aws": AWS}}]
    + [{"translation": {"provider": name}} for name in ("static-map", "port-map", "pass-through")]
    + [{"translation": {"on_miss": name}} for name in ("pass_through", "strict")],
)
def test_u5_named_options_accepted(config: dict[str, Any]) -> None:
    client = aerospike.client({**OFFLINE, "validate_keys": True, **config})
    client.close()


LEGACY_IP_MAP = {"10.0.0.1": "203.0.113.1", "2001:db8::1": "2001:db8:ffff::1", "node.local": "203.0.113.3"}


# U-7: ip_map and translation.static_map accept and reject the same dicts. The C client tests the
# static-map translator itself.
@pytest.mark.parametrize("ip_map", [{"10.0.0.1": 1}, {1: "10.0.0.1"}, ["10.0.0.1"], {"\ud800": "10.0.0.1"}])
def test_u7_ip_map_and_static_map_reject_the_same_input(ip_map: Any) -> None:
    legacy = client_raises(e.ParamError, {**OFFLINE, "ip_map": ip_map})
    static_map = client_raises(e.ParamError, {**OFFLINE, "translation": {"static_map": ip_map}})
    assert static_map == legacy.replace("ip_map", "translation.static_map")


def test_u7_ip_map_and_static_map_accept_the_same_input() -> None:
    for config in ({"ip_map": LEGACY_IP_MAP}, {"translation": {"static_map": LEGACY_IP_MAP}}):
        client = aerospike.client({**OFFLINE, **config})
        client.close()


# Tests without an ID: config validation

def test_hosts_needed_without_provider() -> None:
    assert client_raises(e.ParamError, {"hosts": []}) == "Hosts must not be empty"
    assert client_raises(e.ParamError, {"discovery": {"provider": "static"}}) == "Hosts must be a list"


@pytest.mark.parametrize(
    "config, message",
    [
        ({"discovery": {"bogus": 1}}, '"bogus" is an invalid client config dictionary key'),
        ({"discovery": {"provider": "dns", "dns": {"bogus": 1}}}, '"bogus" is an invalid client config dictionary key'),
        ({"translation": {"bogus": 1}}, '"bogus" is an invalid client config dictionary key'),
        ({"discovery": []}, "discovery must be a dict"),
        ({"discovery": {"provider": "zookeeper"}}, "discovery.provider must be"),
        ({"discovery": {"provider": object()}}, "SeedCandidateProvider"),
        ({"discovery": {"merge_policy": "first"}}, "discovery.merge_policy must be"),
        ({"discovery": {"execution_mode": "process"}}, "discovery.execution_mode must be"),
        ({"discovery": {"refresh_interval_ms": -1}}, "discovery.refresh_interval_ms: OverflowError"),
        ({"discovery": {"refresh_timeout_ms": 2**32}}, "discovery.refresh_timeout_ms: ValueError"),
        ({"discovery": {"tend_refresh_deadline_ms": "100"}}, "discovery.tend_refresh_deadline_ms: TypeError"),
        ({"discovery": {"dns": {"names": ["a.test"]}}}, 'discovery.dns needs discovery.provider "dns"'),
        ({"discovery": {"provider": SeedProvider(), "dns": {"names": ["a.test"]}}},
         'discovery.dns needs discovery.provider "dns"'),
        ({"discovery": {"provider": "dns", "dns": {"names": "a.test"}}}, "discovery.dns.names must be a list"),
        ({"discovery": {"provider": "dns", "dns": {"names": [5]}}}, "discovery.dns.names: TypeError"),
        ({"discovery": {"provider": "dns", "dns": {"names": ["a.test"], "tls_name": 5}}},
         "discovery.dns.tls_name: TypeError"),
        ({"discovery": {"provider": "dns", "dns": {"names": ["a.test"], "port": 0}}},
         "Invalid DNS seed provider port: 0"),
        ({"discovery": {"provider": "dns", "dns": {"names": ["a.test"], "port": 70000}}},
         "discovery.dns.port: ValueError"),
        ({"discovery": {"provider": "dns", "dns": {"names": ["a.test"], "record_type": "mx"}}}, "record_type"),
        ({"discovery": {"provider": "aws-tags"}}, "Invalid AWS EC2 seed provider region: '(null)'"),
        ({"discovery": {"aws": AWS}}, 'discovery.aws needs discovery.provider "aws-tags"'),
        ({"discovery": {"provider": "dns", "aws": AWS, "dns": {"names": ["a.test"]}}},
         'discovery.aws needs discovery.provider "aws-tags"'),
        ({"discovery": {"provider": SeedProvider(), "aws": AWS}}, 'discovery.aws needs discovery.provider "aws-tags"'),
        ({"discovery": {"provider": "aws-tags", "dns": {"names": ["a.test"]}, "aws": AWS}},
         'discovery.dns needs discovery.provider "dns"'),
        ({"discovery": {"provider": "aws-tags", "execution_mode": "tend", "aws": AWS}},
         "AWS EC2 seed provider requires thread execution mode"),
        ({"discovery": {"provider": "aws-tags", "refresh_timeout_ms": 1000, "aws": {**AWS, "timeout_ms": 2000}}},
         "timeout_ms"),
        ({"use_shared_connection": True, "discovery": {"provider": "aws-tags", "aws": AWS}},
         "use_shared_connection"),
        ({"translation": {"provider": "custom"}}, "translation.provider must be"),
        ({"translation": {"on_miss": "fail"}}, "translation.on_miss must be"),
        ({"translation": {"provider": "pass-through", "port_map": {}}}, 'needs translation.provider "port-map"'),
        ({"translation": {"static_map": {"a": "b"}}, "ip_map": {"a": "b"}}, "Set either ip_map or"),
        ({"translation": {"provider": "port-map"}, "ip_map": {"a": "b"}}, "Set either ip_map or"),
        ({"translation": {"provider": "port-map", "port_map": {"10.0.0.1:3000": "nope"}}}, "port-map"),
        ({"use_shared_connection": True, "translation": {"provider": "pass-through"}}, "use_shared_connection"),
        ({"use_shared_connection": True,
          "discovery": {"provider": "dns", "dns": {"names": ["a.test"], "servers": ["127.0.0.1"]}}},
         "use_shared_connection"),
    ],
)
def test_invalid_config(config: dict[str, Any], message: str) -> None:
    actual = client_raises(e.ParamError, {**OFFLINE, "validate_keys": True, **config})
    assert message in actual


# The C client owns an ip_map read from the config file, so the client must free only its own. A
# subprocess keeps a double free from crashing the test run.
def test_config_file_ip_map_replaces_ip_map(tmp_path: Any) -> None:
    config_file = tmp_path / "config.yml"
    config_file.write_text('version: 1.2.0\nstatic:\n  client:\n    ip_map:\n      "10.0.0.2": "203.0.113.2"\n')
    script = f"""
import aerospike
for fail_if_not_connected in (False, True):
    for ip_map in ({{}}, {LEGACY_IP_MAP!r}):
        config = {{**{OFFLINE!r}, "fail_if_not_connected": fail_if_not_connected, "ip_map": ip_map}}
        try:
            aerospike.client(config).close()
        except aerospike.exception.AerospikeError:
            pass
"""
    env = {**os.environ, "AEROSPIKE_CLIENT_CONFIG_URL": f"file://{config_file}"}
    result = subprocess.run([sys.executable, "-c", script], env=env, capture_output=True, text=True, timeout=60)
    assert result.returncode == 0, result.stderr


# Tests without an ID: registered seed providers, which the config file selects by name


class RecordingFactory:
    """A seed provider factory that records the options it is called with and the providers it builds."""

    def __init__(self) -> None:
        self.options: list[dict[str, Any]] = []
        self.providers: list[SeedProvider] = []

    def __call__(self, options: dict[str, Any]) -> SeedProvider:
        self.options.append(options)
        provider = SeedProvider([UNREACHABLE])
        self.providers.append(provider)
        return provider


def selecting_config_provider(tmp_path: Any, discovery: str) -> aerospike.ConfigProvider:
    """Write a config file whose static.client.discovery block is discovery, and return its provider."""
    config_file = tmp_path / "config.yml"
    config_file.write_text(f"version: 1.2.0\nstatic:\n  client:\n    discovery:\n{discovery}")
    return aerospike.ConfigProvider(str(config_file))


def registered_config(config_provider: Optional[aerospike.ConfigProvider], factories: dict[str, Any]) -> dict[str, Any]:
    """Return the config of a client with no hosts that can only get seeds from a registered provider."""
    config = {**OFFLINE, "hosts": [], "discovery": {"registered_providers": factories}}
    if config_provider:
        config["config_provider"] = config_provider
    return config


def raising_factory(options: dict[str, Any]) -> SeedProvider:
    raise RuntimeError("consul is down")


CONSUL_FILE = "      provider: consul\n"


def test_config_file_selects_registered_provider(tmp_path: Any) -> None:
    discovery = CONSUL_FILE + (
        "      merge_policy: discovery_only\n"
        "      service: aerospike\n"
        "      endpoints:\n"
        "        - 10.0.0.1:8500\n"
        "      retries: 3\n"
        "      timeout: 0.5\n"
        "      secure: true\n"
        "      tags:\n"
        "        zone: a\n"
    )
    consul = RecordingFactory()
    config = registered_config(selecting_config_provider(tmp_path, discovery), {"consul": consul})
    client = aerospike.client({**config, "validate_keys": True})
    client.close()

    assert len(consul.options) == 1
    options = consul.options[0]
    assert type(options) is aerospike.KeyOrderedDict
    assert options == {
        "merge_policy": "discovery_only",
        "service": "aerospike",
        "endpoints": ["10.0.0.1:8500"],
        "retries": 3,
        "timeout": 0.5,
        "secure": True,
        "tags": {"zone": "a"},
    }
    (provider,) = consul.providers
    assert provider.contexts == [SeedCandidateContext(cluster_name=None, configured_seeds=(), tend_iteration=0)]


@pytest.mark.parametrize("selected", ["first", "second"])
def test_config_file_toggles_between_registered_providers(tmp_path: Any, selected: str) -> None:
    factories = {"first": RecordingFactory(), "second": RecordingFactory()}
    config_provider = selecting_config_provider(tmp_path, f"      provider: {selected}\n")
    client = aerospike.client(registered_config(config_provider, factories))
    client.close()

    built = {name: len(factory.providers) for name, factory in factories.items()}
    assert built == {name: int(name == selected) for name in factories}


@pytest.mark.parametrize("selected", [None, "static"])
def test_registered_provider_is_not_built_unless_selected(tmp_path: Any, selected: Optional[str]) -> None:
    config_provider = None
    if selected:
        config_provider = selecting_config_provider(tmp_path, f"      provider: {selected}\n")
    consul = RecordingFactory()
    config = registered_config(config_provider, {"consul": consul})
    client = aerospike.client({**config, "hosts": [UNREACHABLE]})
    client.close()
    assert consul.providers == []


# Client.close() closes a provider that a factory built, because the factory builds a new one when
# connect() follows. close() of a provider that the config passes in runs when the client is destroyed.
def test_registered_provider_is_closed_with_client_and_rebuilt_on_connect(tmp_path: Any) -> None:
    consul = RecordingFactory()
    config_provider = selecting_config_provider(tmp_path, CONSUL_FILE + "      service: aerospike\n")
    client = aerospike.client(registered_config(config_provider, {"consul": consul}))
    first = consul.providers[0]
    client.close()
    assert first.closed == 1

    client.connect()
    assert len(consul.providers) == 2
    second = consul.providers[1]
    assert second is not first
    assert len(second.contexts) == 1
    assert consul.options[1] == consul.options[0]
    assert second.closed == 0

    client.close()
    del client
    gc.collect()
    assert [provider.closed for provider in consul.providers] == [1, 1]


def test_factory_is_released_when_client_is_destroyed(tmp_path: Any) -> None:
    consul = RecordingFactory()
    references = sys.getrefcount(consul)
    config_provider = selecting_config_provider(tmp_path, CONSUL_FILE)
    client = aerospike.client(registered_config(config_provider, {"consul": consul}))
    client.close()
    del client
    gc.collect()
    assert sys.getrefcount(consul) == references


def test_config_file_provider_replaces_provider_in_config(tmp_path: Any, warnings: list[str]) -> None:
    code_provider = SeedProvider([UNREACHABLE])
    consul = RecordingFactory()
    config = registered_config(selecting_config_provider(tmp_path, CONSUL_FILE), {"consul": consul})
    config["discovery"]["provider"] = code_provider
    client = aerospike.client(config)
    client.close()

    assert code_provider.contexts == []
    assert code_provider.closed == 1
    assert len(consul.providers[0].contexts) == 1
    assert any("replaced" in message for message in warnings), warnings


# A file that selects a provider that cannot be built is rejected as a whole, so the client runs on
# the config in code
@pytest.mark.parametrize(
    "factory, reason",
    [
        (raising_factory, "Seed provider factory: RuntimeError: consul is down"),
        (
            lambda options: 5,
            "The seed provider factory must return an aerospike_helpers.discovery.SeedCandidateProvider instance, "
            "but returned a int",
        ),
        (
            lambda options: SeedProvider([UNREACHABLE], periodic_error=RuntimeError("unsure")),
            "needs_periodic_refresh() raised: RuntimeError: unsure",
        ),
        (
            lambda options: SeedProvider([UNREACHABLE], periodic=1),
            "needs_periodic_refresh() must return a bool",
        ),
    ],
    ids=["raises", "wrong-type", "periodic-raises", "periodic-not-bool"],
)
def test_config_file_with_failing_factory_is_rejected(
    tmp_path: Any, warnings: list[str], factory: Any, reason: str
) -> None:
    config_provider = selecting_config_provider(tmp_path, CONSUL_FILE)
    config = registered_config(config_provider, {"consul": factory})
    client = aerospike.client({**config, "hosts": [UNREACHABLE]})
    client.close()
    expected = "Invalid static.client.discovery.provider: consul. factory failed: "
    assert any(expected in message and reason in message for message in warnings), warnings


def test_config_file_selecting_unregistered_provider_is_rejected(tmp_path: Any, warnings: list[str]) -> None:
    consul = RecordingFactory()
    config_provider = selecting_config_provider(tmp_path, "      provider: nope\n")
    config = registered_config(config_provider, {"consul": consul})
    client = aerospike.client({**config, "hosts": [UNREACHABLE]})
    client.close()
    assert consul.providers == []
    assert any("Invalid static.client.discovery.provider: nope" in message for message in warnings), warnings


def test_factory_failing_on_connect_raises(tmp_path: Any) -> None:
    consul = RecordingFactory()

    def factory(options: dict[str, Any]) -> SeedProvider:
        if consul.providers:
            raise RuntimeError("consul is down")
        return consul(options)

    config_provider = selecting_config_provider(tmp_path, CONSUL_FILE)
    client = aerospike.client(registered_config(config_provider, {"consul": factory}))
    client.close()
    with pytest.raises(e.SeedDiscoveryFailed) as error:
        client.connect()
    assert "Seed provider factory: RuntimeError: consul is down" in error.value.msg


def test_registered_provider_needs_thread_execution_mode(tmp_path: Any) -> None:
    consul = RecordingFactory()
    config_provider = selecting_config_provider(tmp_path, CONSUL_FILE + "      execution_mode: tend\n")
    config = registered_config(config_provider, {"consul": consul})
    assert client_raises(e.ParamError, config) == "Binding seed provider requires thread execution mode"
    assert consul.providers == []


def test_registered_providers_need_selection_when_there_are_no_hosts() -> None:
    consul = RecordingFactory()
    assert client_raises(e.ParamError, registered_config(None, {"consul": consul})) == "No hosts provided"
    assert consul.providers == []


@pytest.mark.parametrize(
    "factories, message",
    [
        ([], "discovery.registered_providers must be a dict"),
        ({1: RecordingFactory()}, "discovery.registered_providers names must be str"),
        ({"consul": "consul"}, 'discovery.registered_providers["consul"] must be callable'),
        ({"": RecordingFactory()}, "Invalid seed provider name"),
        ({"static": RecordingFactory()}, "Invalid seed provider name 'static': built-in name"),
        ({"dns": RecordingFactory()}, "Invalid seed provider name 'dns': built-in name"),
        ({"aws-tags": RecordingFactory()}, "Invalid seed provider name 'aws-tags': built-in name"),
    ],
    ids=["not-dict", "name-not-str", "not-callable", "empty-name", "static", "dns", "aws-tags"],
)
def test_invalid_registered_providers(factories: Any, message: str) -> None:
    config = registered_config(None, factories)
    actual = client_raises(e.ParamError, {**config, "hosts": [UNREACHABLE], "validate_keys": True})
    assert message in actual
