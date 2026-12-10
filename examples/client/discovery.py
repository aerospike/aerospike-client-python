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

import os
import tempfile

import aerospike
from aerospike import exception
from aerospike_helpers.discovery import SeedCandidateContext, SeedCandidateProvider, SeedHost

from .. import Example

PROVIDER_NAME = "local"

CONFIG_FILE = """version: 1.2.0
static:
  client:
    discovery:
      provider: {name}
      merge_policy: discovery_only
      host: {host}
      port: {port}
"""


def port_map_translation(port_map: dict[str, str]) -> dict:
    return {"translation": {"provider": "port-map", "port_map": port_map, "on_miss": "strict"}}


class LocalSeeds(SeedCandidateProvider):
    """Return one seed host. A real provider asks a service registry, such as Consul, for the hosts."""

    def __init__(self, options: dict) -> None:
        self.host: str = options["host"]
        self.port: int = options["port"]

    def refresh_seed_candidates(self, context: SeedCandidateContext) -> list[SeedHost]:
        return [(self.host, self.port)]

    def needs_periodic_refresh(self) -> bool:
        return False


class SeedDiscoveryAndTranslation(Example):
    def run(self) -> None:
        host, port = self.config["hosts"][0]
        options = {"host": host, "port": port}
        node_name = self.client.get_node_names()[0]["node_name"]

        # The client config has no hosts: the provider is the only source of seed hosts
        provider_config = {"discovery": {"provider": LocalSeeds(options), "merge_policy": "discovery_only"}}
        self.connect_and_print(config=provider_config, description="a seed provider")

        # The port map is keyed by node name. It could be keyed by "host:port", the address that the server reports
        hit_config = provider_config | port_map_translation(port_map={node_name: f"{host}:{port}"})
        self.connect_and_print(config=hit_config, description="a port map with an entry for the node")

        # With on_miss "strict", a node without an entry is not used. The only seed host is such a node
        miss_config = provider_config | port_map_translation(port_map={"no-such-node": f"{host}:{port}"})
        try:
            client = aerospike.client(miss_config)
        except exception.TranslationMiss as error:
            print("Rejected the node, as the port map has no entry for it:", error.msg)
        else:
            client.close()
            raise AssertionError("The port map has no entry for the node, so connecting should have failed")

        self.connect_with_config_file(options)

    def connect_and_print(self, config: dict, description: str) -> None:
        client = aerospike.client(config)
        try:
            assert client.is_connected()
            print(f"Connected with {description}:", client.get_nodes())
        finally:
            client.close()

    def connect_with_config_file(self, options: dict) -> None:
        """Select the seed provider by name in the dynamic config file, so that the file can switch providers."""
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "client.yml")
            with open(path, "w") as file:
                file.write(CONFIG_FILE.format(name=PROVIDER_NAME, **options))

            config = {
                "config_provider": aerospike.ConfigProvider(path),
                "discovery": {"registered_providers": {PROVIDER_NAME: LocalSeeds}},
            }
            self.connect_and_print(config=config, description="a seed provider that the config file selects")
