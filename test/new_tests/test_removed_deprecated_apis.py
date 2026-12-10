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

import inspect

import aerospike
from aerospike_helpers import metrics
from aerospike_helpers.expressions import base
from aerospike_helpers.operations import map_operations
from aerospike_helpers.operations import operations


def test_removed_module_api_is_not_exposed() -> None:
    removed_names = (
        "INDEX_NUMERIC",
        "JOB_SCAN",
        "Scan",
    )
    for name in removed_names:
        assert not hasattr(aerospike, name)


def test_legacy_regex_api_is_exposed() -> None:
    regex_constants: dict[str, int] = {
        "REGEX_EXTENDED": 1,
        "REGEX_ICASE": 2,
        "REGEX_NEWLINE": 8,
        "REGEX_NONE": 0,
        "REGEX_NOSUB": 4,
    }
    for name, value in regex_constants.items():
        assert getattr(aerospike, name) == value

    expression = base.CmpRegex(aerospike.REGEX_NONE, "^literal$", "literal")
    assert expression.compile() == [
        (7, None, {"regex_options": 0, "val": "^literal$"}, 1),
        (200, None, {"val": "literal"}, 0),
    ]


def test_retained_operation_constants_are_exposed() -> None:
    retained_names = (
        "OPERATOR_READ",
        "OP_BIT_ADD",
        "OP_EXPR_READ",
        "OP_HLL_ADD",
    )
    for name in retained_names:
        assert hasattr(aerospike, name)


def test_legacy_operation_constants_are_exposed() -> None:
    legacy_names = (
        "OP_LIST_APPEND",
        "OP_LIST_GET_BY_VALUE_RANK_RANGE_REL",
        "OP_LIST_REMOVE_BY_RANK_RANGE_TO_END",
        "OP_MAP_SET_POLICY",
        "OP_MAP_DECREMENT",
        "OP_MAP_GET_BY_RANK_RANGE_TO_END",
    )
    for name in legacy_names:
        assert hasattr(aerospike, name)

    assert aerospike.OP_MAP_DECREMENT == 1105

    # These were never public, so they are only exposed with a leading underscore.
    private_only_names = (
        "OP_LIST_JOIN",
        "OP_LIST_JOIN_SEPARATOR",
    )
    for name in private_only_names:
        assert not hasattr(aerospike, name)
        assert hasattr(aerospike, f"_{name}")


def test_removed_client_methods_are_not_exposed() -> None:
    removed_methods = (
        "admin_query_role",
        "admin_query_roles",
        "scan",
        "scan_apply",
    )
    for name in removed_methods:
        assert not hasattr(aerospike.Client, name)

    assert hasattr(aerospike.Client, "admin_get_role")
    assert hasattr(aerospike.Client, "admin_get_roles")


def test_removed_metrics_listener_api_is_not_exposed() -> None:
    removed_names = (
        "Cluster",
        "MetricsListeners",
        "NamespaceMetrics",
        "Node",
    )
    for name in removed_names:
        assert not hasattr(metrics, name)

    policy_parameters = inspect.signature(metrics.MetricsPolicy).parameters
    assert "interval" not in policy_parameters
    assert "metrics_listeners" not in policy_parameters
    assert "export_interval" in policy_parameters
    assert hasattr(metrics, "ClusterStats")
    assert hasattr(metrics, "ConnectionStats")
    assert hasattr(metrics, "NodeStats")


def test_removed_helper_api_is_not_exposed() -> None:
    assert "ttl" not in inspect.signature(operations.touch).parameters


def test_map_decrement_is_a_negated_map_increment() -> None:
    increment_operation = map_operations.map_increment("bin", "key", -1)
    assert increment_operation["op"] == aerospike.OP_MAP_INCREMENT

    decrement_operation = map_operations.map_decrement(bin_name="bin", key="key", amount=1)
    assert decrement_operation["op"] == aerospike.OP_MAP_INCREMENT
    assert decrement_operation["val"] == -1
