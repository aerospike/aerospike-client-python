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

import aerospike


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
