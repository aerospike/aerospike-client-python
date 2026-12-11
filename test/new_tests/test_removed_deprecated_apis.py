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
from aerospike_helpers.expressions import base
from aerospike_helpers.operations import operations


def test_removed_module_api_is_not_exposed() -> None:
    removed_names = ("INDEX_NUMERIC",)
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


def test_removed_client_methods_are_not_exposed() -> None:
    removed_methods = (
        "admin_query_role",
        "admin_query_roles",
    )
    for name in removed_methods:
        assert not hasattr(aerospike.Client, name)

    assert hasattr(aerospike.Client, "admin_get_role")
    assert hasattr(aerospike.Client, "admin_get_roles")


def test_removed_helper_api_is_not_exposed() -> None:
    assert "ttl" not in inspect.signature(operations.touch).parameters
