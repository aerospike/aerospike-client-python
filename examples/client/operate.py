
##########################################################################
# Copyright 2013-2026 Aerospike, Inc.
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

from .. import Example

from aerospike_helpers.operations import operations as op_helpers
from aerospike_helpers.operations import string_operations


class Operate(Example):
    def run(self):
        record = {
            'example_name': 'John',
            'example_age': 1
        }

        self.client.put(self.key, record)

        _, _, bins = self.client.get(self.key)
        print("Before operation:", bins)

        ops = [
            string_operations.prepend(bin_name="example_name", value="Mr "),
            op_helpers.increment("example_age", 3),
            op_helpers.read("example_name")
        ]
        _, _, bins = self.client.operate(self.key, ops)
        print("Record returned by operate():", bins)

        _, _, bins = self.client.get(self.key)
        print("After operation:", bins)
