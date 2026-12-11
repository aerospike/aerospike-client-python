# -*- coding: utf-8 -*-
import pytest
from aerospike import exception as e
from aerospike_helpers.operations import list_operations
from .conftest import expect_server_version_earlier_than_8_2_0_to_fail

import aerospike


def get_list_result_from_operation(client, key, operation, bin):
    _, _, result_bins = client.operate(key, [operation])
    return result_bins[bin]


class TestNewListOperationsHelpers(object):
    @pytest.fixture(autouse=True)
    def setup(self, request, as_connection):
        """
        Setup Method
        """
        self.keys = []
        # INDEXES    0, 1, 2, 3, 4, 05
        # RINDEX     5, 4, 3, 2, 1, 0
        # RANK       2, 1, 0, 3, 4, 5
        # RRANK     -4,-5,-6,-3,-2,-1
        self.test_list = [7, 6, 5, 8, 9, 10]

        self.test_key = "test", "demo", "new_list_op"
        self.test_bin = "list"
        self.as_connection.put(
            self.test_key,
            {
                self.test_bin: self.test_list,
                "empty_list": [],
                "list_of_one_str": ["a"],
                "list_of_strs": ["a", "b", "c"]
            }
        )
        self.keys.append(self.test_key)

        yield

        for key in self.keys:
            try:
                self.as_connection.remove(key)
            except e.AerospikeError:
                pass

    @pytest.mark.parametrize("index, expected", ((2, 5), (-2, 9)))
    def test_get_by_index(self, index, expected):
        """
        Without a return type this should return the value
        """
        operation = list_operations.list_get_by_index(self.test_bin, index, aerospike.LIST_RETURN_VALUE)

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)

        assert result == expected

    @pytest.mark.parametrize(
        "return_type, expected",
        (
            (aerospike.LIST_RETURN_VALUE, 5),
            (aerospike.LIST_RETURN_INDEX, 2),
            (aerospike.LIST_RETURN_REVERSE_INDEX, 3),
            (aerospike.LIST_RETURN_RANK, 0),
            (aerospike.LIST_RETURN_REVERSE_RANK, 5),
        ),
    )
    def test_list_get_by_index_return_types(self, return_type, expected):
        """
        Without a return type this should return the value
        """
        operation = list_operations.list_get_by_index(self.test_bin, 2, return_type)

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)

        assert result == expected

    @pytest.mark.parametrize("index, count", ((0, 3), (-2, 1), (0, 100)))
    def test_get_by_index_range_both_present(self, index, count):
        expected = self.test_list[index : index + count]
        operation = list_operations.list_get_by_index_range(self.test_bin, index, aerospike.LIST_RETURN_VALUE, count)

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)
        assert result == expected

    def test_get_by_index_range_no_count(self):
        operation = list_operations.list_get_by_index_range(self.test_bin, 2, aerospike.LIST_RETURN_VALUE)

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)
        assert result == self.test_list[2:]

    def test_get_by_index_range_inverted(self):
        start = 0
        count = 3
        expected = self.test_list[start + count :]

        operation = list_operations.list_get_by_index_range(
            self.test_bin, start, aerospike.LIST_RETURN_VALUE, count=3, inverted=True
        )

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)
        assert result == expected

    @pytest.mark.parametrize("rank, expected", ((0, 5), (-1, 10)))
    def test_get_by_rank(self, rank, expected):
        """
        Without a return type this should return the value
        """
        operation = list_operations.list_get_by_rank(self.test_bin, rank, aerospike.LIST_RETURN_VALUE)

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)

        assert result == expected

    @pytest.mark.parametrize(
        "return_type, expected",
        (
            (aerospike.LIST_RETURN_VALUE, 5),
            (aerospike.LIST_RETURN_INDEX, 2),
            (aerospike.LIST_RETURN_REVERSE_INDEX, 3),
            (aerospike.LIST_RETURN_RANK, 0),
            (aerospike.LIST_RETURN_REVERSE_RANK, 5),
        ),
    )
    def test_list_get_by_rank_return_types(self, return_type, expected):
        """
        Without a return type this should return the value
        """
        operation = list_operations.list_get_by_rank(self.test_bin, 0, return_type)

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)

        assert result == expected

    @pytest.mark.parametrize("rank, count", ((0, 3), (-2, 1), (0, 100)))
    def test_get_by_rank_range_both_present(self, rank, count):
        expected = sorted(self.test_list)[rank : rank + count]

        operation = list_operations.list_get_by_rank_range(
            self.test_bin, rank, aerospike.LIST_RETURN_VALUE, count=count
        )

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)
        assert set(result) == set(expected)

    def test_get_by_rank_range_no_count(self):

        operation = list_operations.list_get_by_rank_range(self.test_bin, 2, aerospike.LIST_RETURN_VALUE)

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)
        assert result == sorted(self.test_list)[2:]

    def test_get_by_rank_range_inverted(self):
        rank_start = 0
        rank_count = 3

        # All of the values except for those in the specified rank range
        expected = sorted(self.test_list)[rank_start + rank_count :]

        operation = list_operations.list_get_by_rank_range(
            self.test_bin, rank_start, aerospike.LIST_RETURN_VALUE, count=rank_count, inverted=True
        )

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)
        assert set(result) == set(expected)

    def test_get_by_value_no_duplicates(self):
        """
        7 is in the 0th position, so we expect [0] as the result
        """
        operation = list_operations.list_get_by_value(self.test_bin, 7, aerospike.LIST_RETURN_INDEX)

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)

        assert result == [0]

    def test_get_by_value_no_duplicates_inverted(self):
        """
        7 is in the 0th position, so we expect [0] as the result
        """
        operation = list_operations.list_get_by_value(self.test_bin, 7, aerospike.LIST_RETURN_VALUE, inverted=True)

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)

        # Every value except for 7
        assert result == [6, 5, 8, 9, 10]

    def test_get_by_value_with_duplicates(self):
        """
        Add a list [0, 1, 0, 2, 0] with 3 0's
        We expect [0, 2, 4] as the results
        """
        dup_list = [0, 1, 0, 2, 0]
        dup_key = "test", "list", "dup"
        self.keys.append(dup_key)

        self.as_connection.put(dup_key, {self.test_bin: dup_list})

        operation = list_operations.list_get_by_value(self.test_bin, 0, aerospike.LIST_RETURN_INDEX)

        result = get_list_result_from_operation(self.as_connection, dup_key, operation, self.test_bin)
        assert result == [0, 2, 4]

    def test_get_by_value_list(self):
        values = [7, 5, 9]
        operation = list_operations.list_get_by_value_list(self.test_bin, values, aerospike.LIST_RETURN_INDEX)

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)
        assert result == [0, 2, 4]

    def test_get_by_value_list_inverted(self):
        values = [7, 5, 9]
        operation = list_operations.list_get_by_value_list(
            self.test_bin, values, aerospike.LIST_RETURN_VALUE, inverted=True
        )

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)
        assert set(result) == set([6, 8, 10])

    def test_get_by_value_range(self):
        operation = list_operations.list_get_by_value_range(self.test_bin, aerospike.LIST_RETURN_INDEX, 5, 8)

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)
        assert len(result) == 3 and set(result) == set([0, 1, 2])

    def test_get_by_value_range_none(self):
        operation = list_operations.list_get_by_value_range(self.test_bin, aerospike.LIST_RETURN_INDEX, 7, None)

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)
        assert len(result) == 4 and set(result) == set([0, 3, 4, 5])

    def test_get_by_value_range_inverted(self):
        operation = list_operations.list_get_by_value_range(
            self.test_bin, aerospike.LIST_RETURN_VALUE, 6, 8, inverted=True
        )

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)
        assert len(result) == 4 and set(result) == set([5, 8, 9, 10])

    @pytest.mark.parametrize(
        "operation_name, operation_kwargs",
        [
            (
                "list_get_by_index_range",
                {"bin_name": "list", "index": 2, "return_type": aerospike.LIST_RETURN_EXISTS},
            ),
            (
                "list_get_by_index_range",
                {
                    "bin_name": "list",
                    "index": 0,
                    "return_type": aerospike.LIST_RETURN_EXISTS,
                    "count": 3,
                    "inverted": True,
                },
            ),
            (
                "list_get_by_rank_range",
                {"bin_name": "list", "rank": 2, "return_type": aerospike.LIST_RETURN_EXISTS},
            ),
            (
                "list_get_by_value",
                {"bin_name": "list", "value": 7, "return_type": aerospike.LIST_RETURN_EXISTS},
            ),
            (
                "list_get_by_value_list",
                {
                    "bin_name": "list",
                    "value_list": [7, 5, 9],
                    "return_type": aerospike.LIST_RETURN_EXISTS,
                },
            ),
            (
                "list_get_by_value_list",
                {
                    "bin_name": "list",
                    "value_list": [7, 5, 9],
                    "return_type": aerospike.LIST_RETURN_EXISTS,
                    "inverted": True,
                },
            ),
            (
                "list_get_by_value_range",
                {
                    "bin_name": "list",
                    "value_begin": 5,
                    "value_end": 8,
                    "return_type": aerospike.LIST_RETURN_EXISTS,
                },
            ),
        ],
    )
    def test_list_return_exists(self, operation_name: str, operation_kwargs: dict):
        operation_method = getattr(list_operations, operation_name)
        operation = operation_method(**operation_kwargs)
        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)
        assert result is True

    def test_list_return_exists_with_duplicates(self):
        duplicate_key = "test", "list", "exists-duplicate"
        self.keys.append(duplicate_key)
        self.as_connection.put(duplicate_key, {self.test_bin: [0, 1, 0, 2, 0]})

        operation = list_operations.list_get_by_value(
            bin_name=self.test_bin,
            value=0,
            return_type=aerospike.LIST_RETURN_EXISTS,
        )
        result = get_list_result_from_operation(self.as_connection, duplicate_key, operation, self.test_bin)
        assert result is True

    #  REMOVE Family of operations
    def test_remove_by_index(self):
        """
        Remove the 3rd item, a 5
        """
        operation = list_operations.list_remove_by_index(self.test_bin, 2, aerospike.LIST_RETURN_VALUE)

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)

        assert result == 5
        _, _, bins = self.as_connection.get(self.test_key)
        assert bins[self.test_bin] == self.test_list[:2] + self.test_list[3:]

    def test_remove_by_index_range(self):
        """
        Remove the 3rd item, a 5
        """
        operation = list_operations.list_remove_by_index_range(self.test_bin, 2, aerospike.LIST_RETURN_VALUE, count=2)

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)

        assert result == [5, 8]
        _, _, bins = self.as_connection.get(self.test_key)
        assert bins[self.test_bin] == self.test_list[:2] + self.test_list[4:]

    def test_remove_by_index_range_with_none_count(self):
        """
        Remove all elements starting from index 2
        """
        operation = list_operations.list_remove_by_index_range(self.test_bin, 2, aerospike.LIST_RETURN_VALUE, count=None)

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)

        assert result == self.test_list[2:]
        _, _, bins = self.as_connection.get(self.test_key)
        assert bins[self.test_bin] == self.test_list[:2]

    def test_remove_by_index_range_inverted(self):
        """
        Remove the 3rd item, a 5
        """
        operation = list_operations.list_remove_by_index_range(
            self.test_bin, 2, aerospike.LIST_RETURN_VALUE, count=2, inverted=True
        )

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)

        assert set(result) == set([7, 6, 9, 10])
        _, _, bins = self.as_connection.get(self.test_key)
        assert bins[self.test_bin] == [5, 8]

    def test_remove_by_rank(self):
        """
        Remove the 3rd smallest item, a 7 at index 0
        """
        operation = list_operations.list_remove_by_rank(self.test_bin, 2, aerospike.LIST_RETURN_VALUE)

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)

        assert result == 7
        _, _, bins = self.as_connection.get(self.test_key)
        assert bins[self.test_bin] == self.test_list[1:]

    def test_remove_by_rank_range(self):
        """
        Remove the 3 smallest items, 5, 6 and 7, in no guaranteed order
        """

        operation = list_operations.list_remove_by_rank_range(self.test_bin, 0, aerospike.LIST_RETURN_VALUE, count=3)

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)

        assert sorted(result) == [5, 6, 7]
        _, _, bins = self.as_connection.get(self.test_key)
        assert bins[self.test_bin] == self.test_list[3:]

    def test_remove_by_rank_range_with_none_count(self):
        """
        Remove the largest 2 items
        """
        operation = list_operations.list_remove_by_rank_range(self.test_bin, 4, aerospike.LIST_RETURN_VALUE, count=None)

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)

        assert result == [9, 10]
        _, _, bins = self.as_connection.get(self.test_key)
        assert bins[self.test_bin] == self.test_list[:-2]

    def test_remove_by_rank_range_inverted(self):
        """
        Remove the 3rd smallest item, a 7 at index 0
        """
        operation = list_operations.list_remove_by_rank_range(
            self.test_bin, 0, aerospike.LIST_RETURN_VALUE, count=3, inverted=True
        )

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)

        assert set(result) == set([8, 9, 10])
        _, _, bins = self.as_connection.get(self.test_key)
        assert bins[self.test_bin] == self.test_list[0:3]

    def test_remove_by_value_no_duplicates(self):
        """
        7 is in the 0th position, so we expect [0] as the result
        """
        operation = list_operations.list_remove_by_value(self.test_bin, 7, aerospike.LIST_RETURN_INDEX)

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)
        assert result == [0]
        _, _, bins = self.as_connection.get(self.test_key)
        assert bins[self.test_bin] == self.test_list[1:]

    def test_remove_by_value_inverted(self):
        """
        7 is in the 0th position, so we expect [0] as the result
        """
        operation = list_operations.list_remove_by_value(self.test_bin, 7, aerospike.LIST_RETURN_VALUE, inverted=True)

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)
        assert result == [6, 5, 8, 9, 10]
        _, _, bins = self.as_connection.get(self.test_key)
        assert bins[self.test_bin] == self.test_list[0:1]

    def test_remove_by_value_with_duplicates(self):
        """
        Add a list [0, 1, 0, 2, 0] with 3 0's
        We expect [0, 2, 4] as the results
        """
        dup_list = [0, 1, 0, 2, 0]
        dup_key = "test", "list", "dup"
        self.keys.append(dup_key)

        self.as_connection.put(dup_key, {self.test_bin: dup_list})

        operation = list_operations.list_remove_by_value(self.test_bin, 0, aerospike.LIST_RETURN_INDEX)

        result = get_list_result_from_operation(self.as_connection, dup_key, operation, self.test_bin)
        assert result == [0, 2, 4]

        _, _, bins = self.as_connection.get(dup_key)
        assert bins[self.test_bin] == [1, 2]

    def test_remove_by_value_list(self):
        values = [7, 5, 9]

        operation = list_operations.list_remove_by_value_list(self.test_bin, values, aerospike.LIST_RETURN_INDEX)

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)
        assert result == [0, 2, 4]

        _, _, bins = self.as_connection.get(self.test_key)
        assert bins[self.test_bin] == [6, 8, 10]

    def test_remove_by_value_list_inverted(self):
        values = [7, 5, 9]

        operation = list_operations.list_remove_by_value_list(
            self.test_bin, values, aerospike.LIST_RETURN_VALUE, inverted=True
        )

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)
        assert set(result) == set([6, 8, 10])

        _, _, bins = self.as_connection.get(self.test_key)
        assert bins[self.test_bin] == [7, 5, 9]

    def test_remove_by_value_range(self):
        operation = list_operations.list_remove_by_value_range(
            self.test_bin, aerospike.LIST_RETURN_INDEX, value_begin=5, value_end=8
        )

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)
        assert len(result) == 3 and set(result) == set([0, 1, 2])
        _, _, bins = self.as_connection.get(self.test_key)
        assert bins[self.test_bin] == [8, 9, 10]

    def test_remove_by_value_range_inverted(self):

        operation = list_operations.list_remove_by_value_range(
            self.test_bin, aerospike.LIST_RETURN_VALUE, value_begin=6, value_end=8, inverted=True
        )

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)
        assert len(result) == 4 and set(result) == set([5, 8, 9, 10])
        _, _, bins = self.as_connection.get(self.test_key)
        assert bins[self.test_bin] == [7, 6]

    def test_remove_by_value_range_no_begin(self):
        operation = list_operations.list_remove_by_value_range(self.test_bin, aerospike.LIST_RETURN_INDEX, value_end=8)

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)
        assert len(result) == 3 and set(result) == set([0, 1, 2])
        _, _, bins = self.as_connection.get(self.test_key)
        assert bins[self.test_bin] == [8, 9, 10]

    def test_remove_by_value_range_no_end(self):

        operation = list_operations.list_remove_by_value_range(
            self.test_bin, aerospike.LIST_RETURN_INDEX, value_begin=7
        )

        result = get_list_result_from_operation(self.as_connection, self.test_key, operation, self.test_bin)
        assert len(result) == 4 and set(result) == set([0, 3, 4, 5])
        _, _, bins = self.as_connection.get(self.test_key)
        assert bins[self.test_bin] == [6, 5]

    def test_list_set_order(self):
        operation = list_operations.list_set_order(self.test_bin, aerospike.LIST_ORDERED)

        self.as_connection.operate(self.test_key, [operation])
        _, _, bins = self.as_connection.get(self.test_key)
        assert bins[self.test_bin] == sorted(self.test_list)

    def test_list_sort(self):
        unsorted_dups = [2, 5, 2, 5]
        sort_key = "test", "demo", "dup_list"
        self.keys.append(sort_key)
        self.as_connection.put(sort_key, {self.test_bin: unsorted_dups})

        operation = list_operations.list_sort(self.test_bin, sort_flags=aerospike.LIST_SORT_DROP_DUPLICATES)

        self.as_connection.operate(sort_key, [operation])
        _, _, bins = self.as_connection.get(sort_key)
        assert bins[self.test_bin] == [2, 5]

    @pytest.mark.parametrize(
        "sort_flags, expected",
        (
            (aerospike.LIST_SORT_DEFAULT, [10, 10, 20, 30, 40, 50]),
            (aerospike.LIST_SORT_DESCENDING, [50, 40, 30, 20, 10, 10]),
            (aerospike.LIST_SORT_DROP_DUPLICATES, [10, 20, 30, 40, 50]),
        ),
    )
    def test_list_sort_flags(self, sort_flags: int, expected: list[int]):
        unsorted_dups = [30, 10, 50, 20, 40, 10]
        sort_key = "test", "demo", "dup_list"
        self.keys.append(sort_key)
        self.as_connection.put(sort_key, {self.test_bin: unsorted_dups})

        operation = list_operations.list_sort(self.test_bin, sort_flags=sort_flags)

        self.as_connection.operate(sort_key, [operation])
        _, _, bins = self.as_connection.get(sort_key)
        assert bins[self.test_bin] == expected

    def test_list_sort_descending_ordered_list(self):
        """
        An ordered list is always kept in ascending order, so a descending sort is accepted but doesn't reorder it.
        The list_set_order() call is what reorders the list here.
        """
        operations = [
            list_operations.list_set_order(self.test_bin, aerospike.LIST_ORDERED),
            list_operations.list_sort(self.test_bin, sort_flags=aerospike.LIST_SORT_DESCENDING),
        ]

        self.as_connection.operate(self.test_key, operations)
        _, _, bins = self.as_connection.get(self.test_key)
        assert bins[self.test_bin] == sorted(self.test_list)

    def test_list_sort_descending_index_and_rank(self):
        """
        After a descending sort, index 0 is the largest value but rank 0 is still the smallest value
        """
        sort_operation = list_operations.list_sort(self.test_bin, sort_flags=aerospike.LIST_SORT_DESCENDING)
        self.as_connection.operate(self.test_key, [sort_operation])

        get_by_index_operation = list_operations.list_get_by_index(self.test_bin, 0, aerospike.LIST_RETURN_VALUE)
        index_result = get_list_result_from_operation(
            self.as_connection, self.test_key, get_by_index_operation, self.test_bin
        )
        assert index_result == max(self.test_list)

        get_by_rank_operation = list_operations.list_get_by_rank(self.test_bin, 0, aerospike.LIST_RETURN_VALUE)
        rank_result = get_list_result_from_operation(
            self.as_connection, self.test_key, get_by_rank_operation, self.test_bin
        )
        assert rank_result == min(self.test_list)

    def test_list_sort_descending_and_drop_duplicates_neg(self):
        """
        The server doesn't support combining descending order with dropping duplicates
        """
        sort_flags = aerospike.LIST_SORT_DESCENDING | aerospike.LIST_SORT_DROP_DUPLICATES
        operation = list_operations.list_sort(self.test_bin, sort_flags=sort_flags)

        with pytest.raises(e.ParamError) as excinfo:
            self.as_connection.operate(self.test_key, [operation])
        assert excinfo.value.msg == "sort_flags must be inclusively between 0 and 2, but received 3 instead."

    def test_list_create_pos(self):
        operation = list_operations.list_create(bin_name="new_list", list_order=aerospike.LIST_ORDERED, pad=False,
                                                persist_index=False, ctx=None)
        self.as_connection.operate(self.test_key, [operation])
        _, _, bins = self.as_connection.get(self.test_key)
        assert bins["new_list"] == []

    @pytest.mark.parametrize("list_order, pad, persist_index", [
            ("string", False, False),
            (aerospike.LIST_ORDERED, 1, False),
            (aerospike.LIST_ORDERED, False, 1)
        ]
    )
    def test_list_create_neg(self, list_order, pad, persist_index):
        operation = list_operations.list_create(bin_name="new_list", list_order=list_order, pad=pad,
                                                persist_index=persist_index, ctx=None)
        with pytest.raises(e.ParamError):
            self.as_connection.operate(self.test_key, [operation])

    @pytest.mark.parametrize(
        "bin_name, separator, expected",
        [
            ("list_of_strs", None, "abc"),
            ("list_of_strs", "#", "a#b#c"),
            # Edge cases
            ("empty_list", None, ""),
            ("list_of_one_str", None, "a")
        ]
    )
    @expect_server_version_earlier_than_8_2_0_to_fail
    @pytest.mark.usefixtures("expect_earlier_than_server_version_to_fail")
    def test_list_join(self, bin_name: str, separator: str | None, expected: str):
        ops = [
            list_operations.list_join(bin_name=bin_name, separator=separator)
        ]
        with self.expected_context_for_pos_tests:
            _, _, bins = self.as_connection.operate(self.test_key, ops)
            assert bins[bin_name] == expected

    def test_list_join_fail(self):
        ops = [
            list_operations.list_join(bin_name="list")
        ]
        with pytest.raises(e.InvalidRequest):
            self.as_connection.operate(self.test_key, ops)
