# -*- coding: utf-8 -*-
import math
import platform
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

import aerospike
import aerospike_helpers.expressions as exp
from aerospike import exception as e
from aerospike import predicates as p
from aerospike_helpers import Vector
from aerospike_helpers.batch import records as br
from aerospike_helpers.operations import hll_operations, list_operations, operations

from .index_helpers import ensure_dropped_index, wait_for_index

# Every case here is rejected before the query is sent, so the server does not
# need Top-K support. A connected client is still required to build a Query.

BIN = "score"
TYPE_REQUIRED_MSG = "orderBy requires a type declaration (INTEGER, DOUBLE, or BYTES); Aerospike has no schema"


def noop_callback(record):
    pass


# A node counts each long query job it runs as exactly one of these namespace statistics when the job
# ends, however it ended.
LONG_QUERY_JOB_STATS = [
    "pi_query_long_basic_complete",
    "pi_query_long_basic_error",
    "pi_query_long_basic_abort",
    "pi_query_long_basic_timeout",
]


def sum_namespace_stats(client: aerospike.Client, namespace: str, names: list[str]) -> int:
    """Return the sum of the named namespace statistics over every node."""
    responses = client.info_all(command=f"namespace/{namespace}")
    total = 0
    for error, response in responses.values():
        assert error is None, error
        stats = {}
        for item in response.strip().split(";"):
            stat_name, _, stat_value = item.partition("=")
            stats[stat_name] = stat_value
        for name in names:
            total += int(stats[name])
    return total


@pytest.mark.usefixtures("as_connection")
class TestQueryTopKValidation:
    @pytest.fixture
    def query(self):
        return self.as_connection.query("test", "demo")

    def test_order_by_bin_name_with_nul(self, query):
        with pytest.raises(e.ParamError) as excinfo:
            query.order_by("a\0b", aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.ASC)
        assert excinfo.value.msg == "Top-K order-by bin name must be 1-15 UTF-8 bytes without NUL"

    # 8 two-byte characters is 16 UTF-8 bytes.
    @pytest.mark.parametrize("bin_name", ["", "a" * 16, "é" * 8])
    def test_order_by_invalid_bin_name_length(self, query, bin_name):
        query.order_by(bin_name, aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.ASC)
        query.top_k = 10
        with pytest.raises(e.ParamError) as excinfo:
            query.results()
        assert excinfo.value.msg == "Top-K order-by bin name must be 1-15 UTF-8 bytes without NUL"

    def test_order_by_bin_name_must_be_str(self, query):
        with pytest.raises(TypeError, match=r"^order_by\(\) argument 1 must be str, not bytes$"):
            query.order_by(b"score", aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.ASC)

    def test_order_by_missing_type(self, query):
        with pytest.raises(e.ParamError) as excinfo:
            query.order_by(BIN)
        assert excinfo.value.msg == TYPE_REQUIRED_MSG

    @pytest.mark.parametrize(
        "bin_type, expected_msg",
        [
            # The C client treats a type of 0 as missing.
            (0, TYPE_REQUIRED_MSG),
            (9, "orderBy type must be INTEGER, DOUBLE, or BYTES; got 9"),
            (-1, "orderBy type must be INTEGER, DOUBLE, or BYTES; got -1"),
            (aerospike.Query.BinDataType.STRING, "orderBy type STRING is not supported yet; use INTEGER, DOUBLE, or BYTES"),
        ],
    )
    def test_order_by_invalid_type(self, query, bin_type, expected_msg):
        query.order_by(BIN, bin_type, aerospike.Query.Order.ASC)
        query.top_k = 10
        with pytest.raises(e.ParamError) as excinfo:
            query.results()
        assert excinfo.value.msg == expected_msg

    @pytest.mark.parametrize("bin_type", [2**32 + 1, -(2**31) - 1])
    def test_order_by_type_out_of_range(self, query, bin_type):
        with pytest.raises(OverflowError, match=r"^Python int too large to convert to C int$"):
            query.order_by(BIN, bin_type, aerospike.Query.Order.ASC)

    @pytest.mark.parametrize("direction", [2**32, -(2**31) - 1])
    def test_order_by_direction_out_of_range(self, query, direction):
        with pytest.raises(OverflowError, match=r"^Python int too large to convert to C int$"):
            query.order_by(BIN, aerospike.Query.BinDataType.INTEGER, direction)

    def test_order_by_type_must_be_int(self, query):
        with pytest.raises(TypeError, match=r"^order_by\(\) argument 2 must be int, not str$"):
            query.order_by(BIN, "INTEGER", aerospike.Query.Order.ASC)

    def test_order_by_missing_direction(self, query):
        with pytest.raises(e.ParamError) as excinfo:
            query.order_by(BIN, aerospike.Query.BinDataType.INTEGER)
        assert excinfo.value.msg == "orderBy direction must be ASC or DESC"

    @pytest.mark.parametrize("direction", [2, -1])
    def test_order_by_invalid_direction(self, query, direction):
        query.order_by(BIN, aerospike.Query.BinDataType.INTEGER, direction)
        query.top_k = 10
        with pytest.raises(e.ParamError) as excinfo:
            query.results()
        assert excinfo.value.msg == "orderBy direction must be ASC or DESC"

    # STRING is not supported yet, so the C client rejects every flag, including unknown flag bits, as
    # requiring STRING.
    @pytest.mark.parametrize(
        "bin_type",
        [aerospike.Query.BinDataType.INTEGER, aerospike.Query.BinDataType.DOUBLE, aerospike.Query.BinDataType.BYTES],
    )
    @pytest.mark.parametrize("flags", [aerospike.QueryOrderByFlags.CASE_INSENSITIVE, 2, -1])
    def test_order_by_flags_require_string(self, query, bin_type, flags):
        query.order_by(BIN, bin_type, aerospike.Query.Order.ASC, flags)
        query.top_k = 10
        with pytest.raises(e.ParamError) as excinfo:
            query.results()
        assert excinfo.value.msg == "orderBy flags are only valid with type STRING"

    def test_order_by_flags_out_of_range(self, query):
        # On Windows, C long is 32 bits, so the value overflows long before it is checked against int.
        with pytest.raises(
            OverflowError,
            match=r"^(signed integer is greater than maximum|Python int too large to convert to C long)$",
        ):
            query.order_by(BIN, aerospike.Query.BinDataType.STRING, aerospike.Query.Order.ASC, 2**32 + 1)

    def test_order_by_string_flags_accepted(self, query):
        returned = query.order_by(
            BIN, aerospike.Query.BinDataType.STRING, aerospike.Query.Order.DESC, aerospike.QueryOrderByFlags.CASE_INSENSITIVE
        )
        assert returned is query

    def test_order_by_again_keeps_top_k(self, query):
        query.top_k = 10
        query.order_by(BIN, aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.ASC)
        query.order_by("other", aerospike.Query.BinDataType.DOUBLE, aerospike.Query.Order.DESC)
        assert query.top_k == 10

    # Vector Phase 1 general test plan: AT-01
    @pytest.mark.parametrize("top_k", [1001, 2**20, 2**30, 2**31, 2**32 - 1])
    @pytest.mark.parametrize("api_method, args", [("results", []), ("foreach", [noop_callback])])
    def test_top_k_out_of_range(self, query, api_method, args, top_k: int):
        query.order_by(BIN, aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.ASC)
        query.top_k = top_k
        with pytest.raises(e.ParamError) as excinfo:
            getattr(query, api_method)(*args)
        assert excinfo.value.msg == f"topK must be in [1, 1000]; got {top_k}"

    @pytest.mark.parametrize("api_method, args", [("results", []), ("foreach", [noop_callback])])
    def test_top_k_zero(self, query, api_method, args):
        query.order_by(BIN, aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.ASC)
        query.top_k = 0
        with pytest.raises(e.ParamError) as excinfo:
            getattr(query, api_method)(*args)
        assert excinfo.value.msg == "topK must be in [1, 1000]; got 0"

    def test_top_k_max_uint32_is_stored(self, query):
        query.top_k = 2**32 - 1
        assert query.top_k == 2**32 - 1

    @pytest.mark.parametrize("top_k", [-1, 2**32, 2**64])
    def test_top_k_outside_uint32(self, query, top_k):
        with pytest.raises(OverflowError) as excinfo:
            query.top_k = top_k
        assert str(excinfo.value) == f"top_k must be in [0, 4294967295]; got {top_k}"
        assert query.top_k == 0

    @pytest.mark.parametrize("top_k", [1.5, "10", None])
    def test_top_k_must_be_int(self, query, top_k):
        with pytest.raises(TypeError, match=r"object cannot be interpreted as an integer$"):
            query.top_k = top_k

    def test_top_k_cannot_be_deleted(self, query):
        with pytest.raises(AttributeError, match=r"^top_k can't be deleted$"):
            del query.top_k

    # CLIENT-5845 test plan: PQ-13
    @pytest.mark.usefixtures("skip_if_server_older_than_8_2_1")
    def test_order_by_without_top_k_is_left_to_the_server(self, query):
        query.order_by(BIN, aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.ASC)
        with pytest.raises(e.InvalidRequest):
            query.results()
        with pytest.raises(e.InvalidRequest) as excinfo:
            query.results({"error_detail_verbosity": aerospike.ERROR_DETAIL_MESSAGE})
        # The C client prefixes the server's detail with the node address.
        assert excinfo.value.msg.endswith(" top-k needs both order-by and top-k fields")

    # CLIENT-5845 test plan: PQ-10
    @pytest.mark.parametrize("api_method, args", [("results", []), ("foreach", [noop_callback])])
    def test_top_k_without_order_by(self, query, api_method, args):
        query.top_k = 10
        with pytest.raises(e.ParamError) as excinfo:
            getattr(query, api_method)(*args)
        assert excinfo.value.msg == "topK requires orderBy to be set"

    # CLIENT-5845 test plan: PQ-10
    @pytest.mark.parametrize("api_method, args", [("results", []), ("foreach", [noop_callback])])
    def test_top_k_with_nobins(self, query, api_method, args):
        query.order_by(BIN, aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.ASC)
        query.top_k = 10
        with pytest.raises(e.ParamError) as excinfo:
            getattr(query, api_method)(*args, options={"nobins": True})
        assert excinfo.value.msg == "orderBy/topK cannot be combined with a metadata-only (no-bins) query"

    # CLIENT-5845 test plan: PQ-10
    @pytest.mark.parametrize("api_method, args", [("results", []), ("foreach", [noop_callback])])
    def test_top_k_with_paginate(self, query, api_method, args):
        query.order_by(BIN, aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.ASC)
        query.top_k = 10
        query.paginate()
        with pytest.raises(e.ParamError) as excinfo:
            getattr(query, api_method)(*args)
        assert excinfo.value.msg == "orderBy/topK does not support pagination in this client version"

    @pytest.mark.parametrize("api_method, args", [("results", []), ("foreach", [noop_callback])])
    def test_top_k_with_max_records(self, query, api_method, args):
        query.order_by(BIN, aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.ASC)
        query.top_k = 10
        query.max_records = 100
        with pytest.raises(e.ParamError) as excinfo:
            getattr(query, api_method)(*args)
        assert excinfo.value.msg == "Top-K is incompatible with maxRecords"

    # Vector Phase 1 general test plan: AT-09
    @pytest.mark.parametrize("background", ["operations", "udf"])
    def test_top_k_on_background_query(self, query, background: str):
        if background == "operations":
            query.add_ops([operations.write("bin", 1)])
        else:
            query.apply("vector_udf", "write_bin", ["a", 1])
        query.order_by(BIN, aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.ASC)
        query.top_k = 10
        with pytest.raises(e.ParamError) as excinfo:
            query.execute_background()
        assert excinfo.value.msg == (
            "orderBy/topK is only valid on foreground (SELECT-style) queries; "
            "background (UPDATE-style) queries do not produce a result stream"
        )

    def test_top_k_with_aggregate_udf(self, query):
        query.apply("stream_example", "count")
        query.order_by(BIN, aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.ASC)
        query.top_k = 10
        with pytest.raises(e.ParamError) as excinfo:
            query.results()
        assert excinfo.value.msg == "orderBy is incompatible with aggregate UDFs; use the UDF's own reduce stage"

    @pytest.mark.parametrize(
        "partition_filter",
        [
            {"begin": 0, "count": 1, "digest": {"init": 1, "value": "a" * 20}},
            {
                "begin": 0,
                "count": 1,
                "partition_status": {
                    "done": False,
                    "retry": True,
                    0: (0, True, False, bytearray(20), 0),
                },
            },
            {
                "begin": 0,
                "count": 1,
                "partition_status": {
                    "done": False,
                    "retry": True,
                    0: (0, False, False, bytearray(20), 42),
                },
            },
        ],
    )
    def test_top_k_with_resumed_partition_filter(self, query, partition_filter):
        query.order_by(BIN, aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.ASC)
        query.top_k = 10
        with pytest.raises(e.ParamError) as excinfo:
            query.results({"partition_filter": partition_filter})
        assert excinfo.value.msg == "Top-K can't resume a partition filter from an earlier query"

    def test_order_by_bin_not_in_select_projection(self, query):
        query.select("report", "location")
        query.order_by("occurred", aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.DESC)
        query.top_k = 20
        with pytest.raises(e.ParamError) as excinfo:
            query.results()
        assert excinfo.value.msg == (
            "orderBy bin 'occurred' is not in projection; add it to the projection or remove the projection"
        )

    def test_order_by_bin_not_in_ops_projection(self, query):
        query.add_ops([operations.read("report")])
        query.order_by("occurred", aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.DESC)
        query.top_k = 20
        with pytest.raises(e.ParamError) as excinfo:
            query.results()
        assert excinfo.value.msg == (
            "orderBy bin 'occurred' is not in projection; add it to the projection or remove the projection"
        )

    def test_order_by_bin_produced_by_more_than_one_op(self, query):
        query.add_ops([operations.read("occurred"), operations.read("occurred")])
        query.order_by("occurred", aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.DESC)
        query.top_k = 20
        with pytest.raises(e.ParamError) as excinfo:
            query.results()
        assert excinfo.value.msg == (
            "orderBy bin 'occurred' is produced by more than one operation"
        )

    def test_then_order_by_returns_query(self, query):
        query.order_by(BIN, aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.DESC)
        returned = query.then_order_by(
            "name", aerospike.Query.BinDataType.STRING, aerospike.Query.Order.ASC, aerospike.QueryOrderByFlags.CASE_INSENSITIVE
        )
        assert returned is query

    @pytest.mark.parametrize(
        "args, expected_msg",
        [
            (("a\0b", aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.ASC),
             "Top-K order-by bin name must be 1-15 UTF-8 bytes without NUL"),
            (("ts",), TYPE_REQUIRED_MSG),
            (("ts", aerospike.Query.BinDataType.INTEGER), "orderBy direction must be ASC or DESC"),
        ],
    )
    def test_then_order_by_invalid_args(self, query, args, expected_msg):
        query.order_by(BIN, aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.DESC)
        with pytest.raises(e.ParamError) as excinfo:
            query.then_order_by(*args)
        assert excinfo.value.msg == expected_msg

    @pytest.mark.parametrize(
        "args, expected_msg",
        [
            (("a" * 16, aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.ASC),
             "Top-K order-by bin name must be 1-15 UTF-8 bytes without NUL"),
            (("ts", 9, aerospike.Query.Order.ASC), "orderBy type must be INTEGER, DOUBLE, or BYTES; got 9"),
            (("ts", aerospike.Query.BinDataType.INTEGER, 2), "orderBy direction must be ASC or DESC"),
            (("ts", aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.ASC,
              aerospike.QueryOrderByFlags.CASE_INSENSITIVE),
             "orderBy flags are only valid with type STRING"),
        ],
    )
    def test_then_order_by_invalid_key_at_execution(self, query, args, expected_msg):
        query.order_by(BIN, aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.DESC)
        query.then_order_by(*args)
        query.top_k = 10
        with pytest.raises(e.ParamError) as excinfo:
            query.results()
        assert excinfo.value.msg == expected_msg

    def test_then_order_by_missing_bin_names_method(self, query):
        with pytest.raises(TypeError, match=r"^then_order_by\(\) missing required argument 'bin'"):
            query.then_order_by()

    @pytest.mark.parametrize("api_method, args", [("results", []), ("foreach", [noop_callback])])
    def test_then_order_by_third_key(self, query, api_method, args):
        query.order_by(BIN, aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.DESC)
        query.then_order_by("ts", aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.ASC)
        query.then_order_by("name", aerospike.Query.BinDataType.STRING, aerospike.Query.Order.ASC)
        query.top_k = 10
        with pytest.raises(e.ParamError) as excinfo:
            getattr(query, api_method)(*args)
        assert excinfo.value.msg == "orderBy supports at most two keys"

    def test_order_by_replaces_both_keys(self, query):
        query.order_by(BIN, aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.DESC)
        query.then_order_by("ts", aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.ASC)
        query.then_order_by("name", aerospike.Query.BinDataType.STRING, aerospike.Query.Order.ASC)
        query.order_by("occurred", aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.DESC)
        query.select("occurred")
        query.top_k = 10
        # The key count error is gone, and "ts" no longer has to be in the projection.
        query.max_records = 100
        with pytest.raises(e.ParamError) as excinfo:
            query.results()
        assert excinfo.value.msg == "Top-K is incompatible with maxRecords"

    @pytest.mark.parametrize("order_by_later", [False, True])
    @pytest.mark.parametrize("top_k", [None, 20])
    def test_then_order_by_before_order_by(self, query, order_by_later, top_k):
        query.then_order_by("occurred", aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.DESC)
        if order_by_later:
            query.order_by(BIN, aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.DESC)
        if top_k is not None:
            query.top_k = top_k
        with pytest.raises(e.ParamError) as excinfo:
            query.results()
        assert excinfo.value.msg == "thenOrderBy can't be called before orderBy"

    def test_then_order_by_bin_not_in_projection(self, query):
        query.select(BIN)
        query.order_by(BIN, aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.DESC)
        query.then_order_by("ts", aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.ASC)
        query.top_k = 20
        with pytest.raises(e.ParamError) as excinfo:
            query.results()
        assert excinfo.value.msg == (
            "orderBy bin 'ts' is not in projection; add it to the projection or remove the projection"
        )


class TestQueryTopKDouble:
    SET_NAME = "demo-top-k-double"
    # -0.0 and 0.0 compare equal, so the five zeros tie.
    VALUES = [-math.inf, -1.0, 0.0, -0.0, 0.0, -0.0, 0.0, 1.0, math.inf, math.nan]

    @pytest.fixture(autouse=True)
    def setup(self, as_connection, skip_if_server_older_than_8_2_1):
        self.keys = [("test", self.SET_NAME, i) for i in range(len(self.VALUES))]
        for key, value in zip(self.keys, self.VALUES):
            as_connection.put(key, {BIN: value})
        yield
        for key in self.keys:
            as_connection.remove(key)

    # CLIENT-5845 test plan: PQ-02, PM-03
    # NaN ranks above every other value, and ties are broken by ascending digest in both directions, so a
    # top_k that cuts through the tied zeros keeps the ones with the smallest digests.
    @pytest.mark.parametrize("top_k", [len(VALUES), 4])
    @pytest.mark.parametrize("direction", [aerospike.Query.Order.ASC, aerospike.Query.Order.DESC])
    def test_order_by_double(self, direction, top_k):
        query = self.as_connection.query("test", self.SET_NAME)
        query.order_by(BIN, aerospike.Query.BinDataType.DOUBLE, direction)
        query.top_k = top_k
        records = query.results()

        ascending_ranks = [-math.inf, -1.0, 0.0, 1.0, math.inf]

        def rank(value: float) -> int:
            ascending_rank = len(ascending_ranks) if math.isnan(value) else ascending_ranks.index(value)
            if direction == aerospike.Query.Order.DESC:
                return len(ascending_ranks) - ascending_rank
            return ascending_rank

        ranked = [(rank(value), aerospike.calc_digest(*key)) for key, value in zip(self.keys, self.VALUES)]
        expected = sorted(ranked)[:top_k]
        returned = [(rank(bins[BIN]), key[3]) for key, _, bins in records]
        assert returned == expected


class TestQueryTopKIntegration:
    SET_NAME = "demo-top-k"
    # (score, ts) pairs. The two records with score 3 tie on the first key.
    RECORDS = [(1, 50), (3, 20), (2, 40), (3, 10)]

    @pytest.fixture(autouse=True)
    def setup(self, as_connection, skip_if_server_older_than_8_2_1):
        self.keys = [("test", self.SET_NAME, i) for i in range(len(self.RECORDS))]
        for key, (score, ts) in zip(self.keys, self.RECORDS):
            as_connection.put(key, {BIN: score, "ts": ts})
        yield
        for key in self.keys:
            as_connection.remove(key)

    def test_then_order_by_breaks_ties(self):
        query = self.as_connection.query("test", self.SET_NAME)
        query.order_by(BIN, aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.DESC)
        query.then_order_by("ts", aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.ASC)
        query.top_k = 3
        records = query.results()
        ordered = [(bins[BIN], bins["ts"]) for _, _, bins in records]
        assert ordered == [(3, 10), (3, 20), (2, 40)]


class TestQueryTopKTwoKeys:
    SET_NAME = "demo-top-k-two-keys"
    # (n, m) pairs: n takes 10 values, each held by 10 records with distinct m, written out of order.
    RECORDS = [(i // 10, (i * 7) % 10) for i in range(100)]
    # n descending, then m ascending, with top_k = 15.
    EXPECTED = [(9, m) for m in range(10)] + [(8, m) for m in range(5)]

    @pytest.fixture(autouse=True)
    def setup(self, as_connection, skip_if_server_older_than_8_2_1):
        self.keys = [("test", self.SET_NAME, i) for i in range(len(self.RECORDS))]
        for key, (n, m) in zip(self.keys, self.RECORDS):
            as_connection.put(key, {"n": n, "m": m})
        yield
        for key in self.keys:
            as_connection.remove(key)

    def _query(self) -> aerospike.Query:
        query = self.as_connection.query("test", self.SET_NAME)
        query.order_by("n", aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.DESC)
        query.then_order_by("m", aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.ASC)
        query.top_k = 15
        return query

    # CLIENT-5845 test plan: PQ-03
    def test_then_order_by_over_100_records(self):
        records = self._query().results()
        assert [(bins["n"], bins["m"]) for _, _, bins in records] == self.EXPECTED

    # CLIENT-5845 test plan: PQ-09
    def test_foreach_returns_records_in_rank_order(self):
        ordered = []
        self._query().foreach(lambda record: ordered.append((record[2]["n"], record[2]["m"])))
        assert ordered == self.EXPECTED

    # CLIENT-5845 test plan: PQ-09
    def test_foreach_callback_returning_false_stops_the_query(self):
        records = []

        def stop_after_first(record: tuple) -> bool:
            records.append(record)
            return False

        self._query().foreach(stop_after_first)
        assert len(records) == 1

    # CLIENT-5845 test plan: PQ-14
    # The order_by() notes advise raising socket_timeout, or setting it to 0, while total_timeout still bounds
    # the query.
    @pytest.mark.parametrize(
        "policy",
        [{"expected_duration": aerospike.QUERY_DURATION_SHORT}, {"socket_timeout": 0, "total_timeout": 10000}],
        ids=["short-query", "no-socket-timeout"],
    )
    def test_top_k_with_query_policy(self, policy):
        records = self._query().results(policy)
        assert [(bins["n"], bins["m"]) for _, _, bins in records] == self.EXPECTED

    # CLIENT-5845 test plan: PM-06
    def test_top_k_queries_from_concurrent_threads(self):
        def run(api_method: str) -> list[tuple[int, int]]:
            query = self._query()
            if api_method == "results":
                records = query.results()
            else:
                records = []
                query.foreach(records.append)
            return [(bins["n"], bins["m"]) for _, _, bins in records]

        api_methods = ["results", "foreach"] * 8
        with ThreadPoolExecutor(max_workers=len(api_methods)) as pool:
            futures = [pool.submit(run, api_method) for api_method in api_methods]
            outcomes = [future.result(timeout=60) for future in futures]
        assert outcomes == [self.EXPECTED] * len(api_methods)


class TestQueryTopKOrderByAgain:
    SET_NAME = "demo-top-k-order-by-again"
    # (score, ts, price): price ties on 10 and 20, so a second key on ts reorders them.
    RECORDS = [(5, 3, 20), (1, 7, 10), (4, 1, 10), (2, 5, 30), (3, 2, 20), (6, 4, 10)]

    @pytest.fixture(autouse=True)
    def setup(self, as_connection, skip_if_server_older_than_8_2_1):
        self.keys = [("test", self.SET_NAME, i) for i in range(len(self.RECORDS))]
        for key, (score, ts, price) in zip(self.keys, self.RECORDS):
            as_connection.put(key, {BIN: score, "ts": ts, "price": price})
        yield
        for key in self.keys:
            as_connection.remove(key)

    def _query(self) -> aerospike.Query:
        query = self.as_connection.query("test", self.SET_NAME)
        query.top_k = 4
        query.order_by(BIN, aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.DESC)
        query.then_order_by("ts", aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.ASC)
        query.order_by("price", aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.ASC)
        return query

    # Returns the scores, which are distinct, in the expected rank order.
    def _ranked_scores(self, then_by_ts: bool) -> list[int]:
        def rank(i: int) -> tuple:
            _, ts, price = self.RECORDS[i]
            if then_by_ts:
                return price, ts
            return price, aerospike.calc_digest(*self.keys[i])

        return [self.RECORDS[i][0] for i in sorted(range(len(self.RECORDS)), key=rank)]

    # CLIENT-5845 test plan: PQ-04
    # Ties on price alone are broken by ascending digest.
    def test_order_by_again_ranks_by_the_new_key_alone(self):
        records = self._query().results()
        assert [bins[BIN] for _, _, bins in records] == self._ranked_scores(then_by_ts=False)[:4]

    # CLIENT-5845 test plan: PQ-04
    def test_then_order_by_after_order_by_again(self):
        query = self._query()
        query.then_order_by("ts", aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.ASC)
        records = query.results()
        assert [bins[BIN] for _, _, bins in records] == self._ranked_scores(then_by_ts=True)[:4]

    # CLIENT-5845 test plan: PQ-04
    def test_top_k_assigned_again_uses_the_last_value(self):
        query = self._query()
        query.top_k = 2
        query.top_k = 5
        records = query.results()
        assert [bins[BIN] for _, _, bins in records] == self._ranked_scores(then_by_ts=False)[:5]


class TestQueryTopKInteger:
    SET_NAME = "demo-top-k-integer"
    # (n, m) pairs. The string n and the missing n aren't integers, so they sort as NIL, after every integer.
    RECORDS = [(5, 3), (1, 6), (4, 0), (2, 5), (3, 1), ("x", 4), (None, 2)]

    @pytest.fixture(autouse=True)
    def setup(self, as_connection, skip_if_server_older_than_8_2_1):
        self.keys = [("test", self.SET_NAME, i) for i in range(len(self.RECORDS))]
        for key, (n, m) in zip(self.keys, self.RECORDS):
            bins = {"m": m}
            if n is not None:
                bins["n"] = n
            as_connection.put(key, bins)
        yield
        for key in self.keys:
            as_connection.remove(key)

    def _results(self, direction: aerospike.Query.Order, then_order_by_m: bool) -> list:
        query = self.as_connection.query("test", self.SET_NAME)
        query.order_by("n", aerospike.Query.BinDataType.INTEGER, direction)
        if then_order_by_m:
            query.then_order_by("m", aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.ASC)
        query.top_k = len(self.RECORDS)
        return query.results()

    # CLIENT-5845 test plan: PQ-05
    # NIL ties are broken by ascending digest.
    @pytest.mark.parametrize(
        "direction, expected",
        [(aerospike.Query.Order.ASC, [1, 2, 3, 4, 5]), (aerospike.Query.Order.DESC, [5, 4, 3, 2, 1])],
    )
    def test_order_by_integer_ranks_other_values_last(self, direction, expected):
        records = self._results(direction, then_order_by_m=False)
        assert [bins["n"] for _, _, bins in records[: len(expected)]] == expected
        others = records[len(expected):]
        assert sorted(bins["m"] for _, _, bins in others) == [2, 4]
        nil_digests = [key[3] for key, _, _ in others]
        assert nil_digests == sorted(nil_digests)

    # CLIENT-5845 test plan: PQ-05
    @pytest.mark.parametrize(
        "direction, expected",
        [(aerospike.Query.Order.ASC, [1, 2, 3, 4, 5]), (aerospike.Query.Order.DESC, [5, 4, 3, 2, 1])],
    )
    def test_then_order_by_ranks_records_without_integer_by_second_key(self, direction, expected):
        records = self._results(direction, then_order_by_m=True)
        assert [bins.get("n") for _, _, bins in records] == expected + [None, "x"]


class TestQueryTopKSecondaryIndex:
    SET_NAME = "demo-top-k-sindex"
    INDEX_NAME = "demo_top_k_sindex_group"
    # (group, flag, score) for 30 records, with distinct scores in each group.
    RECORDS = [(i % 3, i % 2, (i * 7) % 30) for i in range(30)]

    @pytest.fixture(autouse=True)
    def setup(self, as_connection, skip_if_server_older_than_8_2_1):
        # An earlier run that stopped before teardown leaves the index behind
        ensure_dropped_index(as_connection, "test", self.INDEX_NAME)
        as_connection.index_single_value_create("test", self.SET_NAME, "group", aerospike.INDEX_INTEGER, self.INDEX_NAME)
        wait_for_index(as_connection, "test", self.INDEX_NAME)
        self.keys = [("test", self.SET_NAME, i) for i in range(len(self.RECORDS))]
        for key, (group, flag, score) in zip(self.keys, self.RECORDS):
            as_connection.put(key, {"group": group, "flag": flag, BIN: score})
        yield
        for key in self.keys:
            as_connection.remove(key)
        ensure_dropped_index(as_connection, "test", self.INDEX_NAME)

    # CLIENT-5845 test plan: PQ-07
    # where() makes this a secondary-index query, which carries the Top-K fields in a different request from
    # the partition queries in the other tests.
    @pytest.mark.parametrize("api_method", ["results", "foreach"])
    def test_top_k_with_secondary_index_and_filter_expression(self, api_method):
        query = self.as_connection.query("test", self.SET_NAME)
        query.where(p.equals("group", 1))
        query.order_by(BIN, aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.DESC)
        query.top_k = 3
        policy = {"expressions": exp.Eq(exp.IntBin("flag"), 0).compile()}
        if api_method == "results":
            records = query.results(policy)
        else:
            records = []
            query.foreach(records.append, policy)

        matching = [score for group, flag, score in self.RECORDS if group == 1 and flag == 0]
        assert [bins[BIN] for _, _, bins in records] == sorted(matching, reverse=True)[:3]


@pytest.mark.usefixtures("as_connection", "skip_if_server_8_2_1_or_later")
class TestQueryTopKVersionGate:
    # CLIENT-5845 test plan: PQ-15
    @pytest.mark.parametrize("api_method, args", [("results", []), ("foreach", [noop_callback])])
    def test_top_k_on_server_older_than_8_2_1(self, api_method: str, args: list):
        query = self.as_connection.query("test", "demo-top-k-gate")
        query.order_by(BIN, aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.DESC)
        query.top_k = 2
        with pytest.raises(e.ParamError) as excinfo:
            getattr(query, api_method)(*args)
        assert excinfo.value.msg == "orderBy/topK is not supported by all nodes in the cluster"


class TestQueryTopKServerLimits:
    SET_NAME = "demo-top-k-limits"

    @pytest.fixture(autouse=True)
    def setup(self, as_connection, skip_if_server_older_than_8_2_1):
        self.keys = [("test", self.SET_NAME, i) for i in range(4)]
        for key in self.keys[:3]:
            as_connection.put(key, {BIN: key[2], "l": [1, 2]})
        # This record would rank first, but "l" isn't a list, so list_size() fails on it.
        as_connection.put(self.keys[3], {BIN: 99, "l": 5})
        yield
        for key in self.keys:
            as_connection.remove(key)

    def _query(self, ops: list) -> aerospike.Query:
        query = self.as_connection.query("test", self.SET_NAME)
        query.add_ops([operations.read(BIN)] + ops)
        query.order_by(BIN, aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.DESC)
        query.top_k = len(self.keys)
        return query

    # CLIENT-5845 test plan: PQ-20
    # The server leaves a record whose projection fails out of a Top-K query, as it does for a query without
    # Top-K, and the query still succeeds. So the records returned are the 3 that list_size() works on, and
    # the record that setup() says would rank first is missing.
    def test_record_with_failed_projection(self):
        records = self._query([list_operations.list_size("l")]).results()
        assert [bins[BIN] for _, _, bins in records] == [2, 1, 0]

        query = self.as_connection.query("test", self.SET_NAME)
        query.add_ops([operations.read(BIN), list_operations.list_size("l")])
        assert sorted(bins[BIN] for _, _, bins in query.results()) == [0, 1, 2]

    # CLIENT-5845 test plan: PQ-21
    # The server accepts at most 32,768 operations in a Top-K query.
    def test_top_k_with_max_operations(self):
        ops = [operations.read(f"x{i}") for i in range(32768 - 1)]
        records = self._query(ops).results()
        assert [bins[BIN] for _, _, bins in records] == [99, 2, 1, 0]

    # CLIENT-5845 test plan: PQ-21
    # The server refuses a Top-K query with more than 32,768 operations when the query starts.
    @pytest.mark.parametrize("op_count", [32769, 65535])
    def test_top_k_with_more_than_max_operations(self, op_count: int):
        ops = [operations.read(f"x{i}") for i in range(op_count - 1)]
        with pytest.raises(e.InvalidRequest):
            self._query(ops).results()

    # CLIENT-5845 test plan: PQ-21
    def test_top_k_with_too_many_operations(self):
        ops = [operations.read(f"x{i}") for i in range(65535)]
        with pytest.raises(e.ParamError) as excinfo:
            self._query(ops).results()
        assert excinfo.value.msg == "Too many operations: 65536; the maximum is 65535"


class TestQueryTopKBytes:
    SET_NAME = "demo-top-k-bytes"
    # The integer is not a bytes value, so it sorts as NIL.
    VALUES = [b"\x02", b"\x01\xff", b"\x01", b"\x00\x05", 7]

    @pytest.fixture(autouse=True)
    def setup(self, as_connection, skip_if_server_older_than_8_2_1):
        self.keys = [("test", self.SET_NAME, i) for i in range(len(self.VALUES))]
        for key, value in zip(self.keys, self.VALUES):
            as_connection.put(key, {BIN: value})
        yield
        for key in self.keys:
            as_connection.remove(key)

    @pytest.mark.parametrize(
        "direction, expected",
        [
            (aerospike.Query.Order.ASC, [b"\x00\x05", b"\x01", b"\x01\xff", b"\x02", 7]),
            (aerospike.Query.Order.DESC, [b"\x02", b"\x01\xff", b"\x01", b"\x00\x05", 7]),
        ],
    )
    def test_order_by_bytes(self, direction, expected):
        query = self.as_connection.query("test", self.SET_NAME)
        query.order_by(BIN, aerospike.Query.BinDataType.BYTES, direction)
        query.top_k = len(self.VALUES)
        records = query.results()
        assert [bins[BIN] for _, _, bins in records] == expected


class TestQueryTopKBytesWithVectorAndHll:
    SET_NAME = "demo-top-k-bytes-mixed"
    BLOBS = [b"\x02", b"\x01", b"\x00\x05"]

    @pytest.fixture(autouse=True)
    def setup(self, as_connection, skip_if_server_older_than_8_2_1):
        self.keys = [("test", self.SET_NAME, i) for i in range(len(self.BLOBS) + 3)]
        for key, blob in zip(self.keys, self.BLOBS):
            as_connection.put(key, {BIN: blob})
        vector_key, hll_key, int_key = self.keys[len(self.BLOBS):]
        as_connection.put(vector_key, {BIN: Vector.of_float32([0.5])})
        as_connection.operate(hll_key, [hll_operations.hll_init(BIN, 4)])
        as_connection.put(int_key, {BIN: 7})
        yield
        for key in self.keys:
            as_connection.remove(key)

    # Vector and HyperLogLog bins are blobs too, but only a plain blob is ranked by its
    # bytes. The others sort as NIL, after every plain blob in either direction, and
    # NIL ties are broken by ascending digest.
    @pytest.mark.parametrize(
        "direction, expected",
        [
            (aerospike.Query.Order.ASC, [b"\x00\x05", b"\x01", b"\x02"]),
            (aerospike.Query.Order.DESC, [b"\x02", b"\x01", b"\x00\x05"]),
        ],
    )
    def test_vector_and_hll_sort_as_nil(self, direction, expected):
        query = self.as_connection.query("test", self.SET_NAME)
        query.order_by(BIN, aerospike.Query.BinDataType.BYTES, direction)
        query.top_k = len(self.keys)
        records = query.results()
        values = [bins[BIN] for _, _, bins in records]

        # Vector and HyperLogLog subclass bytes, so compare the types as well.
        assert [type(value) for value in values[: len(expected)]] == [bytes] * len(expected)
        assert values[: len(expected)] == expected
        assert sorted(type(value).__name__ for value in values[len(expected):]) == ["HyperLogLog", "Vector", "int"]
        nil_digests = [key[3] for key, _, _ in records[len(expected):]]
        assert nil_digests == sorted(nil_digests)

    @pytest.mark.parametrize("direction", [aerospike.Query.Order.ASC, aerospike.Query.Order.DESC])
    def test_top_k_of_plain_blobs_skips_vector_and_hll(self, direction):
        query = self.as_connection.query("test", self.SET_NAME)
        query.order_by(BIN, aerospike.Query.BinDataType.BYTES, direction)
        query.top_k = len(self.BLOBS)
        values = [bins[BIN] for _, _, bins in query.results()]
        assert [type(value) for value in values] == [bytes] * len(self.BLOBS)


# TODO: CLIENT-6279 Remove this skip once the C client waits for a response with a finer resolution than the
# Windows timer tick.
@pytest.mark.skipif(
    platform.system() == "Windows",
    reason="On Windows, a socket timeout of 1 ms can last as long as a timer tick of about 16 ms, and a node can "
    "answer these queries in less than that, so they do not always time out.",
)
# A socket timeout only counts while the client waits for a reply. Under valgrind the client can take longer to start
# waiting than a node takes to answer, so the reply is already there and the query does not time out.
@pytest.mark.usefixtures("skip_if_running_under_valgrind")
class TestQueryTopKTimeout:
    SET_NAME = "demo-top-k-timeout"
    RECORD_COUNT = 20000
    # A node sends nothing until it has read the whole set, and a socket timeout of 1 ms ends before that. That
    # socket timeout also applies to opening a connection and logging in to a secured server, which an attempt has
    # to do when no pooled connection is free, so connect_timeout keeps it from ending an attempt before the query
    # is sent. An attempt that never sends its query leaves no job on the node for the tests to count.
    POLICY = {"socket_timeout": 1, "connect_timeout": 1000, "total_timeout": 5000, "max_retries": 2}
    JOBS_END_TIMEOUT_SEC = 10
    EXTRA_JOBS_WAIT_SEC = 0.5

    @pytest.fixture(autouse=True)
    def setup(self, as_connection, skip_if_server_older_than_8_2_1):
        self.keys = [("test", self.SET_NAME, i) for i in range(self.RECORD_COUNT)]
        writes = [br.Write(key, [operations.write(BIN, key[2])]) for key in self.keys]
        as_connection.batch_write(br.BatchRecords(writes))
        yield
        as_connection.batch_remove(self.keys)

    def ended_jobs(self) -> int:
        return sum_namespace_stats(self.as_connection, namespace="test", names=LONG_QUERY_JOB_STATS)

    # Every attempt of a query runs one job on every node, and a node counts its job when it ends, which can
    # be after the client has given up on it. So wait for the jobs of the expected attempts to end, then for
    # the nodes to count the jobs of any attempt that was not expected. The C client's query guardrail tests
    # count attempts the same way.
    def assert_attempts_made(self, jobs_before: int, attempts: int) -> None:
        node_names = self.as_connection.get_node_names()
        expected_jobs = attempts * len(node_names)
        deadline = time.monotonic() + self.JOBS_END_TIMEOUT_SEC
        while self.ended_jobs() - jobs_before < expected_jobs and time.monotonic() < deadline:
            time.sleep(0.1)
        time.sleep(self.EXTRA_JOBS_WAIT_SEC)
        jobs = self.ended_jobs() - jobs_before
        assert jobs == expected_jobs, (
            f"{jobs} jobs ended on {len(node_names)} nodes, expected {expected_jobs} for {attempts} attempt(s)"
        )

    # A retry would run the whole scan again, so the client stops a Top-K query at its first timeout.
    def test_top_k_socket_timeout_is_not_retried(self):
        query = self.as_connection.query("test", self.SET_NAME)
        query.order_by(BIN, aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.DESC)
        query.top_k = 10
        jobs_before = self.ended_jobs()
        with pytest.raises(e.TimeoutError):
            query.results(self.POLICY)
        self.assert_attempts_made(jobs_before, attempts=1)

    # Any other long query retries a timeout until max_retries is used up.
    def test_query_without_top_k_retries_socket_timeout(self):
        # No record matches, so the node has nothing to send until it has read the whole set.
        matches_no_record = exp.Eq(exp.IntBin(BIN), -1).compile()
        query = self.as_connection.query("test", self.SET_NAME)
        jobs_before = self.ended_jobs()
        with pytest.raises(e.TimeoutError):
            query.results({**self.POLICY, "expressions": matches_no_record})
        self.assert_attempts_made(jobs_before, attempts=self.POLICY["max_retries"] + 1)
