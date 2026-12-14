# -*- coding: utf-8 -*-
import pytest
import time

import aerospike
from aerospike_helpers import expressions as exp
from aerospike_helpers.operations import operations
from aerospike import exception, predicates
from .conftest import wait_for_job_completion, verify_record_ttl, TEST_NS, TEST_SET, BASIC_READ_BIN_OPS, READ_AND_WRITE_OPS, WRITE_OPS, NON_EXISTENT_BIN_NAME, BIN_NAME

TEST_UDF_MODULE = "query_apply"
TEST_UDF_FUNCTION = "mark_as_applied"
# Hack to get long to exist in Python 3
try:
    long
except NameError:
    long = int

def add_test_udf(client):
    policy = {}
    client.udf_put("query_apply.lua", 0, policy)


def drop_test_udf(client):
    client.udf_remove("query_apply.lua")

def add_indexes_to_client(client):
    try:
        client.index_single_value_create(TEST_NS, TEST_SET, BIN_NAME, aerospike.INDEX_INTEGER, "test_background_number_idx")
    except exception.IndexFoundError:
        pass

def remove_indexes_from_client(client):
    client.index_remove(TEST_NS, "test_background_number_idx")


def validate_records(client, keys, validator):
    for key in keys:
        _, _, rec = client.get(key)
        assert validator(rec)



@pytest.mark.parametrize(
    "insert_records",
    [{"record_count": 500, "make_set_unique": False}],
    indirect=True
)
class TestQueryApply(object):

    # These functions will run once for this test class, and do all of the
    # required setup and teardown
    connection_setup_functions = (add_test_udf, add_indexes_to_client)
    connection_teardown_functions = (drop_test_udf, remove_indexes_from_client)

    @pytest.fixture(autouse=True)
    def setup(self, connection_with_config_funcs):
        pass

    def test_background_execute_return_val(self, insert_records):
        """
        Ensure that Query.execute_background() returns an int like object
        """
        test_bin = "tz"
        query = self.as_connection.query(TEST_NS, TEST_SET)
        query.apply(TEST_UDF_MODULE, TEST_UDF_FUNCTION, [test_bin])
        res = query.execute_background()
        assert isinstance(res, (int, long))

        # This makes sure that the execute background query doesn't interfere with any following tests
        wait_for_job_completion(self.as_connection, res, time_limit_secs=5)

    def test_background_with_ttl(self, insert_records):
        """
        Ensure that ttl is set for the record found with background query
        """
        query: aerospike.Query = self.as_connection.query(TEST_NS, TEST_SET)
        query.ttl = 5000
        user_key = 4
        bin_name = "number"
        query.where(predicates.equals(bin_name, user_key))
        ops = [
            operations.increment(bin_name, 1)
        ]
        query.add_ops(ops)
        job_id = query.execute_background()
        print(job_id)

        wait_for_job_completion(self.as_connection, job_id, time_limit_secs=5)

        key = (TEST_NS, TEST_SET, 4)
        _, meta = self.as_connection.exists(key)
        # Account for clock skew
        skew_tolerance_secs = 50
        assert meta["ttl"] in range(query.ttl - skew_tolerance_secs, query.ttl + skew_tolerance_secs)

    @pytest.mark.parametrize(
        "query_ttl, policy_ttl, expected_ttl",
        [
            pytest.param(aerospike.TTL_CLIENT_DEFAULT, 5000, 5000, id="client_default_uses_policy_ttl"),
            # The record keeps the TTL it had before the background query
            pytest.param(aerospike.TTL_DONT_UPDATE, None, 3000, id="dont_update_keeps_ttl"),
            # The write policy ttl is ignored unless Query.ttl is TTL_CLIENT_DEFAULT
            pytest.param(6000, 5000, 6000, id="query_ttl_overrides_policy_ttl"),
        ]
    )
    def test_background_ops_ttl(self, insert_records, query_ttl, policy_ttl, expected_ttl):
        """
        Ensure that a background query with operations sets the TTL from Query.ttl, and uses the ttl of the
        write policy passed to execute_background() only when Query.ttl is TTL_CLIENT_DEFAULT.
        This is how to set the TTL of a background query since operations.touch() no longer takes a ttl.
        """
        key = (TEST_NS, TEST_SET, 4)
        self.as_connection.touch(key, 3000)

        query: aerospike.Query = self.as_connection.query(TEST_NS, TEST_SET)
        query.ttl = query_ttl
        query.where(predicates.equals("number", 4))
        query.add_ops([operations.touch()])
        kwargs = {"policy": {"ttl": policy_ttl}} if policy_ttl is not None else {}
        job_id = query.execute_background(**kwargs)

        wait_for_job_completion(self.as_connection, job_id, time_limit_secs=5)

        verify_record_ttl(self.as_connection, key, expected_ttl=expected_ttl)

    def test_background_execute_no_predicate(self, insert_records):
        """
        Ensure that Query.execute_background() gets applied to all records
        """
        test_bin = "t2222"
        keys = [(TEST_NS, TEST_SET, i) for i in range(500)]

        query = self.as_connection.query(TEST_NS, TEST_SET)
        query.apply(TEST_UDF_MODULE, TEST_UDF_FUNCTION, [test_bin])
        job_id = query.execute_background()
        # Give time for the query to finish

        wait_for_job_completion(self.as_connection, job_id, time_limit_secs=5)

        validate_records(self.as_connection, keys, lambda rec: rec[test_bin] == "aerospike")

    def test_background_execute_exp_everywhere(self, insert_records):
        """
        Ensure that Query.execute_background() gets applied to records that match the exp
        """
        from .test_base_class import TestBaseClass

        if TestBaseClass.major_ver >= 6 or (TestBaseClass.major_ver >= 5 and TestBaseClass.minor_ver >= 7):
            # print("TestBaseClass.major_ver:", TestBaseClass.major_ver, "TestBaseClass.minor_ver:", TestBaseClass.minor_ver)  # noqa: E501
            pytest.skip("It deprecated and it only applies to < 5.7 earlier and enterprise edition")

        test_bin = "tpred"
        keys = [(TEST_NS, TEST_SET, i) for i in range(500)]

        expr = exp.Or(exp.Eq(exp.IntBin("number"), 2), exp.Eq(exp.IntBin("number"), 3))

        # number_predicate = predicates.equals('number', 3)

        policy = {"expressions": expr.compile()}

        query = self.as_connection.query(TEST_NS, TEST_SET)
        # query.where(number_predicate)
        query.apply(TEST_UDF_MODULE, TEST_UDF_FUNCTION, [test_bin])
        job_id = query.execute_background(policy)
        # Give time for the query to finish
        wait_for_job_completion(self.as_connection, job_id, time_limit_secs=5)

        for key in keys:
            _, _, bins = self.as_connection.get(key)
            if bins["number"] == 2 or bins["number"] == 3:
                assert bins[test_bin] == "aerospike"
            else:
                assert bins.get(test_bin) is None

    @pytest.mark.xfail(reason="predicate and exp used at same time")
    def test_background_execute_exp_and_predicate(self, insert_records):
        """
        Ensure that Query.execute_background() gets applied to records that match the predicate
        NOTE: the predicate overrides the exp
        """
        test_bin = "tpredold"
        keys = [(TEST_NS, TEST_SET, i) for i in range(500)]

        expr = exp.Or(exp.Eq(exp.IntBin("number"), 2), exp.Eq(exp.IntBin("number"), 3))

        number_predicate = predicates.equals("number", 4)

        policy = {"expressions": expr.compile()}

        query = self.as_connection.query(TEST_NS, TEST_SET)
        query.where(number_predicate)
        query.apply(TEST_UDF_MODULE, TEST_UDF_FUNCTION, [test_bin])
        job_id = query.execute_background(policy)
        # Give time for the query to finish
        wait_for_job_completion(self.as_connection, job_id, time_limit_secs=5)

        for key in keys:
            _, _, bins = self.as_connection.get(key)
            if bins["number"] == 4:
                assert bins[test_bin] == "aerospike"
            else:
                assert bins.get(test_bin) is None

    def test_background_execute_with_ops_and_exp(self, insert_records):
        """
        Ensure that Query.execute_background() applies ops to records that match the expressions.
        """
        from .test_base_class import TestBaseClass

        if TestBaseClass.major_ver >= 6 or (TestBaseClass.major_ver >= 5 and TestBaseClass.minor_ver >= 7):
            # print("TestBaseClass.major_ver:", TestBaseClass.major_ver, "TestBaseClass.minor_ver:", TestBaseClass.minor_ver)  # noqa: E501
            pytest.skip("It deprecated and it only applies to < 5.7 earlier and enterprise edition")

        test_bin = "tops_preds"
        keys = [(TEST_NS, TEST_SET, i) for i in range(500)]

        query = self.as_connection.query(TEST_NS, TEST_SET)

        ops = [operations.write(test_bin, "new_val")]

        expr = exp.Or(exp.Eq(exp.IntBin("number"), 2), exp.Eq(exp.IntBin("number"), 3))

        policy = {"expressions": expr.compile()}

        query.add_ops(ops)
        job_id = query.execute_background(policy=policy)
        # Give time for the query to finish
        wait_for_job_completion(self.as_connection, job_id, time_limit_secs=5)

        for key in keys:
            _, _, bins = self.as_connection.get(key)
            if bins["number"] == 2 or bins["number"] == 3:
                assert bins[test_bin] == "new_val"
            else:
                assert bins.get(test_bin) is None

    def test_background_execute_with_ops(self, insert_records):
        """
        Ensure that Query.execute_background() applies ops to all records
        """
        test_bin = "tops"
        keys = [(TEST_NS, TEST_SET, i) for i in range(500)]

        query = self.as_connection.query(TEST_NS, TEST_SET)
        # query.apply(TEST_UDF_MODULE, TEST_UDF_FUNCTION, [test_bin])

        ops = [operations.write(test_bin, "new_val")]

        query.add_ops(ops)
        job_id = query.execute_background()
        # Give time for the query to finish
        wait_for_job_completion(self.as_connection, job_id, time_limit_secs=5)

        validate_records(self.as_connection, keys, lambda rec: rec[test_bin] == "new_val")

    def test_background_execute_with_ops_and_preds(self, insert_records):
        """
        Ensure that Query.execute_background() applies ops to records that match the predicate
        """
        test_bin = "t1"
        keys = [(TEST_NS, TEST_SET, i) for i in range(500)]

        query = self.as_connection.query(TEST_NS, TEST_SET)
        number_predicate = predicates.equals("number", 3)
        # query.apply(TEST_UDF_MODULE, TEST_UDF_FUNCTION, [test_bin])

        ops = [operations.append(test_bin, "new_val")]

        query.add_ops(ops)
        query.where(number_predicate)
        job_id = query.execute_background()
        # Give time for the query to finish
        wait_for_job_completion(self.as_connection, job_id, time_limit_secs=5)

        _, _, num_5_record = self.as_connection.get((TEST_NS, TEST_SET, 5))
        assert num_5_record.get(test_bin) is None

        _, _, num_3_record = self.as_connection.get((TEST_NS, TEST_SET, 3))
        assert num_3_record[test_bin] == "new_val"

        # cleanup
        ops = [operations.write(test_bin, "aerospike")]

        query = self.as_connection.query(TEST_NS, TEST_SET)
        query.add_ops(ops)
        job_id = query.execute_background()

        # This makes sure that the execute background query doesn't interfere with any following tests
        wait_for_job_completion(self.as_connection, job_id, time_limit_secs=5)

        validate_records(self.as_connection, keys, lambda rec: rec[test_bin] == "aerospike")

    def test_background_execute_sindex_predicate(self, insert_records):
        """
        Ensure that Query.execute_background() only applies to records matched by
        the specified predicate
        """
        test_bin = "t3"
        keys = [(TEST_NS, TEST_SET, i) for i in range(500)]
        number_predicate = predicates.equals("number", 5)

        query = self.as_connection.query(TEST_NS, TEST_SET)
        query.where(number_predicate)
        query.apply(TEST_UDF_MODULE, TEST_UDF_FUNCTION, [test_bin])
        job_id = query.execute_background()
        wait_for_job_completion(self.as_connection, job_id, time_limit_secs=5)
        # Give time for the query to finish
        keys = [(TEST_NS, TEST_SET, i) for i in range(500) if i != 5]
        validate_records(self.as_connection, keys, lambda rec: test_bin not in rec)
        _, _, num_5_record = self.as_connection.get((TEST_NS, TEST_SET, 5))
        assert num_5_record[test_bin] == "aerospike"

    def test_background_execute_sindex_exp(self, insert_records):
        """
        Ensure that Query.execute_background() only applies to records matched by
        the specified predicate
        """
        from .test_base_class import TestBaseClass

        if TestBaseClass.major_ver >= 6 or (TestBaseClass.major_ver >= 5 and TestBaseClass.minor_ver >= 7):
            # print("TestBaseClass.major_ver:", TestBaseClass.major_ver, "TestBaseClass.minor_ver:", TestBaseClass.minor_ver)  # noqa: E501
            pytest.skip("It deprecated and it only applies to < 5.7 earlier and enterprise edition")

        test_bin = "t4"
        keys = [(TEST_NS, TEST_SET, i) for i in range(500)]

        #  rec['number'] < 10
        expr = exp.LT(exp.IntBin("number"), 10)
        policy = {"expressions": expr.compile()}

        query = self.as_connection.query(TEST_NS, TEST_SET)
        query.apply(TEST_UDF_MODULE, TEST_UDF_FUNCTION, [test_bin])
        job_id = query.execute_background(policy=policy)
        # Give time for the query to finish
        wait_for_job_completion(self.as_connection, job_id, time_limit_secs=5)

        # Records with number > 10 should not have had the UDF applied
        validate_records(self.as_connection, keys[10:], lambda rec: test_bin not in rec)
        #  Records with number < 10 should have had the udf applied
        validate_records(self.as_connection, keys[:10], lambda rec: rec[test_bin] == "aerospike")

    def test_background_execute_with_policy(self, insert_records):
        """
        Ensure that Query.execute_background() returns an int like object
        """
        test_bin = "t5"
        query = self.as_connection.query(TEST_NS, TEST_SET)
        query.apply(TEST_UDF_MODULE, TEST_UDF_FUNCTION, [test_bin])
        res = query.execute_background({"socket_timeout": 180000})
        assert isinstance(res, (int, long))

        wait_for_job_completion(self.as_connection, res, time_limit_secs=5)

    def test_background_execute_with_policy_kwarg(self, insert_records):
        """
        Ensure that Query.execute_background() returns an int like object
        """
        test_bin = "t6"
        query = self.as_connection.query(TEST_NS, TEST_SET)
        query.apply(TEST_UDF_MODULE, TEST_UDF_FUNCTION, [test_bin])
        res = query.execute_background(policy={})
        assert isinstance(res, (int, long))

        wait_for_job_completion(self.as_connection, res, time_limit_secs=5)

    def test_background_execute_with_invalid_policy_type(self, insert_records):
        """
        Ensure that Query.execute_background() returns an int like object
        """
        test_bin = "t6"
        query = self.as_connection.query(TEST_NS, TEST_SET)
        query.apply(TEST_UDF_MODULE, TEST_UDF_FUNCTION, [test_bin])
        # Policy needs to be a dict. Not a string
        with pytest.raises(exception.ParamError):
            query.execute_background("Honesty is the best Policy")

    @pytest.mark.parametrize(
        "ops",
        [
            BASIC_READ_BIN_OPS,
            READ_AND_WRITE_OPS
        ]
    )
    def test_add_read_ops(self, ops, query):
        query.add_ops(ops)

        with pytest.raises(exception.ParamError) as excinfo:
            query.execute_background()
        assert excinfo.value.msg == "Background query operations must be write-only. Use query for read-only operations."

    def test_select_bins_then_add_ops_raises_param_error(self, query):
        query.select(NON_EXISTENT_BIN_NAME)
        with pytest.raises(exception.ParamError) as excinfo:
            query.add_ops(WRITE_OPS)
        assert excinfo.value.msg == "Operations and bin names are mutually exclusive."

    def test_add_ops_then_select_bins_raises_param_error(self, query):
        query.add_ops(WRITE_OPS)
        with pytest.raises(exception.ParamError) as excinfo:
            query.select(NON_EXISTENT_BIN_NAME)
        assert excinfo.value.msg == "Operations and bin names are mutually exclusive."

    def test_add_ops_then_apply(self, query):
        query.add_ops(WRITE_OPS)
        test_bin = "tz"
        query.apply(TEST_UDF_MODULE, TEST_UDF_FUNCTION, [test_bin])

        with pytest.raises(exception.ParamError) as excinfo:
            query.execute_background()
        assert excinfo.value.msg == "Cannot combine query operations with aggregation"

    def test_apply_then_add_ops(self, query):
        test_bin = "tz"
        query.apply(TEST_UDF_MODULE, TEST_UDF_FUNCTION, [test_bin])
        query.add_ops(WRITE_OPS)

        with pytest.raises(exception.ParamError) as excinfo:
            query.execute_background()
        assert excinfo.value.msg == "Cannot combine query operations with aggregation"
