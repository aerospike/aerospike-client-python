# -*- coding: utf-8 -*-
import pytest
import time

import aerospike
from aerospike import exception, predicates
from aerospike_helpers.operations import operations, map_operations
from aerospike_helpers import expressions as exp
from .conftest import wait_for_job_completion, verify_record_ttl, TEST_NS, TEST_SET, BASIC_READ_BIN_OPS, READ_AND_WRITE_OPS, WRITE_OPS, NON_EXISTENT_BIN_NAME, BIN_NAME

TEST_NS = "test"
TEST_SET = "background_scan1"
TEST_SET2 = "background_scan2"
TEST_SET3 = "background_scan3"
TEST_UDF_MODULE = "bin_lua"
TEST_UDF_FUNCTION = "mytransformscan"
# Hack to get long to exist in Python 3
try:
    long
except NameError:
    long = int


def add_test_udf(client):
    policy = {}
    client.udf_put("bin_lua.lua", 0, policy)


def drop_test_udf(client):
    client.udf_remove("bin_lua.lua")


def validate_records(client, keys, validator):
    for key in keys:
        _, _, rec = client.get(key)
        assert validator(rec)


class TestScanApply(object):
    @pytest.fixture(autouse=True)
    def setup(self, request, connection_with_config_funcs):
        add_test_udf(self.as_connection)
        keys = [(TEST_NS, TEST_SET, i) for i in range(50)]
        for i, key in enumerate(keys):
            self.as_connection.put(key, {"number": i})
        keys = [(TEST_NS, TEST_SET2, i) for i in range(10)]
        for i, key in enumerate(keys):
            self.as_connection.put(key, {"number": i})
        keys = [(TEST_NS, TEST_SET3, i) for i in range(10)]
        for i, key in enumerate(keys):
            self.as_connection.put(key, {"numbers": {1: i, 2: 2 * i, 3: 3 * i}})

        def teardown():
            drop_test_udf(self.as_connection)
            keys = [(TEST_NS, TEST_SET, i) for i in range(50)]
            for i, key in enumerate(keys):
                self.as_connection.remove(key)
            keys = [(TEST_NS, TEST_SET2, i) for i in range(10)]
            for i, key in enumerate(keys):
                self.as_connection.remove(key)

        request.addfinalizer(teardown)

    def test_background_execute_return_val(self):
        """
        Ensure that Scan.execute_background() returns an int like object.
        """
        test_bin = "St1"
        scan = self.as_connection.scan(TEST_NS, TEST_SET)
        scan.apply(TEST_UDF_MODULE, TEST_UDF_FUNCTION, [test_bin])
        res = scan.execute_background()
        assert isinstance(res, (int, long))

    @pytest.mark.parametrize(
        "scan_ttl, policy_ttl, expected_ttl",
        [
            pytest.param(aerospike.TTL_CLIENT_DEFAULT, 5000, 5000, id="client_default_uses_policy_ttl"),
            # The records keep the TTL they had before the background scan
            pytest.param(aerospike.TTL_DONT_UPDATE, None, 3000, id="dont_update_keeps_ttl"),
            pytest.param(6000, None, 6000, id="scan_ttl"),
            # The scan policy ttl is ignored unless Scan.ttl is TTL_CLIENT_DEFAULT
            pytest.param(6000, 5000, 6000, id="scan_ttl_overrides_policy_ttl"),
        ]
    )
    def test_background_with_ttl(self, scan_ttl: int, policy_ttl: int | None, expected_ttl: int):
        """
        Ensure that a background scan with operations sets the TTL from Scan.ttl, and uses the ttl of the
        scan policy passed to execute_background() only when Scan.ttl is TTL_CLIENT_DEFAULT.
        This is how to set the TTL of a background scan since operations.touch() no longer takes a ttl.
        """
        keys: list[tuple[str, str, int]] = [(TEST_NS, TEST_SET2, i) for i in range(10)]
        for key in keys:
            self.as_connection.touch(key, val=3000)

        scan = self.as_connection.scan(TEST_NS, TEST_SET2)
        scan.ttl = scan_ttl
        scan.add_ops([operations.touch()])
        kwargs: dict[str, dict[str, int]] = {"policy": {"ttl": policy_ttl}} if policy_ttl is not None else {}
        job_id = scan.execute_background(**kwargs)

        wait_for_job_completion(self.as_connection, job_id, job_module=aerospike.JOB_SCAN, time_limit_secs=5)

        for key in keys:
            verify_record_ttl(self.as_connection, key, expected_ttl=expected_ttl)

    def test_background_execute_no_predicate(self):
        """
        Ensure that Scan.execute_background() gets applied to all records.
        """
        test_bin = "number"
        keys = [(TEST_NS, TEST_SET, i) for i in range(50)]

        scan = self.as_connection.scan(TEST_NS, TEST_SET)
        scan.apply(TEST_UDF_MODULE, TEST_UDF_FUNCTION, [test_bin, 1])
        job_id = scan.execute_background()
        wait_for_job_completion(self.as_connection, job_id, job_module=aerospike.JOB_SCAN)

        for i, key in enumerate(keys):
            _, _, bins = self.as_connection.get(key)
            assert bins["number"] == i + 1

    def test_background_execute_expressions_everywhere(self):
        """
        Ensure that Scan.execute_background() gets applied to records that match the expressions.
        """
        test_bin = "number"
        keys = [(TEST_NS, TEST_SET, i) for i in range(50)]

        expr = exp.Or(exp.Eq(exp.IntBin("number"), 2), exp.Eq(exp.IntBin("number"), 3))

        policy = {"expressions": expr.compile()}

        scan = self.as_connection.scan(TEST_NS, TEST_SET)
        scan.apply(TEST_UDF_MODULE, TEST_UDF_FUNCTION, [test_bin, 1])
        job_id = scan.execute_background(policy)
        wait_for_job_completion(self.as_connection, job_id, job_module=aerospike.JOB_SCAN)

        for i, key in enumerate(keys):
            _, _, bins = self.as_connection.get(key)
            if i == 2 or i == 3:
                assert bins[test_bin] == i + 1
            else:
                assert bins.get(test_bin) == i

    @pytest.mark.xfail(reason="scan does not implement .where()")
    def test_background_execute_expressions_and_predicate(self):
        """
        Ensure that Scan.execute_background() gets applied to records that match the predicate.
        NOTE: the predicate overrides the expressions
        """
        test_bin = "Stpredold"
        keys = [(TEST_NS, TEST_SET, i) for i in range(50)]

        expr = exp.Or(exp.Eq(exp.IntBin("number"), 2), exp.Eq(exp.IntBin("number"), 3))

        policy = {"expressions": expr.compile()}

        number_predicate = predicates.equals("number", 4)

        scan = self.as_connection.scan(TEST_NS, TEST_SET)
        scan.where(number_predicate)
        scan.apply(TEST_UDF_MODULE, TEST_UDF_FUNCTION, [test_bin])
        job_id = scan.execute_background(policy)
        wait_for_job_completion(self.as_connection, job_id, job_module=aerospike.JOB_SCAN)

        for key in keys:
            _, _, bins = self.as_connection.get(key)
            if bins["number"] == 4:
                assert bins[test_bin] == "aerospike"
            else:
                assert bins.get(test_bin) is None

    def test_background_execute_with_ops_and_expressions(self):
        """
        Ensure that Scan.execute_background() applies ops to records that match the expressions.
        """
        test_bin = "Stops_preds"
        keys = [(TEST_NS, TEST_SET, i) for i in range(50)]

        scan = self.as_connection.scan(TEST_NS, TEST_SET)
        # scan.apply(TEST_UDF_MODULE, TEST_UDF_FUNCTION, [test_bin])

        ops = [operations.write(test_bin, "new_val")]

        expr = exp.Or(exp.Eq(exp.IntBin("number"), 2), exp.Eq(exp.IntBin("number"), 3))

        policy = {"expressions": expr.compile()}

        scan.add_ops(ops)
        job_id = scan.execute_background(policy)
        wait_for_job_completion(self.as_connection, job_id, job_module=aerospike.JOB_SCAN)

        for key in keys:
            _, _, bins = self.as_connection.get(key)
            if bins["number"] == 2 or bins["number"] == 3:
                assert bins[test_bin] == "new_val"
            else:
                assert bins.get(test_bin) is None

    def test_background_execute_with_ops_and_expressions_None_set(self):
        """
        Ensure that Scan.execute_background() applies ops to all records in the NS that match the expressions.
        """
        test_bin = "Stops_noset"
        keys = [(TEST_NS, TEST_SET, i) for i in range(50)]
        keys2 = [(TEST_NS, TEST_SET2, i) for i in range(10)]
        scan = self.as_connection.scan(TEST_NS, None)
        # scan.apply(TEST_UDF_MODULE, TEST_UDF_FUNCTION, [test_bin])

        ops = [operations.write(test_bin, "new_val")]

        expr = exp.Or(exp.Eq(exp.IntBin("number"), 2), exp.Eq(exp.IntBin("number"), 3))

        policy = {"expressions": expr.compile()}

        scan.add_ops(ops)
        job_id = scan.execute_background(policy)
        wait_for_job_completion(self.as_connection, job_id, job_module=aerospike.JOB_SCAN)

        for key in keys:
            _, _, bins = self.as_connection.get(key)
            if bins["number"] == 2 or bins["number"] == 3:
                assert bins[test_bin] == "new_val"
            else:
                assert bins.get(test_bin) is None

        for key in keys2:
            _, _, bins = self.as_connection.get(key)
            if bins["number"] == 2 or bins["number"] == 3:
                assert bins[test_bin] == "new_val"
            else:
                assert bins.get(test_bin) is None

    def test_background_execute_with_ops(self):
        """
        Ensure that Scan.execute_background() applies ops to all records.
        """
        test_bin = "Stops"
        keys = [(TEST_NS, TEST_SET, i) for i in range(50)]

        scan = self.as_connection.scan(TEST_NS, TEST_SET)
        # scan.apply(TEST_UDF_MODULE, TEST_UDF_FUNCTION, [test_bin])

        ops = [operations.write(test_bin, "new_val")]

        scan.add_ops(ops)
        job_id = scan.execute_background()
        wait_for_job_completion(self.as_connection, job_id, job_module=aerospike.JOB_SCAN)

        validate_records(self.as_connection, keys, lambda rec: rec[test_bin] == "new_val")

    def test_background_execute_with_map_ops(self):
        """
        Ensure that Scan.execute_background() applies ops to matching map bins.
        """
        test_bin = "numbers"
        keys = [(TEST_NS, TEST_SET3, i) for i in range(10)]

        scan = self.as_connection.scan(TEST_NS, TEST_SET3)

        ops = [map_operations.map_remove_by_value_range(test_bin, 20, 35, aerospike.MAP_RETURN_NONE)]

        scan.add_ops(ops)
        job_id = scan.execute_background()
        wait_for_job_completion(self.as_connection, job_id, job_module=aerospike.JOB_SCAN)

        brs = self.as_connection.batch_read(keys)
        # Sort batch records by user key
        batch_records = sorted(brs.batch_records, key=lambda br: br.key[2])
        for i, br in enumerate(batch_records):
            if i * 3 < 20:
                assert br.record[2]["numbers"] == {1: i, 2: i * 2, 3: i * 3}
            else:
                assert br.record[2]["numbers"] == {1: i, 2: i * 2}

    @pytest.mark.xfail(reason="Scan does not implement .where()")
    def test_background_execute_with_ops_and_preds(self):
        """
        Ensure that Scan.execute_background() applies ops to records that match the predicate.
        """
        test_bin = "St1"
        keys = [(TEST_NS, TEST_SET, i) for i in range(50)]

        scan = self.as_connection.scan(TEST_NS, TEST_SET)
        number_predicate = predicates.equals("number", 3)
        # scan.apply(TEST_UDF_MODULE, TEST_UDF_FUNCTION, [test_bin])

        ops = [operations.append(test_bin, "new_val")]

        scan.add_ops(ops)
        scan.where(number_predicate)
        job_id = scan.execute_background()
        wait_for_job_completion(self.as_connection, job_id, job_module=aerospike.JOB_SCAN)

        _, _, num_5_record = self.as_connection.get((TEST_NS, TEST_SET, 5))
        assert num_5_record[test_bin] == "aerospike"

        _, _, num_3_record = self.as_connection.get((TEST_NS, TEST_SET, 3))
        assert num_3_record[test_bin] == "aerospikenew_val"

        # cleanup
        ops = [operations.write(test_bin, "aerospike")]

        scan.add_ops(ops)
        job_id = scan.execute_background()
        wait_for_job_completion(self.as_connection, job_id, job_module=aerospike.JOB_SCAN)

        validate_records(self.as_connection, keys, lambda rec: rec[test_bin] == "aerospike")

    @pytest.mark.xfail(reason="Scan does not implement .where()")
    def test_background_execute_sindex_predicate(self):
        """
        Ensure that Scan.execute_background() only applies to records matched by
        the specified predicate.
        """
        test_bin = "St3"
        keys = [(TEST_NS, TEST_SET, i) for i in range(50)]
        number_predicate = predicates.equals("number", 5)

        scan = self.as_connection.scan(TEST_NS, TEST_SET)
        scan.where(number_predicate)
        scan.apply(TEST_UDF_MODULE, TEST_UDF_FUNCTION, [test_bin])
        job_id = scan.execute_background()
        wait_for_job_completion(self.as_connection, job_id, job_module=aerospike.JOB_SCAN)

        keys = [(TEST_NS, TEST_SET, i) for i in range(50) if i != 5]
        validate_records(self.as_connection, keys, lambda rec: test_bin not in rec)
        _, _, num_5_record = self.as_connection.get((TEST_NS, TEST_SET, 5))
        assert num_5_record[test_bin] == "aerospike"

    def test_background_execute_with_policy(self):
        """
        Ensure that Scan.execute_background() returns an int like object.
        """
        test_bin = "St5"
        scan = self.as_connection.scan(TEST_NS, TEST_SET)
        scan.apply(TEST_UDF_MODULE, TEST_UDF_FUNCTION, [test_bin])
        res = scan.execute_background({})
        assert isinstance(res, (int, long))

    def test_background_execute_with_policy_kwarg(self):
        """
        Ensure that Scan.execute_background() returns an int like object.
        """
        test_bin = "St6"
        scan = self.as_connection.scan(TEST_NS, TEST_SET)
        scan.apply(TEST_UDF_MODULE, TEST_UDF_FUNCTION, [test_bin])
        res = scan.execute_background(policy={})
        assert isinstance(res, (int, long))

    def test_background_execute_with_invalid_policy_type(self):
        """
        Ensure that Scan.execute_background() returns an int like object.
        """
        test_bin = "St6"
        scan = self.as_connection.scan(TEST_NS, TEST_SET)
        scan.apply(TEST_UDF_MODULE, TEST_UDF_FUNCTION, [test_bin])
        # Policy needs to be a dict. Not a string
        with pytest.raises(exception.ParamError):
            scan.execute_background("Honesty is the best Policy")

    def test_background_execute_with_invalid_offset(self):
        test_bin = "St6"
        scan = self.as_connection.scan(TEST_NS, TEST_SET)
        with pytest.raises(exception.ClientError):
            scan.apply(TEST_UDF_MODULE, TEST_UDF_FUNCTION, [test_bin, (1, 2, 3)])

    @pytest.fixture(scope="function")
    def scan_obj(self):
        scan = self.as_connection.scan(TEST_NS, TEST_SET)
        yield scan

    @pytest.mark.parametrize(
        "ops",
        [
            BASIC_READ_BIN_OPS,
            READ_AND_WRITE_OPS
        ]
    )
    def test_add_read_ops(self, ops, scan_obj):
        scan_obj.add_ops(ops)

        with pytest.raises(exception.ParamError) as excinfo:
            scan_obj.execute_background()
        assert excinfo.value.msg == "Background scan operations must be write-only. Use scan for read-only operations."

    def test_select_bins_then_add_ops_raises_param_error(self, scan_obj):
        scan_obj.select(NON_EXISTENT_BIN_NAME)
        scan_obj.add_ops(WRITE_OPS)
        with pytest.raises(exception.ParamError) as excinfo:
            scan_obj.execute_background()
        assert excinfo.value.msg == "Operations and bin names are mutually exclusive."

    def test_add_ops_then_select_bins_raises_param_error(self, scan_obj):
        scan_obj.add_ops(WRITE_OPS)
        scan_obj.select(NON_EXISTENT_BIN_NAME)
        with pytest.raises(exception.ParamError) as excinfo:
            scan_obj.execute_background()
        assert excinfo.value.msg == "Operations and bin names are mutually exclusive."

    def test_add_ops_then_apply(self, scan_obj):
        scan_obj.add_ops(WRITE_OPS)
        test_bin = "tz"
        scan_obj.apply(TEST_UDF_MODULE, TEST_UDF_FUNCTION, [test_bin])

        with pytest.raises(exception.ParamError) as excinfo:
            scan_obj.execute_background()
        assert excinfo.value.msg == "Cannot combine scan operations with a UDF"

    def test_apply_then_add_ops(self, scan_obj):
        test_bin = "tz"
        scan_obj.apply(TEST_UDF_MODULE, TEST_UDF_FUNCTION, [test_bin])
        scan_obj.add_ops(WRITE_OPS)

        with pytest.raises(exception.ParamError) as excinfo:
            scan_obj.execute_background()
        assert excinfo.value.msg == "Cannot combine scan operations with a UDF"
