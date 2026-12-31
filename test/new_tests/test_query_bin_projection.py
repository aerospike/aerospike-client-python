import pytest
from .conftest import BIN_NAME, BASIC_READ_BIN_OPS, READ_AND_WRITE_OPS, NON_EXISTENT_BIN_NAME, WRITE_OPS, MAP_BIN_NAME, expected_number_bin_values
import aerospike
from aerospike_helpers.operations import map_operations
from aerospike import Query
from aerospike import exception as e
from .test_base_class import TestBaseClass
from contextlib import nullcontext


class TestQueryBinProjection:
    pytestmark = [
        pytest.mark.parametrize(
            "query",
            [
                aerospike.Client.scan,
                aerospike.Client.query
            ],
            indirect=True
        ),
        pytest.mark.parametrize(
            "insert_records",
            [{"record_count": 500, "make_set_unique": False}],
            indirect=True
        )
    ]

    def test_query_foreach(self, query):
        bin_values = set()
        def callback(record):
            bin_values.add(record[2][BIN_NAME])

        query.add_ops(BASIC_READ_BIN_OPS)
        query.foreach(callback)

        assert bin_values == expected_number_bin_values

    def test_query_results(self, query):
        query.add_ops(BASIC_READ_BIN_OPS)
        records = query.results()

        bin_values = [record[2][BIN_NAME] for record in records]
        assert len(bin_values) == len(set(bin_values)) and set(bin_values) == expected_number_bin_values

    MAP_GET_BY_KEY_OP = [
        map_operations.map_get_by_key(MAP_BIN_NAME, "a", aerospike.MAP_RETURN_VALUE)
    ]

    @pytest.fixture()
    def client_should_fail_if_server_version_less_than_8_1_2(self, as_connection, request):
        # For bin projection, the server can convert complex (e.g map) read operations into a regular bin read
        # Since the server doesn't fail, the client has to check the server version and raise an error on its end.
        if (TestBaseClass.major_ver, TestBaseClass.minor_ver, TestBaseClass.patch_ver) >= (8, 1, 2):
            yield nullcontext()
        else:
            yield pytest.raises(e.ParamError)

    def test_query_nested_results(self, query, client_should_fail_if_server_version_less_than_8_1_2):
        query.add_ops(self.MAP_GET_BY_KEY_OP)
        with client_should_fail_if_server_version_less_than_8_1_2:
            records = query.results()

            bin_values = [record[2][MAP_BIN_NAME] for record in records]
            assert len(bin_values) == len(set(bin_values)) and set(bin_values) == expected_number_bin_values

    # Negative tests

    def noop_callback(record):
        pass

    @pytest.mark.parametrize(
        "api_method, args",
        [
            ("results", []),
            ("foreach", [noop_callback])
        ]
    )
    @pytest.mark.parametrize(
        "ops",
        [
            READ_AND_WRITE_OPS,
            WRITE_OPS
        ]
    )
    def test_add_write_ops_in_foreground_query(self, query, api_method, args, ops):
        query.add_ops(ops)
        with pytest.raises(e.ParamError) as excinfo:
            getattr(query, api_method)(*args)
        cls_name: str = query.__class__.__name__
        assert excinfo.value.msg == f"{cls_name} operations must be read-only. Use background {cls_name.lower()} for write-only operations."

    # The following 2 test cases should work for any server version. Not just 8.1.2

    @pytest.mark.parametrize(
        "api_method, args",
        [
            ("results", []),
            ("foreach", [noop_callback])
        ]
    )
    def test_select_bins_then_add_ops_raises_param_error(self, query, api_method, args):
        query.select(NON_EXISTENT_BIN_NAME)
        query.add_ops(BASIC_READ_BIN_OPS)
        with pytest.raises(e.ParamError) as excinfo:
            getattr(query, api_method)(*args)
        assert excinfo.value.msg == "Operations and bin names are mutually exclusive."

    @pytest.mark.parametrize(
        "api_method, args",
        [
            ("results", []),
            ("foreach", [noop_callback])
        ]
    )
    def test_add_ops_then_select_bins_raises_param_error(self, query, api_method, args):
        query.add_ops(BASIC_READ_BIN_OPS)
        query.select(NON_EXISTENT_BIN_NAME)
        with pytest.raises(e.ParamError) as excinfo:
            getattr(query, api_method)(*args)
        assert excinfo.value.msg == "Operations and bin names are mutually exclusive."

    def test_add_ops_invalid_args(self, query):
        with pytest.raises(TypeError):
            query.add_ops()
