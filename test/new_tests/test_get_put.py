# -*- coding: utf-8 -*-

import pytest
from contextlib import contextmanager
from typing import Union

try:
    import cPickle as pickle
except Exception:
    import pickle
from . import test_data

# from collections import OrderedDict
from .test_base_class import TestBaseClass

import aerospike
from aerospike import exception as e
from aerospike_helpers import Vector
import warnings


@contextmanager
def open_as_connection(config):
    """
    Context manager to let us open aerospike connections with
    specified config
    """
    as_connection = TestBaseClass.get_new_connection(config)

    # Connection is setup, so yield it
    yield as_connection

    # close the connection
    as_connection.close()


class SomeClass(object):
    pass


@pytest.mark.usefixtures("as_connection")
# adds cls.connection_config to this class
@pytest.mark.usefixtures("connection_config")
class TestGetPut:
    @pytest.mark.parametrize("_input, _expected", test_data.pos_data)
    def test_pos_get_put_with_key(self, _input, _expected, put_data):
        """
        Invoke get() with a key and not policy's dict.
        """
        put_data(self.as_connection, _input, _expected)
        _, _, bins = self.as_connection.get(_input)
        assert bins == _expected

    def test_pos_get_with_data_missing(self):
        """
        Invoke get with a record which does not exist.
        """
        key = ("test", "demo", "non-existent-key-that-does-not-exist")
        with pytest.raises(e.RecordNotFound):
            self.as_connection.get(key)

    @pytest.mark.skip(reason="byte key not currently handled")
    def test_get_information_using_bytes_key(self):
        record = {"bytes": "are_cool"}
        key = ("test", "demo", b"\x83X\xb5\xde")
        self.as_connection.put(key, record)
        _, _, rec = self.as_connection.get(key)

        assert rec == record
        self.as_connection.remove(key)

    @pytest.mark.parametrize(
        "first_key, second_key",
        [
            (b"\x01\x00\x02", b"\x01\x00\x03"),
            ("a\x00b", "a\x00c"),
        ],
        ids=["bytes", "str"],
    )
    def test_pos_keys_that_differ_after_a_zero_byte(
        self, first_key: Union[bytes, str], second_key: Union[bytes, str]
    ):
        def to_bytes(user_key: Union[bytes, str]) -> bytes:
            if isinstance(user_key, str):
                return user_key.encode()
            return bytes(user_key)

        set_name = "zero_byte_keys"
        keys = [("test", set_name, first_key), ("test", set_name, second_key)]
        for i, key in enumerate(keys):
            self.as_connection.put(key, {"i": i}, policy={"key": aerospike.POLICY_KEY_SEND})
        try:
            records = self.as_connection.query("test", set_name).results()
        finally:
            for key in keys:
                self.as_connection.remove(key)

        returned_keys = {bins["i"]: to_bytes(key[2]) for key, _, bins in records}
        assert returned_keys == {0: to_bytes(first_key), 1: to_bytes(second_key)}

    # CLIENT-5845 test plan: PC-08
    def test_neg_vector_key(self):
        key = ("test", "demo", Vector.of_float32([0.5, 1.5]))
        with pytest.raises(e.ParamError, match="Invalid key type: Vector"):
            self.as_connection.put(key, {"i": 1})

    def test_pos_get_initkey_with_digest(self, put_data):
        """
        Invoke get() for a record having bytestring data.
        """
        key = ("test", "demo", None, bytearray("asd;as[d'as;djk;uyfl", "utf-8"))
        rec = {"name": "john"}

        policy = {"key": aerospike.POLICY_KEY_DIGEST}

        put_data(self.as_connection, key, rec, _policy=policy)

        key, _, bins = self.as_connection.get(key, policy)

        assert bins == {"name": "john"}
        assert key == ("test", "demo", None, bytearray(b"asd;as[d'as;djk;uyfl"))

    @pytest.mark.parametrize(
        "_input, _record, _policy, _expected",
        [
            (("test", "demo", 3), {"name": "name%s" % (str(3)), "age": 3}, aerospike.POLICY_KEY_DIGEST, None),
            (("test", "demo", 3), {"name": "name%s" % (str(3)), "age": 3}, aerospike.POLICY_KEY_SEND, 3),
        ],
    )
    def test_pos_get_with_policy_key_digest(self, _input, _record, _policy, _expected, put_data):
        """
        Invoke get() for a record with POLICY_KEY_DIGEST
        """
        put_data(self.as_connection, _input, _record)

        (key, _, _) = self.as_connection.get(_input, policy={"key": _policy})
        assert key[2] == _expected

    def test_pos_get_initkey_with_policy_send(self, put_data):
        """
        Invoke get() for a record having string data.
        """

        key = ("test", "demo", 1)

        rec = {"name": "john", "age": 1}

        policy = {"key": aerospike.POLICY_KEY_SEND}

        put_data(self.as_connection, key, rec, _policy=policy)

        key, _, bins = self.as_connection.get(key, policy)

        assert bins == {"name": "john", "age": 1}
        assert key == (
            "test",
            "demo",
            1,
            bytearray(b"\xb7\xf4\xb88\x89\xe2\xdag\xdeh>\x1d\xf6\x91\x9a\x1e\xac\xc4F\xc8"),
        )

    def test_pos_get_initkey_with_client_policy_send(self, put_data):
        """
        Invoke get() for a record having string data.
        """

        key = ("test", "demo", 1)

        rec = {"name": "john", "age": 1}

        put_data(self.as_connection, key, rec)

        key, _, bins = self.as_connection.get(key)

        assert bins == {"name": "john", "age": 1}
        assert key == (
            "test",
            "demo",
            None,
            bytearray(b"\xb7\xf4\xb88\x89\xe2\xdag\xdeh>\x1d\xf6\x91\x9a\x1e\xac\xc4F\xc8"),
        )

        config = self.connection_config.copy()
        config["policies"]["read"] = {"key": aerospike.POLICY_KEY_SEND}

        with open_as_connection(config) as client:
            assert client is not None
            assert client.is_connected()

            key = ("test", "demo", 2)
            rec = {"name": "john", "age": 2}

            put_data(client, key, rec)
            key, _, bins = client.get(key)
            assert bins == {"name": "john", "age": 2}
            assert key == ("test", "demo", 2, bytearray(b"\xaejQ_7\xdeJ\xda\xccD\x96\xe2\xda\x1f\xea\x84\x8c:\x92p"))

    # Negative get tests
    def test_neg_get_with_no_parameter(self):
        """
        Invoke get() without any mandatory parameters.
        """
        with pytest.raises(TypeError) as typeError:
            self.as_connection.get()

        assert "argument 'key' (pos 1)" in str(typeError.value)

    def test_neg_get_with_extra_parameter_in_key(self, put_data):
        """
        Invoke get() with extra parameter
        """
        key = ("test", "demo", None, bytearray("asd;as[d'as;djk;uyfl", "utf-8"), 1)
        rec = {"name": "john"}

        policy = {"key": aerospike.POLICY_KEY_DIGEST}
        with pytest.raises(e.ParamError):
            put_data(self.as_connection, key, rec, policy)

    def test_neg_get_with_key_digest(self):
        """
        Invoke get() with a key digest.
        """
        key = ("test", "demo", 1)
        key, _ = self.as_connection.exists(key)

        with pytest.raises((e.ParamError, e.RecordNotFound)) as excinfo:
            key, _, _ = self.as_connection.get((key[0], key[1], None, key[2]))

        if excinfo.value == e.ParamError:
            assert excinfo.value.code == -2
            assert excinfo.value.msg == "digest is invalid. expected a bytearray"
        elif excinfo.value == e.RecordNotFound:
            assert excinfo.value.code == 2

    @pytest.mark.parametrize("key, ex_code, ex_msg", test_data.key_neg)
    def test_neg_get_with_none(self, key, ex_code, ex_msg):
        """
        Invoke get() with None namespace/key in key tuple.
        """
        with pytest.raises(e.ParamError):
            self.as_connection.get(key)

    def test_neg_get_with_invalid_record(self):
        """
        Get a record which does not exist
        """
        key = ("test", "demo", "A PRIMARY KEY WHICH DOES NOT EXIST")
        with pytest.raises(e.RecordNotFound):
            self.as_connection.get(key)

    def test_neg_get_with_non_existent_namespace(self):
        """
        Invoke get() for non-existent namespace.
        """
        key = ("namespace", "demo", 1)

        with pytest.raises(e.NamespaceNotFound):
            key, _, _ = self.as_connection.get(key)

    @pytest.mark.parametrize(
        "_input, _expected",
        [
            (("test", "demo", 1), {"name": "john", "age": 1}),
        ],
    )
    def test_neg_get_remove_key_and_check_get(self, _input, _expected, put_data):
        """
        Invoke get() for a record having string data.
        """
        put_data(self.as_connection, _input, _expected)
        self.as_connection.remove(_input)
        with pytest.raises(e.RecordNotFound) as excinfo:
            _, _, bins = self.as_connection.get(_input)
        assert excinfo.value.code == 2

    def test_neg_get_with_only_key_no_connection(self):
        """
        Invoke get() with a key and not policy's dict no connection
        """
        key = ("test", "demo", 1)
        config = TestBaseClass.get_connection_config()
        client1 = aerospike.client(config)
        client1.close()

        with pytest.raises(e.ClusterError):
            key, _, _ = client1.get(key)

    # Put Tests
    def test_pos_put_with_policy_exists_create_or_replace(self):
        """
        Invoke put() for a record with create or replace policy positive
        If record exists and will be replaced
        """
        key = ("test", "demo", 1)

        rec = {"name": "Smith"}
        meta = {"gen": 2}
        policy = {
            "exists": aerospike.POLICY_EXISTS_CREATE_OR_REPLACE,
            "gen": aerospike.POLICY_GEN_IGNORE,
            "key": aerospike.POLICY_KEY_SEND,
            "ttl": 25000
        }

        assert 0 == self.as_connection.put(key, rec, meta, policy)

        (key, meta, bins) = self.as_connection.get(key)
        assert rec == bins

        rec = {"name": "John"}
        meta = {"gen": 2}
        policy = {
            "exists": aerospike.POLICY_EXISTS_CREATE_OR_REPLACE,
            "gen": aerospike.POLICY_GEN_IGNORE,
            "max_retries": 1,
            "key": aerospike.POLICY_KEY_SEND,
            "ttl": 25000
        }
        assert 0 == self.as_connection.put(key, rec, meta, policy)

        (key, meta, bins) = self.as_connection.get(key)
        assert rec == bins
        self.as_connection.remove(key)

    def test_pos_put_with_policy_exists_ignore_create(self):
        """
        Invoke put() for a record with ignore.
        """
        key = ("test", "demo", 1)

        rec = {"name": "Smith"}
        meta = {"gen": 2}
        policy = {
            "exists": aerospike.POLICY_EXISTS_IGNORE,
            "gen": aerospike.POLICY_GEN_IGNORE,
            "max_retries": 1,
            "key": aerospike.POLICY_KEY_SEND,
            "ttl": 25000
        }
        assert 0 == self.as_connection.put(key, rec, meta, policy)

        (key, meta, bins) = self.as_connection.get(key)
        assert rec == bins
        self.as_connection.remove(key)

    def test_pos_put_with_policy_exists_ignore_update(self):
        """
        Invoke put() for a record with ignore.
        Ignore for an existing records should update without any error
        """
        key = ("test", "demo", 1)

        rec = {"name": "Smith"}
        meta = {"gen": 2}
        policy = {
            "exists": aerospike.POLICY_EXISTS_IGNORE,
            "gen": aerospike.POLICY_GEN_IGNORE,
            "max_retries": 1,
            "key": aerospike.POLICY_KEY_SEND,
            "ttl": 25000
        }
        assert 0 == self.as_connection.put(key, rec, meta, policy)

        (key, meta, bins) = self.as_connection.get(key)
        assert rec == bins

        key = ("test", "demo", 1)

        rec = {"name": "John"}
        meta = {"gen": 2}
        policy = {
            "exists": aerospike.POLICY_EXISTS_IGNORE,
            "gen": aerospike.POLICY_GEN_IGNORE,
            "max_retries": 1,
            "key": aerospike.POLICY_KEY_SEND,
            "ttl": 25000
        }
        assert 0 == self.as_connection.put(key, rec, meta, policy)

        (key, meta, bins) = self.as_connection.get(key)
        assert rec == bins
        self.as_connection.remove(key)

    def test_pos_put_with_policy_replace(self):
        """
        Invoke put() for a record with replace positive.
        """
        key = ("test", "demo", 1)

        rec = {"name": "John"}
        meta = {"gen": 2}
        policy = {
            "gen": aerospike.POLICY_GEN_IGNORE,
            "max_retries": 1,
            "key": aerospike.POLICY_KEY_SEND,
            "ttl": 25000
        }
        assert 0 == self.as_connection.put(key, rec, meta, policy)

        (key, meta, bins) = self.as_connection.get(key)

        assert rec == bins

        rec = {"name": "Smith"}
        meta = {"gen": 2}
        policy = {"exists": aerospike.POLICY_EXISTS_REPLACE, "ttl": 25000}
        assert 0 == self.as_connection.put(key, rec, meta, policy)

        (key, meta, bins) = self.as_connection.get(key)

        assert rec == bins
        self.as_connection.remove(key)

    def test_pos_put_with_policy_exists_update_positive(self):
        """
        Invoke put() for a record with all policies.
        """
        key = ("test", "demo", 1)

        rec = {"name": "John"}
        meta = {"gen": 2}
        policy = {
            "gen": aerospike.POLICY_GEN_IGNORE,
            "max_retries": 1,
            "key": aerospike.POLICY_KEY_SEND,
            "ttl": 25000
        }
        assert 0 == self.as_connection.put(key, rec, meta, policy)

        (key, meta, bins) = self.as_connection.get(key)

        assert rec == bins

        rec = {"name": "Smith"}
        meta = {"gen": 2}
        policy = {"exists": aerospike.POLICY_EXISTS_UPDATE, "ttl": 25000}
        assert 0 == self.as_connection.put(key, rec, meta, policy)
        (key, meta, bins) = self.as_connection.get(key)

        assert rec == bins
        self.as_connection.remove(key)

    def test_pos_put_with_policy_gen_GT(self):
        """
        Invoke put() for a record with generation as GT positive
        """
        key = ("test", "demo", 1)

        rec = {"name": "John"}
        meta = {"gen": 2}
        policy = {"ttl": 25000}
        assert 0 == self.as_connection.put(key, rec, meta, policy)

        (key, meta, bins) = self.as_connection.get(key)

        assert rec == bins
        gen = meta["gen"]
        assert gen == 1
        rec = {"name": "Smith"}
        policy = {"gen": aerospike.POLICY_GEN_GT}
        meta = {"gen": gen + 5}

        self.as_connection.put(key, rec, meta, policy)

        (key, meta, bins) = self.as_connection.get(key)
        assert rec == bins
        self.as_connection.remove(key)

    def test_pos_put_with_policy_gen_ignore(self):
        """
        Invoke put() for a record with generation as gen_ignore
        """
        key = ("test", "demo", 1)

        rec = {"name": "John"}
        meta = {"gen": 2}
        policy = {"ttl": 25000}
        assert 0 == self.as_connection.put(key, rec, meta, policy)

        (key, meta, bins) = self.as_connection.get(key)

        assert rec == bins

        gen = meta["gen"]
        rec = {"name": "Smith"}
        policy = {"gen": aerospike.POLICY_GEN_IGNORE}
        meta = {"gen": gen}

        assert 0 == self.as_connection.put(key, rec, meta, policy)

        (key, meta, bins) = self.as_connection.get(key)
        assert rec == bins
        self.as_connection.remove(key)

    @pytest.mark.parametrize(
        "key, record, meta, policy",
        [
            (("test", "demo", 1), {"name": "john"}, {"gen": True}, {"ttl": 25000}),
            (("test", "demo", 1), {"name": "john"}, {"gen": 3}, {"ttl": True}),
            (("test", "demo", 1), {"name": "john"}, {"gen": True}, {"ttl": True}),
            (
                ("test", "demo", 1),
                {"name": "john"},
                {"gen": True}, {"ttl": aerospike.TTL_NAMESPACE_DEFAULT}
            ),
            (
                ("test", "demo", 1),
                {"name": "john"},
                {"gen": True}, {"ttl": aerospike.TTL_NEVER_EXPIRE}
            ),
        ],
    )
    def test_pos_put_with_metadata_bool(self, key, record, meta, policy, put_data):
        """
        Invoke put() for a record with generation as boolean.
        """
        put_data(self.as_connection, key, record, meta, policy)

        (key, meta, bins) = self.as_connection.get(key)
        assert bins == record
        assert meta["gen"] is not None
        assert meta["ttl"] is not None

    def test_pos_put_user_serializer_no_deserializer(self):
        """
        Invoke put() for float data record with user serializer is
        registered, but deserializer is not registered.
        """
        key = ("test", "demo", "put_user_serializer")

        rec = {"pi": 3.14}

        def serialize_function(val):
            return pickle.dumps(val)

        aerospike.set_serializer(serialize_function)

        res = self.as_connection.put(key, rec, {}, {}, aerospike.SERIALIZER_USER)

        assert res == 0

        _, _, bins = self.as_connection.get(key)

        if self.skip_old_server is False:
            assert bins == {"pi": 3.14}
        else:
            assert bins == {"pi": bytearray(b"F3.1400000000000001\n.")}

        self.as_connection.remove(key)

    # put negative
    def test_neg_put_with_no_parameters(self):
        """
        Invoke put() without any parameters.
        """
        with pytest.raises(TypeError) as typeError:
            self.as_connection.put()

        assert "argument 'key' (pos 1)" in str(typeError.value)

    def test_neg_put_without_record(self):
        """
        Invoke put() without any record data.
        """
        key = ("test", "demo", 1)

        with pytest.raises(TypeError) as typeError:
            self.as_connection.put(key)

        assert "argument 'bins' (pos 2)" in str(typeError.value)

    @pytest.mark.parametrize("key, ex_code, ex_msg", test_data.key_neg)
    def test_neg_put_with_none(self, key, ex_code, ex_msg, record={}):
        """
        Invoke put() with invalid data
        """

        with pytest.raises(e.ParamError):
            self.as_connection.put(key, record)

    @pytest.mark.parametrize(
        "key, ex_code, ex_msg, record",
        [
            (("test", "demo", None), -2, "either key or digest is required", {"name": "John"}),
        ],
    )
    def test_neg_put_with_invalid_record(self, key, ex_code, ex_msg, record):
        """
        Invoke put() with invalid data
        """

        with pytest.raises(e.ParamError):
            self.as_connection.put(key, record)

    @pytest.mark.parametrize(
        "key, record, exception_code",
        [
            # Non-existing NS & Set
            (("demo", "test", 1), {"a": ["!@#!#$%#", bytearray("ASD@#$AR#$@#ERQ#", "utf-8")]}, 20),
            # Non-existing Namespace
            (("test1", "demo", 1), {"i": "asdadasd"}, 20),
        ],
    )
    def test_neg_put_with_wrong_ns_and_set(self, key, record, exception_code):
        """
        Invoke put() with non-existent data
        """
        with pytest.raises(e.NamespaceNotFound):
            self.as_connection.put(key, record)

    def test_neg_put_with_policy_gen_EQ_less(self):
        """
        Invoke put() for a record with generation as EQ less
        """
        key = ("test", "demo", "policy_gen_EQ_key")

        rec = {"name": "John"}
        meta = {"gen": 2}
        policy = {"ttl": 25000}
        assert 0 == self.as_connection.put(key, rec, meta, policy)

        (key, meta, bins) = self.as_connection.get(key)

        assert {"name": "John"} == bins
        rec = {"name": "Smith"}
        policy = {"gen": aerospike.POLICY_GEN_EQ}
        meta = {"gen": 10}

        with pytest.raises(e.RecordGenerationError):
            self.as_connection.put(key, rec, meta, policy)

        (key, meta, bins) = self.as_connection.get(key)
        assert {"name": "John"} == bins

        self.as_connection.remove(key)

    def test_neg_put_with_policy_gen_EQ_more(self):
        """
        Invoke put() for a record with generation as EQ less
        """
        key = ("test", "demo", "policy_gen_EQ_more_key")

        rec = {"name": "John"}
        meta = {"gen": 10}
        assert 0 == self.as_connection.put(key, rec, meta, policy={"ttl": 25000})

        (key, meta, bins) = self.as_connection.get(key)

        assert {"name": "John"} == bins
        rec = {"name": "Smith"}
        policy = {"gen": aerospike.POLICY_GEN_EQ}
        meta = {"gen": 4}

        with pytest.raises(e.RecordGenerationError):
            self.as_connection.put(key, rec, meta, policy)

        (key, meta, bins) = self.as_connection.get(key)
        assert {"name": "John"} == bins

        self.as_connection.remove(key)

    def test_neg_put_with_policy_exists_create(self):
        """
        Invoke put() for a record with all policies.
        """
        key = ("test", "demo", 1)

        rec = {"name": "John"}
        meta = {"gen": 2}
        policy = {
            "gen": aerospike.POLICY_GEN_IGNORE,
            "max_retries": 1,
            "key": aerospike.POLICY_KEY_SEND,
            "ttl": 25000
        }
        assert 0 == self.as_connection.put(key, rec, meta, policy)

        (key, meta, bins) = self.as_connection.get(key)

        assert {"name": "John"} == bins

        rec = {"name": "Smith"}
        policy = {"exists": aerospike.POLICY_EXISTS_CREATE}
        meta = {"gen": 2}

        with pytest.raises(e.RecordExistsError):
            self.as_connection.put(key, rec, meta, policy)

        (key, meta, bins) = self.as_connection.get(key)
        assert {"name": "John"} == bins

        self.as_connection.remove(key)

    def test_neg_put_with_policy_exists_replace_negative(self):
        """
        Invoke put() for a record with replace policy negative.
        """
        key = ("test", "demo", 1)

        rec = {"name": "John"}
        meta = {"gen": 2}
        policy = {
            "exists": aerospike.POLICY_EXISTS_REPLACE,
            "gen": aerospike.POLICY_GEN_IGNORE,
            "max_retries": 1,
            "key": aerospike.POLICY_KEY_SEND,
            "ttl": 25000
        }
        with pytest.raises(e.RecordNotFound):
            assert 0 == self.as_connection.put(key, rec, meta, policy)

    def test_neg_put_with_policy_replace(self):
        """
        Invoke put() for a record with replace positive.
        """
        key = ("test", "demo", 1)

        rec = {"name": "Smith"}
        meta = {"gen": 2}
        policy = {"exists": aerospike.POLICY_EXISTS_REPLACE, "ttl": 25000}

        with pytest.raises(e.RecordNotFound):
            self.as_connection.put(key, rec, meta, policy)

    def test_neg_put_with_policy_exists_update_negative(self):
        """
        Invoke put() for a record with update policy negative.
        """
        key = ("test", "demo", 1)

        rec = {"name": "John"}
        meta = {"gen": 2}
        policy = {
            "exists": aerospike.POLICY_EXISTS_UPDATE,
            "gen": aerospike.POLICY_GEN_IGNORE,
            "max_retries": 1,
            "key": aerospike.POLICY_KEY_SEND,
            "ttl": 25000
        }
        with pytest.raises(e.RecordNotFound) as excinfo:
            assert 0 == self.as_connection.put(key, rec, meta, policy)
            assert excinfo.value.code == 2
            assert excinfo.value.msg == "AEROSPIKE_ERR_RECORD_NOT_FOUND"

    def test_neg_put_with_policy_gen_GT_lesser(self):
        """
        Invoke put() for a record with generation as GT lesser
        """
        key = ("test", "demo", 1)

        rec = {"name": "John"}
        meta = {"gen": 2}
        assert 0 == self.as_connection.put(key, rec, meta, policy={"ttl": 25000})

        (key, meta, bins) = self.as_connection.get(key)

        assert {"name": "John"} == bins
        gen = meta["gen"]
        rec = {"name": "Smith"}
        policy = {"gen": aerospike.POLICY_GEN_GT}
        meta = {"gen": gen}

        with pytest.raises(e.RecordGenerationError) as excinfo:
            self.as_connection.put(key, rec, meta, policy)
        assert excinfo.value.code == 3

        if (TestBaseClass.major_ver, TestBaseClass.minor_ver, TestBaseClass.patch_ver) < (8, 2, 0):
            assert "AEROSPIKE_ERR_RECORD_GENERATION" in excinfo.value.msg

        (key, meta, bins) = self.as_connection.get(key)
        assert {"name": "John"} == bins
        self.as_connection.remove(key)

    def test_neg_put_with_string_record_without_connection(self):
        """
        Invoke put() for a record with string data without connection
        """
        config = TestBaseClass.get_connection_config()
        client1 = aerospike.client(config)
        client1.close()

        key = ("test", "demo", 1)

        bins = {"name": "John"}

        with pytest.raises(e.ClusterError) as excinfo:
            client1.put(key, bins)
        assert excinfo.value.code == 11

    @pytest.mark.parametrize(
        "key, record, meta, policy, ex_code, ex_msg",
        [
            (
                ("test", "demo", 1),
                {"name": "john"},
                {"gen": "wrong"},
                None,
                -2,
                "Generation should be an int or long",
            ),
            (
                ("test", "demo", 1),
                {"name": "john"},
                {"gen": 3},
                {"ttl": "25000"},
                -2,
                "TTL should be an int or long",
            ),
            (
                ("test", "demo", 1),
                {"name": "john"},
                {"gen": 3},
                {"total_timeout": 0.5, "ttl": 25000},
                -2,
                "timeout is invalid",
            ),
            (
                ("test", "demo", 1),
                {"name": "john"},  # Policy as string
                {"gen": 3},
                "Policy",
                -2,
                "policy must be a dict",
            ),
            (
                ("test", "demo", 1),
                {"i": 13},  # Meta as string
                "OK",
                None,
                -2,
                "meta must be a dict",
            ),
            (
                ("test", "demo", 1),
                {"i": 13},  # Meta as string
                1234,
                None,
                -2,
                "meta must be a dict",
            ),
        ],
    )
    def test_neg_put_with_invalid_metadata(self, key, record, meta, policy, ex_code, ex_msg, put_data):
        """
        Invoke put() for a record with generation as string
        """
        with pytest.raises(e.ParamError):
            put_data(self.as_connection, key, record, meta, policy)
        #     # self.as_connection.remove(key)
        # except e.ParamError as exception:
        #     assert exception.code == ex_code
        #     assert exception.msg == ex_msg

    # put edge cases
    def test_edge_put_record_with_bin_name_exceeding_max_limit(self):
        """
        Invoke put() with bin name exceeding the max limit of bin name.
        """
        key = ("test", "demo", "put_rec")
        put_record = {"a" * 50: "unimportant"}

        with pytest.raises(e.BinNameError) as excinfo:
            self.as_connection.put(key, put_record)
        assert excinfo.value.msg == "A bin name should not exceed 15 characters limit"

    def test_edge_put_with_integer_greater_than_maxisze(self):
        """
        Invoke put() for a record with integer greater than max size
        """
        key = ("test", "demo", 1)

        bins = {"no": 111111111111111111111111111111111111111111111}

        with pytest.raises((e.ParamError, SystemError)) as excinfo:
            assert 0 == self.as_connection.put(key, bins)
        if excinfo.type == e.ParamError:
            assert excinfo.value.code == -2
            assert excinfo.value.msg == "integer value exceeds sys.maxsize"

    def test_edge_put_with_key_as_an_integer_greater_than_maxsize(self):
        """
        Invoke put() for a record with integer greater than max size
        """
        key = ("test", "demo", 1111111111111111111111111111111111)

        bins = {"no": 11}

        with pytest.raises(e.ParamError):
            assert 0 == self.as_connection.put(key, bins)

    def test_unhashable_type_with_put_get(self):
        """
        Invoke put() with bytes which used to be read as bytearray off server
        causing an unhashable key error on read. Now server byte blobs are read as bytes.
        """
        key = ("test", "demo", 123)

        bins = {"bin1": b"abc", "bin2": {b"abc": 1}}

        try:
            assert 0 == self.as_connection.put(key, bins)
            res = self.as_connection.get(key)
            bin2 = res[2]["bin2"]
            assert bin2[b"abc"]
        except Exception as e:
            raise (e)
        finally:
            self.as_connection.remove(key)

    def test_null_bin_with_put_get(self):
        """
        Invoke put() with null bin and verify record is deleted.
        """
        key = ("test", "demo", 123)

        bin = {"bin1": "abc"}
        null_bin = {"bin1": aerospike.null()}

        assert 0 == self.as_connection.put(key, bin)
        res = self.as_connection.get(key)
        bin1 = res[2]["bin1"]
        assert bin1 == "abc"

        assert 0 == self.as_connection.put(key, null_bin)
        with pytest.raises(e.RecordNotFound):
            res = self.as_connection.get(key)

    def test_put_int_greater_than_32_bits(self):
        # This tests the Python client implementation on Windows
        # It makes sure that we can insert integers larger than 32 bits in Windows
        key = ("test", "demo", 123)
        self.as_connection.put(key, {"a": 2**32})
        # and that we can also retrieve integers larger than 32 bits
        _, _, bins = self.as_connection.get(key)
        assert bins["a"] == 2**32

        # Cleanup
        self.as_connection.remove(key)

    def test_put_invalid_type(self):
        key = ("test", "demo", 123)
        with pytest.raises(e.ClientError) as excinfo:
            self.as_connection.put(key, {"a": aerospike.CDTInfinite()})
        assert excinfo.value.msg == "Invalid value type: 14"
