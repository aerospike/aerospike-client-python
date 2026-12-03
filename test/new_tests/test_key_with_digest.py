import pytest

import aerospike
from aerospike import exception as e

from .conftest import TEST_NS

# A set of its own, so a query sees only this test's records.
TEST_SET = "key_with_digest"
USER_KEY = "key-with-digest"
BINS = {"bin": 1}


def placed_digest():
    # A digest that isn't the hash of the key: an application that places its
    # own records (e.g. by a slot it computes) sends one like this.
    digest = aerospike.calc_digest(TEST_NS, TEST_SET, USER_KEY)
    digest[0] ^= 0xFF
    digest[1] ^= 0x0F
    return digest


@pytest.mark.usefixtures("as_connection")
class TestKeyWithDigest:
    @pytest.fixture(autouse=True)
    def setup(self):
        self.digest = placed_digest()
        self.key = (TEST_NS, TEST_SET, USER_KEY, self.digest)

        yield

        for key in (self.key, (TEST_NS, TEST_SET, USER_KEY)):
            try:
                self.as_connection.remove(key)
            except e.RecordNotFound:
                pass

    def test_key_and_digest_locates_the_record_by_the_digest(self):
        self.as_connection.put(self.key, BINS, policy={"key": aerospike.POLICY_KEY_SEND})

        (key, _, bins) = self.as_connection.get((TEST_NS, TEST_SET, None, self.digest))

        assert bins == BINS
        assert key[3] == self.digest

        with pytest.raises(e.RecordNotFound):
            self.as_connection.get((TEST_NS, TEST_SET, USER_KEY))

    def test_key_and_digest_stores_the_user_key(self):
        self.as_connection.put(self.key, BINS, policy={"key": aerospike.POLICY_KEY_SEND})

        records = self.as_connection.query(TEST_NS, TEST_SET).results()

        assert [(r[0][2], r[0][3]) for r in records] == [(USER_KEY, self.digest)]

    def test_key_and_digest_in_a_dict_key(self):
        self.as_connection.put(
            {"ns": TEST_NS, "set": TEST_SET, "key": USER_KEY, "digest": self.digest},
            BINS,
        )

        (_, _, bins) = self.as_connection.get((TEST_NS, TEST_SET, None, self.digest))

        assert bins == BINS

    def test_returned_key_tuple_round_trips(self):
        self.as_connection.put(self.key, BINS, policy={"key": aerospike.POLICY_KEY_SEND})

        (key, _, _) = self.as_connection.get(self.key)
        (_, _, bins) = self.as_connection.get(key)

        assert bins == BINS

    def test_key_with_none_digest_hashes_the_key(self):
        self.as_connection.put((TEST_NS, TEST_SET, USER_KEY, None), BINS)

        (key, _, _) = self.as_connection.get((TEST_NS, TEST_SET, USER_KEY))

        assert key[3] == aerospike.calc_digest(TEST_NS, TEST_SET, USER_KEY)

    @pytest.mark.parametrize(
        "digest",
        (b"\x00" * 20, "x" * 20, bytearray(19), bytearray(21)),
        ids=["bytes", "str", "short", "long"],
    )
    def test_key_with_invalid_digest_is_refused(self, digest):
        with pytest.raises(e.ParamError):
            self.as_connection.put((TEST_NS, TEST_SET, USER_KEY, digest), BINS)
