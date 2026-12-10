##########################################################################
# Copyright 2013-2021 Aerospike, Inc.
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
"""
The expressions base module provide expressions for:

* declaring variables, using variables, and control-flow
* comparison operators
* applying logical operators to one or more 'boolean expressions'
* returning the value of (in-memory) record metadata
* returning the value from storage, such as bin data or the record's key

"""

# from __future__ import annotations
from typing import Union, Any
import aerospike
from aerospike_helpers.expressions.resources import _GenericExpr
from aerospike_helpers.expressions.resources import _BaseExpr
from aerospike_helpers.expressions.resources import _ExprOp
from aerospike_helpers.expressions.resources import ResultType
from aerospike_helpers.expressions.resources import _Keys
from aerospike_helpers.cdt_ctx import _cdt_ctx

TypeComparisonArg = Union[_BaseExpr, Any]
TypeGeo = Union[_BaseExpr, aerospike.GeoJSON]


###################
# Value Expressions
###################

class Val(_BaseExpr):
    """
    Create an expression that returns a value.
    """

    _op = _ExprOp._AS_EXP_CODE_AS_VAL

    def __init__(self, value: Any):
        """:return: (value)
        """
        self._fixed = {_Keys.VALUE_KEY: value}
        super().__init__()


class Unknown(_BaseExpr):
    """Create an 'Unknown' expression, which allows an operation expression
    ('read expression' or 'write expression') to be aborted.

    This expression returns a special 'unknown' trilean value which, when
    returned by an operation expression, will result in an error code 26
    :class:`~aerospike.exception.OpNotApplicable`. These failures can be ignored with the policy flags
    :class:`aerospike.EXP_READ_EVAL_NO_FAIL` for read expressions and
    :class:`aerospike.EXP_WRITE_EVAL_NO_FAIL` for write expressions.

    This expression is only useful from a
    :class:`~aerospike_helpers.expressions.base.Cond` conditional expression within
    an operation expression, and should be avoided in filter-expressions, where
    it might trigger an undesired move into the storage-data phase.

    If a test-expression within the ``Cond`` yields the special 'unknown' trilean
    value, then the ``Cond`` will also immediately yield the 'unknown' value and
    further test-expressions will not be evaluated.

    Note that this special 'unknown' trilean value is the same value returned
    by any failed expression.
    """

    _op = _ExprOp.UNKNOWN

    def __init__(self):
        """:return: (unknown value)

        Example:

        .. testcode::

            from aerospike_helpers.expressions.arithmetic import Add

            # Declare variable for balance bin
            exp.Let(exp.Def("bal", exp.IntBin("balance")),
                # If IntBin("balance") >= 50, get "balance" + 50.
                exp.Cond(
                    exp.GE(exp.Var("bal"), 50),
                        Add(exp.Var("bal"), 50),
                    # Otherwise, fail the expression via Unknown().
                    exp.Unknown()
                )
            )
        """
        super().__init__()


########################
# Record Key Expressions
########################


class _Key(_BaseExpr):
    _op = _ExprOp.REC_KEY


class KeyInt(_Key):
    """Create an expression that returns the key as an integer. Returns the unknown-value if
    the key is not an integer.
    """

    _rt = ResultType.INTEGER

    def __init__(self):
        """:return: (integer value): Integer value of the key if the key is an integer.

        Example:

        .. testcode::

            # Integer record key >= 10000.
            expr = exp.GE(exp.KeyInt(), 10000).compile()
        """
        super().__init__()


class KeyStr(_Key):
    """Create an expression that returns the key as a string. Returns the unknown-value if
    the key is not a string.
    """

    _rt = ResultType.STRING

    def __init__(self):
        """:return: (string value): string value of the key if the key is an string.

        Example:

        .. testcode::

            # string record key == "aaa".
            expr = exp.Eq(exp.KeyStr(), "aaa").compile()
        """
        super().__init__()


class KeyBlob(_Key):
    """Create an expression that returns the key as a blob. Returns the unknown-value if
    the key is not a blob.
    """

    _rt = ResultType.BLOB

    def __init__(self):
        """:return: (blob value): Blob value of the key if the key is a blob.

        Example:

        .. testcode::

            # blob record key <= bytearray([0x65, 0x65]).
            expr = exp.GE(exp.KeyBlob(), bytearray([0x65, 0x65])).compile()
        """
        super().__init__()


class KeyExists(_BaseExpr):
    """Create an expression that returns if the primary key is stored in the record storage
    data as a boolean expression. This would occur on record write, when write policies set the `key` field to
    :class:`aerospike.POLICY_KEY_SEND`.
    """

    _op = _ExprOp.META_KEY_EXISTS
    _rt = ResultType.BOOLEAN

    def __init__(self):
        """:return: (boolean value): True if the record has a stored key, false otherwise.

        Example:

        .. testcode::

            # Key exists in record meta data.
            expr = exp.KeyExists().compile()
        """
        super().__init__()


#################
# Bin Expressions
#################


class BoolBin(_BaseExpr):
    """Create an expression that returns a bin as a boolean. Returns the unknown-value
    if the bin is not a boolean.
    """

    _op = _ExprOp.BIN
    _rt = ResultType.BOOLEAN

    def __init__(self, bin: str):
        """Args:
            bin (str): Bin name.

        :return: (boolean bin)

        Example:

        .. testcode::

            # Boolean bin "a" is True.
            expr = exp.BoolBin("a").compile()
        """
        self._fixed = {_Keys.BIN_KEY: bin}


class IntBin(_BaseExpr):
    """Create an expression that returns a bin as an integer. Returns the unknown-value
    if the bin is not an integer.
    """

    _op = _ExprOp.BIN
    _rt = ResultType.INTEGER

    def __init__(self, bin: str):
        """Args:
            bin (str): Bin name.

        :return: (integer bin)

        Example:

        .. testcode::

            # Integer bin "a" == 200.
            expr = exp.Eq(exp.IntBin("a"), 200).compile()
        """
        self._fixed = {_Keys.BIN_KEY: bin}


class StrBin(_BaseExpr):
    """Create an expression that returns a bin as a string. Returns the unknown-value
    if the bin is not a string.
    """

    _op = _ExprOp.BIN
    _rt = ResultType.STRING

    def __init__(self, bin: str):
        """Args:
            bin (str): Bin name.

        :return: (string bin)

        Example:

        .. testcode::

            # String bin "a" == "xyz".
            expr = exp.Eq(exp.StrBin("a"), "xyz").compile()
        """
        self._fixed = {_Keys.BIN_KEY: bin}


class FloatBin(_BaseExpr):
    """Create an expression that returns a bin as a float. Returns the unknown-value
    if the bin is not a float.
    """

    _op = _ExprOp.BIN
    _rt = ResultType.FLOAT

    def __init__(self, bin: str):
        """Args:
            bin (str): Bin name.

        :return: (float bin)

        Example:

        .. testcode::

            # Float bin "a" > 2.71.
            expr = exp.GT(exp.FloatBin("a"), 2.71).compile()
        """
        self._fixed = {_Keys.BIN_KEY: bin}


class BlobBin(_BaseExpr):
    """Create an expression that returns a bin as a blob. Returns the unknown-value
    if the bin is not a blob.
    """

    _op = _ExprOp.BIN
    _rt = ResultType.BLOB

    def __init__(self, bin: str):
        """Args:
            bin (str): Bin name.

        :return: (blob bin)

        Example:

        .. testcode::

            #. Blob bin "a" == bytearray([0x65, 0x65])
            expr = exp.Eq(exp.BlobBin("a"), bytearray([0x65, 0x65])).compile()
        """
        self._fixed = {_Keys.BIN_KEY: bin}


class GeoBin(_BaseExpr):
    """Create an expression that returns a bin as a GeoJSON. Returns the unknown-value
    if the bin is not a GeoJSON.
    """

    _op = _ExprOp.BIN
    _rt = ResultType.GEOJSON

    def __init__(self, bin: str):
        """Args:
            bin (str): Bin name.

        :return: (GeoJSON bin)

        Example:

        .. testcode::

            #GeoJSON bin "a" contained by GeoJSON bin "b".
            expr = exp.CmpGeo(exp.GeoBin("a"), exp.GeoBin("b")).compile()
        """
        self._fixed = {_Keys.BIN_KEY: bin}


class ListBin(_BaseExpr):
    """Create an expression that returns a bin as a list. Returns the unknown-value
    if the bin is not a list.
    """

    _op = _ExprOp.BIN
    _rt = ResultType.LIST

    def __init__(self, bin: str):
        """Args:
            bin (str): Bin name.

        :return: (list bin)

        Example:

        .. testcode::

            from aerospike_helpers.expressions import list as list_exprs

            # Check that list bin "listBin" contains at least one item with value 42.
            list42Count = list_exprs.ListGetByValue(
                ctx=None,
                return_type=aerospike.LIST_RETURN_COUNT,
                value=42,
                bin=exp.ListBin("listBin")
            )
            expr = exp.GT(list42Count, 0).compile()
        """
        self._fixed = {_Keys.BIN_KEY: bin}


class MapBin(_BaseExpr):
    """Create an expression that returns a bin as a map. Returns the unknown-value
    if the bin is not a map.
    """

    _op = _ExprOp.BIN
    _rt = ResultType.MAP

    def __init__(self, bin: str):
        """Args:
            bin (str): Bin name.

        :return: (map bin)

        Example:

        .. testcode::

            from aerospike_helpers.expressions import map as map_exprs

            # Map bin "a" size > 7.
            expr = exp.GT(map_exprs.MapSize(None, exp.MapBin("a")), 7).compile()
        """
        self._fixed = {_Keys.BIN_KEY: bin}


class HLLBin(_BaseExpr):
    """Create an expression that returns a bin as a HyperLogLog. Returns the unknown-value
    if the bin is not a HyperLogLog.
    """

    _op = _ExprOp.BIN
    _rt = ResultType.HLL

    def __init__(self, bin: str):
        """Args:
            bin (str): Bin name.

        :return: (HyperLogLog bin)

        Example:

        .. testcode::

            # Does HLL bin "a" have a hll_count > 1000000.
            from aerospike_helpers.expressions import hll
            count = hll.HLLGetCount(hll.HLLBin("a"))
            expr = exp.GT(count, 1000000).compile()
        """
        self._fixed = {_Keys.BIN_KEY: bin}


class VectorBin(_BaseExpr):
    """Create an expression that returns a bin as a Vector. Returns the unknown-value
    if the bin is not a Vector.
    """

    _op = _ExprOp.BIN
    _rt = ResultType.VECTOR

    def __init__(self, bin: str):
        """Args:
            bin (str): Bin name.

        :return: (Vector bin)

        Example:

        .. testcode::

            # Bin "embedding" is a Vector.
            from aerospike_helpers.expressions import VectorBin
            embedding = VectorBin("embedding")
        """
        self._fixed = {_Keys.BIN_KEY: bin}


class BinExists(_BaseExpr):
    """Create an expression that returns True if bin exists."""

    _op = _ExprOp.BIN_EXISTS
    _rt = ResultType.BOOLEAN

    def __init__(self, bin: str):
        """Args:
            bin (str): bin name.

        :return: (boolean value): True if bin exists, False otherwise.

        Example:

        .. testcode::

            #Bin "a" exists in record.
            expr = exp.BinExists("a").compile()
        """
        self._fixed = {_Keys.BIN_KEY: bin}


class BinType(_BaseExpr):
    """Create an expression that returns the type of a bin
    as one of the aerospike :ref:`bin types <aerospike_bin_types>`
    """

    _op = _ExprOp.BIN_TYPE
    _rt = ResultType.INTEGER

    def __init__(self, bin: str):
        """Args:
            bin (str): bin name.

        :return: (integer value): returns the bin type.

        Example:

        .. testcode::

            # bin "a" == type string.
            expr = exp.Eq(exp.BinType("a"), aerospike.AS_BYTES_STRING).compile()
        """
        self._fixed = {_Keys.BIN_KEY: bin}


####################
# Record Expressions
####################


class SetName(_BaseExpr):
    """Create an expression that returns record set name string.
    This expression usually evaluates quickly because record
    meta data is cached in memory.
    """

    _op = _ExprOp.META_SET_NAME
    _rt = ResultType.STRING

    def __init__(self):
        """:return: (string value): Name of the set this record belongs to.

        Example:

        .. testcode::

            # Record set name == "myset".
            expr = exp.Eq(exp.SetName(), "myset").compile()
        """
        super().__init__()


class DeviceSize(_BaseExpr):
    """
    .. deprecated:: 17.2.0 :py:class:`RecordSize` should be used instead.

    Create an expression that returns record size on disk. If server storage-engine is
    memory, then zero is returned. This expression usually evaluates quickly
    because record meta data is cached in memory.

    This expression should only be used for server versions less than 7.0. Use
    :py:class:`RecordSize` for server version 7.0+.
    """

    _op = _ExprOp.META_DEVICE_SIZE
    _rt = ResultType.INTEGER

    def __init__(self):
        """:return: (integer value): Uncompressed storage size of the record.

        Example:

        .. testcode::

            # Record device size >= 100 KB.
            expr = exp.GE(exp.DeviceSize(), 100 * 1024).compile()
        """
        super().__init__()


class MemorySize(_BaseExpr):
    """
    .. deprecated:: 17.2.0 :py:class:`RecordSize` should be used instead.

    Returns the records memory size in bytes as an integer when either the namespace
    is configured data-in-memory true or storage-engine memory, otherwise returns 0.

    Requires server version between 5.3 inclusive and 7.0 exclusive.
    Use :py:class:`RecordSize` for server version 7.0+.
    """

    _op = _ExprOp.META_MEMORY_SIZE
    _rt = ResultType.INTEGER

    def __init__(self):
        """:return: (integer value)
        """
        super().__init__()


class RecordSize(_BaseExpr):
    """
    Create expression that returns the record size. This expression usually evaluates
    quickly because record meta data is cached in memory.

    Requires server version 7.0+. This expression replaces :py:class:`DeviceSize()` and
    :py:class:`MemorySize()`.
    """
    _op = _ExprOp.META_RECORD_SIZE
    _rt = ResultType.INTEGER

    def __init__(self):
        """
        :return: (integer value) Record size in bytes
        """
        super().__init__()


class LastUpdateTime(_BaseExpr):
    """Create an expression that the returns record last update time expressed as 64 bit
    integer nanoseconds since 1970-01-01 epoch.
    """

    _op = _ExprOp.META_LAST_UPDATE_TIME
    _rt = ResultType.INTEGER

    def __init__(self):
        """:return: (integer value): When the record was last updated.

        Example:

        .. testcode::

            # Record last update time >= 2020-01-15.
            expr = exp.GE(exp.LastUpdateTime(), 1577836800).compile()
        """
        super().__init__()


class SinceUpdateTime(_BaseExpr):
    """Create an expression that returns milliseconds since the record was last updated.
    This expression usually evaluates quickly because record meta data is cached in memory.
    """

    _op = _ExprOp.META_SINCE_UPDATE_TIME
    _rt = ResultType.INTEGER

    def __init__(self):
        """:return: (integer value): Number of milliseconds since last updated.

        Example:

        .. testcode::

            # Record last updated more than 2 hours ago.
            expr = exp.GT(exp.SinceUpdateTime(), 2 * 60 * 60 * 1000).compile()
        """
        super().__init__()


class VoidTime(_BaseExpr):
    """Create an expression that returns record expiration time expressed as 64 bit
    integer nanoseconds since 1970-01-01 epoch.
    """

    _op = _ExprOp.META_VOID_TIME
    _rt = ResultType.INTEGER

    def __init__(self):
        """:return: (integer value): Expiration time in nanoseconds since 1970-01-01.

        Example:

        .. testcode::

            # Record expires on 2021-01-01.
            expr = exp.And(
                    exp.GE(exp.VoidTime(), 1609459200),
                    exp.LT(exp.VoidTime(), 1609545600)).compile()
        """
        super().__init__()


class TTL(_BaseExpr):
    """Create an expression that returns record expiration time (time to live) in integer
    seconds.
    """

    _op = _ExprOp.META_TTL
    _rt = ResultType.INTEGER

    def __init__(self):
        """:return: (integer value): Number of seconds till the record will expire,
                                returns -1 if the record never expires.

        Example:

        .. testcode::

            # Record expires in less than 1 hour.
            expr = exp.LT(exp.TTL(), 60 * 60).compile()
        """
        super().__init__()


class IsTombstone(_BaseExpr):
    """Create an expression that returns if record has been deleted and is still in
    tombstone state. This expression usually evaluates quickly because record
    meta data is cached in memory. NOTE: this is only applicable for XDR filter expressions.
    """

    _op = _ExprOp.META_IS_TOMBSTONE
    _rt = ResultType.BOOLEAN

    def __init__(self):
        """:return: (boolean value): True if the record is a tombstone, false otherwise.

        Example:

        .. testcode::

            # Detect deleted records that are in tombstone state.
            expr = exp.IsTombstone().compile()
        """
        super().__init__()


class DigestMod(_BaseExpr):
    """Create an expression that returns record digest modulo as integer."""

    _op = _ExprOp.META_DIGEST_MOD
    _rt = ResultType.INTEGER

    def __init__(self, mod: int):
        """Args:
            mod (int): Divisor used to divide the digest to get a remainder.

        :return: (integer value): Value in range 0 and mod (exclusive).

        Example:

        .. testcode::

            # Records that have digest(key) % 3 == 1.
            expr = exp.Eq(exp.DigestMod(3), 1).compile()
        """
        self._fixed = {_Keys.VALUE_KEY: mod}


########################
# Comparison Expressions
########################


class Eq(_BaseExpr):
    """Create an equals, (==) expression."""

    _op = _ExprOp.EQ

    def __init__(self, expr0: "TypeComparisonArg", expr1: "TypeComparisonArg"):
        """Args:
            expr0 (TypeComparisonArg): Left argument to `==`.
            expr1 (TypeComparisonArg): Right argument to `==`.

        :return: (boolean value)

        Example:

        .. testcode::

            # Integer bin "a" == 11
            expr = exp.Eq(exp.IntBin("a"), 11).compile()
        """
        self._children = (expr0, expr1)


class NE(_BaseExpr):
    """Create a not equals (not ==) expressions."""

    _op = _ExprOp.NE

    def __init__(self, expr0: "TypeComparisonArg", expr1: "TypeComparisonArg"):
        """Args:
            expr0 (TypeComparisonArg): Left argument to `not ==`.
            expr1 (TypeComparisonArg): Right argument to `not ==`.

        :return: (boolean value)

        Example:

        .. testcode::

            # Integer bin "a" not == 13.
            expr = exp.NE(exp.IntBin("a"), 13).compile()
        """
        self._children = (expr0, expr1)


class GT(_BaseExpr):
    """Create a greater than (>) expression."""

    _op = _ExprOp.GT

    def __init__(self, expr0: "TypeComparisonArg", expr1: "TypeComparisonArg"):
        """Args:
            expr0 (TypeComparisonArg): Left argument to `>`.
            expr1 (TypeComparisonArg): Right argument to `>`.

        :return: (boolean value)

        Example:

        .. testcode::

            # Integer bin "a" > 8.
            expr = exp.GT(exp.IntBin("a"), 8).compile()
        """
        self._children = (expr0, expr1)


class GE(_BaseExpr):
    """Create a greater than or equal to (>=) expression."""

    _op = _ExprOp.GE

    def __init__(self, expr0: "TypeComparisonArg", expr1: "TypeComparisonArg"):
        """Args:
            expr0 (TypeComparisonArg): Left argument to `>=`.
            expr1 (TypeComparisonArg): Right argument to `>=`.

        :return: (boolean value)

        Example:

        .. testcode::

            # Integer bin "a" >= 88.
            expr = exp.GE(exp.IntBin("a"), 88).compile()
        """
        self._children = (expr0, expr1)


class LT(_BaseExpr):
    """Create a less than (<) expression."""

    _op = _ExprOp.LT

    def __init__(self, expr0: "TypeComparisonArg", expr1: "TypeComparisonArg"):
        """Args:
            expr0 (TypeComparisonArg): Left argument to `<`.
            expr1 (TypeComparisonArg): Right argument to `<`.

        :return: (boolean value)

        Example:

        .. testcode::

            # Integer bin "a" < 1000.
            expr = exp.LT(exp.IntBin("a"), 1000).compile()
        """
        self._children = (expr0, expr1)


class LE(_BaseExpr):
    """Create a less than or equal to (<=) expression."""

    _op = _ExprOp.LE

    def __init__(self, expr0: "TypeComparisonArg", expr1: "TypeComparisonArg"):
        """Args:
            expr0 (TypeComparisonArg): Left argument to `<=`.
            expr1 (TypeComparisonArg): Right argument to `<=`.

        :return: (boolean value)

        Example:

        .. testcode::

            # Integer bin "a" <= 1.
            expr = exp.LE(exp.IntBin("a"), 1).compile()
        """
        self._children = (expr0, expr1)


class CmpRegex(_BaseExpr):
    """
    .. deprecated:: 19.3.0 :py:class:`~aerospike_helpers.expressions.string.RegexCompare` should be used instead.
        This legacy expression uses POSIX regex and is not Unicode/DBCS-aware; the string-package equivalent
        uses ICU regex.

    Create an expression that performs a regex match on a string bin or value expression.
    """

    _op = _ExprOp.CMP_REGEX

    def __init__(self, options: int, regex_str: str, cmp_str: Union[_BaseExpr, str]):

        """Args:
            options (int) :ref:`regex_constants`: One of the aerospike regex constants, :ref:`regex_constants`.
            regex_str (str): POSIX regex string.
            cmp_str (Union[_BaseExpr, str]): String expression to compare against.

        :return: (boolean value)

        Example:

        .. testcode::

            # Select string bin "a" that starts with "prefix" and ends with "suffix".
            # Ignore case and do not match newline.
            import aerospike
            expr = exp.CmpRegex(aerospike.REGEX_ICASE | aerospike.REGEX_NEWLINE, "prefix.*suffix", \
            exp.StrBin("a")).compile()
        """
        self._children = (cmp_str,)
        self._fixed = {_Keys.REGEX_OPTIONS_KEY: options, _Keys.VALUE_KEY: regex_str}


class CmpGeo(_BaseExpr):
    """Create a point within region or region contains point expression."""

    _op = _ExprOp.CMP_GEO

    def __init__(self, expr0: "TypeGeo", expr1: "TypeGeo"):
        """Args:
            expr0 (TypeGeo): Left expression in comparison.
            expr1 (TypeGeo): Right expression in comparison.

        :return: (boolean value)

        Example:

        .. testcode::

            # Geo bin "point" is within geo bin "region".
            expr = exp.CmpGeo(exp.GeoBin("point"), exp.GeoBin("region")).compile()
        """
        self._children = (expr0, expr1)


#####################
# Logical Expressions
#####################


class Not(_BaseExpr):
    """Create a "not" (not) operator expression."""

    _op = _ExprOp.NOT

    def __init__(self, *exprs: _BaseExpr):
        """Args:
            `*exprs` (_BaseExpr): Variable amount of expressions to be negated.

        :return: (boolean value)

        Example:

        .. testcode::

            # not (a == 0 or a == 10)
            expr = exp.Not(exp.Or(
                        exp.Eq(exp.IntBin("a"), 0),
                        exp.Eq(exp.IntBin("a"), 10))).compile()
        """
        self._children = exprs


class And(_BaseExpr):
    """Create an "and" operator that applies to a variable amount of expressions."""

    _op = _ExprOp.AND

    def __init__(self, *exprs: _BaseExpr):
        """Args:
            `*exprs` (_BaseExpr): Variable amount of expressions to be ANDed together.

        :return: (boolean value)

        Example:

        .. testcode::

            # (a > 5 || a == 0) && b < 3
            expr = exp.And(
                    exp.Or(
                      exp.GT(exp.IntBin("a"), 5),
                      exp.Eq(exp.IntBin("a"), 0)),
                    exp.LT(exp.IntBin("b"), 3)).compile()
        """
        self._children = exprs + (_GenericExpr(_ExprOp._AS_EXP_CODE_END_OF_VA_ARGS, 0, {}),)


class Or(_BaseExpr):
    """Create an "or" operator that applies to a variable amount of expressions."""

    _op = _ExprOp.OR

    def __init__(self, *exprs: _BaseExpr):
        """Args:
            `*exprs` (_BaseExpr): Variable amount of expressions to be ORed together.

        :return: (boolean value)

        Example:

        .. testcode::

            # (a == 0 || b == 0)
            expr = exp.Or(
                    exp.Eq(exp.IntBin("a"), 0),
                    exp.Eq(exp.IntBin("b"), 0)).compile()
        """
        self._children = exprs + (_GenericExpr(_ExprOp._AS_EXP_CODE_END_OF_VA_ARGS, 0, {}),)


class Exclusive(_BaseExpr):
    """Create an expression that returns True if only one of the expressions are True."""

    _op = _ExprOp.EXCLUSIVE

    def __init__(self, *exprs: _BaseExpr):
        """Args:
            `*exprs` (_BaseExpr): Variable amount of expressions to be checked.

        :return: (boolean value)

        Example:

        .. testcode::

            # exclusive(a == 0, b == 0)
            expr = exp.Exclusive(
                            exp.Eq(exp.IntBin("a"), 0),
                            exp.Eq(exp.IntBin("b"), 0)).compile()
        """
        self._children = exprs + (_GenericExpr(_ExprOp._AS_EXP_CODE_END_OF_VA_ARGS, 0, {}),)


#######################################
# Flow Control and Variable Expressions
#######################################


class Cond(_BaseExpr):
    """Conditionally select an expression from a variable number of
    condition/action pairs, followed by a default expression action.

    Takes a set of test-expression/action-expression pairs and evaluates
    each test expression, one at a time. If a test returns ``True``, ``Cond``
    evaluates the corresponding action expression and returns its value,
    after which ``Cond`` doesn't evaluate any of the other tests or
    expressions.  If all tests evaluate to ``False``, the default action
    expression is evaluated and returned.

    ``Cond`` is strictly typed, so all actions-expressions must evaluate to
    the same type or the :class:`~aerospike_helpers.expressions.base.Unknown` expression.

    Requires server version 5.6.0+.
    """

    _op = _ExprOp.COND

    def __init__(self, *exprs: _BaseExpr):
        """Args:
            `*exprs` (_BaseExpr): bool exp1, action exp1, bool exp2, action exp2, ..., action-default

        :return: (boolean value)

        Example:

        .. testcode::

            from aerospike_helpers.expressions.arithmetic import Add, Sub, Mul

            import aerospike
            # Configure the client
            config = {
                'hosts': [('127.0.0.1', 3000)]
            }

            # Create a client and connect it to the cluster
            client = aerospike.client(config)
            client.truncate('test', "demo", 0)

            # Store 2 bin integers and use expressions to perform arithmetic
            # Results will only be calculated and returned, not stored

            keyTuple = ('test', 'demo', 'key')
            client.put(keyTuple, {"operation": "add", "val1": 40, "val2": 30})

            # Determine operation to perform
            # If operation is unknown, return -1
            expr = exp.Cond(
                        exp.Eq(exp.StrBin("operation"), "add"),
                            Add(exp.IntBin("val1"), exp.IntBin("val2")),
                        exp.Eq(exp.StrBin("operation"), "subtract"),
                            Sub(exp.IntBin("val1"), exp.IntBin("val2")),
                        exp.Eq(exp.StrBin("operation"), "multiply"),
                            Mul(exp.IntBin("val1"), exp.IntBin("val2")),
            -1).compile()

            from aerospike_helpers.operations import expression_operations as expr_ops
            ops = [
                # Bin "results" doesn't actually exist in the server
                # The name is only used to return the results
                expr_ops.expression_read("results", expr)
            ]
            record = client.operate(keyTuple, ops)
            print(record)

            client.put(keyTuple, {"operation": "divide"})

            record = client.operate(keyTuple, ops)
            print(record)
            # Divide isn't supported, so we get -1

        .. testoutput::

            (('test', 'demo', 'key', bytearray(b'...')), {'ttl': 2592000, 'gen': 1}, {'results': 70})
            (('test', 'demo', 'key', bytearray(b'...')), {'ttl': 2592000, 'gen': 2}, {'results': -1})

        """
        self._children = exprs + (_GenericExpr(_ExprOp._AS_EXP_CODE_END_OF_VA_ARGS, 0, {}),)


class Let(_BaseExpr):
    """Defines variables to be used within the ``Let`` expression's scope. The last
    argument can be any expression and should make use of the defined
    variables. The ``Let`` expression returns the evaluated result of the last
    argument. This expression is useful if you need to reuse the result of a
    complicated or expensive expression.
    """

    _op = _ExprOp.LET

    def __init__(self, *exprs: _BaseExpr):
        """Args:
            `*exprs` (_BaseExpr): Variable number of :class:`~aerospike_helpers.expressions.base.Def` expressions
                followed by a scoped expression.

        :return: (result of scoped expression)

        Example:

        .. testcode::

            # for int bin "a", 5 < a < 10
            expr = exp.Let(exp.Def("x", exp.IntBin("a")),
                exp.And(
                    exp.GT(5, exp.Var("x")),
                    exp.LT(exp.Var("x"), 10))).compile()
        """
        self._children = exprs + (_GenericExpr(_ExprOp._AS_EXP_CODE_END_OF_VA_ARGS, 0, {}),)


class Def(_BaseExpr):
    """Assign variable to an expression that can be accessed later with
    :class:`~aerospike_helpers.expressions.base.Var`.
    Requires server version 5.6.0+.
    """

    _op = _ExprOp.DEF

    def __init__(self, var_name: str, expr: _BaseExpr):
        """Args:
            `var_name` (str): Variable name.
            `expr` (_BaseExpr): Variable is set to result of this expression.

        :return: (a variable name expression pair)

        Example:

        .. testcode::

            # for int bin "a", 5 < a < 10
            expr = exp.Let(exp.Def("x", exp.IntBin("a")),
                    exp.And(
                        exp.LT(5, exp.Var("x")),
                        exp.LT(exp.Var("x"), 10))).compile()
        """
        self._fixed = {_Keys.VALUE_KEY: var_name}
        self._children = (expr,)


class Var(_BaseExpr):
    """Retrieve expression value from a variable previously defined with
    :class:`~aerospike_helpers.expressions.base.Def`.
    Requires server version 5.6.0+.
    """

    _op = _ExprOp.VAR

    def __init__(self, var_name: str):
        """Args:
            `var_name` (str): Variable name.

        :return: (value stored in variable)

        Example:

        .. testcode::

            # for int bin "a", 5 < a < 10
            expr = exp.Let(exp.Def("x", exp.IntBin("a")),
                    exp.And(
                        exp.LT(5, exp.Var("x")),
                        exp.LT(exp.Var("x"), 10))).compile()
        """
        self._fixed = {_Keys.VALUE_KEY: var_name}


# Although this class is meant to be abstract, we don't inherit from ABC because it might impact performance
# when other expressions pass in LoopVar* expressions as arguments.
# A lot of expressions take in an object of TypeBinName, and isinstance() is called on that object
# Calling isinstance() on an object whose class inherits from ABC may cause performance to slow down
# https://stackoverflow.com/questions/34846631/computational-cost-of-abc
# TODO: we should performance test this to double check
class LoopVar(_BaseExpr):
    """
    Retrieve expression value from a path expression loop variable.
    """
    def __init__(self, var_id: int):
        """
        Args:
            var_id: See :ref:`exp_loopvar_metadata` for possible values.

        :return: (value stored in variable)
        """
        self._fixed = {_Keys.VALUE_KEY: var_id}


class LoopVarMap(LoopVar):
    _op = aerospike._AS_EXP_LOOPVAR_MAP


class LoopVarList(LoopVar):
    _op = aerospike._AS_EXP_LOOPVAR_LIST


class LoopVarStr(LoopVar):
    _op = aerospike._AS_EXP_LOOPVAR_STR


class LoopVarFloat(LoopVar):
    _op = aerospike._AS_EXP_LOOPVAR_FLOAT


class LoopVarInt(LoopVar):
    _op = aerospike._AS_EXP_LOOPVAR_INT


class LoopVarBlob(LoopVar):
    _op = aerospike._AS_EXP_LOOPVAR_BLOB


class LoopVarBool(LoopVar):
    _op = aerospike._AS_EXP_LOOPVAR_BOOL


class LoopVarNil(LoopVar):
    _op = aerospike._AS_EXP_LOOPVAR_NIL


class LoopVarGeoJson(LoopVar):
    _op = aerospike._AS_EXP_LOOPVAR_GEOJSON


class LoopVarHLL(LoopVar):
    _op = aerospike._AS_EXP_LOOPVAR_HLL


class RemoveResult(_BaseExpr):
    """
    Indicates entry deletion for :class:`ModifyByPath` and
    :func:`aerospike_helpers.operations.operations.modify_by_path`.

    Pass ``RemoveResult().compile()`` as the modifying expression to delete
    the elements selected by the path. This is how nested list and map entries
    are removed. It is not a separate client method, and it is not one of the
    :ref:`exp_path_modify_flags`.
    """
    _op = aerospike._AS_EXP_CODE_REMOVE_RESULT

    def __init__(self):
        """
        :return: (remove_result)
        """
        pass


class SelectByPath(_BaseExpr):
    """
    Constructs a select by path operation.  This is used to retrieve a number of
    records or fields of records, including those of structured types.
    """
    _op = aerospike._AS_EXP_CODE_CALL_SELECT

    def __init__(self, ctx: list[_cdt_ctx], value_type: ResultType, flags: int, bin: _BaseExpr):
        """
        Args:
            ctx: list of CDT contexts. This cannot be None or an empty list. See :ref:`path_expressions_contexts`
                for possible contexts.
            value_type: Return type specifier.
            flags: See :ref:`exp_path_select_flags` for possible values.
            bin: Bin expression to which this expression applies.

        :return: (expression)
        """
        self._fixed = {
            _Keys.VALUE_TYPE_KEY: value_type,
            _Keys.CTX_KEY: ctx,
            aerospike._CDT_FLAGS_KEY: flags,
        }
        self._children = (bin,)


class ModifyByPath(_BaseExpr):
    """
    Constructs an apply by path operation.

    The results of the evaluation of the modifying expression will replace the
    selected element, and the changes are written back to storage.

    To remove the selected elements, pass :class:`RemoveResult` ``.compile()``
    as ``mod_exp``. The operation form of this expression is
    :func:`aerospike_helpers.operations.operations.modify_by_path`.
    """
    _op = aerospike._AS_EXP_CODE_CALL_APPLY

    def __init__(self, ctx: list[_cdt_ctx], value_type: ResultType, mod_exp, flags: int, bin: _BaseExpr):
        """
        Args:
            ctx: list of CDT contexts. This cannot be None or an empty list. See :ref:`path_expressions_contexts`
                for possible contexts.
            value_type: Value type specifier.
            mod_exp: Compiled expression to apply.
            flags: See :ref:`exp_path_modify_flags` for possible values.
            bin: Bin expression to which this expression applies.

        :return: (expression)
        """
        self._fixed = {
            _Keys.VALUE_TYPE_KEY: value_type,
            _Keys.CTX_KEY: ctx,
            aerospike._CDT_FLAGS_KEY: flags,
            aerospike._CDT_APPLY_MOD_EXP_KEY: mod_exp
        }
        self._children = (bin,)
