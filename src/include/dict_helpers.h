/*******************************************************************************
 * Copyright 2013-2026 Aerospike, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 ******************************************************************************/

#pragma once

// Helpers that read values from a Python dict by key, such as
// get_int_from_py_dict(), or an option made of several keys, such as
// get_list_policy(). They use conversions.h to convert the values, and
// conversions.c uses some of them to convert a Python dict to a C client struct.
// To convert a Python object to or from a C type, see conversions.h.

#include <Python.h>
#include <stdbool.h>
#include <aerospike/as_error.h>
#include <aerospike/as_vector.h>
#include <aerospike/as_list.h>
#include <aerospike/as_list_operations.h>
#include "types.h"

#define AS_PY_BIN_KEY "bin"
#define AS_PY_RETURN_INVERTED_KEY "inverted"
#define AS_PY_VAL_KEY "val"
#define AS_PY_MAP_KEY_KEY "key"
#define AS_PY_VALUES_KEY "value_list"
#define AS_PY_VAL_BEGIN_KEY "value_begin"
#define AS_PY_VAL_END_KEY "value_end"
#define AS_PY_INDEX_KEY "index"
#define AS_PY_COUNT_KEY "count"
#define AS_PY_RANK_KEY "rank"
#define AS_PY_VALUE_TYPE_KEY "value_type"
#define AS_PY_LIST_RETURN_KEY "return_type"
#define AS_PY_MAP_RETURN_KEY "return_type"
#define AS_PY_LIST_ORDER "list_order"
#define AS_PY_LIST_SORT_FLAGS "sort_flags"
#define AS_PY_LIST_POLICY "list_policy"
#define AS_PY_MAP_POLICY "map_policy"
#define AS_EXPR_KEY "expr"
#define AS_EXPR_FLAGS_KEY "expr_flags"
#define AS_PY_PAD "pad"
#define AS_PY_PERSIST_INDEX "persist_index"

as_status get_bool_from_pyargs(as_error *err, char *key, PyObject *op_dict,
                               bool *boolean);

as_status get_bin(as_error *err, PyObject *op_dict, as_vector *unicodeStrVector,
                  char **binName);

as_status get_str(as_error *err, const char *key, PyObject *op_dict,
                  as_vector *unicodeStrVector, char **str_ref,
                  bool is_optional);

as_status get_asval(AerospikeClient *self, as_error *err, char *key,
                    PyObject *op_dict, as_val **val,
                    as_static_pool *static_pool, int serializer_type,
                    bool required);

as_status get_val_list(AerospikeClient *self, as_error *err,
                       const char *list_key, PyObject *op_dict, as_list **list,
                       as_static_pool *static_pool, int serializer_type);

as_status get_int64_t(as_error *err, const char *key, PyObject *op_dict,
                      int64_t *i64_valptr);

as_status get_optional_int64_t(as_error *err, const char *key,
                               PyObject *op_dict, int64_t *i64_valptr,
                               bool *found);

as_status get_uint64_t(as_error *err, const char *key, PyObject *op_dict,
                       uint64_t *ui64_valptr);

// clang-format off

// This is used to validate enum arguments
// In C99, enum values can be between INT_MIN and INT_MAX
// So we define our min and max bound parameters as integer types
// https://stackoverflow.com/a/366033
// If is_optional is true and py_dict does not have a key that maps to an int value, int_pointer does not get
// dereferenced and assigned.
// min_bound and max_bound are inclusive.
// int_was_found can be NULL.
as_status get_enum_from_py_dict(
    as_error *err,
    PyObject *py_dict,
    const char *key,
    int *int_pointer,
    int min_bound,
    int max_bound,
    bool is_optional,
    bool *int_was_found
);

as_status get_int_from_py_dict(
    as_error *err,
    PyObject *py_dict,
    const char *key,
    int *int_pointer,
    bool is_optional,
    bool *int_was_found
);

// Return 1 with a new reference in *py_value if key is set and not None,
// 0 if it is not, or -1 with err set.
// option_name is the full name of the option, such as "discovery.dns.port", and
// is only used in error messages.
int get_pyobject_from_py_dict(
    as_error *err,
    PyObject *py_dict,
    const char *key,
    const char *option_name,
    PyObject **py_value
);

// *value is only assigned if key is set and not None. option_name is the same
// as for get_pyobject_from_py_dict().
as_status get_uint32_from_py_dict(
    as_error *err,
    PyObject *py_dict,
    const char *key,
    const char *option_name,
    uint32_t *value
);

// Same as get_uint32_from_py_dict(), but for a uint16_t.
as_status get_uint16_from_py_dict(
    as_error *err,
    PyObject *py_dict,
    const char *key,
    const char *option_name,
    uint16_t *value
);

// clang-format on

as_status get_list_return_type(as_error *err, PyObject *op_dict,
                               int *return_type);

as_status get_list_policy(as_error *err, PyObject *op_dict,
                          as_list_policy *policy, bool *found,
                          bool validate_keys);

as_status get_map_return_type(as_error *err, PyObject *op_dict,
                              int *return_type);
