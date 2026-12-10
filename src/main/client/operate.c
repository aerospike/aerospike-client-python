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

#include <Python.h>
#include <stdbool.h>
#include <stdlib.h>
#include <string.h>
#include <aerospike/aerospike_info.h>
#include <aerospike/aerospike_key.h>
#include <aerospike/as_cluster.h>
#include <aerospike/as_error.h>
#include <aerospike/as_key.h>
#include <aerospike/as_map_operations.h>
#include <aerospike/as_node.h>
#include <aerospike/as_operations.h>
#include <aerospike/as_record.h>
#include <aerospike/as_version.h>
#include "client.h"
#include "conversions.h"
#include "exceptions.h"
#include "policy.h"
#include "serializer.h"
#include "geo.h"
#include "cdt_list_operations.h"
#include "cdt_map_operations.h"
#include "bit_operations.h"
#include "hll_operations.h"
#include "pythoncapi_compat.h"
#include "expression_operations.h"
#include "dict_helpers.h"

#include <aerospike/as_double.h>
#include <aerospike/as_integer.h>
#include <aerospike/as_geojson.h>
#include <aerospike/as_nil.h>

static as_status get_operation(as_error *err, PyObject *op_dict,
                               long *operation_ptr);

static inline bool isBitOp(int op);
static inline bool isHllOp(int op);
static inline bool isExprOp(int op);

#define PY_OPERATION_KEY "op"

#define BASE_VARIABLES                                                         \
    as_error err;                                                              \
    as_error_init(&err);                                                       \
    PyObject *py_key = NULL;                                                   \
    PyObject *py_policy = NULL;                                                \
    PyObject *py_result = NULL;                                                \
    PyObject *py_meta = NULL;                                                  \
    as_key key;

#define CHECK_CONNECTED(__err)                                                 \
    if (!self || !self->as) {                                                  \
        as_error_update(__err, AEROSPIKE_ERR_PARAM,                            \
                        "Invalid aerospike object");                           \
        goto CLEANUP;                                                          \
    }                                                                          \
    if (!self->is_conn_16) {                                                   \
        as_error_update(__err, AEROSPIKE_ERR_CLUSTER,                          \
                        "No connection to aerospike cluster");                 \
        goto CLEANUP;                                                          \
    }

#define EXCEPTION_ON_ERROR()                                                   \
    if (err.code != AEROSPIKE_OK) {                                            \
        raise_exception_base(&err, py_key, py_bin, Py_None, Py_None, Py_None); \
        return NULL;                                                           \
    }

#define DECREF_LIST_AND_RESULT()                                               \
    if (py_list) {                                                             \
        Py_DECREF(py_list);                                                    \
    }                                                                          \
    if (err.code == AEROSPIKE_OK) {                                            \
        if (!py_result) {                                                      \
            return NULL;                                                       \
        }                                                                      \
        else {                                                                 \
            Py_DECREF(py_result);                                              \
        }                                                                      \
    }

#define CONVERT_VAL_TO_AS_VAL()                                                \
    if (as_val_new_from_pyobject(self, err, py_value, &put_val, static_pool,   \
                                 SERIALIZER_PYTHON) != AEROSPIKE_OK) {         \
        return err->code;                                                      \
    }

#define CONVERT_KEY_TO_AS_VAL()                                                \
    if (as_val_new_from_pyobject(self, err, py_key, &put_key, static_pool,     \
                                 SERIALIZER_PYTHON) != AEROSPIKE_OK) {         \
        return err->code;                                                      \
    }

#define CONVERT_PY_CTX_TO_AS_CTX()                                             \
    if (get_cdt_ctx(self, err, &ctx, py_operation_dict, &ctx_in_use,           \
                    static_pool, SERIALIZER_PYTHON) != AEROSPIKE_OK) {         \
        return err->code;                                                      \
    }

#define CONVERT_RANGE_TO_AS_VAL()                                              \
    if (as_val_new_from_pyobject(self, err, py_range, &put_range, static_pool, \
                                 SERIALIZER_PYTHON) != AEROSPIKE_OK) {         \
        return err->code;                                                      \
    }

static as_status invertIfSpecified(as_error *err, PyObject *op_dict,
                                   uint64_t *return_value);

static as_status validate_client_string_operation_bin(as_error *err,
                                                      PyObject *py_bin)
{
    if (PyUnicode_Check(py_bin) || PyByteArray_Check(py_bin)) {
        return AEROSPIKE_OK;
    }

    return as_error_update(err, AEROSPIKE_ERR_PARAM,
                           "Bin name should be of type string");
}

static bool cluster_supports_string_operations(AerospikeClient *self)
{
    as_cluster *cluster = self->as->cluster;
    if (!cluster) {
        return false;
    }

    as_nodes *nodes = as_nodes_reserve(cluster);
    if (!nodes) {
        return false;
    }

    bool supported = nodes->size > 0;
    for (uint32_t i = 0; i < nodes->size; i++) {
        as_node *node = nodes->array[i];
        int comparison =
            as_version_compare(&node->version, &as_server_version_8_2_0);
        if (comparison < 0) {
            supported = false;
            break;
        }
    }

    as_nodes_release(nodes);
    return supported;
}

static as_status should_use_legacy_string_operation(AerospikeClient *self,
                                                    as_error *err,
                                                    PyObject *py_operation_dict,
                                                    long operation,
                                                    bool *use_legacy_operation)
{
    *use_legacy_operation = false;
    if (operation != OP_STRING_APPEND && operation != OP_STRING_PREPEND) {
        return AEROSPIKE_OK;
    }

    PyObject *py_policy = NULL;
    int retval =
        PyDict_GetItemStringRef(py_operation_dict, "policy", &py_policy);
    if (retval == -1) {
        PyErr_Clear();
        return as_error_update(err, AEROSPIKE_ERR_CLIENT,
                               "Unable to read string operation policy");
    }
    if (retval == 0) {
        return AEROSPIKE_OK;
    }

    bool uses_default_policy = Py_IsNone(py_policy);
    Py_DECREF(py_policy);
    if (!uses_default_policy) {
        return AEROSPIKE_OK;
    }

    PyObject *py_ctx = NULL;
    retval = PyDict_GetItemStringRef(py_operation_dict, "ctx", &py_ctx);
    if (retval == -1) {
        PyErr_Clear();
        return as_error_update(err, AEROSPIKE_ERR_CLIENT,
                               "Unable to read string operation context");
    }
    if (retval == 1) {
        bool uses_default_context = Py_IsNone(py_ctx);
        Py_DECREF(py_ctx);
        if (!uses_default_context) {
            return AEROSPIKE_OK;
        }
    }

    // TODO: Replace this workaround once the C client can select the legacy
    // append/prepend wire operation for pre-8.2 servers.
    *use_legacy_operation = !cluster_supports_string_operations(self);
    return AEROSPIKE_OK;
}

static as_status add_legacy_string_operation(
    AerospikeClient *self, as_error *err, PyObject *py_operation_dict,
    as_vector *unicodeStrVector, as_operations *ops, long operation, long *op)
{
    char *bin = NULL;
    if (get_bin(err, py_operation_dict, unicodeStrVector, &bin) !=
        AEROSPIKE_OK) {
        return err->code;
    }
    if (!bin) {
        return as_error_update(err, AEROSPIKE_ERR_PARAM, "Bin is not given");
    }

    char *value = NULL;
    if (get_str(err, "value", py_operation_dict, unicodeStrVector, &value,
                false) != AEROSPIKE_OK) {
        return err->code;
    }

    if (self->strict_types && strlen(bin) > AS_BIN_NAME_MAX_LEN) {
        return as_error_update(
            err, AEROSPIKE_ERR_BIN_NAME,
            "A bin name should not exceed 15 characters limit");
    }

    bool success = false;
    if (operation == OP_STRING_APPEND) {
        success = as_operations_add_append_str(ops, bin, value);
    }
    else {
        success = as_operations_add_prepend_str(ops, bin, value);
    }

    if (!success) {
        return as_error_update(err, AEROSPIKE_ERR_CLIENT,
                               "Unable to add string operation");
    }

    *op = operation;
    return AEROSPIKE_OK;
}

/**
 *******************************************************************************************************
 * Create a one-operation Python list used by the Client helpers.
 *
 * @param operation             The operation to perform.
 * @param py_bin                The bin name to perform operation.
 * @param py_value              The value to perform operation.
 *
 * Returns a new list on success, or NULL on allocation failure.
 *******************************************************************************************************
 */
static PyObject *create_pylist(long operation, PyObject *py_bin,
                               PyObject *py_value)
{
    PyObject *py_dict = PyDict_New();
    if (!py_dict) {
        return NULL;
    }

    PyObject *py_list = PyList_New(0);
    if (!py_list) {
        Py_DECREF(py_dict);
        return NULL;
    }

    PyObject *py_operation = PyLong_FromLong(operation);
    if (!py_operation) {
        goto ERROR;
    }

    int retval = PyDict_SetItemString(py_dict, "op", py_operation);
    Py_DECREF(py_operation);
    if (retval == -1) {
        goto ERROR;
    }

    if (py_bin) {
        retval = PyDict_SetItemString(py_dict, "bin", py_bin);
        if (retval == -1) {
            goto ERROR;
        }
    }

    const char *value_key = "val";
    if (operation == OP_STRING_APPEND || operation == OP_STRING_PREPEND) {
        value_key = "value";
        retval = PyDict_SetItemString(py_dict, "policy", Py_None);
        if (retval == -1) {
            goto ERROR;
        }
    }

    retval = PyDict_SetItemString(py_dict, value_key, py_value);
    if (retval == -1) {
        goto ERROR;
    }

    retval = PyList_Append(py_list, py_dict);
    Py_DECREF(py_dict);
    if (retval == -1) {
        Py_DECREF(py_list);
        return NULL;
    }

    return py_list;

ERROR:
    Py_DECREF(py_dict);
    Py_DECREF(py_list);
    return NULL;
}

/**
 *******************************************************************************************************
 * This function will check whether operation can be performed
 * based on operation and value type.
 *
 * @param py_value              The value to perform operations.
 * @param op                    The operation to perform.
 *
 * Returns 0 if operation can be performed.
 *******************************************************************************************************
 */
int check_type(AerospikeClient *self, PyObject *py_value, int op, as_error *err)
{
    if ((!PyLong_Check(py_value) &&
         strcmp(py_value->ob_type->tp_name, "aerospike.null")) &&
        (op == AS_OPERATOR_TOUCH)) {
        as_error_update(
            err, AEROSPIKE_ERR_PARAM,
            "Unsupported operand type(s) for touch : only int or long allowed");
        return 1;
    }
    else if ((!PyLong_Check(py_value) && (!PyFloat_Check(py_value)) &&
              strcmp(py_value->ob_type->tp_name, "aerospike.null")) &&
             op == AS_OPERATOR_INCR) {
        as_error_update(
            err, AEROSPIKE_ERR_PARAM,
            "Unsupported operand type(s) for +: only 'int' allowed");
        return 1;
    }
    else if ((!PyUnicode_Check(py_value) && !PyByteArray_Check(py_value) &&
              !PyBytes_Check(py_value) &&
              strcmp(py_value->ob_type->tp_name, "aerospike.null")) &&
             (op == AS_OPERATOR_APPEND || op == AS_OPERATOR_PREPEND)) {
        as_error_update(err, AEROSPIKE_ERR_PARAM,
                        "Cannot concatenate 'str' and 'non-str' objects");
        return 1;
    }
    else if (!PyList_Check(py_value) && op == OP_LIST_APPEND_ITEMS) {
        as_error_update(err, AEROSPIKE_ERR_PARAM,
                        "Value of list_append_items should be of type list");
        return 1;
    }
    else if (!PyList_Check(py_value) && op == OP_LIST_INSERT_ITEMS) {
        as_error_update(err, AEROSPIKE_ERR_PARAM,
                        "Value of list_insert_items should be of type list");
        return 1;
    }
    return 0;
}

static inline bool use_operate_conversion_helper(int op)
{
    return (
        op == OP_LIST_APPEND || op == OP_LIST_APPEND_ITEMS ||
        op == OP_LIST_INSERT || op == OP_LIST_INSERT_ITEMS ||
        op == OP_LIST_POP || op == OP_LIST_POP_RANGE || op == OP_LIST_REMOVE ||
        op == OP_LIST_REMOVE_RANGE || op == OP_LIST_CLEAR ||
        op == OP_LIST_SET || op == OP_LIST_GET || op == OP_LIST_GET_RANGE ||
        op == OP_LIST_TRIM || op == OP_LIST_SIZE || op == OP_LIST_INCREMENT ||
        op == OP_LIST_GET_BY_INDEX || op == OP_LIST_GET_BY_INDEX_RANGE ||
        op == OP_LIST_GET_BY_RANK || op == OP_LIST_GET_BY_RANK_RANGE ||
        op == OP_LIST_GET_BY_VALUE || op == OP_LIST_GET_BY_VALUE_LIST ||
        op == OP_LIST_GET_BY_VALUE_RANGE || op == OP_LIST_REMOVE_BY_INDEX ||
        op == OP_LIST_REMOVE_BY_INDEX_RANGE || op == OP_LIST_REMOVE_BY_RANK ||
        op == OP_LIST_REMOVE_BY_RANK_RANGE || op == OP_LIST_REMOVE_BY_VALUE ||
        op == OP_LIST_REMOVE_BY_VALUE_LIST ||
        op == OP_LIST_REMOVE_BY_VALUE_RANGE || op == OP_LIST_SET_ORDER ||
        op == OP_LIST_SORT || op == OP_LIST_REMOVE_BY_VALUE_RANK_RANGE_REL ||
        op == OP_LIST_GET_BY_VALUE_RANK_RANGE_REL || op == OP_LIST_CREATE ||
        op == OP_LIST_JOIN || op == OP_LIST_JOIN_SEPARATOR ||
        (op >= OP_STRING_STRLEN && op <= OP_STRING_TO_STRING) ||
        (op == OP_MAP_REMOVE_BY_KEY_INDEX_RANGE_REL ||
         op == OP_MAP_REMOVE_BY_VALUE_RANK_RANGE_REL ||
         op == OP_MAP_GET_BY_VALUE_RANK_RANGE_REL ||
         op == OP_MAP_GET_BY_KEY_INDEX_RANGE_REL));
}

static inline bool isBitOp(int op)
{
    int bit_start = OP_BIT_RESIZE;
    int bit_end = OP_BIT_B64_ENCODE;
    return (op >= bit_start && op <= bit_end);
}

static inline bool isHllOp(int op)
{
    int hll_start = OP_HLL_ADD;
    int hll_end = OP_HLL_SET_UNION;
    return (op >= hll_start && op <= hll_end);
}

static inline bool isExprOp(int op)
{
    int expr_start = OP_EXPR_READ;
    int expr_end = OP_EXPR_WRITE;
    return (op >= expr_start && op <= expr_end);
}

bool opRequiresIndex(int op)
{
    return (op == OP_LIST_INSERT || op == OP_LIST_INSERT_ITEMS ||
            op == OP_LIST_POP || op == OP_LIST_POP_RANGE ||
            op == OP_LIST_REMOVE || op == OP_LIST_REMOVE_RANGE ||
            op == OP_LIST_SET || op == OP_LIST_GET || op == OP_LIST_GET_RANGE ||
            op == OP_LIST_TRIM || op == OP_MAP_REMOVE_BY_INDEX ||
            op == OP_MAP_REMOVE_BY_RANK || op == OP_MAP_REMOVE_BY_RANK_RANGE ||
            op == OP_MAP_GET_BY_INDEX || op == OP_MAP_GET_BY_INDEX_RANGE ||
            op == OP_MAP_GET_BY_RANK || op == OP_MAP_GET_BY_RANK_RANGE ||
            op == OP_MAP_REMOVE_BY_INDEX_RANGE || op == OP_LIST_INCREMENT);
}

// TODO: Can be optimized with bitwise operations?
bool opRequiresValue(int op)
{
    return (op != AS_OPERATOR_READ && op != AS_OPERATOR_TOUCH &&
            op != OP_LIST_POP && op != OP_LIST_REMOVE && op != OP_LIST_CLEAR &&
            op != OP_LIST_GET && op != OP_LIST_SIZE &&
            op != OP_MAP_GET_BY_KEY && op != OP_MAP_SET_POLICY &&
            op != OP_MAP_SIZE && op != OP_MAP_CLEAR &&
            op != OP_MAP_REMOVE_BY_KEY && op != OP_MAP_REMOVE_BY_INDEX &&
            op != OP_MAP_REMOVE_BY_RANK && op != OP_MAP_GET_BY_KEY &&
            op != OP_MAP_GET_BY_INDEX && op != OP_MAP_GET_BY_KEY_RANGE &&
            op != OP_MAP_GET_BY_RANK && op != AS_OPERATOR_DELETE &&
            op != OP_MAP_CREATE && op != OP_LIST_CREATE &&
            op != AS_OPERATOR_CDT_READ && op != AS_OPERATOR_CDT_MODIFY);
}

bool opRequiresRange(int op)
{
    return (op == OP_MAP_REMOVE_BY_VALUE_RANGE ||
            op == OP_MAP_GET_BY_VALUE_RANGE || op == OP_MAP_GET_BY_KEY_RANGE);
}

bool opRequiresMapPolicy(int op) { return (op == OP_MAP_SET_POLICY); }

bool opRequiresKey(int op)
{
    return (op == OP_MAP_PUT || op == OP_MAP_INCREMENT ||
            op == OP_MAP_DECREMENT || op == OP_MAP_REMOVE_BY_KEY ||
            op == OP_MAP_REMOVE_BY_KEY_RANGE || op == OP_MAP_GET_BY_KEY ||
            op == OP_MAP_GET_BY_KEY_RANGE);
}

as_status add_op(AerospikeClient *self, as_error *err,
                 PyObject *py_operation_dict, as_vector *unicodeStrVector,
                 as_static_pool *static_pool, as_operations *ops, long *op,
                 long *ret_type)
{
    as_val *put_val = NULL;
    as_val *put_key = NULL;
    as_val *put_range = NULL;
    as_cdt_ctx ctx;
    as_cdt_ctx *ctx_ref = NULL;
    bool ctx_in_use = false;
    char *bin = NULL;
    long offset = 0;
    long ttl = 0;
    double double_offset = 0.0;
    int index = 0;
    long operation = 0;
    uint64_t return_type = AS_MAP_RETURN_NONE;
    PyObject *py_ustr = NULL;
    PyObject *py_bin = NULL;
    as_exp *mod_exp = NULL;

    as_map_policy map_policy;
    as_map_policy_init(&map_policy);

    PyObject *key_op = NULL, *value = NULL;
    PyObject *py_value = NULL;
    PyObject *py_key = NULL;
    PyObject *py_index = NULL;
    PyObject *py_range = NULL;
    PyObject *py_map_policy = NULL;
    PyObject *py_return_type = NULL;
    // For map_create operation
    PyObject *py_persist_index = NULL;

    Py_ssize_t pos = 0;

    if (get_operation(err, py_operation_dict, &operation) != AEROSPIKE_OK) {
        return err->code;
    }

    bool use_legacy_string_operation = false;
    as_status status = should_use_legacy_string_operation(
        self, err, py_operation_dict, operation, &use_legacy_string_operation);
    if (status != AEROSPIKE_OK) {
        return status;
    }
    if (use_legacy_string_operation) {
        return add_legacy_string_operation(
            self, err, py_operation_dict, unicodeStrVector, ops, operation, op);
    }

    if (use_operate_conversion_helper(operation)) {
        return as_operations_add_from_pyobject(
            self, err, py_operation_dict, unicodeStrVector, static_pool, ops,
            operation, ret_type,
            SERIALIZER_PYTHON); //This hardcoding matches current behavior
    }

    if (isBitOp(operation)) {
        return add_new_bit_op(self, err, py_operation_dict, unicodeStrVector,
                              static_pool, ops, operation, ret_type,
                              SERIALIZER_PYTHON);
    }

    if (isHllOp(operation)) {
        return add_new_hll_op(self, err, py_operation_dict, unicodeStrVector,
                              static_pool, ops, operation, ret_type,
                              SERIALIZER_PYTHON);
    }

    if (isExprOp(operation)) {
        return add_new_expr_op(self, err, py_operation_dict, unicodeStrVector,
                               ops, operation, SERIALIZER_PYTHON);
    }

    // TODO: Use set instead of this?
    while (PyDict_Next(py_operation_dict, &pos, &key_op, &value)) {
        if (!PyUnicode_Check(key_op)) {
            return as_error_update(err, AEROSPIKE_ERR_CLIENT,
                                   "An operation key must be a string.");
        }
        else {
            char *name = (char *)PyUnicode_AsUTF8(key_op);
            if (!strcmp(name, "op")) {
                continue;
            }
            else if (!strcmp(name, "bin")) {
                py_bin = value;
            }
            else if (!strcmp(name, "index")) {
                py_index = value;
            }
            else if (!strcmp(name, "val")) {
                py_value = value;
            }
            else if (!strcmp(name, "key")) {
                py_key = value;
            }
            else if (!strcmp(name, "range")) {
                py_range = value;
            }
            else if (!strcmp(name, "map_policy")) {
                py_map_policy = value;
            }
            else if (!strcmp(name, "return_type")) {
                py_return_type = value;
            }
            else if (strcmp(name, "inverted") == 0) {
                continue;
            }
            else if (strcmp(name, "ctx") == 0) {
                CONVERT_PY_CTX_TO_AS_CTX();
                ctx_ref = (ctx_in_use ? &ctx : NULL);
            }
            else if (strcmp(name, "map_order") == 0) {
                continue;
            }
            else if (strcmp(name, "persist_index") == 0) {
                py_persist_index = value;
            }
            else if (strcmp(name, _CDT_APPLY_MOD_EXP_KEY) == 0) {
                continue;
            }
            else if (strcmp(name, _CDT_FLAGS_KEY) == 0) {
                continue;
            }
            else {
                as_error_update(
                    err, AEROSPIKE_ERR_PARAM,
                    "Operation can contain only op, bin, index, key, val, "
                    "return_type and map_policy keys");
                goto CLEANUP;
            }
        }
    }

    *op = operation;

    if (py_bin) {
        if (PyUnicode_Check(py_bin)) {
            py_ustr = PyUnicode_AsUTF8String(py_bin);
            bin = strdup(PyBytes_AsString(py_ustr));
            as_vector_append(unicodeStrVector, &bin);
            Py_DECREF(py_ustr);
        }
        else if (PyUnicode_Check(py_bin)) {
            bin = (char *)PyUnicode_AsUTF8(py_bin);
        }
        else if (PyByteArray_Check(py_bin)) {
            bin = PyByteArray_AsString(py_bin);
        }
        else {
            as_error_update(err, AEROSPIKE_ERR_PARAM,
                            "Bin name should be of type string");
            goto CLEANUP;
        }

        if (self->strict_types) {
            if (strlen(bin) > AS_BIN_NAME_MAX_LEN) {
                as_error_update(
                    err, AEROSPIKE_ERR_BIN_NAME,
                    "A bin name should not exceed 15 characters limit");
                goto CLEANUP;
            }
        }
    }
    else if (operation != AS_OPERATOR_TOUCH &&
             operation != AS_OPERATOR_DELETE) {
        as_error_update(err, AEROSPIKE_ERR_PARAM, "Bin is not given");
        goto CLEANUP;
    }

    if (py_value) {
        if (self->strict_types) {
            if (check_type(self, py_value, operation, err)) {
                goto CLEANUP;
            }
        }
    }
    else if (opRequiresValue(operation)) {
        as_error_update(err, AEROSPIKE_ERR_PARAM, "Value should be given");
        goto CLEANUP;
    }

    if (!py_key && opRequiresKey(operation)) {
        as_error_update(err, AEROSPIKE_ERR_PARAM,
                        "Operation requires key parameter");
        goto CLEANUP;
    }

    if (py_map_policy) {
        if (pyobject_to_map_policy(err, py_map_policy, &map_policy,
                                   self->validate_keys) != AEROSPIKE_OK) {
            goto CLEANUP;
        }
    }
    else if (opRequiresMapPolicy(operation)) {
        as_error_update(err, AEROSPIKE_ERR_PARAM,
                        "Operation requires map_policy parameter");
        goto CLEANUP;
    }

    if (!py_range && opRequiresRange(operation)) {
        as_error_update(err, AEROSPIKE_ERR_PARAM, "Range should be given");
        goto CLEANUP;
    }

    if (py_return_type) {
        if (!PyLong_Check(py_return_type)) {
            as_error_update(err, AEROSPIKE_ERR_PARAM,
                            "Return type should be an integer");
            goto CLEANUP;
        }
        return_type = PyLong_AsLong(py_return_type);
    }

    /* Add the inverted flag to the return type if it's present */
    if (invertIfSpecified(err, py_operation_dict, &return_type) !=
        AEROSPIKE_OK) {
        goto CLEANUP;
    }

    if (err->code != AEROSPIKE_OK) {
        goto CLEANUP;
    }

    *ret_type = return_type;

    if (py_index) {
        if (self->strict_types && !opRequiresIndex(operation)) {
            as_error_update(err, AEROSPIKE_ERR_PARAM,
                            "Operation does not need an index value");
            goto CLEANUP;
        }
        if (PyLong_Check(py_index)) {
            index = PyLong_AsLong(py_index);
        }
        else {
            as_error_update(err, AEROSPIKE_ERR_PARAM,
                            "Index should be an integer");
            goto CLEANUP;
        }
    }
    else if (opRequiresIndex(operation)) {
        as_error_update(err, AEROSPIKE_ERR_PARAM,
                        "Operation needs an index value");
        goto CLEANUP;
    }

    switch (operation) {
    case AS_OPERATOR_CDT_READ:
    case AS_OPERATOR_CDT_MODIFY: {
        PyObject *py_flags = NULL;
        int retval = PyDict_GetItemStringRef(py_operation_dict, _CDT_FLAGS_KEY,
                                             &py_flags);
        if (retval == 0) {
            as_error_update(err, AEROSPIKE_ERR_PARAM,
                            "CDT operation is missing a flags argument");
            goto CLEANUP;
        }
        else if (retval == -1) {
            as_error_update(err, AEROSPIKE_ERR_CLIENT, "Internal error");
            goto CLEANUP;
        }

        uint32_t flags = convert_pyobject_to_uint32_t(py_flags);
        Py_DECREF(py_flags);
        if (PyErr_Occurred()) {
            as_error_update(err, AEROSPIKE_ERR_PARAM,
                            "CDT operation's flags argument is invalid");
            goto CLEANUP;
        }

        if (operation == AS_OPERATOR_CDT_READ) {
            as_operations_select_by_path(err, ops, bin, ctx_ref, flags);
        }
        else if (operation == AS_OPERATOR_CDT_MODIFY) {
            PyObject *py_expr = NULL;
            int retval = PyDict_GetItemStringRef(
                py_operation_dict, _CDT_APPLY_MOD_EXP_KEY, &py_expr);
            if (retval == 0) {
                as_error_update(err, AEROSPIKE_ERR_PARAM,
                                "CDT operation is missing a flags argument");
                goto CLEANUP;
            }
            else if (retval == -1) {
                as_error_update(err, AEROSPIKE_ERR_CLIENT, "Internal error");
                goto CLEANUP;
            }

            as_status status =
                as_exp_new_from_pyobject(self, py_expr, &mod_exp, err, false);
            Py_DECREF(py_expr);
            if (status != AEROSPIKE_OK) {
                goto CLEANUP;
            }

            as_operations_modify_by_path(err, ops, bin, ctx_ref, mod_exp,
                                         flags);
        }

        break;
    }
    case AS_OPERATOR_APPEND:
        if (PyUnicode_Check(py_value)) {
            return as_error_update(
                err, AEROSPIKE_ERR_PARAM,
                "Legacy append operations only support bytes. Use "
                "aerospike_helpers.operations.string_operations.append for "
                "strings.");
        }
        else if (PyByteArray_Check(py_value) || PyBytes_Check(py_value)) {
            as_bytes *bytes;
            GET_BYTES_POOL(bytes, static_pool, err);
            if (err->code == AEROSPIKE_OK) {
                if (serialize_based_on_serializer_policy(
                        self, SERIALIZER_PYTHON, &bytes, py_value, err) !=
                    AEROSPIKE_OK) {
                    goto CLEANUP;
                }
                as_operations_add_append_rawp(ops, bin, bytes->value,
                                              bytes->size, true);
            }
        }
        else {
            if (!self->strict_types ||
                !strcmp(py_value->ob_type->tp_name, "aerospike.null")) {
                as_operations *pointer_ops = ops;
                as_binop *binop =
                    &pointer_ops->binops.entries[pointer_ops->binops.size++];
                binop->op = AS_OPERATOR_APPEND;
                initialize_bin_for_strictypes(self, err, py_value, binop, bin,
                                              static_pool);
            }
        }
        break;
    case AS_OPERATOR_PREPEND:
        if (PyUnicode_Check(py_value)) {
            return as_error_update(
                err, AEROSPIKE_ERR_PARAM,
                "Legacy prepend operations only support bytes. Use "
                "aerospike_helpers.operations.string_operations.prepend for "
                "strings.");
        }
        else if (PyByteArray_Check(py_value) || PyBytes_Check(py_value)) {
            as_bytes *bytes;
            GET_BYTES_POOL(bytes, static_pool, err);
            if (err->code == AEROSPIKE_OK) {
                if (serialize_based_on_serializer_policy(
                        self, SERIALIZER_PYTHON, &bytes, py_value, err) !=
                    AEROSPIKE_OK) {
                    goto CLEANUP;
                }
                as_operations_add_prepend_rawp(ops, bin, bytes->value,
                                               bytes->size, true);
            }
        }
        else {
            if (!self->strict_types ||
                !strcmp(py_value->ob_type->tp_name, "aerospike.null")) {
                as_operations *pointer_ops = ops;
                as_binop *binop =
                    &pointer_ops->binops.entries[pointer_ops->binops.size++];
                binop->op = AS_OPERATOR_PREPEND;
                initialize_bin_for_strictypes(self, err, py_value, binop, bin,
                                              static_pool);
            }
        }
        break;
    case AS_OPERATOR_INCR:
        if (PyLong_Check(py_value)) {
            offset = PyLong_AsLong(py_value);
            if (offset == -1 && PyErr_Occurred() && self->strict_types) {
                if (PyErr_ExceptionMatches(PyExc_OverflowError)) {
                    as_error_update(err, AEROSPIKE_ERR_PARAM,
                                    "integer value exceeds sys.maxsize");
                    goto CLEANUP;
                }
            }
            as_operations_add_incr(ops, bin, offset);
        }
        else if (PyFloat_Check(py_value)) {
            double_offset = PyFloat_AsDouble(py_value);
            as_operations_add_incr_double(ops, bin, double_offset);
        }
        else {
            if (!self->strict_types ||
                !strcmp(py_value->ob_type->tp_name, "aerospike.null")) {
                as_operations *pointer_ops = ops;
                as_binop *binop =
                    &pointer_ops->binops.entries[pointer_ops->binops.size++];
                binop->op = AS_OPERATOR_INCR;
                initialize_bin_for_strictypes(self, err, py_value, binop, bin,
                                              static_pool);
            }
        }
        break;
    case AS_OPERATOR_TOUCH:
        if (py_value) {
            if (pyobject_to_index(self, err, py_value, &ttl) != AEROSPIKE_OK) {
                goto CLEANUP;
            }
            ops->ttl = ttl;
        }
        as_operations_add_touch(ops);
        break;
    case AS_OPERATOR_READ:
        as_operations_add_read(ops, bin);
        break;
    case AS_OPERATOR_DELETE:
        as_operations_add_delete(ops);
        break;
    case AS_OPERATOR_WRITE:
        CONVERT_VAL_TO_AS_VAL();
        as_operations_add_write(ops, bin, (as_bin_value *)put_val);
        break;

    //------- MAP OPERATIONS ---------
    case OP_MAP_SET_POLICY:
        as_operations_map_set_policy(ops, bin, ctx_ref, &map_policy);
        break;
    case OP_MAP_CREATE:;
        int tmp_value;
        if (get_enum_from_py_dict(err, py_operation_dict, "map_order",
                                  &tmp_value, AS_MAP_UNORDERED,
                                  AS_MAP_KEY_VALUE_ORDERED, false,
                                  NULL) != AEROSPIKE_OK) {
            goto CLEANUP;
        }
        as_map_order order = (as_map_order)tmp_value;

        bool persist_index = PyObject_IsTrue(py_persist_index);
        as_operations_map_create_all(ops, bin, ctx_ref, order, persist_index);
        break;
    case OP_MAP_PUT:
        CONVERT_VAL_TO_AS_VAL();
        CONVERT_KEY_TO_AS_VAL();
        as_operations_map_put(ops, bin, ctx_ref, &map_policy, put_key, put_val);
        break;
    case OP_MAP_PUT_ITEMS:
        CONVERT_VAL_TO_AS_VAL();
        as_operations_map_put_items(ops, bin, ctx_ref, &map_policy,
                                    (as_map *)put_val);
        break;
    case OP_MAP_INCREMENT:
        CONVERT_VAL_TO_AS_VAL();
        CONVERT_KEY_TO_AS_VAL();
        as_operations_map_increment(ops, bin, ctx_ref, &map_policy, put_key,
                                    put_val);
        break;
    case OP_MAP_DECREMENT:
        CONVERT_VAL_TO_AS_VAL();
        CONVERT_KEY_TO_AS_VAL();
        as_operations_map_decrement(ops, bin, ctx_ref, &map_policy, put_key,
                                    put_val);
        break;
    case OP_MAP_SIZE:
        as_operations_map_size(ops, bin, ctx_ref);
        break;
    case OP_MAP_CLEAR:
        as_operations_map_clear(ops, bin, ctx_ref);
        break;
    case OP_MAP_REMOVE_BY_KEY:
        CONVERT_KEY_TO_AS_VAL();
        as_operations_map_remove_by_key(ops, bin, ctx_ref, put_key,
                                        return_type);
        break;
    case OP_MAP_REMOVE_BY_KEY_LIST:
        CONVERT_VAL_TO_AS_VAL();
        as_operations_map_remove_by_key_list(ops, bin, ctx_ref,
                                             (as_list *)put_val, return_type);
        break;
    case OP_MAP_REMOVE_BY_KEY_RANGE:
        CONVERT_VAL_TO_AS_VAL();
        CONVERT_KEY_TO_AS_VAL();
        as_operations_map_remove_by_key_range(ops, bin, ctx_ref, put_key,
                                              put_val, return_type);
        break;
    case OP_MAP_REMOVE_BY_VALUE:
        CONVERT_VAL_TO_AS_VAL();
        as_operations_map_remove_by_value(ops, bin, ctx_ref, put_val,
                                          return_type);
        break;
    case OP_MAP_REMOVE_BY_VALUE_LIST:
        CONVERT_VAL_TO_AS_VAL();
        as_operations_map_remove_by_value_list(ops, bin, ctx_ref,
                                               (as_list *)put_val, return_type);
        break;
    case OP_MAP_REMOVE_BY_VALUE_RANGE:
        CONVERT_VAL_TO_AS_VAL();
        CONVERT_RANGE_TO_AS_VAL();
        as_operations_map_remove_by_value_range(ops, bin, ctx_ref, put_val,
                                                put_range, return_type);
        break;
    case OP_MAP_REMOVE_BY_INDEX:
        as_operations_map_remove_by_index(ops, bin, ctx_ref, index,
                                          return_type);
        break;
    case OP_MAP_REMOVE_BY_INDEX_RANGE:
        if (pyobject_to_index(self, err, py_value, &offset) != AEROSPIKE_OK) {
            goto CLEANUP;
        }
        as_operations_map_remove_by_index_range(ops, bin, ctx_ref, index,
                                                offset, return_type);
        break;
    case OP_MAP_REMOVE_BY_RANK:
        as_operations_map_remove_by_rank(ops, bin, ctx_ref, index, return_type);
        break;
    case OP_MAP_REMOVE_BY_RANK_RANGE:
        if (pyobject_to_index(self, err, py_value, &offset) != AEROSPIKE_OK) {
            goto CLEANUP;
        }
        as_operations_map_remove_by_rank_range(ops, bin, ctx_ref, index, offset,
                                               return_type);
        break;
    case OP_MAP_GET_BY_KEY:
        CONVERT_KEY_TO_AS_VAL();
        as_operations_map_get_by_key(ops, bin, ctx_ref, put_key, return_type);
        break;
    case OP_MAP_GET_BY_KEY_RANGE:
        CONVERT_RANGE_TO_AS_VAL();
        CONVERT_KEY_TO_AS_VAL();
        as_operations_map_get_by_key_range(ops, bin, ctx_ref, put_key,
                                           put_range, return_type);
        break;
    case OP_MAP_GET_BY_KEY_LIST:
        CONVERT_VAL_TO_AS_VAL();
        as_operations_map_get_by_key_list(ops, bin, ctx_ref, (as_list *)put_val,
                                          return_type);
        break;
    case OP_MAP_GET_BY_VALUE:
        CONVERT_VAL_TO_AS_VAL();
        as_operations_map_get_by_value(ops, bin, ctx_ref, put_val, return_type);
        break;
    case OP_MAP_GET_BY_VALUE_RANGE:
        CONVERT_VAL_TO_AS_VAL();
        CONVERT_RANGE_TO_AS_VAL();
        as_operations_map_get_by_value_range(ops, bin, ctx_ref, put_val,
                                             put_range, return_type);
        break;
    case OP_MAP_GET_BY_VALUE_LIST:
        CONVERT_VAL_TO_AS_VAL();
        as_operations_map_get_by_value_list(ops, bin, ctx_ref,
                                            (as_list *)put_val, return_type);
        break;
    case OP_MAP_GET_BY_INDEX:
        as_operations_map_get_by_index(ops, bin, ctx_ref, index, return_type);
        break;
    case OP_MAP_GET_BY_INDEX_RANGE:
        if (pyobject_to_index(self, err, py_value, &offset) != AEROSPIKE_OK) {
            goto CLEANUP;
        }
        as_operations_map_get_by_index_range(ops, bin, ctx_ref, index, offset,
                                             return_type);
        break;
    case OP_MAP_GET_BY_RANK:
        as_operations_map_get_by_rank(ops, bin, ctx_ref, index, return_type);
        break;
    case OP_MAP_GET_BY_RANK_RANGE:
        if (pyobject_to_index(self, err, py_value, &offset) != AEROSPIKE_OK) {
            goto CLEANUP;
        }
        as_operations_map_get_by_rank_range(ops, bin, ctx_ref, index, offset,
                                            return_type);
        break;

    default:
        if (self->strict_types) {
            as_error_update(err, AEROSPIKE_ERR_PARAM,
                            "Invalid operation given");
            goto CLEANUP;
        }
    }

CLEANUP:
    if (mod_exp) {
        as_exp_destroy(mod_exp);
    }
    if (ctx_in_use) {
        as_cdt_ctx_destroy(&ctx);
    }

    return err->code;
}

/**
 *******************************************************************************************************
 * This function invokes csdk's API's.
 *
 * @param self                  AerospikeClient object
 * @param err                   The as_error to be populated by the function
 *                              with the encountered error if any.
 * @param key                   The C client's as_key that identifies the record.
 * @param py_list               The list containing op, bin and value.
 * @param py_meta               The metadata for the operation.
 * @param py_policy      		Python dict used to populate the operate_policy or map_policy.
 *******************************************************************************************************
 */
static PyObject *AerospikeClient_Operate_Invoke(AerospikeClient *self,
                                                as_error *err, as_key *key,
                                                PyObject *py_list,
                                                PyObject *py_meta,
                                                PyObject *py_policy)
{
    int i = 0;
    long operation;
    long return_type = -1;
    bool operation_succeeded = false;
    PyObject *py_rec = NULL;
    as_record *rec = NULL;
    as_policy_operate operate_policy;
    as_policy_operate *operate_policy_p = NULL;
    bool force_respond_all_ops = false;

    // For expressions conversion.
    as_exp *exp_list_p = NULL;

    as_vector *unicodeStrVector = as_vector_create(sizeof(char *), 128);

    as_operations ops;
    Py_ssize_t size = PyList_Size(py_list);
    as_operations_init_auto(&ops, size);
    // as_operations_inita defaults ttl to 0 (namespace default). Use the operate policy ttl instead.
    ops.ttl = AS_RECORD_CLIENT_DEFAULT_TTL;

    if (py_policy) {
        if (pyobject_to_policy_operate(self, err, py_policy, &operate_policy,
                                       &operate_policy_p,
                                       &self->as->config.policies.operate,
                                       &exp_list_p) != AEROSPIKE_OK) {
            goto CLEANUP;
        }
    }

    as_static_pool static_pool;
    memset(&static_pool, 0, sizeof(static_pool));
    CHECK_CONNECTED(err);

    if (check_and_set_meta(py_meta, &ops.gen, err, self->validate_keys) !=
        AEROSPIKE_OK) {
        goto CLEANUP;
    }

    for (i = 0; i < size; i++) {
        PyObject *py_val = PyList_GetItem(py_list, i);

        if (PyDict_Check(py_val)) {
            if (add_op(self, err, py_val, unicodeStrVector, &static_pool, &ops,
                       &operation, &return_type) != AEROSPIKE_OK) {
                goto CLEANUP;
            }
            if (operation == OP_STRING_APPEND ||
                operation == OP_STRING_PREPEND) {
                force_respond_all_ops = true;
            }
        }
    }
    if (err->code != AEROSPIKE_OK) {
        as_error_update(err, err->code, NULL);
        goto CLEANUP;
    }

    if (force_respond_all_ops) {
        if (!operate_policy_p) {
            operate_policy = self->as->config.policies.operate;
            operate_policy_p = &operate_policy;
        }
        operate_policy_p->respond_all_ops = true;
    }

    Py_BEGIN_ALLOW_THREADS
    aerospike_key_operate(self->as, err, operate_policy_p, key, &ops, &rec);
    Py_END_ALLOW_THREADS

    if (err->code != AEROSPIKE_OK) {
        goto CLEANUP;
    }
    /* The op succeeded; it's now safe to free the record */
    operation_succeeded = true;

    if (rec) {
        record_to_pyobject(self, err, rec, key, &py_rec);
    }

CLEANUP:
    for (unsigned int i = 0; i < unicodeStrVector->size; i++) {
        free(as_vector_get_ptr(unicodeStrVector, i));
    }

    if (exp_list_p) {
        as_exp_destroy(exp_list_p);
    }

    as_vector_destroy(unicodeStrVector);

    if (rec && operation_succeeded) {
        as_record_destroy(rec);
    }
    if (key->valuep) {
        as_key_destroy(key);
    }

    as_operations_destroy(&ops);

    if (err->code != AEROSPIKE_OK) {
        raise_exception(err);
        return NULL;
    }

    if (py_rec) {
        return py_rec;
    }
    else {
        return PyLong_FromLong(0);
    }
}

/**
 *******************************************************************************************************
 * Multiple operations on a single record
 *
 * @param self                  AerospikeClient object
 * @param args                  The args is a tuple object containing an argument
 *                              list passed from Python to a C function
 * @param kwds                  Dictionary of keywords
 *
 * Returns tuple of bins on success if read operation is given.
 * Otherwise returns 0 on success for other operations.
 *******************************************************************************************************
 */
PyObject *AerospikeClient_Operate(AerospikeClient *self, PyObject *args,
                                  PyObject *kwds)
{
    BASE_VARIABLES
    PyObject *py_list = NULL;
    PyObject *py_bin = NULL;

    // Python Function Keyword Arguments
    static char *kwlist[] = {"key", "list", "meta", "policy", NULL};
    if (PyArg_ParseTupleAndKeywords(args, kwds, "OO|OO:operate", kwlist,
                                    &py_key, &py_list, &py_meta,
                                    &py_policy) == false) {
        return NULL;
    }

    CHECK_CONNECTED(&err);

    if (pyobject_to_key(&err, py_key, &key) != AEROSPIKE_OK) {
        goto CLEANUP;
    }

    // AerospikeClient_Operate_Invoke() destroys the key
    if (py_list && PyList_Check(py_list)) {
        Py_ssize_t ops_count = PyList_Size(py_list);
        if (validate_operations_count(&err, ops_count) != AEROSPIKE_OK) {
            as_key_destroy(&key);
            goto CLEANUP;
        }
        py_result = AerospikeClient_Operate_Invoke(self, &err, &key, py_list,
                                                   py_meta, py_policy);
    }
    else {
        as_key_destroy(&key);
        as_error_update(&err, AEROSPIKE_ERR_PARAM,
                        "Operations should be of type list");
    }

CLEANUP:
    EXCEPTION_ON_ERROR();

    return py_result;
}

/**
 *******************************************************************************************************
 * This function invokes csdk's API's.
 *
 * @param self                  AerospikeClient object
 * @param err                   The as_error to be populated by the function
 *                              with the encountered error if any.
 * @param key                   The C client's as_key that identifies the record.
 * @param py_list               The list containing op, bin and value.
 * @param py_meta               The metadata for the operation.
 * @param operate_policy_p      The value for operate policy.
 *******************************************************************************************************
 */
static PyObject *
AerospikeClient_OperateOrdered_Invoke(AerospikeClient *self, as_error *err,
                                      as_key *key, PyObject *py_list,
                                      PyObject *py_meta, PyObject *py_policy)
{
    long operation;
    long return_type = -1;
    bool operation_succeeded = false;

    PyObject *py_rec = NULL;
    as_record *rec = NULL;
    as_policy_operate operate_policy;
    as_policy_operate *operate_policy_p = NULL;
    bool force_respond_all_ops = false;

    as_vector *unicodeStrVector = as_vector_create(sizeof(char *), 128);

    as_static_pool static_pool;
    memset(&static_pool, 0, sizeof(static_pool));

    as_operations ops;
    Py_ssize_t ops_list_size = PyList_Size(py_list);
    as_operations_init_auto(&ops, ops_list_size);
    // as_operations_inita defaults ttl to 0 (namespace default). Use the operate policy ttl instead.
    ops.ttl = AS_RECORD_CLIENT_DEFAULT_TTL;

    // For expressions conversion.
    as_exp *exp_list_p = NULL;

    /* These are the values which will be returned in a 3 element list */
    PyObject *py_return_key = NULL;
    PyObject *py_return_meta = NULL;
    PyObject *py_return_bins = NULL;

    CHECK_CONNECTED(err);

    if (py_policy) {
        if (pyobject_to_policy_operate(self, err, py_policy, &operate_policy,
                                       &operate_policy_p,
                                       &self->as->config.policies.operate,
                                       &exp_list_p) != AEROSPIKE_OK) {
            goto CLEANUP;
        }
    }

    if (check_and_set_meta(py_meta, &ops.gen, err, self->validate_keys) !=
        AEROSPIKE_OK) {
        goto CLEANUP;
    }

    for (Py_ssize_t i = 0; i < ops_list_size; i++) {

        PyObject *py_current_op = NULL;
        py_current_op = PyList_GetItem(py_list, i);

        if (PyDict_Check(py_current_op)) {
            if (add_op(self, err, py_current_op, unicodeStrVector, &static_pool,
                       &ops, &operation, &return_type) != AEROSPIKE_OK) {
                goto CLEANUP;
            }
            if (operation == OP_STRING_APPEND ||
                operation == OP_STRING_PREPEND) {
                force_respond_all_ops = true;
            }
        }
        else {
            as_error_update(err, AEROSPIKE_ERR_PARAM,
                            "Operation must be a dict");
            goto CLEANUP;
        }
    }

    if (err->code != AEROSPIKE_OK) {
        as_error_update(err, err->code, NULL);
        goto CLEANUP;
    }

    if (force_respond_all_ops) {
        if (!operate_policy_p) {
            operate_policy = self->as->config.policies.operate;
            operate_policy_p = &operate_policy;
        }
        operate_policy_p->respond_all_ops = true;
    }

    Py_BEGIN_ALLOW_THREADS
    aerospike_key_operate(self->as, err, operate_policy_p, key, &ops, &rec);
    Py_END_ALLOW_THREADS

    if (err->code != AEROSPIKE_OK) {
        goto CLEANUP;
    }

    operation_succeeded = true;
    if (rec) {
        /* Build the return tuple: (key, meta, bins) */
        key_to_pyobject(err, key, &py_return_key);
        if (err->code != AEROSPIKE_OK || !py_return_key) {
            goto CLEANUP;
        }

        metadata_to_pyobject(err, rec, &py_return_meta);
        if (err->code != AEROSPIKE_OK || !py_return_meta) {
            Py_XDECREF(py_return_key);
            goto CLEANUP;
        }

        operate_bins_to_pyobject(self, err, rec, &py_return_bins);
        if (err->code != AEROSPIKE_OK || !py_return_bins) {
            Py_XDECREF(py_return_key);
            Py_XDECREF(py_return_meta);
            goto CLEANUP;
        }

        py_rec =
            Py_BuildValue("OOO", py_return_key, py_return_meta, py_return_bins);
        if (!py_rec) {
            as_error_update(err, AEROSPIKE_ERR_CLIENT,
                            "Unable to build return tuple");
        }

        /* If Py_BuildValue succeeded it increased the reference count of all 3 of these to 2,
		 * so we decref them.*
		 * If Py_BuildValue failed, we aren't returning anything, so they need to be
		 * decref'd in that case as well.
		 */
        Py_XDECREF(py_return_key);
        Py_XDECREF(py_return_bins);
        Py_XDECREF(py_return_meta);
    }

CLEANUP:
    for (unsigned int i = 0; i < unicodeStrVector->size; i++) {
        free(as_vector_get_ptr(unicodeStrVector, i));
    }

    as_vector_destroy(unicodeStrVector);

    if (exp_list_p) {
        as_exp_destroy(exp_list_p);
    }

    if (rec && operation_succeeded) {
        as_record_destroy(rec);
    }
    if (key->valuep) {
        as_key_destroy(key);
    }

    as_operations_destroy(&ops);

    if (err->code != AEROSPIKE_OK) {
        raise_exception(err);
        return NULL;
    }

    if (py_rec) {
        return py_rec;
    }
    else {
        return PyLong_FromLong(0);
    }
}

/**
 *******************************************************************************************************
 * Multiple operations on a single record. Results are returned in an ordered
 * manner
 *
 * @param self                  AerospikeClient object
 * @param args                  The args is a tuple object containing an argument
 *                              list passed from Python to a C function
 * @param kwds                  Dictionary of keywords
 *
 * Returns tuple of bins on success if read operation is given.
 * Otherwise returns 0 on success for other operations.
 *******************************************************************************************************
 */
PyObject *AerospikeClient_OperateOrdered(AerospikeClient *self, PyObject *args,
                                         PyObject *kwds)
{
    // Initialize error
    as_error err;
    as_error_init(&err);

    // Python Function Arguments
    PyObject *py_key = NULL;
    PyObject *py_list = NULL;
    PyObject *py_policy = NULL;
    PyObject *py_result = NULL;
    PyObject *py_meta = NULL;

    as_key key;

    // Python Function Keyword Arguments
    static char *kwlist[] = {"key", "list", "meta", "policy", NULL};

    // Python Function Argument Parsing
    if (PyArg_ParseTupleAndKeywords(args, kwds, "OO|OO:operate_ordered", kwlist,
                                    &py_key, &py_list, &py_meta,
                                    &py_policy) == false) {
        return NULL;
    }

    CHECK_CONNECTED(&err);

    if (pyobject_to_key(&err, py_key, &key) != AEROSPIKE_OK) {
        goto CLEANUP;
    }

    // AerospikeClient_OperateOrdered_Invoke() destroys the key
    if (py_list && PyList_Check(py_list)) {
        Py_ssize_t ops_count = PyList_Size(py_list);
        if (validate_operations_count(&err, ops_count) != AEROSPIKE_OK) {
            as_key_destroy(&key);
            goto CLEANUP;
        }
        py_result = AerospikeClient_OperateOrdered_Invoke(
            self, &err, &key, py_list, py_meta, py_policy);
    }
    else {
        as_key_destroy(&key);
        as_error_update(&err, AEROSPIKE_ERR_PARAM,
                        "Operations should be of type list");
        goto CLEANUP;
    }

CLEANUP:
    if (err.code != AEROSPIKE_OK) {
        raise_exception_base(&err, py_key, Py_None, Py_None, Py_None, Py_None);
        return NULL;
    }
    return py_result;
}

/**
 *******************************************************************************************************
 * Appends a string to the string value in a bin.
 *
 * @param self                  AerospikeClient object
 * @param args                  The args is a tuple object containing an argument
 *                              list passed from Python to a C function
 * @param kwds                  Dictionary of keywords
 *
 * Returns an integer status. 0(Zero) is success value.
 * In case of error,appropriate exceptions will be raised.
 *******************************************************************************************************
 */
PyObject *AerospikeClient_Append(AerospikeClient *self, PyObject *args,
                                 PyObject *kwds)
{
    BASE_VARIABLES
    PyObject *py_bin = NULL;
    PyObject *py_append_str = NULL;

    // Python Function Keyword Arguments
    static char *kwlist[] = {"key", "bin", "val", "meta", "policy", NULL};
    if (PyArg_ParseTupleAndKeywords(args, kwds, "OOO|OO:append", kwlist,
                                    &py_key, &py_bin, &py_append_str, &py_meta,
                                    &py_policy) == false) {
        return NULL;
    }

    CHECK_CONNECTED(&err);

    if (pyobject_to_key(&err, py_key, &key) != AEROSPIKE_OK) {
        goto CLEANUP;
    }

    if (validate_client_string_operation_bin(&err, py_bin) != AEROSPIKE_OK) {
        as_key_destroy(&key);
        goto CLEANUP;
    }

    long operation = AS_OPERATOR_APPEND;
    if (PyUnicode_Check(py_append_str)) {
        operation = OP_STRING_APPEND;
    }

    PyObject *py_list = create_pylist(operation, py_bin, py_append_str);
    if (!py_list) {
        as_key_destroy(&key);
        return NULL;
    }

    py_result = AerospikeClient_Operate_Invoke(self, &err, &key, py_list,
                                               py_meta, py_policy);

    DECREF_LIST_AND_RESULT();

CLEANUP:
    EXCEPTION_ON_ERROR();

    return PyLong_FromLong(0);
}

/**
 *******************************************************************************************************
 * Prepends a string to the string value in a bin
 *
 * @param self                  AerospikeClient object
 * @param args                  The args is a tuple object containing an argument
 *                              list passed from Python to a C function
 * @param kwds                  Dictionary of keywords
 *
 * Returns an integer status. 0(Zero) is success value.
 * In case of error,appropriate exceptions will be raised.
 *******************************************************************************************************
 */
PyObject *AerospikeClient_Prepend(AerospikeClient *self, PyObject *args,
                                  PyObject *kwds)
{
    BASE_VARIABLES
    PyObject *py_bin = NULL;
    PyObject *py_prepend_str = NULL;

    // Python Function Keyword Arguments
    static char *kwlist[] = {"key", "bin", "val", "meta", "policy", NULL};
    if (PyArg_ParseTupleAndKeywords(args, kwds, "OOO|OO:prepend", kwlist,
                                    &py_key, &py_bin, &py_prepend_str, &py_meta,
                                    &py_policy) == false) {
        return NULL;
    }

    CHECK_CONNECTED(&err);

    if (pyobject_to_key(&err, py_key, &key) != AEROSPIKE_OK) {
        goto CLEANUP;
    }

    if (validate_client_string_operation_bin(&err, py_bin) != AEROSPIKE_OK) {
        as_key_destroy(&key);
        goto CLEANUP;
    }

    long operation = AS_OPERATOR_PREPEND;
    if (PyUnicode_Check(py_prepend_str)) {
        operation = OP_STRING_PREPEND;
    }

    PyObject *py_list = create_pylist(operation, py_bin, py_prepend_str);
    if (!py_list) {
        as_key_destroy(&key);
        return NULL;
    }

    py_result = AerospikeClient_Operate_Invoke(self, &err, &key, py_list,
                                               py_meta, py_policy);

    DECREF_LIST_AND_RESULT();

CLEANUP:
    EXCEPTION_ON_ERROR();

    return PyLong_FromLong(0);
}

/**
 *******************************************************************************************************
 * Increments a numeric value in a bin.
 *
 * @param self                  AerospikeClient object
 * @param args                  The args is a tuple object containing an argument
 *                              list passed from Python to a C function
 * @param kwds                  Dictionary of keywords
 *
 * Returns an integer status. 0(Zero) is success value.
 * In case of error,appropriate exceptions will be raised.
 *******************************************************************************************************
 */
PyObject *AerospikeClient_Increment(AerospikeClient *self, PyObject *args,
                                    PyObject *kwds)
{
    BASE_VARIABLES
    PyObject *py_bin = NULL;
    PyObject *py_offset_value = 0;

    // Python Function Keyword Arguments
    static char *kwlist[] = {"key", "bin", "offset", "meta", "policy", NULL};
    if (PyArg_ParseTupleAndKeywords(args, kwds, "OOO|OO:increment", kwlist,
                                    &py_key, &py_bin, &py_offset_value,
                                    &py_meta, &py_policy) == false) {
        return NULL;
    }

    CHECK_CONNECTED(&err);

    if (pyobject_to_key(&err, py_key, &key) != AEROSPIKE_OK) {
        goto CLEANUP;
    }

    PyObject *py_list =
        create_pylist(AS_OPERATOR_INCR, py_bin, py_offset_value);
    if (!py_list) {
        as_key_destroy(&key);
        return NULL;
    }

    py_result = AerospikeClient_Operate_Invoke(self, &err, &key, py_list,
                                               py_meta, py_policy);

    DECREF_LIST_AND_RESULT();

CLEANUP:
    EXCEPTION_ON_ERROR();

    return PyLong_FromLong(0);
}

/**
 *******************************************************************************************************
 * Touch a record in the Aerospike DB
 *
 * @param self                  AerospikeClient object
 * @param args                  The args is a tuple object containing an argument
 *                              list passed from Python to a C function
 * @param kwds                  Dictionary of keywords
 *
 * Returns an integer status. 0(Zero) is success value.
 * In case of error,appropriate exceptions will be raised.
 *******************************************************************************************************
 */
PyObject *AerospikeClient_Touch(AerospikeClient *self, PyObject *args,
                                PyObject *kwds)
{
    BASE_VARIABLES
    PyObject *py_touchvalue = NULL;
    PyObject *py_bin = NULL;
    bool py_touchvalue_created = false;

    // Python Function Keyword Arguments
    static char *kwlist[] = {"key", "val", "meta", "policy", NULL};
    if (PyArg_ParseTupleAndKeywords(args, kwds, "O|OOO:touch", kwlist, &py_key,
                                    &py_touchvalue, &py_meta,
                                    &py_policy) == false) {
        return NULL;
    }

    CHECK_CONNECTED(&err);

    if (pyobject_to_key(&err, py_key, &key) != AEROSPIKE_OK) {
        goto CLEANUP;
    }

    if (py_touchvalue == NULL) {
        py_touchvalue = PyLong_FromLong(0);
        if (!py_touchvalue) {
            as_key_destroy(&key);
            return NULL;
        }
        py_touchvalue_created = true;
    }

    PyObject *py_list = create_pylist(AS_OPERATOR_TOUCH, NULL, py_touchvalue);
    if (py_touchvalue_created) {
        Py_DECREF(py_touchvalue);
    }
    if (!py_list) {
        as_key_destroy(&key);
        return NULL;
    }

    py_result = AerospikeClient_Operate_Invoke(self, &err, &key, py_list,
                                               py_meta, py_policy);

    DECREF_LIST_AND_RESULT();

CLEANUP:
    EXCEPTION_ON_ERROR();

    return PyLong_FromLong(0);
}

static as_status get_operation(as_error *err, PyObject *op_dict,
                               long *operation_ptr)
{
    PyObject *py_operation = PyDict_GetItemString(op_dict, PY_OPERATION_KEY);
    if (!py_operation) {
        return as_error_update(err, AEROSPIKE_ERR_PARAM,
                               "Operation must contain an \"op\" entry");
    }
    if (!PyLong_Check(py_operation)) {
        return as_error_update(err, AEROSPIKE_ERR_PARAM,
                               "Operation must be an integer");
    }

    *operation_ptr = PyLong_AsLong(py_operation);
    if (PyErr_Occurred()) {
        if (*operation_ptr == -1 &&
            PyErr_ExceptionMatches(PyExc_OverflowError)) {
            return as_error_update(err, AEROSPIKE_ERR_PARAM,
                                   "Operation code too large");
        }
        else {
            return as_error_update(err, AEROSPIKE_ERR_PARAM,
                                   "Invalid operation");
        }
    }
    return AEROSPIKE_OK;
}

static as_status invertIfSpecified(as_error *err, PyObject *op_dict,
                                   uint64_t *return_value)
{
    PyObject *pyInverted = PyDict_GetItemString(op_dict, "inverted");
    int truthValue;
    if (!pyInverted) {
        return AEROSPIKE_OK;
    }
    truthValue = PyObject_IsTrue(pyInverted);

    /* An error ocurred, update the flag */
    if (truthValue == -1) {
        return as_error_update(err, AEROSPIKE_ERR_PARAM,
                               "Invalid inverted value");
    }

    if (truthValue) {
        *return_value |= AS_MAP_RETURN_INVERTED;
    }

    return AEROSPIKE_OK;
}
