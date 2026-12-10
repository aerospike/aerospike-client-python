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
#include <string.h>

#include <aerospike/as_error.h>
#include <aerospike/as_exp.h>
#include <aerospike/as_policy.h>
#include <aerospike/as_record.h>
#include <aerospike/as_status.h>
#include <aerospike/as_admin.h>
#include <aerospike/as_operations.h>
#include <aerospike/as_exp_operations.h>
#include <aerospike/aerospike_index.h>
#include "aerospike/as_scan.h"
#include "aerospike/as_job.h"
#include <aerospike/as_metrics.h>

#include "conversions.h"
#include "metrics.h"
#include "policy.h"
#include "macros.h"
#include "policy_config.h"
#include "dict_helpers.h"

#define MAP_WRITE_FLAGS_KEY "map_write_flags"
#define BIT_WRITE_FLAGS_KEY "bit_write_flags"

#define VALIDATE_POLICY_TYPE(policy)                                           \
    as_error_reset(err);                                                       \
    if (!py_policy || py_policy == Py_None) {                                  \
        return err->code;                                                      \
    }                                                                          \
    if (!PyDict_Check(py_policy)) {                                            \
        return as_error_update(err, AEROSPIKE_ERR_PARAM,                       \
                               "policy must be a dict");                       \
    }

#define POLICY_INIT(__policy)                                                  \
    VALIDATE_POLICY_TYPE(__policy)                                             \
    __policy##_init(policy);

#define POLICY_UPDATE() *policy_p = policy;

// TODO: Python exceptions should be propagated up instead of being cleared
// but the policy helper functions don't handle this case and they only populate
// an as_error object and return a status code.
// That will take too much time to refactor, so just clear the exception and
// populate the as_error object instead. This currently makes it harder to
// debug why a C-API call failed though, because we don't have the exact
// exception that was thrown
#define POLICY_SET_FIELD(__field, __type)                                      \
    {                                                                          \
        PyObject *py_field_name = PyUnicode_FromString(#__field);              \
        if (py_field_name == NULL) {                                           \
            PyErr_Clear();                                                     \
            return as_error_update(err, AEROSPIKE_ERR_CLIENT,                  \
                                   "Unable to create Python unicode object");  \
        }                                                                      \
        PyObject *py_field =                                                   \
            PyDict_GetItemWithError(py_policy, py_field_name);                 \
        if (py_field == NULL && PyErr_Occurred()) {                            \
            PyErr_Clear();                                                     \
            Py_DECREF(py_field_name);                                          \
            return as_error_update(                                            \
                err, AEROSPIKE_ERR_CLIENT,                                     \
                "Unable to fetch field from policy dictionary");               \
        }                                                                      \
        Py_DECREF(py_field_name);                                              \
                                                                               \
        if (py_field) {                                                        \
            if (PyLong_Check(py_field)) {                                      \
                long field_val = PyLong_AsLong(py_field);                      \
                if (field_val == -1 && PyErr_Occurred()) {                     \
                    PyErr_Clear();                                             \
                    return as_error_update(                                    \
                        err, AEROSPIKE_ERR_CLIENT,                             \
                        "Unable to fetch long value from policy field");       \
                }                                                              \
                policy->__field = (__type)field_val;                           \
            }                                                                  \
            else {                                                             \
                return as_error_update(err, AEROSPIKE_ERR_PARAM,               \
                                       "%s is invalid", #__field);             \
            }                                                                  \
        }                                                                      \
    }

#define POLICY_SET_EXPRESSIONS_FIELD()                                         \
    {                                                                          \
        PyObject *py_field_name = PyUnicode_FromString("expressions");         \
        if (py_field_name == NULL) {                                           \
            PyErr_Clear();                                                     \
            return as_error_update(err, AEROSPIKE_ERR_CLIENT,                  \
                                   "Unable to create Python unicode object");  \
        }                                                                      \
        PyObject *py_exp_list =                                                \
            PyDict_GetItemWithError(py_policy, py_field_name);                 \
        if (py_exp_list == NULL && PyErr_Occurred()) {                         \
            PyErr_Clear();                                                     \
            Py_DECREF(py_field_name);                                          \
            return as_error_update(err, AEROSPIKE_ERR_CLIENT,                  \
                                   "Unable to fetch expressions field "        \
                                   "from policy dictionary");                  \
        }                                                                      \
        Py_DECREF(py_field_name);                                              \
        if (py_exp_list) {                                                     \
            if (as_exp_new_from_pyobject(self, py_exp_list, exp_list_p, err,   \
                                         false) == AEROSPIKE_OK) {             \
                policy->filter_exp = *exp_list_p;                              \
            }                                                                  \
            else {                                                             \
                return err->code;                                              \
            }                                                                  \
        }                                                                      \
    }

#define MAP_POLICY_SET_FIELD(__field, method)                                  \
    {                                                                          \
        PyObject *py_field = PyDict_GetItemString(py_policy, #__field);        \
        if (py_field) {                                                        \
            if (PyLong_Check(py_field)) {                                      \
                __field = method(py_field);                                    \
            }                                                                  \
            else {                                                             \
                return as_error_update(err, AEROSPIKE_ERR_PARAM,               \
                                       "%s is invalid", #__field);             \
            }                                                                  \
        }                                                                      \
    }

/**
 * Function for setting scan parameters in scan.
 * Like Percentage, Concurrent, Nobins
 *
 * @param err                   The as_error to be populated by the function
 *                              with the encountered error if any.
 * @scan_p                      Scan parameter.
 * @py_options                  The user's optional scan options.
 */
void set_scan_options(as_error *err, as_scan *scan_p, PyObject *py_options)
{
    if (!scan_p) {
        as_error_update(err, AEROSPIKE_ERR_CLIENT, "Scan is not initialized");
        return;
    }

    if (PyDict_Check(py_options)) {
        PyObject *key = NULL, *value = NULL;
        Py_ssize_t pos = 0;
        int64_t val = 0;
        while (PyDict_Next(py_options, &pos, &key, &value)) {
            char *key_name = (char *)PyUnicode_AsUTF8(key);
            if (!PyUnicode_Check(key)) {
                as_error_update(err, AEROSPIKE_ERR_PARAM,
                                "Policy key must be string");
                break;
            }

            if (strcmp("concurrent", key_name) == 0) {
                if (!PyBool_Check(value)) {
                    as_error_update(err, AEROSPIKE_ERR_PARAM,
                                    "Invalid value(type) for concurrent");
                    break;
                }
                val = (int64_t)PyObject_IsTrue(value);
                if (val == -1 || (!as_scan_set_concurrent(scan_p, val))) {
                    as_error_update(err, AEROSPIKE_ERR_PARAM,
                                    "Unable to set scan concurrent");
                    break;
                }
            }
            else if (strcmp("nobins", key_name) == 0) {
                if (!PyBool_Check(value)) {
                    as_error_update(err, AEROSPIKE_ERR_PARAM,
                                    "Invalid value(type) for nobins");
                    break;
                }
                val = (int64_t)PyObject_IsTrue(value);
                if (val == -1 || (!as_scan_set_nobins(scan_p, val))) {
                    as_error_update(err, AEROSPIKE_ERR_PARAM,
                                    "Unable to set scan nobins");
                    break;
                }
            }
            else {
                as_error_update(err, AEROSPIKE_ERR_PARAM,
                                "Invalid value for scan options");
                break;
            }
        }
    }
    else {
        as_error_update(err, AEROSPIKE_ERR_PARAM, "Invalid option(type)");
    }
}

as_status set_query_options(as_error *err, PyObject *query_options,
                            as_query *query)
{
    PyObject *no_bins_val = NULL;
    if (!query_options || query_options == Py_None) {
        return AEROSPIKE_OK;
    }

    if (!PyDict_Check(query_options)) {
        return as_error_update(err, AEROSPIKE_ERR_PARAM,
                               "query options must be a dictionary");
    }

    no_bins_val = PyDict_GetItemString(query_options, "nobins");
    if (no_bins_val) {
        if (!PyBool_Check(no_bins_val)) {
            return as_error_update(err, AEROSPIKE_ERR_PARAM,
                                   "nobins value must be a bool");
        }
        query->no_bins = PyObject_IsTrue(no_bins_val);
    }
    return AEROSPIKE_OK;
}

/**
 * Converts a PyObject into an as_policy_admin object.
 * Returns AEROSPIKE_OK on success. On error, the err argument is populated.
 * We assume that the error object and the policy object are already allocated
 * and initialized (although, we do reset the error object here).
 */
as_status pyobject_to_policy_admin(AerospikeClient *self, as_error *err,
                                   PyObject *py_policy, as_policy_admin *policy,
                                   as_policy_admin **policy_p,
                                   as_policy_admin *config_admin_policy)
{

    if (py_policy && py_policy != Py_None) {
        // Initialize Policy
        POLICY_INIT(as_policy_admin);
    }
    //Initialize policy with global defaults
    as_policy_admin_copy(config_admin_policy, policy);

    if (py_policy && py_policy != Py_None) {
        if (self->validate_keys) {
            as_status retval = does_py_dict_contain_valid_keys(
                err, py_policy, py_admin_policy_valid_keys,
                POLICY_DICTIONARY_ADJECTIVE_FOR_ERROR_MESSAGE);
            if (retval == -1) {
                // This shouldn't happen, but if it did...
                return as_error_update(err, AEROSPIKE_ERR,
                                       ERR_MSG_FAILED_TO_VALIDATE_POLICY_KEYS);
            }
            else if (retval == 0) {
                return err->code;
            }
        }

        // Set policy fields
        POLICY_SET_FIELD(timeout, uint32_t);
    }
    // Update the policy
    POLICY_UPDATE();

    return err->code;
}

static inline void check_and_set_txn_field(as_error *err,
                                           as_policy_base *policy_base,
                                           PyObject *py_policy)
{
    PyObject *py_txn_field_name = PyUnicode_FromString("txn");
    if (py_txn_field_name == NULL) {
        as_error_update(err, AEROSPIKE_ERR_CLIENT,
                        "Unable to create Python string \"txn\"");
        return;
    }
    PyObject *py_obj_txn =
        PyDict_GetItemWithError(py_policy, py_txn_field_name);
    Py_DECREF(py_txn_field_name);
    if (py_obj_txn == NULL) {
        if (PyErr_Occurred()) {
            PyErr_Clear();
            as_error_update(err, AEROSPIKE_ERR_CLIENT,
                            "Getting the transaction field from Python policy "
                            "dictionary returned a non-KeyError exception");
        }
        // Whether or not a key error was raised
        return;
    }

    PyTypeObject *py_expected_field_type = &AerospikeTransaction_Type;
    if (Py_TYPE(py_obj_txn) != py_expected_field_type) {
        // TypeError should be set here,
        // but there is no Aerospike exception to represent that error
        as_error_update(err, AEROSPIKE_ERR_PARAM, "txn is not of type %s",
                        py_expected_field_type->tp_name);
        return;
    }

    AerospikeTransaction *py_txn = (AerospikeTransaction *)py_obj_txn;
    policy_base->txn = py_txn->txn;
}

static inline as_status pyobject_to_policy_base(AerospikeClient *self,
                                                as_error *err,
                                                PyObject *py_policy,
                                                as_policy_base *policy,
                                                as_exp **exp_list_p)
{
    POLICY_SET_FIELD(total_timeout, uint32_t);
    POLICY_SET_FIELD(socket_timeout, uint32_t);
    POLICY_SET_FIELD(timeout_delay, uint32_t);
    POLICY_SET_FIELD(max_retries, uint32_t);
    POLICY_SET_FIELD(sleep_between_retries, uint32_t);
    POLICY_SET_FIELD(compress, bool);
    POLICY_SET_FIELD(connect_timeout, uint32_t);
    POLICY_SET_FIELD(error_detail_verbosity, uint8_t);

    // Setting txn field to a non-NULL value in a query or scan policy is a no-op,
    // so this is safe to call for a scan/query policy's base policy
    check_and_set_txn_field(err, policy, py_policy);
    if (err->code != AEROSPIKE_OK) {
        return err->code;
    }

    POLICY_SET_EXPRESSIONS_FIELD();
    return AEROSPIKE_OK;
}

/**
 * Converts a PyObject into an as_policy_apply object.
 * Returns AEROSPIKE_OK on success. On error, the err argument is populated.
 * We assume that the error object and the policy object are already allocated
 * and initialized (although, we do reset the error object here).
 */
as_status pyobject_to_policy_apply(AerospikeClient *self, as_error *err,
                                   PyObject *py_policy, as_policy_apply *policy,
                                   as_policy_apply **policy_p,
                                   as_policy_apply *config_apply_policy,
                                   as_exp **exp_list_p)
{
    if (py_policy && py_policy != Py_None) {
        // Initialize Policy
        POLICY_INIT(as_policy_apply);
    }
    //Initialize policy with global defaults
    as_policy_apply_copy(config_apply_policy, policy);

    if (py_policy && py_policy != Py_None) {
        if (self->validate_keys) {
            as_status retval = does_py_dict_contain_valid_keys(
                err, py_policy, py_apply_policy_valid_keys,
                POLICY_DICTIONARY_ADJECTIVE_FOR_ERROR_MESSAGE);
            if (retval == -1) {
                // This shouldn't happen, but if it did...
                return as_error_update(err, AEROSPIKE_ERR,
                                       ERR_MSG_FAILED_TO_VALIDATE_POLICY_KEYS);
            }
            else if (retval == 0) {
                return err->code;
            }
        }

        // Set policy fields
        as_status retval = pyobject_to_policy_base(self, err, py_policy,
                                                   &policy->base, exp_list_p);
        if (retval != AEROSPIKE_OK) {
            return retval;
        }

        POLICY_SET_FIELD(key, as_policy_key);
        POLICY_SET_FIELD(replica, as_policy_replica);
        //POLICY_SET_FIELD(gen, as_policy_gen); removed
        POLICY_SET_FIELD(commit_level, as_policy_commit_level);
        POLICY_SET_FIELD(durable_delete, bool);
        POLICY_SET_FIELD(ttl, uint32_t);
        POLICY_SET_FIELD(on_locking_only, bool);
    }

    // Update the policy
    POLICY_UPDATE();

    return err->code;
}

/**
 * Converts a PyObject into an as_policy_info object.
 * Returns AEROSPIKE_OK on success. On error, the err argument is populated.
 * We assume that the error object and the policy object are already allocated
 * and initialized (although, we do reset the error object here).
 */
as_status
pyobject_to_policy_info(as_error *err, PyObject *py_policy,
                        as_policy_info *policy, as_policy_info **policy_p,
                        as_policy_info *config_info_policy, bool validate_keys,
                        as_policy_with_extra_keys_allowed other_policy)
{
    if (py_policy && py_policy != Py_None) {
        // Initialize Policy
        POLICY_INIT(as_policy_info);
    }
    //Initialize policy with global defaults
    as_policy_info_copy(config_info_policy, policy);

    if (py_policy && py_policy != Py_None) {
        if (validate_keys) {
            PyObject *py_policy_valid_keys = NULL;
            switch (other_policy) {
            case SECOND_AS_POLICY_WRITE:
                py_policy_valid_keys = py_info_and_write_policy_valid_keys;
                break;
            case SECOND_AS_POLICY_SCAN:
                py_policy_valid_keys = py_info_and_scan_policy_valid_keys;
                break;
            case SECOND_AS_POLICY_NONE:
                py_policy_valid_keys = py_info_policy_valid_keys;
                break;
            }

            as_status retval = does_py_dict_contain_valid_keys(
                err, py_policy, py_policy_valid_keys,
                POLICY_DICTIONARY_ADJECTIVE_FOR_ERROR_MESSAGE);
            if (retval == -1) {
                // This shouldn't happen, but if it did...
                return as_error_update(err, AEROSPIKE_ERR,
                                       ERR_MSG_FAILED_TO_VALIDATE_POLICY_KEYS);
            }
            else if (retval == 0) {
                return err->code;
            }
        }

        // Set policy fields
        POLICY_SET_FIELD(timeout, uint32_t);
        // POLICY_SET_FIELD(timeout_delay, uint32_t);
        POLICY_SET_FIELD(send_as_is, bool);
        POLICY_SET_FIELD(check_bounds, bool);
    }
    // Update the policy
    POLICY_UPDATE();

    return err->code;
}

/**
 * Converts a PyObject into an as_policy_query object.
 * Returns AEROSPIKE_OK on success. On error, the err argument is populated.
 * We assume that the error object and the policy object are already allocated
 * and initialized (although, we do reset the error object here).
 * exp_list are initialized by this function, caller must free.
 */
as_status pyobject_to_policy_query(AerospikeClient *self, as_error *err,
                                   PyObject *py_policy, as_policy_query *policy,
                                   as_policy_query **policy_p,
                                   as_policy_query *config_query_policy,
                                   as_exp **exp_list_p)
{
    if (py_policy && py_policy != Py_None) {
        // Initialize Policy
        POLICY_INIT(as_policy_query);
    }
    //Initialize policy with global defaults
    as_policy_query_copy(config_query_policy, policy);

    if (py_policy && py_policy != Py_None) {
        if (self->validate_keys) {
            as_status retval = does_py_dict_contain_valid_keys(
                err, py_policy, py_query_policy_valid_keys,
                POLICY_DICTIONARY_ADJECTIVE_FOR_ERROR_MESSAGE);
            if (retval == -1) {
                // This shouldn't happen, but if it did...
                return as_error_update(err, AEROSPIKE_ERR,
                                       ERR_MSG_FAILED_TO_VALIDATE_POLICY_KEYS);
            }
            else if (retval == 0) {
                return err->code;
            }
        }

        as_status retval = pyobject_to_policy_base(self, err, py_policy,
                                                   &policy->base, exp_list_p);
        if (retval != AEROSPIKE_OK) {
            return retval;
        }
        POLICY_SET_FIELD(deserialize, bool);
        POLICY_SET_FIELD(replica, as_policy_replica);

        // C client 6.0.0
        POLICY_SET_FIELD(short_query, bool);

        POLICY_SET_FIELD(expected_duration, as_query_duration);
    }

    // Update the policy
    POLICY_UPDATE();

    return err->code;
}

/**
 * Converts a PyObject into an as_policy_read object.
 * Returns AEROSPIKE_OK on success. On error, the err argument is populated.
 * We assume that the error object and the policy object are already allocated
 * and initialized (although, we do reset the error object here).
 */
as_status pyobject_to_policy_read(AerospikeClient *self, as_error *err,
                                  PyObject *py_policy, as_policy_read *policy,
                                  as_policy_read **policy_p,
                                  as_policy_read *config_read_policy,
                                  as_exp **exp_list_p)
{
    if (py_policy && py_policy != Py_None) {
        // Initialize Policy
        POLICY_INIT(as_policy_read);
    }

    //Initialize policy with global defaults
    as_policy_read_copy(config_read_policy, policy);

    if (py_policy && py_policy != Py_None) {
        if (self->validate_keys) {
            as_status retval = does_py_dict_contain_valid_keys(
                err, py_policy, py_read_policy_valid_keys,
                POLICY_DICTIONARY_ADJECTIVE_FOR_ERROR_MESSAGE);
            if (retval == -1) {
                // This shouldn't happen, but if it did...
                return as_error_update(err, AEROSPIKE_ERR,
                                       ERR_MSG_FAILED_TO_VALIDATE_POLICY_KEYS);
            }
            else if (retval == 0) {
                return err->code;
            }
        }

        // Set policy fields
        as_status retval = pyobject_to_policy_base(self, err, py_policy,
                                                   &policy->base, exp_list_p);
        if (retval != AEROSPIKE_OK) {
            return retval;
        }

        POLICY_SET_FIELD(key, as_policy_key);
        POLICY_SET_FIELD(replica, as_policy_replica);
        POLICY_SET_FIELD(deserialize, bool);
        POLICY_SET_FIELD(read_touch_ttl_percent, int);

        // 4.0.0 new policies
        POLICY_SET_FIELD(read_mode_ap, as_policy_read_mode_ap);
        POLICY_SET_FIELD(read_mode_sc, as_policy_read_mode_sc);
    }

    // Update the policy
    POLICY_UPDATE();

    return err->code;
}

/**
 * Converts a PyObject into an as_policy_remove object.
 * Returns AEROSPIKE_OK on success. On error, the err argument is populated.
 * We assume that the error object and the policy object are already allocated
 * and initialized (although, we do reset the error object here).
 */
as_status pyobject_to_policy_remove(AerospikeClient *self, as_error *err,
                                    PyObject *py_policy,
                                    as_policy_remove *policy,
                                    as_policy_remove **policy_p,
                                    as_policy_remove *config_remove_policy,
                                    as_exp **exp_list_p)
{
    if (py_policy && py_policy != Py_None) {
        // Initialize Policy
        POLICY_INIT(as_policy_remove);
    }
    //Initialize policy with global defaults
    as_policy_remove_copy(config_remove_policy, policy);

    if (py_policy && py_policy != Py_None) {
        if (self->validate_keys) {
            as_status retval = does_py_dict_contain_valid_keys(
                err, py_policy, py_remove_policy_valid_keys,
                POLICY_DICTIONARY_ADJECTIVE_FOR_ERROR_MESSAGE);
            if (retval == -1) {
                // This shouldn't happen, but if it did...
                return as_error_update(err, AEROSPIKE_ERR,
                                       ERR_MSG_FAILED_TO_VALIDATE_POLICY_KEYS);
            }
            else if (retval == 0) {
                return err->code;
            }
        }

        // Set policy fields
        as_status retval = pyobject_to_policy_base(self, err, py_policy,
                                                   &policy->base, exp_list_p);
        if (retval != AEROSPIKE_OK) {
            return retval;
        }

        POLICY_SET_FIELD(generation, uint16_t);

        POLICY_SET_FIELD(key, as_policy_key);
        POLICY_SET_FIELD(gen, as_policy_gen);
        POLICY_SET_FIELD(commit_level, as_policy_commit_level);
        POLICY_SET_FIELD(replica, as_policy_replica);
        POLICY_SET_FIELD(durable_delete, bool);
    }

    // Update the policy
    POLICY_UPDATE();

    return err->code;
}

/**
 * Converts a PyObject into an as_policy_scan object.
 * Returns AEROSPIKE_OK on success. On error, the err argument is populated.
 * We assume that the error object and the policy object are already allocated
 * and initialized (although, we do reset the error object here).
 */
as_status
pyobject_to_policy_scan(AerospikeClient *self, as_error *err,
                        PyObject *py_policy, as_policy_scan *policy,
                        as_policy_scan **policy_p,
                        as_policy_scan *config_scan_policy, as_exp **exp_list_p,
                        bool py_policy_also_supports_info_policy_fields)
{
    if (py_policy && py_policy != Py_None) {
        // Initialize Policy
        POLICY_INIT(as_policy_scan);
    }
    //Initialize policy with global defaults
    as_policy_scan_copy(config_scan_policy, policy);

    if (py_policy && py_policy != Py_None) {
        if (self->validate_keys) {
            PyObject *py_policy_valid_keys = NULL;
            if (py_policy_also_supports_info_policy_fields) {
                py_policy_valid_keys = py_info_and_scan_policy_valid_keys;
            }
            else {
                py_policy_valid_keys = py_scan_policy_valid_keys;
            }

            as_status retval = does_py_dict_contain_valid_keys(
                err, py_policy, py_policy_valid_keys,
                POLICY_DICTIONARY_ADJECTIVE_FOR_ERROR_MESSAGE);
            if (retval == -1) {
                return as_error_update(err, AEROSPIKE_ERR,
                                       ERR_MSG_FAILED_TO_VALIDATE_POLICY_KEYS);
            }
            else if (retval == 0) {
                return err->code;
            }
        }

        // Set policy fields
        as_status retval = pyobject_to_policy_base(self, err, py_policy,
                                                   &policy->base, exp_list_p);
        if (retval != AEROSPIKE_OK) {
            return retval;
        }

        POLICY_SET_FIELD(durable_delete, bool);
        POLICY_SET_FIELD(records_per_second, uint32_t);
        POLICY_SET_FIELD(max_records, uint64_t);
        POLICY_SET_FIELD(replica, as_policy_replica);
        POLICY_SET_FIELD(ttl, uint32_t);
    }

    // Update the policy
    POLICY_UPDATE();

    return err->code;
}

/**
 * Converts a PyObject into an as_policy_write object.
 * Returns AEROSPIKE_OK on success. On error, the err argument is populated.
 * We assume that the error object and the policy object are already allocated
 * and initialized (although, we do reset the error object here).
 */
as_status pyobject_to_policy_write(
    AerospikeClient *self, as_error *err, PyObject *py_policy,
    as_policy_write *policy, as_policy_write **policy_p,
    as_policy_write *config_write_policy, as_exp **exp_list_p,
    bool py_policy_also_supports_info_policy_fields)
{
    if (py_policy && py_policy != Py_None) {
        // Initialize Policy
        POLICY_INIT(as_policy_write);
    }
    //Initialize policy with global defaults
    as_policy_write_copy(config_write_policy, policy);

    if (py_policy && py_policy != Py_None) {
        if (self->validate_keys) {
            PyObject *py_policy_valid_keys = NULL;
            if (py_policy_also_supports_info_policy_fields) {
                py_policy_valid_keys = py_info_and_write_policy_valid_keys;
            }
            else {
                py_policy_valid_keys = py_write_policy_valid_keys;
            }

            as_status retval = does_py_dict_contain_valid_keys(
                err, py_policy, py_policy_valid_keys,
                POLICY_DICTIONARY_ADJECTIVE_FOR_ERROR_MESSAGE);
            if (retval == -1) {
                return as_error_update(err, AEROSPIKE_ERR,
                                       ERR_MSG_FAILED_TO_VALIDATE_POLICY_KEYS);
            }
            else if (retval == 0) {
                return err->code;
            }
        }

        // Set policy fields
        as_status retval = pyobject_to_policy_base(self, err, py_policy,
                                                   &policy->base, exp_list_p);
        if (retval != AEROSPIKE_OK) {
            return retval;
        }

        POLICY_SET_FIELD(key, as_policy_key);
        POLICY_SET_FIELD(gen, as_policy_gen);
        POLICY_SET_FIELD(exists, as_policy_exists);
        POLICY_SET_FIELD(commit_level, as_policy_commit_level);
        POLICY_SET_FIELD(durable_delete, bool);
        POLICY_SET_FIELD(replica, as_policy_replica);
        POLICY_SET_FIELD(ttl, uint32_t);
        POLICY_SET_FIELD(compression_threshold, uint32_t);
        POLICY_SET_FIELD(on_locking_only, bool);
    }

    // Update the policy
    POLICY_UPDATE();

    return err->code;
}

/**
 * Converts a PyObject into an as_policy_operate object.
 * Returns AEROSPIKE_OK on success. On error, the err argument is populated.
 * We assume that the error object and the policy object are already allocated
 * and initialized (although, we do reset the error object here).
 */
as_status pyobject_to_policy_operate(AerospikeClient *self, as_error *err,
                                     PyObject *py_policy,
                                     as_policy_operate *policy,
                                     as_policy_operate **policy_p,
                                     as_policy_operate *config_operate_policy,
                                     as_exp **exp_list_p)
{
    if (py_policy && py_policy != Py_None) {
        // Initialize Policy
        POLICY_INIT(as_policy_operate);
    }
    //Initialize policy with global defaults
    as_policy_operate_copy(config_operate_policy, policy);

    if (py_policy && py_policy != Py_None) {
        if (self->validate_keys) {
            as_status retval = does_py_dict_contain_valid_keys(
                err, py_policy, py_operate_policy_valid_keys,
                POLICY_DICTIONARY_ADJECTIVE_FOR_ERROR_MESSAGE);
            if (retval == -1) {
                return as_error_update(err, AEROSPIKE_ERR,
                                       ERR_MSG_FAILED_TO_VALIDATE_POLICY_KEYS);
            }
            else if (retval == 0) {
                return err->code;
            }
        }

        // Set policy fields
        as_status retval = pyobject_to_policy_base(self, err, py_policy,
                                                   &policy->base, exp_list_p);
        if (retval != AEROSPIKE_OK) {
            return retval;
        }

        POLICY_SET_FIELD(key, as_policy_key);
        POLICY_SET_FIELD(gen, as_policy_gen);
        POLICY_SET_FIELD(commit_level, as_policy_commit_level);
        POLICY_SET_FIELD(replica, as_policy_replica);
        POLICY_SET_FIELD(durable_delete, bool);
        POLICY_SET_FIELD(deserialize, bool);
        POLICY_SET_FIELD(exists, as_policy_exists);
        POLICY_SET_FIELD(read_touch_ttl_percent, int);
        POLICY_SET_FIELD(on_locking_only, bool);
        POLICY_SET_FIELD(ttl, uint32_t);

        // 4.0.0 new policies
        POLICY_SET_FIELD(read_mode_ap, as_policy_read_mode_ap);
        POLICY_SET_FIELD(read_mode_sc, as_policy_read_mode_sc);
    }

    // Update the policy
    POLICY_UPDATE();

    return err->code;
}

/**
 * Converts a PyObject into an as_policy_batch object.
 * Returns AEROSPIKE_OK on success. On error, the err argument is populated.
 * We assume that the error object and the policy object are already allocated
 * and initialized (although, we do reset the error object here).
 */
as_status pyobject_to_policy_batch(AerospikeClient *self, as_error *err,
                                   PyObject *py_policy, as_policy_batch *policy,
                                   as_policy_batch **policy_p,
                                   as_policy_batch *config_batch_policy,
                                   as_exp **exp_list_p)
{
    if (py_policy && py_policy != Py_None) {
        // Initialize Policy
        POLICY_INIT(as_policy_batch);
    }
    //Initialize policy with global defaults
    as_policy_batch_copy(config_batch_policy, policy);

    if (py_policy && py_policy != Py_None) {
        if (self->validate_keys) {
            as_status retval = does_py_dict_contain_valid_keys(
                err, py_policy, py_batch_policy_valid_keys,
                POLICY_DICTIONARY_ADJECTIVE_FOR_ERROR_MESSAGE);
            if (retval == -1) {
                return as_error_update(err, AEROSPIKE_ERR,
                                       ERR_MSG_FAILED_TO_VALIDATE_POLICY_KEYS);
            }
            else if (retval == 0) {
                return err->code;
            }
        }

        // Set policy fields
        as_status retval = pyobject_to_policy_base(self, err, py_policy,
                                                   &policy->base, exp_list_p);
        if (retval != AEROSPIKE_OK) {
            return retval;
        }

        POLICY_SET_FIELD(concurrent, bool);
        POLICY_SET_FIELD(allow_inline, bool);
        POLICY_SET_FIELD(deserialize, bool);
        POLICY_SET_FIELD(replica, as_policy_replica);
        POLICY_SET_FIELD(read_touch_ttl_percent, int);

        // 4.0.0 new policies
        POLICY_SET_FIELD(read_mode_ap, as_policy_read_mode_ap);
        POLICY_SET_FIELD(read_mode_sc, as_policy_read_mode_sc);

        // C client 6.0.0 (batch writes)
        POLICY_SET_FIELD(allow_inline_ssd, bool);
        POLICY_SET_FIELD(respond_all_keys, bool);
    }

    // Update the policy
    POLICY_UPDATE();

    return err->code;
}

// New with server 6.0, C client 5.2.0 (batch writes)
as_status pyobject_to_batch_write_policy(AerospikeClient *self, as_error *err,
                                         PyObject *py_policy,
                                         as_policy_batch_write *policy,
                                         as_policy_batch_write **policy_p,
                                         as_policy_batch_write *config_policy,
                                         as_exp **exp_list_p)
{
    VALIDATE_POLICY_TYPE(policy)

    // There is no copy helper function in the C client
    *policy = *config_policy;

    if (self->validate_keys) {
        as_status retval = does_py_dict_contain_valid_keys(
            err, py_policy, py_batch_write_policy_valid_keys,
            POLICY_DICTIONARY_ADJECTIVE_FOR_ERROR_MESSAGE);
        if (retval == -1) {
            // This shouldn't happen, but if it did...
            return as_error_update(err, AEROSPIKE_ERR,
                                   ERR_MSG_FAILED_TO_VALIDATE_POLICY_KEYS);
        }
        else if (retval == 0) {
            return err->code;
        }
    }

    // Set policy fields
    POLICY_SET_FIELD(key, as_policy_key);
    POLICY_SET_FIELD(commit_level, as_policy_commit_level);
    POLICY_SET_FIELD(gen, as_policy_gen);
    POLICY_SET_FIELD(exists, as_policy_exists);
    POLICY_SET_FIELD(durable_delete, bool);
    POLICY_SET_FIELD(on_locking_only, bool);
    POLICY_SET_FIELD(ttl, uint32_t);

    // C client 5.0 new expressions
    POLICY_SET_EXPRESSIONS_FIELD();

    // Update the policy
    POLICY_UPDATE();

    return err->code;
}

// New with server 6.0, C client 5.2.0 (batch writes)
as_status pyobject_to_batch_read_policy(AerospikeClient *self, as_error *err,
                                        PyObject *py_policy,
                                        as_policy_batch_read *policy,
                                        as_policy_batch_read **policy_p,
                                        as_policy_batch_read *config_policy,
                                        as_exp **exp_list_p)
{
    (void)config_policy;

    POLICY_INIT(as_policy_batch_read);

    if (self->validate_keys) {
        as_status retval = does_py_dict_contain_valid_keys(
            err, py_policy, py_batch_read_policy_valid_keys,
            POLICY_DICTIONARY_ADJECTIVE_FOR_ERROR_MESSAGE);
        if (retval == -1) {
            return as_error_update(err, AEROSPIKE_ERR,
                                   ERR_MSG_FAILED_TO_VALIDATE_POLICY_KEYS);
        }
        else if (retval == 0) {
            return err->code;
        }
    }

    // Set policy fields
    POLICY_SET_FIELD(read_mode_ap, as_policy_read_mode_ap);
    POLICY_SET_FIELD(read_mode_sc, as_policy_read_mode_sc);
    POLICY_SET_FIELD(read_touch_ttl_percent, int);

    // C client 5.0 new expressions
    POLICY_SET_EXPRESSIONS_FIELD();

    // Update the policy
    POLICY_UPDATE();

    return err->code;
}

// New with server 6.0, C client 5.2.0 (batch writes)
as_status pyobject_to_batch_apply_policy(AerospikeClient *self, as_error *err,
                                         PyObject *py_policy,
                                         as_policy_batch_apply *policy,
                                         as_policy_batch_apply **policy_p,
                                         as_policy_batch_apply *config_policy,
                                         as_exp **exp_list_p)
{
    VALIDATE_POLICY_TYPE(policy)

    // There is no copy helper function in the C client
    *policy = *config_policy;

    if (self->validate_keys) {
        as_status retval = does_py_dict_contain_valid_keys(
            err, py_policy, py_batch_apply_policy_valid_keys,
            POLICY_DICTIONARY_ADJECTIVE_FOR_ERROR_MESSAGE);
        if (retval == -1) {
            return as_error_update(err, AEROSPIKE_ERR,
                                   ERR_MSG_FAILED_TO_VALIDATE_POLICY_KEYS);
        }
        else if (retval == 0) {
            return err->code;
        }
    }

    // Set policy fields
    POLICY_SET_FIELD(key, as_policy_key);
    POLICY_SET_FIELD(commit_level, as_policy_commit_level);
    POLICY_SET_FIELD(ttl, uint32_t);
    POLICY_SET_FIELD(durable_delete, bool);
    POLICY_SET_FIELD(on_locking_only, bool);

    // C client 5.0 new expressions
    POLICY_SET_EXPRESSIONS_FIELD();

    // Update the policy
    POLICY_UPDATE();

    return err->code;
}

// New with server 6.0, C client 5.2.0 (batch writes)
as_status pyobject_to_batch_remove_policy(AerospikeClient *self, as_error *err,
                                          PyObject *py_policy,
                                          as_policy_batch_remove *policy,
                                          as_policy_batch_remove **policy_p,
                                          as_policy_batch_remove *config_policy,
                                          as_exp **exp_list_p)
{
    VALIDATE_POLICY_TYPE(policy)

    // There is no copy helper function in the C client
    *policy = *config_policy;

    if (self->validate_keys) {
        as_status retval = does_py_dict_contain_valid_keys(
            err, py_policy, py_batch_remove_policy_valid_keys,
            POLICY_DICTIONARY_ADJECTIVE_FOR_ERROR_MESSAGE);
        if (retval == -1) {
            return as_error_update(err, AEROSPIKE_ERR,
                                   ERR_MSG_FAILED_TO_VALIDATE_POLICY_KEYS);
        }
        else if (retval == 0) {
            return err->code;
        }
    }

    // Set policy fields
    POLICY_SET_FIELD(key, as_policy_key);
    POLICY_SET_FIELD(commit_level, as_policy_commit_level);
    POLICY_SET_FIELD(gen, as_policy_gen);
    POLICY_SET_FIELD(durable_delete, bool);
    POLICY_SET_FIELD(generation, uint16_t);

    // C client 5.0 new expressions
    POLICY_SET_EXPRESSIONS_FIELD();

    // Update the policy
    POLICY_UPDATE();

    return err->code;
}

as_status pyobject_to_bit_policy(as_error *err, PyObject *py_policy,
                                 as_bit_policy *policy, bool validate_keys)
{
    as_bit_policy_init(policy);
    POLICY_INIT(as_bit_policy);

    if (validate_keys) {
        as_status retval = does_py_dict_contain_valid_keys(
            err, py_policy, py_bit_policy_valid_keys,
            POLICY_DICTIONARY_ADJECTIVE_FOR_ERROR_MESSAGE);
        if (retval == -1) {
            return as_error_update(err, AEROSPIKE_ERR,
                                   ERR_MSG_FAILED_TO_VALIDATE_POLICY_KEYS);
        }
        else if (retval == 0) {
            return err->code;
        }
    }

    int tmp_value;
    bool found = false;
    if (get_enum_from_py_dict(err, py_policy, BIT_WRITE_FLAGS_KEY, &tmp_value,
                              AS_BIT_WRITE_DEFAULT,
                              AS_BIT_WRITE_PARTIAL * 2 - 1, true,
                              &found) != AEROSPIKE_OK) {
        return err->code;
    }

    if (found) {
        as_bit_write_flags bit_write_flags = (as_bit_write_flags)tmp_value;
        as_bit_policy_set_write_flags(policy, bit_write_flags);
    }

    return err->code;
}
as_status pyobject_to_map_policy(as_error *err, PyObject *py_policy,
                                 as_map_policy *policy, bool validate_keys)
{
    // Initialize Policy
    POLICY_INIT(as_map_policy);

    if (validate_keys) {
        as_status retval = does_py_dict_contain_valid_keys(
            err, py_policy, py_map_policy_valid_keys,
            POLICY_DICTIONARY_ADJECTIVE_FOR_ERROR_MESSAGE);
        if (retval == -1) {
            return as_error_update(err, AEROSPIKE_ERR,
                                   ERR_MSG_FAILED_TO_VALIDATE_POLICY_KEYS);
        }
        else if (retval == 0) {
            return err->code;
        }
    }

    // Defaults
    uint32_t map_write_flags = AS_MAP_WRITE_DEFAULT;
    bool persist_index = false;

    as_map_order map_order = AS_MAP_UNORDERED;
    int tmp_value;
    bool found = false;
    if (get_enum_from_py_dict(err, py_policy, "map_order", &tmp_value,
                              AS_MAP_UNORDERED, AS_MAP_KEY_VALUE_ORDERED, true,
                              &found) != AEROSPIKE_OK) {
        return err->code;
    }
    if (found) {
        map_order = (as_map_order)tmp_value;
    }

    MAP_POLICY_SET_FIELD(map_write_flags, PyLong_AsUnsignedLong);

    PyObject *py_persist_index =
        PyDict_GetItemString(py_policy, "persist_index");
    if (py_persist_index) {
        if (PyBool_Check(py_persist_index)) {
            persist_index = (bool)PyObject_IsTrue(py_persist_index);
        }
        else {
            // persist_index value must be valid if it is set
            return as_error_update(err, AEROSPIKE_ERR_PARAM,
                                   "persist_index is not a boolean");
        }
    }

    as_map_policy_set_all(policy, map_order, map_write_flags, persist_index);

    return err->code;
}

as_status pyobject_to_list_policy(as_error *err, PyObject *py_policy,
                                  as_list_policy *list_policy,
                                  bool validate_keys)
{
    as_list_policy_init(list_policy);

    if (!py_policy || py_policy == Py_None) {
        return AEROSPIKE_OK;
    }

    if (!PyDict_Check(py_policy)) {
        return as_error_update(err, AEROSPIKE_ERR_PARAM,
                               "List policy must be a dictionary.");
    }

    if (validate_keys) {
        as_status retval = does_py_dict_contain_valid_keys(
            err, py_policy, py_list_policy_valid_keys,
            POLICY_DICTIONARY_ADJECTIVE_FOR_ERROR_MESSAGE);
        if (retval == -1) {
            return as_error_update(err, AEROSPIKE_ERR,
                                   ERR_MSG_FAILED_TO_VALIDATE_POLICY_KEYS);
        }
        else if (retval == 0) {
            return err->code;
        }
    }

    int tmp_value;
    as_list_order list_order = AS_LIST_UNORDERED;
    bool found = false;
    if (get_enum_from_py_dict(err, py_policy, "list_order", &tmp_value,
                              AS_LIST_UNORDERED, AS_LIST_ORDERED, true,
                              &found) != AEROSPIKE_OK) {
        return err->code;
    }
    if (found) {
        list_order = (as_list_order)tmp_value;
    }

    as_list_write_flags flags = AS_LIST_WRITE_DEFAULT;
    found = false;
    if (get_enum_from_py_dict(
            err, py_policy, "write_flags", &tmp_value, AS_LIST_WRITE_DEFAULT,
            AS_LIST_WRITE_PARTIAL * 2 - 1, true, &found) != AEROSPIKE_OK) {
        return err->code;
    }
    if (found) {
        flags = (as_list_write_flags)tmp_value;
    }

    as_list_policy_set(list_policy, list_order, flags);

    return AEROSPIKE_OK;
}

as_status pyobject_to_hll_policy(as_error *err, PyObject *py_policy,
                                 as_hll_policy *hll_policy, bool validate_keys)
{
    as_hll_policy_init(hll_policy);

    if (!py_policy || py_policy == Py_None) {
        return AEROSPIKE_OK;
    }

    if (!PyDict_Check(py_policy)) {
        return as_error_update(err, AEROSPIKE_ERR_PARAM,
                               "Hll policy must be a dictionary.");
    }

    if (validate_keys) {
        as_status retval = does_py_dict_contain_valid_keys(
            err, py_policy, py_hll_policy_valid_keys,
            POLICY_DICTIONARY_ADJECTIVE_FOR_ERROR_MESSAGE);
        if (retval == -1) {
            return as_error_update(err, AEROSPIKE_ERR,
                                   ERR_MSG_FAILED_TO_VALIDATE_POLICY_KEYS);
        }
        else if (retval == 0) {
            return err->code;
        }
    }

    int tmp_value;
    as_hll_write_flags flags;
    bool found = false;
    if (get_enum_from_py_dict(
            err, py_policy, "flags", &tmp_value, AS_HLL_WRITE_DEFAULT,
            AS_HLL_WRITE_ALLOW_FOLD * 2 - 1, true, &found) != AEROSPIKE_OK) {
        return err->code;
    }

    if (found) {
        flags = (as_hll_write_flags)tmp_value;
        as_hll_policy_set_write_flags(hll_policy, flags);
    }

    return AEROSPIKE_OK;
}

#define INVALID_ATTR_TYPE_ERROR_MSG "MetricsPolicy.%s must be a %s type"

#define GET_ATTR_ERROR_MSG "Unable to fetch %s attribute"

// When allow_none is true, None leaves *out at the C client default.
static int set_metrics_bool_field(as_error *err, PyObject *py_metrics_policy,
                                  const char *name, bool allow_none, bool *out)
{
    PyObject *py_value = PyObject_GetAttrString(py_metrics_policy, name);
    if (!py_value) {
        return as_error_update(err, AEROSPIKE_ERR_PARAM, GET_ATTR_ERROR_MSG,
                               name);
    }
    if (allow_none && py_value == Py_None) {
        Py_DECREF(py_value);
        return AEROSPIKE_OK;
    }
    if (!PyBool_Check(py_value)) {
        Py_DECREF(py_value);
        const char *expected_type = allow_none ? "bool or None" : "bool";
        return as_error_update(err, AEROSPIKE_ERR_PARAM,
                               INVALID_ATTR_TYPE_ERROR_MSG, name,
                               expected_type);
    }
    *out = py_value == Py_True;
    Py_DECREF(py_value);
    return AEROSPIKE_OK;
}

static int set_metrics_uint32_field(as_error *err, PyObject *py_metrics_policy,
                                    const char *name, uint32_t *out)
{
    PyObject *py_value = PyObject_GetAttrString(py_metrics_policy, name);
    if (!py_value) {
        return as_error_update(err, AEROSPIKE_ERR_PARAM, GET_ATTR_ERROR_MSG,
                               name);
    }
    uint32_t value = convert_pyobject_to_uint32_t(py_value);
    Py_DECREF(py_value);
    if (PyErr_Occurred()) {
        return as_error_update(err, AEROSPIKE_ERR_PARAM,
                               INVALID_ATTR_TYPE_ERROR_MSG, name,
                               "unsigned 32-bit integer");
    }
    *out = value;
    return AEROSPIKE_OK;
}

int as_metrics_policy_set_using_pyobject(as_error *err,
                                         PyObject *py_metrics_policy,
                                         as_metrics_policy *metrics_policy)
{
    if (!is_pyobj_correct_as_helpers_type(py_metrics_policy, "metrics",
                                          "MetricsPolicy", false)) {
        return as_error_update(
            err, AEROSPIKE_ERR_PARAM,
            "policy parameter must be an aerospike_helpers.MetricsPolicy type");
    }

    PyObject *py_report_dir =
        PyObject_GetAttrString(py_metrics_policy, "report_dir");
    if (!py_report_dir) {
        as_error_update(err, AEROSPIKE_ERR_PARAM, GET_ATTR_ERROR_MSG,
                        "report_dir");
        goto error;
    }
    const char *report_dir = convert_pyobject_to_str(py_report_dir);
    if (!report_dir) {
        Py_DECREF(py_report_dir);
        as_error_update(err, AEROSPIKE_ERR_PARAM, INVALID_ATTR_TYPE_ERROR_MSG,
                        "report_dir", "str");
        goto error;
    }
    if (strlen(report_dir) >= sizeof(metrics_policy->report_dir)) {
        Py_DECREF(py_report_dir);
        as_error_update(err, AEROSPIKE_ERR_PARAM,
                        "MetricsPolicy.report_dir must be less than 256 chars");
        goto error;
    }
    strcpy(metrics_policy->report_dir, report_dir);
    Py_DECREF(py_report_dir);

    const char *report_size_limit_attr_name = "report_size_limit";
    PyObject *py_report_size_limit =
        PyObject_GetAttrString(py_metrics_policy, report_size_limit_attr_name);
    if (!py_report_size_limit) {
        as_error_update(err, AEROSPIKE_ERR_PARAM, GET_ATTR_ERROR_MSG,
                        report_size_limit_attr_name);
        goto error;
    }

    uint64_t report_size_limit =
        convert_pyobject_to_uint64_t(py_report_size_limit);
    Py_DECREF(py_report_size_limit);
    if (PyErr_Occurred()) {
        as_error_update(err, AEROSPIKE_ERR_PARAM, INVALID_ATTR_TYPE_ERROR_MSG,
                        report_size_limit_attr_name, "unsigned 64-bit integer");
        goto error;
    }
    metrics_policy->report_size_limit = report_size_limit;

    const char *uint8_field_names[] = {"latency_columns", "latency_shift"};
    uint8_t *field_refs[] = {&metrics_policy->latency_columns,
                             &metrics_policy->latency_shift};
    for (unsigned long i = 0;
         i < sizeof(uint8_field_names) / sizeof(uint8_field_names[0]); i++) {
        PyObject *py_attr_value =
            PyObject_GetAttrString(py_metrics_policy, uint8_field_names[i]);
        if (!py_attr_value) {
            as_error_update(err, AEROSPIKE_ERR_PARAM, GET_ATTR_ERROR_MSG,
                            uint8_field_names[i]);
            goto error;
        }

        uint8_t attr_value = convert_pyobject_to_uint8_t(py_attr_value);
        Py_DECREF(py_attr_value);
        if (PyErr_Occurred()) {
            as_error_update(err, AEROSPIKE_ERR_PARAM,
                            INVALID_ATTR_TYPE_ERROR_MSG, uint8_field_names[i],
                            "unsigned 8-bit integer");
            goto error;
        }
        *field_refs[i] = attr_value;
    }

    const char *latency_unit_field_name = "latency_unit";
    PyObject *py_latency_unit =
        PyObject_GetAttrString(py_metrics_policy, latency_unit_field_name);
    if (!py_latency_unit) {
        as_error_update(err, AEROSPIKE_ERR_PARAM, GET_ATTR_ERROR_MSG,
                        latency_unit_field_name);
        goto error;
    }
    uint8_t latency_unit = convert_pyobject_to_uint8_t(py_latency_unit);
    Py_DECREF(py_latency_unit);
    if (PyErr_Occurred()) {
        as_error_update(err, AEROSPIKE_ERR_PARAM, INVALID_ATTR_TYPE_ERROR_MSG,
                        latency_unit_field_name, "unsigned 8-bit integer");
        goto error;
    }
    if (latency_unit > AS_METRICS_LATENCY_MICROSECONDS) {
        as_error_update(err, AEROSPIKE_ERR_PARAM,
                        "MetricsPolicy.latency_unit must be "
                        "LATENCY_MILLISECONDS or LATENCY_MICROSECONDS");
        goto error;
    }
    metrics_policy->latency_unit = (as_metrics_latency_unit)latency_unit;

    as_status result =
        set_metrics_bool_field(err, py_metrics_policy, "operational_enabled",
                               true, &metrics_policy->operational_enabled);
    if (result != AEROSPIKE_OK) {
        goto error;
    }
    result = set_metrics_bool_field(err, py_metrics_policy, "usage_enabled",
                                    false, &metrics_policy->usage_enabled);
    if (result != AEROSPIKE_OK) {
        goto error;
    }

    const char *export_interval_field_name = "export_interval";
    PyObject *py_export_interval =
        PyObject_GetAttrString(py_metrics_policy, export_interval_field_name);
    if (!py_export_interval) {
        as_error_update(err, AEROSPIKE_ERR_PARAM, GET_ATTR_ERROR_MSG,
                        export_interval_field_name);
        goto error;
    }
    const char *export_interval = convert_pyobject_to_str(py_export_interval);
    if (!export_interval) {
        Py_DECREF(py_export_interval);
        as_error_update(err, AEROSPIKE_ERR_PARAM, INVALID_ATTR_TYPE_ERROR_MSG,
                        export_interval_field_name, "str");
        goto error;
    }
    if (strlen(export_interval) >= sizeof(metrics_policy->export_interval)) {
        Py_DECREF(py_export_interval);
        as_error_update(
            err, AEROSPIKE_ERR_PARAM,
            "MetricsPolicy.export_interval must be less than 32 chars");
        goto error;
    }
    strcpy(metrics_policy->export_interval, export_interval);
    Py_DECREF(py_export_interval);

    result = set_metrics_uint32_field(err, py_metrics_policy, "sampler_range",
                                      &metrics_policy->sampler_range);
    if (result != AEROSPIKE_OK) {
        goto error;
    }
    result =
        set_metrics_uint32_field(err, py_metrics_policy, "sampler_threshold",
                                 &metrics_policy->sampler_threshold);
    if (result != AEROSPIKE_OK) {
        goto error;
    }
    if (metrics_policy->sampler_range < 1) {
        as_error_update(err, AEROSPIKE_ERR_PARAM,
                        "MetricsPolicy.sampler_range must be at least 1");
        goto error;
    }
    if (metrics_policy->sampler_threshold > metrics_policy->sampler_range) {
        as_error_update(err, AEROSPIKE_ERR_PARAM,
                        "MetricsPolicy.sampler_threshold must be less than or "
                        "equal to sampler_range");
        goto error;
    }

    const char *labels_attr_name = "labels";
    PyObject *py_labels =
        PyObject_GetAttrString(py_metrics_policy, labels_attr_name);
    if (!py_labels) {
        as_error_update(err, AEROSPIKE_ERR_PARAM, GET_ATTR_ERROR_MSG,
                        labels_attr_name);
        goto error;
    }
    else if (PyDict_Check(py_labels)) {
        PyObject *py_label_name, *py_label_value;
        Py_ssize_t pos = 0;
        while (PyDict_Next(py_labels, &pos, &py_label_name, &py_label_value)) {
            const char *label_name = convert_pyobject_to_str(py_label_name);
            if (label_name == NULL) {
                as_error_update(err, AEROSPIKE_ERR_PARAM,
                                INVALID_ATTR_TYPE_ERROR_MSG, labels_attr_name,
                                "dict[str, str]");
                goto while_error;
            }
            const char *label_value = convert_pyobject_to_str(py_label_value);
            if (label_value == NULL) {
                as_error_update(err, AEROSPIKE_ERR_PARAM,
                                INVALID_ATTR_TYPE_ERROR_MSG, labels_attr_name,
                                "dict[str, str]");
                goto while_error;
            }

            as_metrics_policy_add_label(metrics_policy, label_name,
                                        label_value);
            continue;

        while_error:
            Py_DECREF(py_labels);
            goto error;
        }
        Py_DECREF(py_labels);
    }
    else {
        Py_DECREF(py_labels);
        as_error_update(err, AEROSPIKE_ERR_PARAM, INVALID_ATTR_TYPE_ERROR_MSG,
                        labels_attr_name, "dict[str, str]");
        goto error;
    }

    result = as_metrics_policy_add_exporters_from_pyobject(
        err, py_metrics_policy, metrics_policy);
    if (result != AEROSPIKE_OK) {
        goto error;
    }

    return 0;

error:
    return -1;
}
