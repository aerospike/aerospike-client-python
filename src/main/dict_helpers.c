#include <Python.h>

#include "client.h"
#include "conversions.h"
#include "dict_helpers.h"
#include "exceptions.h"
#include "policy.h"
#include "pythoncapi_compat.h"

as_status get_bool_from_pyargs(as_error *err, char *key, PyObject *op_dict,
                               bool *boolean)
{
    PyObject *py_val = PyDict_GetItemString(op_dict, key);
    if (!py_val) {
        // op_dict does not contain key
        return as_error_update(err, AEROSPIKE_ERR_PARAM, "Failed to convert %s",
                               key);
    }

    if (!PyBool_Check(py_val)) {
        return as_error_update(err, AEROSPIKE_ERR_PARAM,
                               "key %s does not point to a boolean in the dict",
                               key);
    }

    *boolean = (bool)PyObject_IsTrue(py_val);
    return AEROSPIKE_OK;
}

as_status get_bin(as_error *err, PyObject *op_dict, as_vector *unicodeStrVector,
                  char **binName)
{
    return get_str(err, AS_PY_BIN_KEY, op_dict, unicodeStrVector, binName,
                   true);
}

/*
The caller of this does not own the pointer to binName, and should not free it. It is either
held by Python, or is added to the list of chars to free later.
*/

as_status get_str(as_error *err, const char *key, PyObject *op_dict,
                  as_vector *unicodeStrVector, char **str_ref, bool is_optional)
{
    PyObject *intermediateUnicode = NULL;

    PyObject *py_bin = PyDict_GetItemString(op_dict, key);

    if (!py_bin || Py_IsNone(py_bin)) {
        if (is_optional) {
            return AEROSPIKE_OK;
        }
        else {
            return as_error_update(err, AEROSPIKE_ERR_PARAM,
                                   "Operation must contain a \"%s\" entry",
                                   key);
        }
    }

    if (string_and_pyuni_from_pystring(py_bin, &intermediateUnicode, str_ref,
                                       err) != AEROSPIKE_OK) {
        return err->code;
    }

    if (intermediateUnicode) {
        /*
            If this happened, we have an  extra pyobject. For historical reasons, we are strduping it's char value,
            then decref'ing the item itself.
            and storing the char* on a list of items to delete.
            */
        char *dupStr = strdup(*str_ref);
        *str_ref = dupStr;
        as_vector_append(unicodeStrVector, dupStr);
        Py_DECREF(intermediateUnicode);
    }
    return AEROSPIKE_OK;
}

as_status get_asval(AerospikeClient *self, as_error *err, char *key,
                    PyObject *op_dict, as_val **val,
                    as_static_pool *static_pool, int serializer_type,
                    bool required)
{
    *val = NULL;
    PyObject *py_val = PyDict_GetItemString(op_dict, key);
    if (!py_val) {
        if (required) {
            return as_error_update(err, AEROSPIKE_ERR_PARAM,
                                   "Operation must contain a \"%s\" entry",
                                   key);
        }
        else {
            *val = NULL;
            return AEROSPIKE_OK;
        }
    }

    /* If the value isn't required, None indicates that it isn't provided */
    if (py_val == Py_None && !required) {
        *val = NULL;
        return AEROSPIKE_OK;
    }
    return as_val_new_from_pyobject(self, err, py_val, val, static_pool,
                                    serializer_type);
}

as_status get_val_list(AerospikeClient *self, as_error *err,
                       const char *list_key, PyObject *op_dict,
                       as_list **list_val, as_static_pool *static_pool,
                       int serializer_type)
{
    *list_val = NULL;
    PyObject *py_val = PyDict_GetItemString(op_dict, list_key);
    if (!py_val) {
        return as_error_update(err, AEROSPIKE_ERR_PARAM,
                               "Operation must contain a \"%s\" entry",
                               list_key);
    }
    if (!PyList_Check(py_val)) {
        return as_error_update(err, AEROSPIKE_ERR_PARAM,
                               "Value must be a list");
    }
    return pyobject_to_list(self, err, py_val, list_val, static_pool,
                            serializer_type);
}

as_status get_int64_t(as_error *err, const char *key, PyObject *op_dict,
                      int64_t *i64_valptr)
{
    bool found = false;
    if (get_optional_int64_t(err, key, op_dict, i64_valptr, &found) !=
        AEROSPIKE_OK) {
        return err->code;
    }

    if (!found) {
        return as_error_update(err, AEROSPIKE_ERR_PARAM,
                               "Operation missing required entry %s", key);
    }
    return AEROSPIKE_OK;
}

as_status get_optional_int64_t(as_error *err, const char *key,
                               PyObject *op_dict, int64_t *i64_valptr,
                               bool *found)
{
    *found = false;
    PyObject *py_val = PyDict_GetItemString(op_dict, key);
    if (!py_val || Py_IsNone(py_val)) {
        return AEROSPIKE_OK;
    }

    if (!PyLong_Check(py_val)) {
        return as_error_update(err, AEROSPIKE_ERR_PARAM,
                               "%s must be an integer", key);
    }

    *i64_valptr = (int64_t)PyLong_AsLongLong(py_val);
    if (PyErr_Occurred()) {
        if (PyErr_ExceptionMatches(PyExc_OverflowError)) {
            return as_error_update(err, AEROSPIKE_ERR_PARAM, "%s too large",
                                   key);
        }
        return as_error_update(err, AEROSPIKE_ERR_PARAM, "Failed to convert %s",
                               key);
    }

    *found = true;
    return AEROSPIKE_OK;
}

as_status get_uint64_t(as_error *err, const char *key, PyObject *op_dict,
                       uint64_t *ui64_valptr)
{
    PyObject *py_val = PyDict_GetItemString(op_dict, key);
    if (!py_val) {
        return as_error_update(err, AEROSPIKE_ERR_PARAM,
                               "Operation missing required entry %s", key);
    }

    if (!PyLong_Check(py_val)) {
        return as_error_update(err, AEROSPIKE_ERR_PARAM,
                               "%s must be an integer", key);
    }

    *ui64_valptr = (uint64_t)PyLong_AsUnsignedLongLong(py_val);
    if (PyErr_Occurred()) {
        if (PyErr_ExceptionMatches(PyExc_OverflowError)) {
            return as_error_update(err, AEROSPIKE_ERR_PARAM, "%s too large",
                                   key);
        }
        return as_error_update(err, AEROSPIKE_ERR_PARAM, "Failed to convert %s",
                               key);
    }

    return AEROSPIKE_OK;
}

#define OUT_OF_BOUNDS_MESSAGE                                                  \
    "%s must be inclusively between %d and %d, but received %" PRId64          \
    " instead."

static inline as_status
get_bound_int_from_py_dict(as_error *err, PyObject *py_dict, const char *key,
                           int *int_pointer, int min_bound, int max_bound,
                           bool is_optional, bool warn_if_out_of_bounds,
                           bool *found_ref)
{
    int64_t int64 = -1;
    bool found = false;
    if (get_optional_int64_t(err, key, py_dict, &int64, &found) !=
        AEROSPIKE_OK) {
        return err->code;
    }

    if (!found) {
        if (!is_optional) {
            as_error_update(err, AEROSPIKE_ERR_PARAM,
                            "Operation missing required entry %s", key);
        }
        return err->code;
    }

    // Integer was found
    if (int64 < INT_MIN || int64 > INT_MAX) {
        as_error_update(err, AEROSPIKE_ERR_PARAM, "%s too large for C int.",
                        key);
        return err->code;
    }

    if (int64 < min_bound || int64 > max_bound) {
        int warning_failed = 0;
        if (warn_if_out_of_bounds) {
            warning_failed = PyErr_WarnFormat(
                PyExc_DeprecationWarning, STACK_LEVEL, OUT_OF_BOUNDS_MESSAGE,
                key, min_bound, max_bound, int64);
        }

        if (warn_if_out_of_bounds == false || warning_failed) {
            as_error_update(err, AEROSPIKE_ERR_PARAM, OUT_OF_BOUNDS_MESSAGE,
                            key, min_bound, max_bound, int64);
            return err->code;
        }
    }

    if (found_ref) {
        *found_ref = true;
    }
    *int_pointer = int64;

    return err->code;
}

// clang-format off
as_status get_enum_from_py_dict(
    as_error *err,
    PyObject *py_dict,
    const char *key,
    int *int_pointer,
    int min_bound,
    int max_bound,
    bool is_optional,
    bool *int_was_found)
{
    return get_bound_int_from_py_dict(err, py_dict, key, int_pointer, min_bound,
                                      max_bound, is_optional, false, int_was_found);
}

as_status get_int_from_py_dict(as_error *err, PyObject *py_dict, const char *key, int *int_pointer, bool is_optional, bool *int_was_found)
{
    return get_bound_int_from_py_dict(err, py_dict, key, int_pointer, INT_MIN,
                                      INT_MAX, is_optional, false, int_was_found);
}
// clang-format on

int get_pyobject_from_py_dict(as_error *err, PyObject *py_dict, const char *key,
                              const char *option_name, PyObject **py_value)
{
    int retval = PyDict_GetItemStringRef(py_dict, key, py_value);
    if (retval == -1) {
        as_error_update_from_raised_exc(err, AEROSPIKE_ERR_CLIENT, option_name);
        return -1;
    }
    if (retval == 1 && Py_IsNone(*py_value)) {
        Py_DECREF(*py_value);
        *py_value = NULL;
        return 0;
    }
    return retval;
}

as_status get_uint32_from_py_dict(as_error *err, PyObject *py_dict,
                                  const char *key, const char *option_name,
                                  uint32_t *value)
{
    PyObject *py_value = NULL;
    int retval =
        get_pyobject_from_py_dict(err, py_dict, key, option_name, &py_value);
    if (retval != 1) {
        return err->code;
    }

    uint32_t number = convert_pyobject_to_uint32_t(py_value);
    Py_DECREF(py_value);
    if (PyErr_Occurred()) {
        return as_error_update_from_raised_exc(err, AEROSPIKE_ERR_PARAM,
                                               option_name);
    }
    *value = number;
    return AEROSPIKE_OK;
}

as_status get_uint16_from_py_dict(as_error *err, PyObject *py_dict,
                                  const char *key, const char *option_name,
                                  uint16_t *value)
{
    PyObject *py_value = NULL;
    int retval =
        get_pyobject_from_py_dict(err, py_dict, key, option_name, &py_value);
    if (retval != 1) {
        return err->code;
    }

    uint16_t number = convert_pyobject_to_uint16_t(py_value);
    Py_DECREF(py_value);
    if (PyErr_Occurred()) {
        return as_error_update_from_raised_exc(err, AEROSPIKE_ERR_PARAM,
                                               option_name);
    }
    *value = number;
    return AEROSPIKE_OK;
}

as_status get_list_return_type(as_error *err, PyObject *op_dict,
                               int *return_type)
{
    int64_t int64_return_type;
    int py_bool_val = -1;

    if (get_int64_t(err, AS_PY_LIST_RETURN_KEY, op_dict, &int64_return_type) !=
        AEROSPIKE_OK) {
        return err->code;
    }
    *return_type = int64_return_type;
    PyObject *py_inverted =
        PyDict_GetItemString(op_dict, "inverted"); //NOT A MAGIC STRING

    if (py_inverted) {
        py_bool_val = PyObject_IsTrue(py_inverted);
        /* Essentially bool(py_bool_val) failed, so we raise an exception*/
        if (py_bool_val == -1) {
            return as_error_update(err, AEROSPIKE_ERR_PARAM,
                                   "Invalid inverted option");
        }
        if (py_bool_val == 1) {
            *return_type |= AS_LIST_RETURN_INVERTED;
        }
    }

    return AEROSPIKE_OK;
}

as_status get_list_policy(as_error *err, PyObject *op_dict,
                          as_list_policy *policy, bool *found,
                          bool validate_keys)
{
    *found = false;

    PyObject *list_policy = PyDict_GetItemString(op_dict, AS_PY_LIST_POLICY);

    if (list_policy) {
        if (pyobject_to_list_policy(err, list_policy, policy, validate_keys) !=
            AEROSPIKE_OK) {
            return err->code;
        }
        /* We succesfully converted the policy*/
        *found = true;
    }

    return AEROSPIKE_OK;
}

as_status get_map_return_type(as_error *err, PyObject *op_dict,
                              int *return_type)
{
    int64_t int64_return_type;
    int py_bool_val = -1;

    if (get_int64_t(err, AS_PY_MAP_RETURN_KEY, op_dict, &int64_return_type) !=
        AEROSPIKE_OK) {
        return err->code;
    }
    *return_type = int64_return_type;
    PyObject *py_inverted = PyDict_GetItemString(
        op_dict, AS_PY_RETURN_INVERTED_KEY); //NOT A MAGIC STRING

    if (py_inverted) {
        py_bool_val = PyObject_IsTrue(py_inverted);
        /* Essentially bool(py_bool_val) failed, so we raise an exception */
        if (py_bool_val == -1) {
            return as_error_update(err, AEROSPIKE_ERR_PARAM,
                                   "Invalid inverted option");
        }
        if (py_bool_val == 1) {
            *return_type |= AS_MAP_RETURN_INVERTED;
        }
    }

    return AEROSPIKE_OK;
}
