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
#include <string.h>

#include <aerospike/as_arraylist.h>
#include <aerospike/as_error.h>

#include "cdt_types.h"
#include "client.h"
#include "conversions.h"
#include "exceptions.h"
#include "policy.h"
#include "query.h"

static int check_for_illegal_udf_arg(PyObject *py_arg)
{
    if (PyList_Check(py_arg)) {
        int recursion_status =
            Py_EnterRecursiveCall(" while validating UDF arguments");
        if (recursion_status != 0) {
            return -1;
        }

        Py_ssize_t size = PyList_Size(py_arg);
        if (size == -1) {
            Py_LeaveRecursiveCall();
            return -1;
        }

        for (Py_ssize_t i = 0; i < size; i++) {
            PyObject *py_item = PyList_GetItem(py_arg, i);
            if (py_item == NULL) {
                Py_LeaveRecursiveCall();
                return -1;
            }

            int item_status = check_for_illegal_udf_arg(py_item);
            if (item_status != 0) {
                Py_LeaveRecursiveCall();
                return item_status;
            }
        }

        Py_LeaveRecursiveCall();
        return 0;
    }

    if (PyDict_Check(py_arg)) {
        int recursion_status =
            Py_EnterRecursiveCall(" while validating UDF arguments");
        if (recursion_status != 0) {
            return -1;
        }

        PyObject *py_values = PyDict_Values(py_arg);
        if (py_values == NULL) {
            Py_LeaveRecursiveCall();
            return -1;
        }

        int values_status = check_for_illegal_udf_arg(py_values);
        Py_DECREF(py_values);
        Py_LeaveRecursiveCall();
        return values_status;
    }

    if (PyLong_Check(py_arg) || PyFloat_Check(py_arg) ||
        PyUnicode_Check(py_arg) || PyBool_Check(py_arg) ||
        !strcmp(py_arg->ob_type->tp_name, "aerospike.Geospatial") ||
        PyByteArray_Check(py_arg) || py_arg == Py_None ||
        !strcmp(py_arg->ob_type->tp_name, "aerospike.null") ||
        AS_Matches_Classname(py_arg, AS_CDT_WILDCARD_NAME) ||
        AS_Matches_Classname(py_arg, AS_CDT_INFINITE_NAME) ||
        PyBytes_Check(py_arg)) {
        return 0;
    }

    return 1;
}

AerospikeQuery *AerospikeQuery_Apply(AerospikeQuery *self, PyObject *args,
                                     PyObject *kwds)
{

    // Python function arguments
    PyObject *py_module = NULL;
    PyObject *py_function = NULL;
    PyObject *py_args = NULL;

    PyObject *py_umodule = NULL;
    PyObject *py_ufunction = NULL;
    // Python function keyword arguments
    static char *kwlist[] = {"module", "function", "arguments", NULL};

    if (!PyArg_ParseTupleAndKeywords(args, kwds, "OO|O:apply", kwlist,
                                     &py_module, &py_function, &py_args)) {
        return NULL;
    }

    as_static_pool static_pool;
    memset(&static_pool, 0, sizeof(static_pool));

    // Aerospike error object
    as_error err;
    // Initialize error object
    as_error_init(&err);

    if (!self || !self->client->as) {
        as_error_update(&err, AEROSPIKE_ERR_PARAM, "Invalid query object");
        goto CLEANUP;
    }

    if (!self->client->is_conn_16) {
        as_error_update(&err, AEROSPIKE_ERR_CLUSTER,
                        "No connection to aerospike cluster");
        goto CLEANUP;
    }

    self->client->is_client_put_serializer = false;

    // Aerospike API Arguments
    char *module = NULL;
    char *function = NULL;
    as_arraylist *arglist = NULL;

    if (PyUnicode_Check(py_module)) {
        py_umodule = PyUnicode_AsUTF8String(py_module);
        if (py_umodule == NULL) {
            goto CLEANUP;
        }

        module = PyBytes_AsString(py_umodule);
        if (module == NULL) {
            goto CLEANUP;
        }
    }
    else {
        as_error_update(
            &err, AEROSPIKE_ERR_CLIENT,
            "udf module argument must be a string or unicode string");
        goto CLEANUP;
    }

    if (PyUnicode_Check(py_function)) {
        py_ufunction = PyUnicode_AsUTF8String(py_function);
        if (py_ufunction == NULL) {
            goto CLEANUP;
        }

        function = PyBytes_AsString(py_ufunction);
        if (function == NULL) {
            goto CLEANUP;
        }
    }
    else {
        as_error_update(
            &err, AEROSPIKE_ERR_CLIENT,
            "udf function argument must be a string or unicode string");
        goto CLEANUP;
    }

    if (py_args) {
        if (PyList_Check(py_args)) {

            Py_ssize_t size = PyList_Size(py_args);
            if (size == -1) {
                goto CLEANUP;
            }

            int udf_args_status = check_for_illegal_udf_arg(py_args);
            if (udf_args_status == -1) {
                goto CLEANUP;
            }
            if (udf_args_status == 1) {
                as_error_update(&err, AEROSPIKE_ERR_CLIENT,
                                "udf function argument type must be supported "
                                "by Aerospike");
                goto CLEANUP;
            }

            arglist = as_arraylist_new(size, 0);
            if (arglist == NULL) {
                as_error_update(&err, AEROSPIKE_ERR_CLIENT,
                                "Unable to allocate UDF argument list");
                goto CLEANUP;
            }

            for (Py_ssize_t i = 0; i < size; i++) {
                PyObject *py_val = PyList_GetItem(py_args, i);
                if (py_val == NULL) {
                    as_arraylist_destroy(arglist);
                    goto CLEANUP;
                }

                as_val *val = NULL;
                as_val_new_from_pyobject(self->client, &err, py_val, &val,
                                         &static_pool, SERIALIZER_PYTHON);
                if (PyErr_Occurred() != NULL) {
                    as_arraylist_destroy(arglist);
                    goto CLEANUP;
                }
                if (err.code != AEROSPIKE_OK) {
                    as_error_update(&err, err.code, NULL);
                    as_arraylist_destroy(arglist);
                    goto CLEANUP;
                }

                int append_status = as_arraylist_append(arglist, val);
                if (append_status != AS_ARRAYLIST_OK) {
                    as_val_destroy(val);
                    as_error_update(&err, AEROSPIKE_ERR_CLIENT,
                                    "Unable to append UDF argument");
                    as_arraylist_destroy(arglist);
                    goto CLEANUP;
                }
            }
        }
        else {
            as_error_update(
                &err, AEROSPIKE_ERR_CLIENT,
                "udf function arguments must be enclosed in a list");
            goto CLEANUP;
        }
    }
    Py_BEGIN_ALLOW_THREADS
    as_query_apply(&self->query, module, function, (as_list *)arglist);
    Py_END_ALLOW_THREADS
CLEANUP:
    POOL_DESTROY(&static_pool);

    if (py_ufunction) {
        Py_DECREF(py_ufunction);
    }

    if (py_umodule) {
        Py_DECREF(py_umodule);
    }

    if (PyErr_Occurred() != NULL) {
        return NULL;
    }

    if (err.code != AEROSPIKE_OK) {
        raise_exception_base(&err, Py_None, Py_None, py_module, py_function,
                             Py_None);
        return NULL;
    }

    Py_INCREF(self);
    return self;
}
