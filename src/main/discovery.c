/*******************************************************************************
 * Copyright 2026 Aerospike, Inc.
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
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#include <aerospike/as_config.h>
#include <aerospike/as_discovery.h>
#include <aerospike/as_error.h>
#include <aerospike/as_host.h>
#include <aerospike/as_vector.h>

#include "conversions.h"
#include "dict_helpers.h"
#include "discovery.h"
#include "exceptions.h"
#include "pythoncapi_compat.h"
#include "types.h"

#define HELPERS_DISCOVERY_MODULE "aerospike_helpers.discovery"
#define PROVIDER_CLASS "SeedCandidateProvider"
#define CONTEXT_CLASS "SeedCandidateContext"
#define REFRESH_METHOD "refresh_seed_candidates"

enum seed_provider_kind {
    SEED_PROVIDER_STATIC,
    SEED_PROVIDER_DNS,
    SEED_PROVIDER_AWS
};

struct named_enum_value {
    const char *name;
    int value;
};

// Maps the names a string option accepts to C enum values. values ends with a
// NULL name.
struct named_enum {
    bool ignore_case;
    struct named_enum_value values[5];
};

// Large enough for the quoted, comma-separated names of any named_enum
#define NAMED_ENUM_NAMES_SIZE 128

// Large enough for "discovery.aws.filters[<index>].values"
#define AWS_FILTER_OPTION_SIZE 64

static const struct named_enum merge_policies = {
    false,
    {{"merge", AS_SEED_MERGE},
     {"replace", AS_SEED_REPLACE},
     {"discovery_only", AS_SEED_DISCOVERY_ONLY},
     {NULL, 0}}};

static const struct named_enum execution_modes = {
    false,
    {{"thread", AS_DISCOVERY_EXECUTION_THREAD},
     {"tend", AS_DISCOVERY_EXECUTION_TEND},
     {NULL, 0}}};

static const struct named_enum seed_providers = {
    false,
    {{"static", SEED_PROVIDER_STATIC},
     {"dns", SEED_PROVIDER_DNS},
     {"aws-tags", SEED_PROVIDER_AWS},
     {NULL, 0}}};

static const struct named_enum dns_record_types = {
    true, {{"a", AS_DNS_RECORD_A}, {"srv", AS_DNS_RECORD_SRV}, {NULL, 0}}};

static const struct named_enum aws_address_fields = {
    false,
    {{"private_ip", AS_AWS_ADDRESS_PRIVATE_IP},
     {"public_ip", AS_AWS_ADDRESS_PUBLIC_IP},
     {"private_dns", AS_AWS_ADDRESS_PRIVATE_DNS},
     {"public_dns", AS_AWS_ADDRESS_PUBLIC_DNS},
     {NULL, 0}}};

static const struct named_enum translators = {
    false,
    {{"static-map", AS_TRANSLATOR_STATIC_MAP},
     {"port-map", AS_TRANSLATOR_PORT_MAP},
     {"pass-through", AS_TRANSLATOR_PASS_THROUGH},
     {NULL, 0}}};

static const struct named_enum miss_policies = {
    false,
    {{"pass_through", AS_TRANSLATION_PASS_THROUGH},
     {"strict", AS_TRANSLATION_STRICT},
     {NULL, 0}}};

/*******************************************************************************
 * Option parsing
 ******************************************************************************/

// In these helpers, option_name is the same as in get_pyobject_from_py_dict()
// (see dict_helpers.h). The same applies to as_addr_map_new_from_pyobject()
// (see discovery.h).

static as_status check_dict(as_error *err, PyObject *py_value,
                            const char *option_name)
{
    if (PyDict_Check(py_value)) {
        return AEROSPIKE_OK;
    }
    return as_error_update(err, AEROSPIKE_ERR_PARAM,
                           "%s must be a dict, but a %s was received instead",
                           option_name, Py_TYPE(py_value)->tp_name);
}

static as_status check_dict_keys(as_error *err, PyObject *py_dict,
                                 PyObject *py_valid_keys, bool validate_keys)
{
    if (!validate_keys) {
        return AEROSPIKE_OK;
    }

    int retval = does_py_dict_contain_valid_keys(
        err, py_dict, py_valid_keys,
        CLIENT_CONFIG_DICTIONARY_ADJECTIVE_FOR_ERROR_MESSAGE);
    if (retval == -1) {
        return as_error_update_from_raised_exc(
            err, AEROSPIKE_ERR_CLIENT, "Unable to validate config keys");
    }
    if (retval == 0) {
        return err->code;
    }
    return AEROSPIKE_OK;
}

// Write the names of named_enum to names as "\"a\", \"b\""
static void join_named_enum_names(const struct named_enum *named_enum,
                                  char *names)
{
    names[0] = '\0';
    size_t length = 0;
    for (const struct named_enum_value *entry = named_enum->values;
         entry->name && length < NAMED_ENUM_NAMES_SIZE; entry++) {
        const char *separator = ", ";
        if (entry == named_enum->values) {
            separator = "";
        }
        length += snprintf(names + length, NAMED_ENUM_NAMES_SIZE - length,
                           "%s\"%s\"", separator, entry->name);
    }
}

static as_status
pyobject_to_named_enum_value(as_error *err, PyObject *py_value,
                             const char *option_name,
                             const struct named_enum *named_enum, int *value)
{
    if (PyUnicode_Check(py_value)) {
        const char *name = PyUnicode_AsUTF8(py_value);
        if (!name) {
            PyErr_Clear();
        }

        for (const struct named_enum_value *entry = named_enum->values;
             name && entry->name; entry++) {
            int compared;
            if (named_enum->ignore_case) {
                compared = PyOS_stricmp(name, entry->name);
            }
            else {
                compared = strcmp(name, entry->name);
            }
            if (compared == 0) {
                *value = entry->value;
                return AEROSPIKE_OK;
            }
        }
    }

    PyObject *py_repr = PyObject_Repr(py_value);
    const char *repr = NULL;
    if (py_repr) {
        repr = PyUnicode_AsUTF8(py_repr);
    }
    if (!repr) {
        PyErr_Clear();
        repr = Py_TYPE(py_value)->tp_name;
    }
    char names[NAMED_ENUM_NAMES_SIZE];
    join_named_enum_names(named_enum, names);
    as_error_update(err, AEROSPIKE_ERR_PARAM, "%s must be one of %s, not %s",
                    option_name, names, repr);
    Py_XDECREF(py_repr);
    return err->code;
}

static as_status get_named_enum_value_from_py_dict(
    as_error *err, PyObject *py_dict, const char *key, const char *option_name,
    const struct named_enum *named_enum, int *value)
{
    PyObject *py_value = NULL;
    int retval =
        get_pyobject_from_py_dict(err, py_dict, key, option_name, &py_value);
    if (retval != 1) {
        return err->code;
    }

    as_status status = pyobject_to_named_enum_value(err, py_value, option_name,
                                                    named_enum, value);
    Py_DECREF(py_value);
    return status;
}

// Copy a str option. Return NULL if it is not set or on error (with err set).
// Otherwise the returned string must be freed.
static char *get_str_from_py_dict(as_error *err, PyObject *py_dict,
                                  const char *key, const char *option_name)
{
    PyObject *py_value = NULL;
    int retval =
        get_pyobject_from_py_dict(err, py_dict, key, option_name, &py_value);
    if (retval != 1) {
        return NULL;
    }

    char *value = NULL;
    const char *str = convert_pyobject_to_str(py_value);
    if (!str) {
        as_error_update_from_raised_exc(err, AEROSPIKE_ERR_PARAM, option_name);
        goto CLEANUP;
    }
    value = strdup(str);
    if (!value) {
        as_error_update(err, AEROSPIKE_ERR_CLIENT,
                        "Unable to allocate memory for %s", option_name);
    }

CLEANUP:
    Py_DECREF(py_value);
    return value;
}

static void free_str_list(char **items, uint32_t size)
{
    if (!items) {
        return;
    }
    for (uint32_t i = 0; i < size; i++) {
        free(items[i]);
    }
    free(items);
}

// Copy a list of str option. Return NULL if it is not set or on error (with err
// set). Otherwise free the returned array with free_str_list().
static char **get_str_list_from_py_dict(as_error *err, PyObject *py_dict,
                                        const char *key,
                                        const char *option_name, uint32_t *size)
{
    PyObject *py_list = NULL;
    int retval =
        get_pyobject_from_py_dict(err, py_dict, key, option_name, &py_list);
    if (retval != 1) {
        return NULL;
    }

    char **items = NULL;
    if (!PyList_Check(py_list)) {
        as_error_update(err, AEROSPIKE_ERR_PARAM,
                        "%s must be a list, but a %s was received instead",
                        option_name, Py_TYPE(py_list)->tp_name);
        goto CLEANUP;
    }

    Py_ssize_t list_size = PyList_GET_SIZE(py_list);
    if (list_size > UINT32_MAX) {
        as_error_update(err, AEROSPIKE_ERR_PARAM, "%s has too many items",
                        option_name);
        goto CLEANUP;
    }

    // +1 so an empty list never calls calloc(0), which may return NULL
    items = (char **)calloc(list_size + 1, sizeof(char *));
    if (!items) {
        as_error_update(err, AEROSPIKE_ERR_CLIENT,
                        "Unable to allocate memory for %s", option_name);
        goto CLEANUP;
    }

    for (Py_ssize_t i = 0; i < list_size; i++) {
        PyObject *py_item = PyList_GET_ITEM(py_list, i);
        const char *item = convert_pyobject_to_str(py_item);
        if (!item) {
            as_error_update_from_raised_exc(err, AEROSPIKE_ERR_PARAM,
                                            option_name);
            break;
        }
        items[i] = strdup(item);
        if (!items[i]) {
            as_error_update(err, AEROSPIKE_ERR_CLIENT,
                            "Unable to allocate memory for %s", option_name);
            break;
        }
    }
    if (err->code != AEROSPIKE_OK) {
        free_str_list(items, (uint32_t)list_size);
        items = NULL;
        goto CLEANUP;
    }
    *size = (uint32_t)list_size;

CLEANUP:
    Py_DECREF(py_list);
    return items;
}

static void as_aws_filters_destroy(as_aws_filter *filters, uint32_t size)
{
    if (!filters) {
        return;
    }
    for (uint32_t i = 0; i < size; i++) {
        free((char *)filters[i].name);
        free_str_list((char **)filters[i].values, filters[i].values_size);
    }
    free(filters);
}

// Copy the filters option, a list of dicts with a name and a list of values.
// Return NULL if it is not set or on error (with err set). Otherwise free the
// returned array with as_aws_filters_destroy().
static as_aws_filter *get_aws_filters_from_py_dict(as_error *err,
                                                   PyObject *py_aws,
                                                   bool validate_keys,
                                                   uint32_t *size)
{
    PyObject *py_list = NULL;
    int retval = get_pyobject_from_py_dict(err, py_aws, "filters",
                                           "discovery.aws.filters", &py_list);
    if (retval != 1) {
        return NULL;
    }

    as_aws_filter *filters = NULL;
    if (!PyList_Check(py_list)) {
        as_error_update(
            err, AEROSPIKE_ERR_PARAM,
            "discovery.aws.filters must be a list, but a %s was received "
            "instead",
            Py_TYPE(py_list)->tp_name);
        goto CLEANUP;
    }

    Py_ssize_t list_size = PyList_GET_SIZE(py_list);
    if (list_size > UINT32_MAX) {
        as_error_update(err, AEROSPIKE_ERR_PARAM,
                        "discovery.aws.filters has too many items");
        goto CLEANUP;
    }

    // +1 so an empty list never calls calloc(0), which may return NULL. The
    // entries start zeroed, so as_aws_filters_destroy() can free a partial
    // copy.
    filters = (as_aws_filter *)calloc(list_size + 1, sizeof(as_aws_filter));
    if (!filters) {
        as_error_update(err, AEROSPIKE_ERR_CLIENT,
                        "Unable to allocate memory for discovery.aws.filters");
        goto CLEANUP;
    }

    for (Py_ssize_t i = 0; i < list_size; i++) {
        PyObject *py_filter = PyList_GET_ITEM(py_list, i);

        char filter_option[AWS_FILTER_OPTION_SIZE];
        snprintf(filter_option, sizeof(filter_option),
                 "discovery.aws.filters[%zd]", i);
        if (check_dict(err, py_filter, filter_option) != AEROSPIKE_OK) {
            break;
        }
        if (check_dict_keys(err, py_filter,
                            py_client_config_discovery_aws_filter_valid_keys,
                            validate_keys) != AEROSPIKE_OK) {
            break;
        }

        char name_option[AWS_FILTER_OPTION_SIZE];
        snprintf(name_option, sizeof(name_option),
                 "discovery.aws.filters[%zd].name", i);
        filters[i].name =
            get_str_from_py_dict(err, py_filter, "name", name_option);
        if (err->code != AEROSPIKE_OK) {
            break;
        }

        char values_option[AWS_FILTER_OPTION_SIZE];
        snprintf(values_option, sizeof(values_option),
                 "discovery.aws.filters[%zd].values", i);
        filters[i].values = (const char *const *)get_str_list_from_py_dict(
            err, py_filter, "values", values_option, &filters[i].values_size);
        if (err->code != AEROSPIKE_OK) {
            break;
        }
    }
    if (err->code != AEROSPIKE_OK) {
        as_aws_filters_destroy(filters, (uint32_t)list_size);
        filters = NULL;
        goto CLEANUP;
    }
    *size = (uint32_t)list_size;

CLEANUP:
    Py_DECREF(py_list);
    return filters;
}

/*******************************************************************************
 * Address maps
 ******************************************************************************/

as_status as_addr_map_new_from_pyobject(as_error *err, PyObject *py_map,
                                        const char *option_name,
                                        as_addr_map **entries, uint32_t *size)
{
    if (check_dict(err, py_map, option_name) != AEROSPIKE_OK) {
        return err->code;
    }

    Py_ssize_t map_size = PyDict_Size(py_map);
    if (map_size == 0) {
        *entries = NULL;
        *size = 0;
        return AEROSPIKE_OK;
    }

    as_addr_map *map = (as_addr_map *)malloc(sizeof(as_addr_map) * map_size);
    if (!map) {
        return as_error_update(err, AEROSPIKE_ERR_CLIENT,
                               "Unable to allocate memory for %s", option_name);
    }

    // Entries are counted as they are filled in, so as_addr_map_destroy() can
    // free a partially built map
    uint32_t count = 0;
    as_status status = AEROSPIKE_OK;
    Py_ssize_t pos = 0;
    PyObject *py_orig = NULL;
    PyObject *py_alt = NULL;
    while (PyDict_Next(py_map, &pos, &py_orig, &py_alt)) {
        if (!PyUnicode_Check(py_orig) || !PyUnicode_Check(py_alt)) {
            status =
                as_error_update(err, AEROSPIKE_ERR_PARAM,
                                "%s keys and values must be str", option_name);
            goto CLEANUP;
        }

        const char *orig = PyUnicode_AsUTF8(py_orig);
        if (!orig) {
            goto UTF8_ERROR;
        }
        const char *alt = PyUnicode_AsUTF8(py_alt);
        if (!alt) {
            goto UTF8_ERROR;
        }

        as_addr_map *entry = &map[count];
        entry->orig = strdup(orig);
        entry->alt = strdup(alt);
        // Count the entry before checking so as_addr_map_destroy() frees
        // whichever string was allocated (free(NULL) is a no-op)
        count++;
        if (!entry->orig || !entry->alt) {
            status = as_error_update(err, AEROSPIKE_ERR_CLIENT,
                                     "Unable to allocate memory for %s",
                                     option_name);
            goto CLEANUP;
        }
    }
    *entries = map;
    *size = count;
    return AEROSPIKE_OK;

UTF8_ERROR:
    PyErr_Clear();
    status = as_error_update(err, AEROSPIKE_ERR_PARAM,
                             "%s keys and values must be encodable as UTF-8",
                             option_name);

CLEANUP:
    as_addr_map_destroy(map, count);
    return status;
}

void as_addr_map_destroy(as_addr_map *entries, uint32_t size)
{
    for (uint32_t i = 0; i < size; i++) {
        free(entries[i].orig);
        free(entries[i].alt);
    }
    free(entries);
}

/*******************************************************************************
 * Python seed provider
 ******************************************************************************/

static PyObject *create_py_tuple_from_as_host(const as_host *host)
{
    if (host->tls_name) {
        return Py_BuildValue("(sHs)", host->name, host->port, host->tls_name);
    }
    return Py_BuildValue("(sH)", host->name, host->port);
}

static PyObject *
create_py_seed_candidate_context(as_error *err,
                                 const as_seed_candidate_context *context)
{
    const as_vector *seeds = context->configured_seeds;
    uint32_t seeds_size = 0;
    if (seeds) {
        seeds_size = seeds->size;
    }

    PyObject *py_seeds = PyTuple_New(seeds_size);
    if (!py_seeds) {
        goto error;
    }
    for (uint32_t i = 0; i < seeds_size; i++) {
        const as_host *host =
            (const as_host *)as_vector_get((as_vector *)seeds, i);
        PyObject *py_host = create_py_tuple_from_as_host(host);
        if (!py_host) {
            goto error;
        }
        PyTuple_SET_ITEM(py_seeds, i, py_host);
    }

    PyObject *py_module = PyImport_ImportModule(HELPERS_DISCOVERY_MODULE);
    if (!py_module) {
        goto error;
    }
    PyObject *py_context = PyObject_CallMethod(
        py_module, CONTEXT_CLASS, "zOK", context->cluster_name, py_seeds,
        (unsigned long long)context->tend_iteration);
    Py_DECREF(py_module);
    if (!py_context) {
        goto error;
    }
    Py_DECREF(py_seeds);
    return py_context;

error:
    Py_XDECREF(py_seeds);
    as_error_update_from_raised_exc(err, AEROSPIKE_ERR_SEED_DISCOVERY_FAILED,
                                    "Unable to create the " CONTEXT_CLASS);
    return NULL;
}

static as_status host_error(as_error *err, Py_ssize_t index)
{
    return as_error_update(err, AEROSPIKE_ERR_SEED_DISCOVERY_FAILED,
                           REFRESH_METHOD
                           "() returned an invalid host at index %zd. Each "
                           "host must be an (address, port) or (address, "
                           "port, tls_name) tuple with a str address, an int "
                           "port from 1 to 65535 and a str or None tls_name",
                           index);
}

static as_status as_seed_candidates_init_from_pyobject(
    as_error *err, as_seed_candidates *candidates, PyObject *py_hosts)
{
    if (!PyList_Check(py_hosts)) {
        return as_error_update(err, AEROSPIKE_ERR_SEED_DISCOVERY_FAILED,
                               REFRESH_METHOD
                               "() must return a list, but a %s was returned",
                               Py_TYPE(py_hosts)->tp_name);
    }

    for (Py_ssize_t i = 0; i < PyList_GET_SIZE(py_hosts); i++) {
        PyObject *py_host = PyList_GET_ITEM(py_hosts, i);
        if (!PyTuple_Check(py_host)) {
            return host_error(err, i);
        }
        Py_ssize_t tuple_size = PyTuple_GET_SIZE(py_host);
        if (tuple_size != 2 && tuple_size != 3) {
            return host_error(err, i);
        }

        PyObject *py_address = PyTuple_GET_ITEM(py_host, 0);
        PyObject *py_port = PyTuple_GET_ITEM(py_host, 1);
        if (!PyUnicode_Check(py_address) || !PyLong_Check(py_port)) {
            return host_error(err, i);
        }
        const char *address = PyUnicode_AsUTF8(py_address);
        long port = PyLong_AsLong(py_port);
        if (!address || PyErr_Occurred() || port < 1 || port > UINT16_MAX) {
            PyErr_Clear();
            return host_error(err, i);
        }

        const char *tls_name = NULL;
        if (tuple_size == 3) {
            PyObject *py_tls_name = PyTuple_GET_ITEM(py_host, 2);
            if (!Py_IsNone(py_tls_name)) {
                if (!PyUnicode_Check(py_tls_name)) {
                    return host_error(err, i);
                }
                tls_name = PyUnicode_AsUTF8(py_tls_name);
                if (!tls_name) {
                    PyErr_Clear();
                    return host_error(err, i);
                }
            }
        }

        if (!as_seed_candidates_append(candidates, address, tls_name,
                                       (uint16_t)port)) {
            return as_error_update(err, AEROSPIKE_ERR_SEED_DISCOVERY_FAILED,
                                   "Unable to add seed candidate %s:%ld",
                                   address, port);
        }
    }
    return AEROSPIKE_OK;
}

static as_status
call_python_seed_provider(as_error *err, PyObject *py_provider,
                          const as_seed_candidate_context *context,
                          as_seed_candidates *candidates)
{
    PyObject *py_context = create_py_seed_candidate_context(err, context);
    if (!py_context) {
        return err->code;
    }

    PyObject *py_hosts =
        PyObject_CallMethod(py_provider, REFRESH_METHOD, "O", py_context);
    Py_DECREF(py_context);
    if (!py_hosts) {
        return as_error_update_from_raised_exc(
            err, AEROSPIKE_ERR_SEED_DISCOVERY_FAILED,
            REFRESH_METHOD "() raised");
    }

    as_status status =
        as_seed_candidates_init_from_pyobject(err, candidates, py_hosts);
    Py_DECREF(py_hosts);
    return status;
}

// The Python seed provider of one or more clients, shared by their instances. A
// provider registered as an instance is also the udata of the registration
// (as_config_set_binding_seed_provider()), which the C client passes to
// as_seed_provider_build_python() and
// release_python_seed_provider_shared_udata(). The registration holds a
// reference, and so does each instance the C client builds from it:
// Client.close() destroys the current instance and Client.connect() builds a
// new one. Clients that are given the same provider object share one
// PySeedProviderSharedUdata, which is on the list python_seed_providers_in_use
// while any of them holds a reference to it. A factory registered by name
// builds a provider of its own for each instance, see
// as_seed_provider_build_python_from_factory(). The provider's close() method
// runs when the last reference is released, which is when the last client that
// uses the provider is destroyed, or later if a refresh is still running then.
// references and next are only accessed with the GIL held. py_callback and
// periodic never change after registration, so the C client's threads read them
// without it.
typedef struct PySeedProviderSharedUdata {
    PyObject *py_callback;
    bool periodic;
    unsigned int references;
    struct PySeedProviderSharedUdata *next;
} PySeedProviderSharedUdata;

// The providers that clients registered as an instance use, so that a client
// that is given a provider object that another client uses shares its state.
// Only accessed with the GIL held.
static PySeedProviderSharedUdata *python_seed_providers_in_use = NULL;

// One instance of the seed provider, which the C client owns. The C client
// tells instances apart by their udata pointer, for example to hold back the
// destroy of an instance until its running refresh returns, and requires it to
// differ from the registration's. So each instance has its own udata, which
// only points to the shared provider and counts as one reference to it.
typedef struct {
    PySeedProviderSharedUdata *shared_udata;
} PySeedProviderInstanceUdata;

// Runs on the C client's discovery thread, which holds no Python thread state
static as_status
refresh_python_seed_provider(as_error *err,
                             const as_seed_candidate_context *context,
                             as_seed_candidates *candidates, void *udata)
{
    // PyGILState_Ensure() never returns once Python is finalizing
    if (Py_IsFinalizing()) {
        return as_error_update(err, AEROSPIKE_ERR_SEED_DISCOVERY_FAILED,
                               "Python is finalizing");
    }

    PySeedProviderInstanceUdata *instance_udata =
        (PySeedProviderInstanceUdata *)udata;
    PyGILState_STATE gil_state = PyGILState_Ensure();
    as_status status = call_python_seed_provider(
        err, instance_udata->shared_udata->py_callback, context, candidates);
    PyGILState_Release(gil_state);
    return status;
}

// The C client calls this on the connecting thread, which does not hold the
// GIL, so it must not enter Python
static bool is_python_seed_provider_periodic(void *udata)
{
    PySeedProviderInstanceUdata *instance_udata =
        (PySeedProviderInstanceUdata *)udata;
    return instance_udata->shared_udata->periodic;
}

static void close_and_destroy_python_seed_provider_shared_udata(
    PySeedProviderSharedUdata *shared_udata)
{
    // The client may release the provider while an exception is pending
#if PY_MAJOR_VERSION == 3 && PY_MINOR_VERSION >= 12
    PyObject *py_pending = PyErr_GetRaisedException();
#else
    PyObject *py_pending_type = NULL;
    PyObject *py_pending = NULL;
    PyObject *py_pending_traceback = NULL;
    PyErr_Fetch(&py_pending_type, &py_pending, &py_pending_traceback);
#endif

    PyObject *py_result =
        PyObject_CallMethod(shared_udata->py_callback, "close", NULL);
    if (py_result) {
        Py_DECREF(py_result);
    }
    else {
        PyErr_WriteUnraisable(shared_udata->py_callback);
    }
    Py_DECREF(shared_udata->py_callback);
    free(shared_udata);

#if PY_MAJOR_VERSION == 3 && PY_MINOR_VERSION >= 12
    PyErr_SetRaisedException(py_pending);
#else
    PyErr_Restore(py_pending_type, py_pending, py_pending_traceback);
#endif
}

// Takes shared_udata off python_seed_providers_in_use. Does nothing for the
// state of a provider that a factory built, which is not on the list. The GIL
// must be held.
static void
remove_python_seed_provider_in_use(PySeedProviderSharedUdata *shared_udata)
{
    PySeedProviderSharedUdata **link = &python_seed_providers_in_use;
    while (*link) {
        if (*link == shared_udata) {
            *link = shared_udata->next;
            return;
        }
        link = &(*link)->next;
    }
}

// Runs on the thread that ends the registration or an instance. As as_config.h
// requires of Python, that thread has released the GIL in aerospike_connect(),
// aerospike_close(), aerospike_destroy() and as_config_destroy(). It is the
// discovery thread, which holds no Python thread state, when a refresh outlived
// the destroy.
static void release_python_seed_provider_shared_udata(void *udata)
{
    PySeedProviderSharedUdata *shared_udata =
        (PySeedProviderSharedUdata *)udata;
    // PyGILState_Ensure() never returns once Python is finalizing, so the seed
    // provider's close() method does not run then
    if (Py_IsFinalizing()) {
        return;
    }

    PyGILState_STATE gil_state = PyGILState_Ensure();
    shared_udata->references--;
    if (shared_udata->references == 0) {
        // close() runs Python code, which can give the provider to a new
        // client. That client must not find this state.
        remove_python_seed_provider_in_use(shared_udata);
        close_and_destroy_python_seed_provider_shared_udata(shared_udata);
    }
    PyGILState_Release(gil_state);
}

// Runs when the C client ends an instance, with the rules of the registration's
// destroy above
static void destroy_python_seed_provider_instance(void *udata)
{
    PySeedProviderInstanceUdata *instance_udata =
        (PySeedProviderInstanceUdata *)udata;
    PySeedProviderSharedUdata *shared_udata = instance_udata->shared_udata;
    free(instance_udata);
    release_python_seed_provider_shared_udata(shared_udata);
}

// Creates the udata of an instance of shared_udata. The instance owns one of
// the references to shared_udata, which the caller must count once this
// returns. Returns NULL with err set when memory runs out.
static PySeedProviderInstanceUdata *
new_python_seed_provider_instance_udata(as_error *err,
                                        PySeedProviderSharedUdata *shared_udata)
{
    PySeedProviderInstanceUdata *instance_udata =
        malloc(sizeof(*instance_udata));
    if (!instance_udata) {
        as_error_update(err, AEROSPIKE_ERR_CLIENT,
                        "Unable to allocate the seed provider");
        return NULL;
    }

    instance_udata->shared_udata = shared_udata;
    return instance_udata;
}

// Fills provider with an instance that has instance_udata. The GIL must be
// held, because this reads the type of the provider.
static void as_seed_provider_init_python_instance(
    as_seed_provider *provider, PySeedProviderInstanceUdata *instance_udata)
{
    provider->size = sizeof(as_seed_provider);
    provider->api_version = AS_DISCOVERY_API_VERSION;
    provider->name =
        Py_TYPE(instance_udata->shared_udata->py_callback)->tp_name;
    provider->refresh = refresh_python_seed_provider;
    provider->needs_periodic_refresh = is_python_seed_provider_periodic;
    provider->supports_deadline = NULL;
    provider->destroy = destroy_python_seed_provider_instance;
    provider->udata = instance_udata;
}

// Builds an instance of the seed provider. The C client calls it when the
// provider is registered, and again in aerospike_connect() after a sync
// Client.close(), which runs without the GIL.
static as_status as_seed_provider_build_python(as_error *err,
                                               const as_map *options,
                                               as_seed_provider *provider,
                                               void *udata)
{
    (void)options;

    // PyGILState_Ensure() never returns once Python is finalizing
    if (Py_IsFinalizing()) {
        return as_error_update(err, AEROSPIKE_ERR_CLIENT,
                               "Python is finalizing");
    }

    PySeedProviderSharedUdata *shared_udata =
        (PySeedProviderSharedUdata *)udata;
    PySeedProviderInstanceUdata *instance_udata =
        new_python_seed_provider_instance_udata(err, shared_udata);
    if (!instance_udata) {
        return err->code;
    }

    PyGILState_STATE gil_state = PyGILState_Ensure();
    as_seed_provider_init_python_instance(provider, instance_udata);
    shared_udata->references++;
    PyGILState_Release(gil_state);
    return AEROSPIKE_OK;
}

// Frees a seed provider that was never given to the C client, without calling
// its close() method
static void
free_python_seed_provider_shared_udata(PySeedProviderSharedUdata *shared_udata)
{
    Py_DECREF(shared_udata->py_callback);
    free(shared_udata);
}

// Sets *is_provider to whether py_provider is a SeedCandidateProvider
static as_status is_python_seed_provider(as_error *err, PyObject *py_provider,
                                         bool *is_provider)
{
    PyObject *py_module = PyImport_ImportModule(HELPERS_DISCOVERY_MODULE);
    if (!py_module) {
        return as_error_update_from_raised_exc(
            err, AEROSPIKE_ERR_CLIENT,
            "Unable to import " HELPERS_DISCOVERY_MODULE);
    }
    PyObject *py_provider_class =
        PyObject_GetAttrString(py_module, PROVIDER_CLASS);
    Py_DECREF(py_module);
    if (!py_provider_class) {
        return as_error_update_from_raised_exc(
            err, AEROSPIKE_ERR_CLIENT,
            "Unable to get " HELPERS_DISCOVERY_MODULE "." PROVIDER_CLASS);
    }
    int is_instance = PyObject_IsInstance(py_provider, py_provider_class);
    Py_DECREF(py_provider_class);
    if (is_instance == -1) {
        return as_error_update_from_raised_exc(err, AEROSPIKE_ERR_CLIENT,
                                               "discovery.provider");
    }
    *is_provider = is_instance == 1;
    return AEROSPIKE_OK;
}

// Wraps py_provider, a SeedCandidateProvider, in a seed provider that has one
// reference. The caller gives it to the registration or to an instance, or
// frees it with free_python_seed_provider_shared_udata(). Returns NULL with err
// set when it fails.
static PySeedProviderSharedUdata *
new_python_seed_provider_shared_udata(as_error *err, PyObject *py_provider)
{
    PyObject *py_periodic =
        PyObject_CallMethod(py_provider, "needs_periodic_refresh", NULL);
    if (!py_periodic) {
        as_error_update_from_raised_exc(
            err, AEROSPIKE_ERR_PARAM,
            "discovery.provider.needs_periodic_refresh() raised");
        return NULL;
    }
    bool is_bool = PyBool_Check(py_periodic);
    bool periodic = Py_IsTrue(py_periodic);
    Py_DECREF(py_periodic);
    if (!is_bool) {
        as_error_update(
            err, AEROSPIKE_ERR_PARAM,
            "discovery.provider.needs_periodic_refresh() must return a bool");
        return NULL;
    }

    PySeedProviderSharedUdata *shared_udata = malloc(sizeof(*shared_udata));
    if (!shared_udata) {
        as_error_update(err, AEROSPIKE_ERR_CLIENT,
                        "Unable to allocate the seed provider");
        return NULL;
    }

    Py_INCREF(py_provider);
    shared_udata->py_callback = py_provider;
    shared_udata->periodic = periodic;
    shared_udata->references = 1;
    shared_udata->next = NULL;
    return shared_udata;
}

// Returns the state of py_provider when a client uses it, or NULL. The GIL must
// be held.
static PySeedProviderSharedUdata *
find_python_seed_provider_in_use(PyObject *py_provider)
{
    PySeedProviderSharedUdata *shared_udata = python_seed_providers_in_use;
    while (shared_udata && shared_udata->py_callback != py_provider) {
        shared_udata = shared_udata->next;
    }
    return shared_udata;
}

static as_status as_config_set_python_seed_provider_from_pyobject(
    as_error *err, as_config *config, PyObject *py_provider)
{
    bool is_provider;
    if (is_python_seed_provider(err, py_provider, &is_provider) !=
        AEROSPIKE_OK) {
        return err->code;
    }
    if (!is_provider) {
        char names[NAMED_ENUM_NAMES_SIZE];
        join_named_enum_names(&seed_providers, names);
        return as_error_update(err, AEROSPIKE_ERR_PARAM,
                               "discovery.provider must be one of %s or "
                               "an " HELPERS_DISCOVERY_MODULE "." PROVIDER_CLASS
                               " instance, but a %s was received instead",
                               names, Py_TYPE(py_provider)->tp_name);
    }

    // A client that uses the provider already has a state for it. This client
    // shares it, so that close() runs once, when the last client is destroyed.
    PySeedProviderSharedUdata *shared_udata =
        find_python_seed_provider_in_use(py_provider);
    if (shared_udata) {
        shared_udata->references++;
    }
    else {
        shared_udata = new_python_seed_provider_shared_udata(err, py_provider);
        if (!shared_udata) {
            return err->code;
        }
        shared_udata->next = python_seed_providers_in_use;
        python_seed_providers_in_use = shared_udata;
    }

    // The registration holds a reference. When registering fails, that
    // reference is released here without calling the provider's close() method.
    as_status status = as_config_set_binding_seed_provider(
        config, as_seed_provider_build_python,
        release_python_seed_provider_shared_udata, shared_udata, err);
    if (status != AEROSPIKE_OK) {
        shared_udata->references--;
        if (shared_udata->references == 0) {
            remove_python_seed_provider_in_use(shared_udata);
            free_python_seed_provider_shared_udata(shared_udata);
        }
    }
    return status;
}

/*******************************************************************************
 * Registered Python seed providers
 ******************************************************************************/

// Runs when the registration of a factory ends, on a thread without the GIL.
// See release_python_seed_provider_shared_udata(), which also explains why this
// returns while Python is finalizing, without releasing the reference to the
// factory
static void decref_python_seed_provider_factory(void *udata)
{
    PyObject *py_factory = (PyObject *)udata;
    if (Py_IsFinalizing()) {
        return;
    }

    PyGILState_STATE gil_state = PyGILState_Ensure();
    Py_DECREF(py_factory);
    PyGILState_Release(gil_state);
}

// Builds an instance of the seed provider that the factory in udata returns for
// options. The C client calls it when the config file selects the name of the
// factory, and again in aerospike_connect() after a sync Client.close(), which
// runs without the GIL. Unlike a provider registered as an instance, each
// instance has a provider of its own, which the instance closes when the C
// client destroys it.
static as_status
as_seed_provider_build_python_from_factory(as_error *err, const as_map *options,
                                           as_seed_provider *provider,
                                           void *udata)
{
    // PyGILState_Ensure() never returns once Python is finalizing
    if (Py_IsFinalizing()) {
        return as_error_update(err, AEROSPIKE_ERR_CLIENT,
                               "Python is finalizing");
    }

    PyGILState_STATE gil_state = PyGILState_Ensure();
    as_status status = AEROSPIKE_OK;

    PyObject *py_options = NULL;
    if (map_to_pyobject(NULL, err, options, &py_options) != AEROSPIKE_OK) {
        // An option that cannot be converted may leave an exception behind
        PyErr_Clear();
        status = err->code;
        goto CLEANUP;
    }

    PyObject *py_factory = (PyObject *)udata;
    PyObject *py_provider =
        PyObject_CallFunctionObjArgs(py_factory, py_options, NULL);
    Py_DECREF(py_options);
    if (!py_provider) {
        status = as_error_update_from_raised_exc(
            err, AEROSPIKE_ERR_SEED_DISCOVERY_FAILED, "Seed provider factory");
        goto CLEANUP;
    }

    bool is_provider;
    if (is_python_seed_provider(err, py_provider, &is_provider) !=
        AEROSPIKE_OK) {
        status = err->code;
        goto DECREF_PROVIDER;
    }
    if (!is_provider) {
        status = as_error_update(
            err, AEROSPIKE_ERR_PARAM,
            "The seed provider factory must return an " HELPERS_DISCOVERY_MODULE
            "." PROVIDER_CLASS " instance, but returned a %s",
            Py_TYPE(py_provider)->tp_name);
        goto DECREF_PROVIDER;
    }

    PySeedProviderSharedUdata *shared_udata =
        new_python_seed_provider_shared_udata(err, py_provider);
    if (!shared_udata) {
        status = err->code;
        goto DECREF_PROVIDER;
    }

    PySeedProviderInstanceUdata *instance_udata =
        new_python_seed_provider_instance_udata(err, shared_udata);
    if (!instance_udata) {
        status = err->code;
        free_python_seed_provider_shared_udata(shared_udata);
        goto DECREF_PROVIDER;
    }

    // The instance owns the only reference
    as_seed_provider_init_python_instance(provider, instance_udata);

DECREF_PROVIDER:
    Py_DECREF(py_provider);
CLEANUP:
    PyGILState_Release(gil_state);
    return status;
}

// Register the factories of the "registered_providers" dict under their names,
// so that the config file can select them
static as_status
as_config_register_python_seed_provider_factories_from_pyobject(
    as_error *err, as_config *config, PyObject *py_factories)
{
    if (check_dict(err, py_factories, "discovery.registered_providers") !=
        AEROSPIKE_OK) {
        return err->code;
    }

    PyObject *py_name = NULL;
    PyObject *py_factory = NULL;
    Py_ssize_t position = 0;
    while (PyDict_Next(py_factories, &position, &py_name, &py_factory)) {
        if (!PyUnicode_Check(py_name)) {
            return as_error_update(
                err, AEROSPIKE_ERR_PARAM,
                "discovery.registered_providers names must be str, but a %s "
                "was received instead",
                Py_TYPE(py_name)->tp_name);
        }
        const char *name = PyUnicode_AsUTF8(py_name);
        if (!name) {
            return as_error_update_from_raised_exc(
                err, AEROSPIKE_ERR_PARAM, "discovery.registered_providers");
        }
        if (!PyCallable_Check(py_factory)) {
            return as_error_update(
                err, AEROSPIKE_ERR_PARAM,
                "discovery.registered_providers[\"%s\"] must be callable, but "
                "a %s was received instead",
                name, Py_TYPE(py_factory)->tp_name);
        }

        // The registration owns the reference, unless registering fails
        Py_INCREF(py_factory);
        if (as_config_register_binding_seed_provider(
                config, name, as_seed_provider_build_python_from_factory,
                decref_python_seed_provider_factory, py_factory,
                err) != AEROSPIKE_OK) {
            Py_DECREF(py_factory);
            return err->code;
        }
    }
    return AEROSPIKE_OK;
}

/*******************************************************************************
 * DNS seed provider
 ******************************************************************************/

static as_status as_config_set_dns_seed_provider_from_pyobject(
    as_error *err, as_config *config, PyObject *py_dns, bool validate_keys)
{
    as_dns_seed_provider_config dns;
    as_dns_seed_provider_config_init(&dns);
    if (!py_dns) {
        return as_config_set_dns_seed_provider(config, &dns, err);
    }

    if (check_dict(err, py_dns, "discovery.dns") != AEROSPIKE_OK) {
        return err->code;
    }
    if (check_dict_keys(err, py_dns, py_client_config_discovery_dns_valid_keys,
                        validate_keys) != AEROSPIKE_OK) {
        return err->code;
    }

    char *tls_name = NULL;
    char **servers = NULL;

    char **names = get_str_list_from_py_dict(
        err, py_dns, "names", "discovery.dns.names", &dns.names_size);
    if (err->code != AEROSPIKE_OK) {
        goto CLEANUP;
    }
    dns.names = (const char **)names;

    int record_type = dns.record_type;
    if (get_named_enum_value_from_py_dict(
            err, py_dns, "record_type", "discovery.dns.record_type",
            &dns_record_types, &record_type) != AEROSPIKE_OK) {
        goto CLEANUP;
    }
    dns.record_type = (as_dns_record_type)record_type;

    if (get_uint16_from_py_dict(err, py_dns, "port", "discovery.dns.port",
                                &dns.port) != AEROSPIKE_OK) {
        goto CLEANUP;
    }

    tls_name =
        get_str_from_py_dict(err, py_dns, "tls_name", "discovery.dns.tls_name");
    if (err->code != AEROSPIKE_OK) {
        goto CLEANUP;
    }
    dns.tls_name = tls_name;

    if (get_uint32_from_py_dict(err, py_dns, "timeout_ms",
                                "discovery.dns.timeout_ms",
                                &dns.timeout_ms) != AEROSPIKE_OK) {
        goto CLEANUP;
    }

    servers = get_str_list_from_py_dict(
        err, py_dns, "servers", "discovery.dns.servers", &dns.servers_size);
    if (err->code != AEROSPIKE_OK) {
        goto CLEANUP;
    }
    dns.servers = (const char **)servers;

    as_config_set_dns_seed_provider(config, &dns, err);

CLEANUP:
    free_str_list(names, dns.names_size);
    free(tls_name);
    free_str_list(servers, dns.servers_size);
    return err->code;
}

/*******************************************************************************
 * AWS EC2 seed provider
 ******************************************************************************/

// A str option of the aws-tags provider. value is the copy that field points
// to, which is freed after the provider is registered.
struct aws_str_option {
    const char *key;
    const char *option_name;
    const char **field;
    char *value;
};

static as_status as_config_set_aws_seed_provider_from_pyobject(
    as_error *err, as_config *config, PyObject *py_aws, bool validate_keys)
{
    as_aws_seed_provider_config aws;
    as_aws_seed_provider_config_init(&aws);
    if (!py_aws) {
        return as_config_set_aws_seed_provider(config, &aws, err);
    }

    if (check_dict(err, py_aws, "discovery.aws") != AEROSPIKE_OK) {
        return err->code;
    }
    if (check_dict_keys(err, py_aws, py_client_config_discovery_aws_valid_keys,
                        validate_keys) != AEROSPIKE_OK) {
        return err->code;
    }

    struct aws_str_option str_options[] = {
        {"region", "discovery.aws.region", &aws.region, NULL},
        {"tls_name", "discovery.aws.tls_name", &aws.tls_name, NULL},
        {"endpoint", "discovery.aws.endpoint", &aws.endpoint, NULL},
        {"ca_file", "discovery.aws.ca_file", &aws.ca_file, NULL},
        {"ca_path", "discovery.aws.ca_path", &aws.ca_path, NULL},
        {"access_key_id", "discovery.aws.access_key_id", &aws.access_key_id,
         NULL},
        {"secret_access_key", "discovery.aws.secret_access_key",
         &aws.secret_access_key, NULL},
        {"session_token", "discovery.aws.session_token", &aws.session_token,
         NULL},
    };
    size_t str_options_size = sizeof(str_options) / sizeof(str_options[0]);
    as_aws_filter *filters = NULL;

    for (size_t i = 0; i < str_options_size; i++) {
        struct aws_str_option *str_option = &str_options[i];
        str_option->value = get_str_from_py_dict(err, py_aws, str_option->key,
                                                 str_option->option_name);
        if (err->code != AEROSPIKE_OK) {
            goto CLEANUP;
        }
        *str_option->field = str_option->value;
    }

    filters = get_aws_filters_from_py_dict(err, py_aws, validate_keys,
                                           &aws.filters_size);
    if (err->code != AEROSPIKE_OK) {
        goto CLEANUP;
    }
    aws.filters = filters;

    int address_field = aws.address_field;
    if (get_named_enum_value_from_py_dict(
            err, py_aws, "address_field", "discovery.aws.address_field",
            &aws_address_fields, &address_field) != AEROSPIKE_OK) {
        goto CLEANUP;
    }
    aws.address_field = (as_aws_address_field)address_field;

    if (get_uint16_from_py_dict(err, py_aws, "port", "discovery.aws.port",
                                &aws.port) != AEROSPIKE_OK) {
        goto CLEANUP;
    }

    if (get_uint32_from_py_dict(err, py_aws, "timeout_ms",
                                "discovery.aws.timeout_ms",
                                &aws.timeout_ms) != AEROSPIKE_OK) {
        goto CLEANUP;
    }

    as_config_set_aws_seed_provider(config, &aws, err);

CLEANUP:
    as_aws_filters_destroy(filters, aws.filters_size);
    for (size_t i = 0; i < str_options_size; i++) {
        free(str_options[i].value);
    }
    return err->code;
}

/*******************************************************************************
 * Public functions
 ******************************************************************************/

static as_status as_config_set_discovery_seed_provider_from_pyobject(
    as_error *err, as_config *config, PyObject *py_provider, PyObject *py_dns,
    PyObject *py_aws, bool validate_keys)
{
    bool is_python_provider = py_provider && !PyUnicode_Check(py_provider);
    int provider = SEED_PROVIDER_STATIC;
    if (py_provider && !is_python_provider &&
        pyobject_to_named_enum_value(err, py_provider, "discovery.provider",
                                     &seed_providers,
                                     &provider) != AEROSPIKE_OK) {
        return err->code;
    }

    if (py_dns && provider != SEED_PROVIDER_DNS) {
        return as_error_update(
            err, AEROSPIKE_ERR_PARAM,
            "discovery.dns needs discovery.provider \"dns\"");
    }
    if (py_aws && provider != SEED_PROVIDER_AWS) {
        return as_error_update(
            err, AEROSPIKE_ERR_PARAM,
            "discovery.aws needs discovery.provider \"aws-tags\"");
    }
    if (is_python_provider) {
        return as_config_set_python_seed_provider_from_pyobject(err, config,
                                                                py_provider);
    }
    if (provider == SEED_PROVIDER_DNS) {
        return as_config_set_dns_seed_provider_from_pyobject(
            err, config, py_dns, validate_keys);
    }
    if (provider == SEED_PROVIDER_AWS) {
        return as_config_set_aws_seed_provider_from_pyobject(
            err, config, py_aws, validate_keys);
    }
    return AEROSPIKE_OK;
}

as_status as_discovery_config_init_from_pyobject(as_error *err,
                                                 as_config *config,
                                                 PyObject *py_discovery,
                                                 bool validate_keys,
                                                 bool *has_registered_providers)
{
    if (check_dict(err, py_discovery, "discovery") != AEROSPIKE_OK) {
        return err->code;
    }
    if (check_dict_keys(err, py_discovery,
                        py_client_config_discovery_valid_keys,
                        validate_keys) != AEROSPIKE_OK) {
        return err->code;
    }

    as_discovery_config *discovery = &config->discovery;

    int merge_policy = discovery->merge_policy;
    if (get_named_enum_value_from_py_dict(
            err, py_discovery, "merge_policy", "discovery.merge_policy",
            &merge_policies, &merge_policy) != AEROSPIKE_OK) {
        return err->code;
    }
    discovery->merge_policy = (as_seed_merge_policy)merge_policy;

    int execution_mode = discovery->execution_mode;
    if (get_named_enum_value_from_py_dict(
            err, py_discovery, "execution_mode", "discovery.execution_mode",
            &execution_modes, &execution_mode) != AEROSPIKE_OK) {
        return err->code;
    }
    discovery->execution_mode = (as_discovery_execution_mode)execution_mode;

    if (get_uint32_from_py_dict(err, py_discovery, "refresh_interval_ms",
                                "discovery.refresh_interval_ms",
                                &discovery->refresh_interval_ms) !=
        AEROSPIKE_OK) {
        return err->code;
    }
    if (get_uint32_from_py_dict(err, py_discovery, "refresh_timeout_ms",
                                "discovery.refresh_timeout_ms",
                                &discovery->refresh_timeout_ms) !=
        AEROSPIKE_OK) {
        return err->code;
    }
    if (get_uint32_from_py_dict(err, py_discovery, "tend_refresh_deadline_ms",
                                "discovery.tend_refresh_deadline_ms",
                                &discovery->tend_refresh_deadline_ms) !=
        AEROSPIKE_OK) {
        return err->code;
    }

    *has_registered_providers = false;
    PyObject *py_registered_providers = NULL;
    int retval = get_pyobject_from_py_dict(
        err, py_discovery, "registered_providers",
        "discovery.registered_providers", &py_registered_providers);
    if (retval == -1) {
        return err->code;
    }
    if (retval == 1) {
        as_status status =
            as_config_register_python_seed_provider_factories_from_pyobject(
                err, config, py_registered_providers);
        if (status == AEROSPIKE_OK) {
            *has_registered_providers =
                PyDict_GET_SIZE(py_registered_providers) > 0;
        }
        Py_DECREF(py_registered_providers);
        if (status != AEROSPIKE_OK) {
            return status;
        }
    }

    PyObject *py_provider = NULL;
    if (get_pyobject_from_py_dict(err, py_discovery, "provider",
                                  "discovery.provider", &py_provider) == -1) {
        return err->code;
    }
    PyObject *py_dns = NULL;
    if (get_pyobject_from_py_dict(err, py_discovery, "dns", "discovery.dns",
                                  &py_dns) == -1) {
        Py_XDECREF(py_provider);
        return err->code;
    }
    PyObject *py_aws = NULL;
    if (get_pyobject_from_py_dict(err, py_discovery, "aws", "discovery.aws",
                                  &py_aws) == -1) {
        Py_XDECREF(py_provider);
        Py_XDECREF(py_dns);
        return err->code;
    }

    as_status status = as_config_set_discovery_seed_provider_from_pyobject(
        err, config, py_provider, py_dns, py_aws, validate_keys);
    Py_XDECREF(py_provider);
    Py_XDECREF(py_dns);
    Py_XDECREF(py_aws);
    return status;
}

static as_status as_config_set_translator_from_pyobject(
    as_error *err, as_config *config, as_translator_kind translator,
    PyObject *py_static_map, PyObject *py_port_map)
{
    if (py_static_map && translator != AS_TRANSLATOR_STATIC_MAP) {
        return as_error_update(
            err, AEROSPIKE_ERR_PARAM,
            "translation.static_map needs translation.provider \"static-map\"");
    }
    if (py_port_map && translator != AS_TRANSLATOR_PORT_MAP) {
        return as_error_update(
            err, AEROSPIKE_ERR_PARAM,
            "translation.port_map needs translation.provider \"port-map\"");
    }
    // ip_map is the static-map translator's map
    if (config->ip_map &&
        (translator != AS_TRANSLATOR_STATIC_MAP || py_static_map)) {
        return as_error_update(
            err, AEROSPIKE_ERR_PARAM,
            "ip_map is the map of translation.provider \"static-map\". Set "
            "either ip_map or translation.static_map, and no other "
            "translation.provider");
    }

    if (translator == AS_TRANSLATOR_PASS_THROUGH) {
        return as_config_set_pass_through_translator(config, err);
    }
    if (translator == AS_TRANSLATOR_STATIC_MAP) {
        if (!py_static_map) {
            return AEROSPIKE_OK;
        }
        return as_addr_map_new_from_pyobject(
            err, py_static_map, "translation.static_map", &config->ip_map,
            &config->ip_map_size);
    }

    as_addr_map *entries = NULL;
    uint32_t size = 0;
    if (py_port_map &&
        as_addr_map_new_from_pyobject(err, py_port_map, "translation.port_map",
                                      &entries, &size) != AEROSPIKE_OK) {
        return err->code;
    }
    as_status status =
        as_config_set_port_map_translator(config, entries, size, err);
    as_addr_map_destroy(entries, size);
    return status;
}

as_status as_translation_config_init_from_pyobject(as_error *err,
                                                   as_config *config,
                                                   PyObject *py_translation,
                                                   bool validate_keys)
{
    if (check_dict(err, py_translation, "translation") != AEROSPIKE_OK) {
        return err->code;
    }
    if (check_dict_keys(err, py_translation,
                        py_client_config_translation_valid_keys,
                        validate_keys) != AEROSPIKE_OK) {
        return err->code;
    }

    int on_miss = config->translation.on_miss;
    if (get_named_enum_value_from_py_dict(err, py_translation, "on_miss",
                                          "translation.on_miss", &miss_policies,
                                          &on_miss) != AEROSPIKE_OK) {
        return err->code;
    }
    config->translation.on_miss = (as_translation_miss_policy)on_miss;

    int translator = AS_TRANSLATOR_STATIC_MAP;
    if (get_named_enum_value_from_py_dict(err, py_translation, "provider",
                                          "translation.provider", &translators,
                                          &translator) != AEROSPIKE_OK) {
        return err->code;
    }

    PyObject *py_static_map = NULL;
    if (get_pyobject_from_py_dict(err, py_translation, "static_map",
                                  "translation.static_map",
                                  &py_static_map) == -1) {
        return err->code;
    }
    PyObject *py_port_map = NULL;
    if (get_pyobject_from_py_dict(err, py_translation, "port_map",
                                  "translation.port_map", &py_port_map) == -1) {
        Py_XDECREF(py_static_map);
        return err->code;
    }

    as_status status = as_config_set_translator_from_pyobject(
        err, config, (as_translator_kind)translator, py_static_map,
        py_port_map);
    Py_XDECREF(py_static_map);
    Py_XDECREF(py_port_map);
    return status;
}
