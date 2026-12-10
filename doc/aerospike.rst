.. _aerospike:

*************************************************
:mod:`aerospike` --- Aerospike Client for Python
*************************************************

Overview
========

.. module:: aerospike
    :platform: 64-bit Linux and OS X
    :synopsis: Aerospike client for Python.

:py:mod:`aerospike` is a package which provides a Python client for Aerospike database clusters.

The Aerospike client enables you to build an application in Python with an
Aerospike cluster as its database. The client manages the connections to the
cluster and handles the commands performed against it.

Methods
=======

Constructors
------------

Client
^^^^^^

.. py:function:: client(config)

    Creates a new instance of the :class:`Client` class and immediately connects to the cluster.

    See :ref:`client` for more details.

    Internally, this is a wrapper function which calls the constructor for the :class:`Client` class.
    However, the client may also be constructed by calling the constructor directly.

    The client takes on many configuration parameters passed in through a dictionary.

    :param dict config: See :ref:`client_config`.

    :return: an instance of the :class:`Client` class.

    .. versionchanged:: 2.0.0

    Simple example:

    .. testcode::

        import aerospike
        # Configure the client to first connect to a cluster node at 127.0.0.1
        # The client will learn about the other nodes in the cluster from the seed node.
        # Also sets a top level policy for read commands
        config = {
           'hosts':    [ ('127.0.0.1', 3000) ],
           'policies': {'read': {'total_timeout': 1000}}
        }
        client = aerospike.client(config)

    Connecting using TLS example:

    .. code-block:: python

        import aerospike
        import sys

        tls_name = "some-server-tls-name"
        tls_ip = "127.0.0.1"
        tls_port = 4333

        # If tls-name is specified,
        # it must match the tls-name in the node’s server configuration file
        # and match the server’s CA certificate.
        tls_host_tuple = (tls_ip, tls_port, tls_name)
        hosts = [tls_host_tuple]

        # Example configuration which will use TLS with the specified cafile
        tls_config = {
            "cafile": "/path/to/cacert.pem",
            "enable": True
        }
        try:
            client = aerospike.client({
                "hosts": hosts,
                "tls": tls_config
            })
        except Exception as e:
            print(e)
            print("Failed to connect")
            sys.exit()

Geospatial
^^^^^^^^^^

.. py:function:: geodata([geo_data])

    Helper for creating an instance of the :class:`~aerospike.GeoJSON` class. \
    Used to wrap a geospatial object, such as a point, polygon or circle.

    :param dict geo_data: a :class:`dict` representing the geospatial data.
    :return: an instance of the :py:class:`aerospike.GeoJSON` class.

    .. testcode::

        import aerospike

        # Create GeoJSON point using WGS84 coordinates.
        latitude = 45.920278
        longitude = 63.342222
        loc = aerospike.geodata({'type': 'Point', 'coordinates': [longitude, latitude]})

    .. versionadded:: 1.0.54

.. py:function:: geojson([geojson_str])

    Helper for creating an instance of the :class:`~aerospike.GeoJSON` class \
    from a raw GeoJSON :class:`str`.

    :param dict geojson_str: a :class:`str` of raw GeoJSON.
    :return: an instance of the :py:class:`aerospike.GeoJSON` class.

    .. testcode::

        import aerospike

        # Create GeoJSON point using WGS84 coordinates.
        loc = aerospike.geojson('{"type": "Point", "coordinates": [-80.604333, 28.608389]}')

    .. versionadded:: 1.0.54

Types
-----

.. py:function:: null()

    A type for distinguishing a server-side null from a Python :py:obj:`None`.
    Replaces the constant ``aerospike.null``.

    :return: a type representing the server-side type ``as_null``.

    .. versionadded:: 2.0.1


.. py:function:: CDTWildcard()

    A type representing a wildcard object. This type may only be used as a comparison value in operations.
    It may not be stored in the database.

    :return: a type representing a wildcard value.

    .. testcode::

        import aerospike
        from aerospike_helpers.operations import list_operations as list_ops

        client = aerospike.client({'hosts': [('localhost', 3000)]})
        key = 'test', 'demo', 1

        client.put(key, bins={"list_bin": [[1, 2, 3], [2, 3, 4], [1, 'a']]})

        #  get all values of the form [1, ...] from a list of lists.
        operations = [list_ops.list_get_by_value('list_bin', [1, aerospike.CDTWildcard()], aerospike.LIST_RETURN_VALUE)]
        _, _, bins = client.operate(key, operations)
        print(bins["list_bin"])

    .. testoutput::

        [[1, 2, 3], [1, 'a']]

    .. versionadded:: 3.5.0
    .. note:: This requires Aerospike Server 4.3.1.3 or greater

.. py:function:: CDTInfinite()

    A type representing an infinite value. This type may only be used as a comparison value in operations.
    It may not be stored in the database.

    :return: a type representing an infinite value.

    .. testcode::

        import aerospike
        from aerospike_helpers.operations import list_operations as list_ops

        client = aerospike.client({'hosts': [('localhost', 3000)]})
        key = 'test', 'demo', 1

        client.put(key, bins={"list_bin": [[1, 2, 3], [2, 3, 4], [1, 'a']]})

        #  get all values of the form [1, ...] from a list of lists.
        operations = [list_ops.list_get_by_value_range('list_bin', aerospike.LIST_RETURN_VALUE, [1],  [1, aerospike.CDTInfinite()])]
        _, _, bins = client.operate(key, operations)
        print(bins["list_bin"])

    .. testoutput::

        [[1, 2, 3], [1, 'a']]

    .. versionadded:: 3.5.0
    .. note:: This requires Aerospike Server 4.3.1.3 or greater

Serialization
-------------

.. note::
    See :ref:`Data_Mapping`.

.. note::
    If the client's config dictionary has a serializer and deserializer in the `serialization` tuple, \
    then it will take precedence over the ones from :meth:`set_serializer` and :meth:`set_deserializer`.

.. py:function:: set_serializer(callback)

    Register a user-defined serializer available to all `Client`
    instances.

    :param typing.Callable callback: the function to invoke for serialization.


    .. seealso:: To use this function with :meth:`Client.put`, \
        the argument to the serializer parameter should be :const:`aerospike.SERIALIZER_USER`.

    .. testcode::

        def my_serializer(val):
           return json.dumps(val)

        aerospike.set_serializer(my_serializer)

    .. versionadded:: 1.0.39

.. py:function:: set_deserializer(callback)

    Register a user-defined deserializer available to all :class:`Client`
    instances.

    Once registered, all read methods (such as :meth:`Client.get`) will run bins containing 'Generic' *as_bytes* \
    of type `AS_BYTES_BLOB <http://www.aerospike.com/apidocs/c/d0/dd4/as__bytes_8h.html#a0cf2a6a1f39668f606b19711b3a98bf3>`_
    through this deserializer.

    :param typing.Callable callback: the function to invoke for deserialization.

.. py:function:: unset_serializers()

    Deregister the user-defined deserializer/serializer available from :class:`Client`
    instances.

    .. versionadded:: 1.0.53

Example
^^^^^^^
The following example shows the three modes of serialization:

1. Built-in
2. Class-level user functions
3. Instance-level user functions

.. testcode::

    import aerospike
    import json

    # Serializers and deserializers
    # Both local and global serializers use json library
    # Functions print which one is being used

    def classSerializer(obj):
        print("Using class serializer")
        return json.dumps(obj)

    def classDeserializer(bytes):
        print("Using class deserializer")
        return json.loads(bytes)

    def localSerializer(obj):
        print("Using local serializer")
        return json.dumps(obj)

    def localDeserializer(bytes):
        print("Using local deserializer")
        return json.loads(bytes)

    # First client has class-level serializer set in aerospike module
    aerospike.set_serializer(classSerializer)
    aerospike.set_deserializer(classDeserializer)
    config = {
        'hosts': [('127.0.0.1', 3000)]
    }
    client = aerospike.client(config)

    # Second client has instance-level serializer set in client config
    config['serialization'] = (localSerializer, localDeserializer)
    client2 = aerospike.client(config)

    # Keys: foo1, foo2, foo3
    keys = [('test', 'demo', f'foo{i}') for i in range(1, 4)]
    # Tuple is an unsupported type
    tupleBin = {'bin': (1, 2, 3)}

    # Use the aerospike module-level serializer
    client.put(keys[0], tupleBin, serializer=aerospike.SERIALIZER_USER)

    (_, _, bins) = client.get(keys[0])
    print(bins)

    # Second client uses instance-level, user-defined serialization
    # Instance-level serializer overrides class-level serializer
    client2.put(keys[2], tupleBin, serializer=aerospike.SERIALIZER_USER)
    (_, _, bins) = client2.get(keys[2])
    print(bins)

    # Cleanup
    client.batch_remove(keys)
    client.close()
    client2.close()
    aerospike.unset_serializers()

.. testoutput::

    Using class serializer
    Using class deserializer
    {'bin': [1, 2, 3]}
    Using local serializer
    Using local deserializer
    {'bin': [1, 2, 3]}

Logging
-------

.. _logging_default_behavior:

Default behavior
^^^^^^^^^^^^^^^^

By default:

- The client has a default log level of :py:obj:`aerospike.LOG_LEVEL_ERROR`.
- The client's default log handler is set and prints logs in this format: ``<process id>:<counter> <error message>``.
  For each log, the counter starts at 1 and increments by 1.

The following example shows several different methods to configuring logging for the Aerospike Python Client:

.. testcode::

    # Enable the logging at application start, before connecting to the server.
    import aerospike

    ## SETTING THE LOG HANDLER ##

    # Clears saved log handler and disable logging
    aerospike.set_log_handler(None)

    # Set default log handler to print to the console
    aerospike.set_log_handler()

    def log_callback(level, func, path, line, msg):
        print("[{}] {}".format(func, msg))

    # Set log handler to custom callback function (defined above)
    aerospike.set_log_handler(log_callback)


    ## SETTING THE LOG LEVEL ##

    # disables log handling
    aerospike.set_log_level(aerospike.LOG_LEVEL_OFF)

    # Enables log handling and sets level to LOG_LEVEL_TRACE
    aerospike.set_log_level(aerospike.LOG_LEVEL_TRACE)

    # Create a client and connect it to the cluster
    # This line will print use log_callback to print logs with a log level of TRACE
    config = {
        "hosts": [
            ("127.0.0.1", 3000)
        ]
    }
    client = aerospike.client(config)

.. testoutput::

    [AerospikeClient_Type_Init] Starting to create a new client...
    [as_node_refresh_peers] Update peers for node 127.0.0.1:3000
    [as_cluster_add_nodes_copy] Add node ... 127.0.0.1:3000
    [as_node_refresh_partitions] Update partition map for node 127.0.0.1:3000

.. testcleanup::

    # Clears saved log handler and disable logging
    aerospike.set_log_handler(None)

.. py:function:: set_log_handler(log_handler: Optional[Callable[[int, str, str, int, str], None]])

    Set logging callback globally across all clients.

    When no argument is passed, the default log handler is used. See :ref:`logging_default_behavior` for more details.

    When callback is :py:obj:`None`, the saved log handler is cleared.

    When a callable is passed, it must have these five parameters in this order:

    .. code-block:: python

        def callback(level: int, function: str, path: str, line: int, message: str):
            pass

    :param typing.Callable | None log_handler: the function used as the logging handler.

.. py:function:: set_log_level(loglevel)

    Declare the logging level threshold for the log handler. If setting log level to :py:obj:`aerospike.LOG_LEVEL_OFF`,
    the current log handler does not get reset.

    :param int loglevel: one of the :ref:`aerospike_log_levels` constant values.

Other
-----

.. py:function:: calc_digest(ns, set, key) -> bytearray

    Calculate the digest of a particular key. See: :ref:`aerospike_key_tuple`.

    :param str ns: the namespace in the aerospike cluster.
    :param str set: the set name.
    :param key: the primary key identifier of the record within the set.
    :type key: :class:`str`, :class:`int` or :class:`bytearray`
    :return: a RIPEMD-160 digest of the input tuple.
    :rtype: :class:`bytearray`

    .. testcode::

        import aerospike
        import pprint

        digest = aerospike.calc_digest("test", "demo", 1)
        pprint.pprint(digest)

    .. testoutput::

        bytearray(b'\xb7\xf4\xb88\x89\xe2\xdag\xdeh>\x1d\xf6\x91\x9a\x1e\xac\xc4F\xc8')

.. _client_config:

Client Configuration
====================

These are the keys and expected values for the ``config`` dictionary passed to :meth:`aerospike.client`.

Only the `hosts` key is required; the rest of the keys are optional.

.. object:: config

    .. hlist::
        :columns: 1

        * **validate_keys** (:class:`bool`)
            (Optional) Validate keys passed into this config dictionary as well as any:

                - :ref:`aerospike_policies`
                - :ref:`metadata_dict`

            If a key that is undefined in this documentation gets passed to a config or policy dictionary:

            * If this option is set to :py:obj:`True`, :py:class:`~aerospike.exception.ParamError` will be raised.
            * If this option is set to :py:obj:`False`, the key will be ignored and the client does not raise an
              exception in response to the invalid key.

            Default: :py:obj:`False`

            Invalid client config example:

            .. testcode::

                import aerospike

                config = {
                   "validate_keys": True,
                   "hosts": [
                      ("127.0.0.1", 3000)
                   ],
                   # The correct key is "user", but "username" may be used by accident
                   "username": "user",
                   "password": "password"
                }
                client = aerospike.client(config)

            .. testoutput::

                Traceback (most recent call last):
                aerospike.exception.ParamError: "username" is an invalid client config dictionary key

            Invalid policy example:

            .. testcode::

                import aerospike

                config = {
                   "validate_keys": True,
                   "hosts": [
                       ("127.0.0.1", 3000)
                   ],
                }
                client = aerospike.client(config)

                key = ("test", "demo", 1)
                # "key_policy" is used instead of the correct key named "key"
                policy = {
                   "key_policy": aerospike.POLICY_KEY_SEND
                }
                client.get(key, policy=policy)

            .. testoutput::

                Traceback (most recent call last):
                aerospike.exception.ParamError: "key_policy" is an invalid policy dictionary key

            .. note::
                **Known exception:** :meth:`~aerospike.Client.remove_bin` raises
                :py:class:`~aerospike.exception.ClientError` instead of
                :py:class:`~aerospike.exception.ParamError` for an invalid policy
                dictionary key. This is scheduled to be fixed in the next major
                client release; see :meth:`~aerospike.Client.remove_bin` for
                details.

        * **hosts** (:class:`list`)
            A list identifying a node (or multiple nodes) in the cluster. Each entry may be
            either a tuple or a string.

            May be empty or omitted when a seed provider is set in **discovery**, or when the dynamic config file
            selects one of the **registered_providers** of **discovery**.

            The tuple is in this format: ``(address, port, [tls-name])``

            * address: :class:`str`
            * port: :class:`int`
            * tls-name: :class:`str`

            The string form is ``"address[:tls-name]:[port]"``, e.g.:

            * ``"address:port"``
            * ``"address:tls-name:port"``
            * ``"[ipv6-address]:port"``
            * ``"[ipv6-address]:tls-name:port"``

            IPv6 addresses must be enclosed in square brackets to distinguish the address's
            own colons from the ``:tls-name`` and ``:port`` separators.

            The client will connect to the first available node in the list called the *seed node*.
            From there, it will learn about the cluster and its partition map.

            If ``tls-name`` is specified, it must match the tls-name specified in the node's \
            server configuration file, as well as the server's CA certificate.

        * **user** (:class:`str`)
            (Optional) A defined user with roles in the cluster. See :meth:`aerospike.Client.admin_create_user`.
        * **password** (:class:`str`)
            (Optional) The password will be hashed by the client using bcrypt.
        * **config_provider** (:class:`aerospike.ConfigProvider`)
            (Optional) Dynamic configuration provider.

            An alternate way to enable dynamic config is to set environment variable ``AEROSPIKE_CLIENT_CONFIG_URL``
            to the path of the config file before running the application.
        * **lua** (:class:`dict`)
            (Optional) Contains the paths to two types of Lua modules

            * **system_path** (:class:`str`)
                The location of the system modules such as ``aerospike.lua``

                Default: ``/usr/local/aerospike/lua``

            * **user_path** (:class:`str`)
                The location of the user's record and stream UDFs .

                Default: ``./``

        * **policies** (:class:`dict`)
            A :class:`dict` of policies. Note that these policies do not accept expressions.

            * **read** (:class:`dict`)
                Contains :ref:`aerospike_read_policies`.
            * **write** (:class:`dict`)
                Contains :ref:`aerospike_write_policies`.
            * **apply** (:class:`dict`)
                Contains :ref:`aerospike_apply_policies`.
            * **operate** (:class:`dict`)
                Contains :ref:`aerospike_operate_policies`.
            * **remove** (:class:`dict`)
                Contains :ref:`aerospike_remove_policies`.
            * **query** (:class:`dict`)
                Contains :ref:`aerospike_query_policies`.
            * **scan** (:class:`dict`)
                Contains :ref:`aerospike_scan_policies`.
            * **batch** (:class:`dict`)
                Default parent batch policy used in batch read commands.

                This applies to these methods when a command-level :ref:`batch policy <aerospike_batch_policies>` is not provided:

                    * :meth:`~aerospike.Client.batch_read`
                    * :meth:`~aerospike.Client.batch_operate` if there are only read-type operations.

                Contains :ref:`aerospike_batch_policies`.
            * **batch_remove** (:class:`dict`)
                Default delete policy used in batch remove commands.

                This policy applies to these when a command-level :ref:`batch remove policy <aerospike_batch_remove_policies>` is not provided:

                    * :meth:`~aerospike.Client.batch_remove`
                    * Individual :class:`Remove <aerospike_helpers.batch.records.Remove>` instances passed to :meth:`~aerospike.Client.batch_write`

                Contains :ref:`aerospike_batch_remove_policies`.
            * **batch_apply** (:class:`dict`)
                Default user defined function policy used in batch UDF apply commands.

                This policy applies to these when a command-level :ref:`batch apply policy <aerospike_batch_apply_policies>` is not provided:

                    * :meth:`~aerospike.Client.batch_apply`
                    * Individual :class:`Apply <aerospike_helpers.batch.records.Apply>` instances passed to :meth:`~aerospike.Client.batch_write`

                Contains :ref:`aerospike_batch_apply_policies`.
            * **batch_write** (:class:`dict`)
                Default batch write policy when a command-level :ref:`batch write policy <aerospike_batch_write_policies>` is not provided:

                    * Individual :class:`Write <aerospike_helpers.batch.records.Write>` instances passed to :meth:`~aerospike.Client.batch_write`
                    * :meth:`~aerospike.Client.batch_operate` when there is at least one write-type operation.

                Contains :ref:`aerospike_batch_write_policies`.
            * **batch_parent_write** (:class:`dict`)
                Default parent batch policy used in batch write commands.

                This policy applies to these when a command-level :ref:`batch policy <aerospike_batch_policies>` is not provided:

                    * :meth:`~aerospike.Client.batch_write`
                    * :meth:`~aerospike.Client.batch_operate` if there is at least one write-type operation. This will be applied instead of the client config's `"batch"` policy.
                    * :meth:`~aerospike.Client.batch_apply`
                    * :meth:`~aerospike.Client.batch_remove`

                Contains :ref:`aerospike_batch_policies`.
            * **info** (:class:`dict`)
                Contains :ref:`aerospike_info_policies`.
            * **admin** (:class:`dict`)
                Contains :ref:`aerospike_admin_policies`.
            * **txn_verify** (:class:`dict`)
                Default transaction policy when verifying record versions in a batch. Contains :ref:`aerospike_batch_policies`.
            * **txn_roll** (:class:`dict`)
                Default transaction policy when rolling the transaction records forward (commit) or back (abort) in a batch.
                Contains :ref:`aerospike_batch_policies`.
            * **metrics** (:class:`~aerospike_helpers.metrics.MetricsPolicy`)
                Default metrics policy.

                Only :py:attr:`~aerospike_helpers.metrics.MetricsPolicy.latency_columns` and :py:attr:`~aerospike_helpers.metrics.MetricsPolicy.latency_shift` will override command-level metrics policies.

                Exporters registered here are used when metrics are enabled from this policy.
                A non-empty ``report_dir`` installs the learn-metrics file exporter when no exporter is registered.

                Usage metrics stay off unless the policy enables them. A
                :py:obj:`None` :py:attr:`~aerospike_helpers.metrics.MetricsPolicy.operational_enabled`
                leaves operational metrics off here, so dynamic configuration ``metrics.enabled``
                alone does not turn them on. :meth:`~aerospike.Client.enable_metrics` without a policy
                uses this policy and still turns operational metrics on when the learn-metrics file
                exporter or deprecated listeners are used. See
                :py:attr:`~aerospike_helpers.metrics.MetricsPolicy.operational_enabled`.

                An empty ``export_interval`` uses ``interval``. The operational sampler
                records every command unless ``sampler_range`` and ``sampler_threshold`` change it.
            * **total_timeout** (:class:`int`)
                **Deprecated**: set this individually in the :ref:`aerospike_policies` dictionaries.

                The default connection timeout in milliseconds

            * **auth_mode**
                The authentication mode with the server.

                See :ref:`auth_mode` for possible values.

                Default: :data:`aerospike.AUTH_INTERNAL`
            * **login_timeout_ms** (:class:`int`)
                Representing the node login timeout in milliseconds.

                Only the login of a seed node keeps this timeout. When a user is set, a new peer's TCP connect is
                also bounded by this timeout. Both that connect and the peer's login have to finish within
                **tend_interval**, so a cluster whose logins take longer than that, such as one with slow LDAP
                logins, can fail to connect when **fail_if_not_connected** is ``True``. Raise **tend_interval** for
                such a cluster.

                Default: ``5000``.
            * **key**
                **Deprecated**: set this individually in the :ref:`aerospike_policies` dictionaries.

                Default key policy.

                See :ref:`POLICY_KEY` for possible values.
            * **exists**
                **Deprecated**: set in the :ref:`aerospike_write_policies` dictionary

                Default exists policy.

                See :ref:`POLICY_EXISTS` for possible values.
            * **max_retries** (:class:`int`)
                **Deprecated**: set this individually in the :ref:`aerospike_policies` dictionaries.

                Representing the number of times to retry a command
            * **replica**
                **Deprecated**: set this in one or all of the following policy dictionaries:

                    * :ref:`aerospike_read_policies`
                    * :ref:`aerospike_write_policies`
                    * :ref:`aerospike_apply_policies`
                    * :ref:`aerospike_operate_policies`
                    * :ref:`aerospike_remove_policies`

                Default replica policy.

                See :ref:`POLICY_REPLICA` for possible values.
            * **commit_level**
                **Deprecated**: set this as needed individually in the following policy dictionaries:

                    * :ref:`aerospike_write_policies`
                    * :ref:`aerospike_apply_policies`
                    * :ref:`aerospike_operate_policies`
                    * :ref:`aerospike_remove_policies`

                Default commit level policy.

                See :ref:`POLICY_COMMIT_LEVEL` for possible values.

                .. seealso::
                    `Per-Transaction Consistency Guarantees <https://aerospike.com/docs/database/learn/architecture/clustering/consistency-modes>`_.

        * **shm** (:class:`dict`)
            Contains optional shared-memory cluster tending parameters

            Shared-memory cluster tending is on if the :class:`dict` is provided. \
            If multiple clients are instantiated and talking to the same cluster the *shm* cluster-tending should be used.

            * **max_nodes** (:class:`int`)
                Maximum number of nodes allowed.

                Pad this value so new nodes can be added without configuration changes.

                Default: ``16``
            * **max_namespaces** (:class:`int`)
                Maximum number of namespaces allowed.

                Pad this value so new namespaces can be added without configuration changes.

                Default: ``8``
            * **takeover_threshold_sec**  (:class:`int`)
                Take over tending if the cluster hasn't been checked for this many seconds

                Default: ``30``
            * **shm_key** (:class:`int`)
                Explicitly set the shm key for this client.

                If **use_shared_connection** is not set, or set to ``False``, the user must provide a value for this field in order for shared memory to work correctly.

                If, and only if, **use_shared_connection** is set to ``True``, the key will be implicitly evaluated per unique hostname, and can be inspected with :meth:`Client.shm_key` .

                It is still possible to specify a key when using **use_shared_connection** = `True`.

                Default: ``0xA9000000``

                .. seealso::
                    `Shared Memory <https://aerospike.com/docs/develop/client/c/shm>`_

        * **use_shared_connection** (:class:`bool`)
            Indicates whether this instance should share its connection to the Aerospike cluster with other client instances in the same process.

            Cannot be ``True`` when **discovery** sets a seed provider or **translation** sets a ``provider``
            other than ``"static-map"``.

            Default: ``False``
        * **tls** (:class:`dict`)
            Contains optional TLS configuration parameters.

            .. note:: TLS usage requires Aerospike Enterprise Edition. See `TLS <https://aerospike.com/docs/database/learn/security/tls/>`_.

            * **enable** (:class:`bool`)
                Indicating whether tls should be enabled or not.

                Default: ``False``
            * **cafile** (:class:`str`)
                Path to a trusted CA certificate file.

                By default TLS will use system standard trusted CA certificates
            * **capath** (:class:`str`)
                Path to a directory of trusted certificates.

                See the OpenSSL SSL_CTX_load_verify_locations manual page for more information about the format of the directory.
            * **protocols** (:class:`str`)
                Specifies enabled protocols. This format is the same as Apache's
                SSLProtocol documented at
                https://httpd.apache.org/docs/current/mod/mod_ssl.html#sslprotocol .

                Separate versions with spaces, tabs, or commas. The supported names
                are ``TLSv1``, ``TLSv1.1``, ``TLSv1.2``, ``TLSv1.3``, and ``all``.
                ``all`` means TLS 1.0 through TLS 1.3. SSLv2 and SSLv3 are rejected.

                Use ``TLSv1.3`` to require TLS 1.3, or the space-separated value
                ``TLSv1.2 +TLSv1.3`` to allow TLS 1.2 and TLS 1.3.

                A value that selects no version, such as an empty string, ``-all``,
                or ``TLSv1.2 -TLSv1.2``, raises
                :exc:`~aerospike.exception.TLSError` when the client is created.
                Omit this option to use the default.

                If not specified, the client uses ``-all +TLSv1.2 +TLSv1.3``.

                When ``TLSv1.3`` is selected with an older version, every version
                between them must also be selected. For example,
                ``TLSv1.2 +TLSv1.3`` is valid, but ``TLSv1 +TLSv1.3`` is not. If
                TLS 1.3 comes only from ``all`` and an intermediate version is
                absent, TLS 1.3 is not offered and the client logs a warning. A gap
                between older versions causes OpenSSL to use only the lowest
                contiguous group of versions, also with a warning.

                ``TLSv1`` and ``TLSv1.1`` are deprecated and will be removed in a
                future major release. Naming either one explicitly logs a warning.

                Require TLS 1.3 on a server only after every node and client using
                that TLS port supports it. For strong-consistency namespaces,
                upgrade the clients before requiring TLS 1.3 on the servers.
            * **cipher_suite** (:class:`str`)
                Specifies enabled cipher suites for TLS 1.3 and older protocols in
                one string. Separate names with colons. Commas, spaces, and
                semicolons are also accepted.

                * **TLS 1.2 and older:** Use OpenSSL's Cipher List Format documented
                  at https://www.openssl.org/docs/manmaster/apps/ciphers.html .
                * **TLS 1.3:** Use names beginning with ``TLS_``, such as
                  ``TLS_AES_256_GCM_SHA384:TLS_CHACHA20_POLY1305_SHA256``. Do not
                  prefix these names with ``!``, ``-``, or ``+``. Their order sets
                  the preference.

                If not specified, OpenSSL's default cipher suites are used.

                If TLS 1.3 is enabled and the value contains no TLS 1.3 suite,
                TLS 1.3 uses OpenSSL's default suites and the client logs a warning.
                Name TLS 1.3 suites explicitly to restrict them. If the value
                contains only TLS 1.3 suites while TLS 1.2 or older is enabled,
                client creation fails; add an older cipher or remove the older
                protocols. TLS 1.3 names are ignored with a warning when TLS 1.3 is
                disabled.

                Unknown TLS 1.3 names and names with ``!``, ``-``, or ``+`` prefixes
                are ignored with a warning. When ``protocols`` explicitly names
                ``TLSv1.3``, prefixed names instead cause client creation to fail.

                If no usable TLS 1.3 suite remains:

                * When ``protocols`` explicitly names ``TLSv1.3``, client creation
                  fails.
                * When TLS 1.3 comes only from the default or ``all``, the client
                  logs a warning and uses OpenSSL's default TLS 1.3 suites.

                If you are unsure which cipher suites to select, omit this option.
            * **keyfile** (:class:`str`)
                Path to the client's key for mutual authentication.

                By default, mutual authentication is disabled.
            * **keyfile_pw** (:class:`str`)
                Decryption password for the client's key for mutual authentication.

                By default, the key is assumed not to be encrypted.
            * **cert_blacklist** (:class:`str`)
                Path to a certificate blacklist file.

                The file should contain one line for each blacklisted certificate. \
                Each line starts with the certificate serial number expressed in hex. \
                Each entry may optionally specify the issuer name of the certificate (serial numbers are only required to be unique per issuer).

                Example records: ``867EC87482B2 /C=US/ST=CA/O=Acme/OU=Engineering/CN=Test Chain CA E2D4B0E570F9EF8E885C065899886461``
            * **certfile** (:class:`str`)
                Path to the client's certificate chain file for mutual authentication.

                By default, mutual authentication is disabled.
            * **crl_check** (:class:`bool`)
                Enable CRL checking for the certificate chain leaf certificate.

                An error occurs if a suitable CRL cannot be found.

                By default CRL checking is disabled.
            * **crl_check_all** (:class:`bool`)
                Enable CRL checking for the entire certificate chain.

                An error occurs if a suitable CRL cannot be found.

                By default CRL checking is disabled.
            * **log_session_info** (:class:`bool`)
                Log session information for each connection.
            * **for_login_only** (:class:`bool`)
                Log session information for each connection.

                Use TLS connections only for login authentication. All other communication with the server will be done with non-TLS connections.

                Default: ``False`` (Use TLS connections for all communication with server.)
        * **send_bool_as** (:class:`int`)
            Configures the client to encode Python booleans as the native Python boolean type, an integer, or the server boolean type.

            Use one of the :ref:`send_bool_as_constants` constant values.

            See :ref:`Data_Mapping` for more information.

            Default: :data:`aerospike.AS_BOOL`
        * **serialization** (:class:`tuple`)
            An optional instance-level `tuple` of ``(serializer, deserializer)``.

            Takes precedence over a class serializer registered with :func:`~aerospike.set_serializer`.
        * **thread_pool_size** (:class:`int`)
            Number of threads in the pool that is used in batch/scan/query commands.

            Default: ``16``
        * **max_socket_idle** (:class:`int`)
            Maximum socket idle in seconds. Connection pools will discard sockets that have been idle longer than the maximum.

            Connection pools are now implemented by a LIFO stack.
            Connections at the tail of the stack will always be the least used.
            These connections are checked for ``max_socket_idle`` once every 30 tend iterations (usually 30 seconds).

            If server's ``proto-fd-idle-ms`` is greater than zero,
            then ``max_socket_idle`` should be at least a few seconds less than the server's ``proto-fd-idle-ms``,
            so the client does not attempt to use a socket that has already been reaped by the server.

            If server's ``proto-fd-idle-ms`` is zero (no reap), then ``max_socket_idle`` should also be zero.
            Connections retrieved from a pool in commands will not be checked for ``max_socket_idle`` when ``max_socket_idle`` is zero.
            Idle connections will still be trimmed down from peak connections to min connections \
            (``min_conns_per_node`` and ``async_min_conns_per_node``) using a hard-coded 55 second limit in the cluster tend thread.

            Default: ``0``

        * **min_conns_per_node** (:class:`int`)
            Minimum number of synchronous connections allowed per server node. Preallocate minimum
            connections on client node creation.  The client will periodically allocate new connections
            if count falls below min connections.

            Server ``proto-fd-idle-ms`` and client ``max_socket_idle`` should be set to zero (no reap) if
            ``min_conns_per_node`` is greater than zero.  Reaping connections can defeat the purpose
            of keeping connections in reserve for a future burst of activity.

            Default: ``0``
        * **max_conns_per_node** (:class:`int`)
            Maximum number of synchronous connections allowed per server node.  Synchronous commands
            will go through retry logic and potentially fail with :py:exc:`~aerospike.exception.NoMoreConnectionsError`
            if the maximum number of connections would be exceeded.

            The number of connections used per node depends on how many concurrent threads issue
            database commands plus sub-threads used for parallel multi-node commands (batch, scan,
            and query). One connection will be used for each thread.

            Default: ``100``
        * **max_error_rate** (:class:`int`)
            Maximum number of errors allowed per node per ``error_rate_window`` before backoff algorithm returns
            :exc:`~aerospike.exception.MaxErrorRateExceeded` for database commands to that node. If ``max_error_rate``
            is zero, there is no error limit.

            The counted error types are any error that causes the connection to close (socket errors and client timeouts),
            server device overload and server timeouts.

            .. admonition:: Circuit Breaker Feature

                The circuit breaker functionality uses the ``max_error_rate`` and ``error_rate_window``
                configuration options to progressively slow down connection attempts in order to let
                the server catch up with client requests. When the ``max_error_rate`` is reached,
                the client waits for the duration of the ``error_rate_window`` before trying again. The
                client also decreases the allowable errors by half until network stability
                is achieved. (i.e the client no longer exceeds the max error rate per window). Then the client doubles the
                allowed max error rate for each successive window until it is restored to the value set by the user,
                or the default value if not set.

            The application should backoff or reduce the command load until :exc:`~aerospike.exception.MaxErrorRateExceeded`
            stops being returned.

            Default: ``100``
        * **error_rate_window** (:class:`int`)
            The number of cluster tend iterations that defines the window for ``max_error_rate``. One tend iteration is
            defined as ``tend_interval`` plus the time to tend all nodes. At the end of the window, the error count is
            reset to zero and backoff state is removed on all nodes.

            If the user sets both ``max_error_rate`` and ``error_rate_window`` such that the ratio of ``max_error_rate``
            to ``error_rate_window`` is less than 1 or greater than 100, both
            options will be reset to their respective default values.

            Default: ``1``
        * **tend_interval** (:class:`int`)
            Polling interval in milliseconds for tending the cluster. The minimum value is ``250``.

            Default: ``1000``
        * **compression_threshold** (:class:`int`)
            **Deprecated**: set in the :ref:`aerospike_write_policies` dictionary

            Compress data for transmission if the object size is greater than a given number of bytes

            Default: ``0``, meaning 'never compress'
        * **cluster_name** (:class:`str` | :class:`None`)
            Expected cluster name. If set to a string value, the ``cluster_name`` must match the cluster-name field
            in the service section in each server configuration. This ensures that the specified
            seed nodes belong to the expected cluster on startup. If not, the client will refuse
            to add the node to the client's view of the cluster.

            Default: :py:obj:`None`
        * **app_id** (:class:`str` | :class:`None`)
            Application identifier.

            If this is set to :py:obj:`None`, this is set to the client's username by default. If client doesn't have a username,
            this is set to ``not-set``.

            Default: :py:obj:`None`
        * **rack_id** (:class:`int`)
            Rack id where this client instance resides.

            ``rack_aware``, ``POLICY_REPLICA_PREFER_RACK`` and server rack configuration must also be set to enable this functionality.

            Default: ``0``

        * **rack_ids** (:class:`list`)
            List of preferred racks in order of preference. If ``rack_ids`` is set, ``rack_id`` is ignored.

            ``rack_aware``, ``POLICY_REPLICA_PREFER_RACK`` and server rack configuration must also be set to enable this functionality.

        * **rack_aware** (:class:`bool`)
            Track server rack data.

            This is useful for:

                - Directing read commands to run on the same rack as the client.
                - Lowering cloud provider costs when nodes are distributed across different availability zones (represented as racks).

            In order to enable this functionality:

            - ``rack_id`` needs to be set to the local rack's ID
            - The client config's :ref:`aerospike_read_policies` needs to be set to :data:`POLICY_REPLICA_PREFER_RACK`
            - The server rack configuration must be configured.

            Default: ``False``
        * **use_services_alternate** (:class:`bool`)
            Flag to signify if alternate IP address discovery info commands should be used.

            If false, use:

            - IP address: ``service-clear-std``
            - TLS IP address: ``service-tls-std``
            - Peers addresses: ``peers-clear-std``
            - Peers TLS addresses: ``peers-tls-std``

            If true, use:

            - IP address: ``service-clear-alt``
            - TLS IP address: ``service-tls-alt``
            - Peers addresses: ``peers-clear-alt``
            - Peers TLS addresses: ``peers-tls-alt``

            If true, a node without an ``alternate-access-address`` is not added to the cluster, and a warning \
            is logged. :exc:`~aerospike.exception.AlternateAddressMissing` describes when connecting raises \
            an error for it.

            Default: ``False``
        * **ip_map** (:class:`dict` [:class:`str`, :class:`str`])
            IP translation table. Use this when clients in different networks need different server IP addresses \
            to reach the same nodes, e.g. clients both inside and outside a local area network.

            Each key is a seed host or a node address returned by the server, and its value is the address the \
            client connects to instead. Addresses without an entry are used as is.

            .. note::

                - Only the host is replaced. The port stays the same.
                - Keys must match exactly what the server reports. For example, an IPv6 address written differently,
                  or a hostname where the server reports an IP address, will not match and is used as is.
                - If ``use_shared_connection`` is ``True``, clients are shared by hosts, port, and user only.
                  ``ip_map`` is not part of that comparison, so a second client with the same hosts but a different
                  ``ip_map`` silently uses the first client's map.

            Example: ``{"10.0.0.1": "203.0.113.1", "10.0.0.2": "203.0.113.2"}``

            ``ip_map`` is the map of the ``"static-map"`` translator; see **translation**.

            Default: no translation.
        * **discovery** (:class:`dict`)
            Where the client gets its seed hosts. See :ref:`aerospike_discovery`.
        * **translation** (:class:`dict`)
            How the client translates the node addresses reported by the server. See :ref:`aerospike_discovery`.
        * **connect_timeout** (:class:`int`)
            Cluster tend info command timeout in milliseconds.

            It also bounds the TCP connect of a clear-text tend or seed connection before login. Login uses
            **login_timeout_ms** under **policies**. A new peer connection is bounded by **connect_timeout**, or by
            **login_timeout_ms** when a user is set, and by **tend_interval**.

            Default: ``1000``.
        * **fail_if_not_connected** (:class:`bool`)
            Flag to signify fail on cluster init if seed node and all peers are not reachable.

            Default: ``True``
        * **force_single_node** (:class:`bool`)
            For testing purposes only.  Do not modify.

            Should the client communicate with the first seed node only
            instead of using the data partition map to determine which node to send the
            database command.

            Default: ``False``

.. _aerospike_discovery:

Seed Discovery and Address Translation
--------------------------------------

The **discovery** dict of the client config controls where the client gets its seed hosts, and the
**translation** dict controls how it translates the node addresses reported by the server. Unset and
:py:obj:`None` values use the defaults.

**discovery** keys:

* **provider** (:class:`str` or :class:`~aerospike_helpers.discovery.SeedCandidateProvider`)
    Source of the seed hosts:

    * ``"static"``: the **hosts** of the client config.
    * ``"dns"``: resolve DNS names on every refresh; see **dns**.
    * ``"aws-tags"``: list the running Amazon EC2 instances that match filters, such as a tag, on every
      refresh; see **aws** and :ref:`aerospike_discovery_aws`.
    * A :class:`~aerospike_helpers.discovery.SeedCandidateProvider` instance.

    Default: ``"static"``
* **merge_policy** (:class:`str`)
    How the **hosts** and the discovered hosts are combined. Duplicate hosts are removed, keeping the
    first one.

    * ``"merge"``: **hosts** first, then the discovered hosts.
    * ``"replace"``: like ``"merge"`` when the client connects. After that, each successful refresh
      replaces the seeds, an empty result included.
    * ``"discovery_only"``: only the discovered hosts. **hosts** is used only when discovery returns
      no host.

    Default: ``"merge"``
* **execution_mode** (:class:`str`)
    Where the provider is refreshed:

    * ``"thread"``: on a background thread started by the client.
    * ``"tend"``: on the cluster tend thread, every **refresh_interval_ms**. A refresh that takes longer
      than **tend_refresh_deadline_ms** delays that tend and is logged as a warning. It is still used if it
      succeeded, and a refresh that failed keeps the previous seeds. After 3 such refreshes in a row the
      provider is no longer refreshed, and the seeds stay as the last successful refresh left them. A
      :class:`~aerospike_helpers.discovery.SeedCandidateProvider` and the ``"aws-tags"`` provider cannot be used
      in this mode.

    Default: ``"thread"``
* **refresh_interval_ms** (:class:`int`)
    How often the seeds are refreshed, in milliseconds, if the provider needs periodic refresh. Must be at
    least the **tend_interval** of the client config.

    Default: ``30000``
* **refresh_timeout_ms** (:class:`int`)
    With ``"thread"``, in milliseconds, how long connecting waits for the first refresh before using **hosts**,
    and how long :meth:`Client.close` waits for a refresh in progress. A refresh that takes longer is logged as
    a warning. Must be greater than 0 with ``"thread"``, unless **provider** is ``"static"``.

    Default: ``10000``
* **tend_refresh_deadline_ms** (:class:`int`)
    With ``"tend"``, the most time one refresh can take, in milliseconds. Must be greater than 0 and at most half
    of the **tend_interval** of the client config, unless **provider** is ``"static"``.

    Default: ``100``
* **registered_providers** (:class:`dict` [:class:`str`, :class:`~collections.abc.Callable`])
    The seed providers that the dynamic config file can select by name. Each key is a name, and each value is a
    factory that is called with a :class:`dict` of options and returns a
    :class:`~aerospike_helpers.discovery.SeedCandidateProvider`. The names ``"static"``, ``"dns"`` and
    ``"aws-tags"`` are reserved. See :ref:`aerospike_discovery_registered_providers`.

    Default: no registered provider
* **dns** (:class:`dict`)
    Settings of the ``"dns"`` provider:

    * **names** (:class:`list` [:class:`str`]): the DNS names to resolve. Required.
    * **record_type** (:class:`str`): ``"a"`` to resolve A and AAAA records, or ``"srv"`` to resolve SRV
      records, which include the port. Case-insensitive. Default: ``"a"``
    * **port** (:class:`int`): the port of the hosts resolved from A and AAAA records. Default: ``3000``
    * **tls_name** (:class:`str`): the TLS name of every resolved host. Default: no TLS name.
    * **timeout_ms** (:class:`int`): the most time one refresh can take, in milliseconds. Must be at most
      **refresh_timeout_ms** with ``"thread"``, or **tend_refresh_deadline_ms** with ``"tend"``. ``0`` selects
      the default of the **execution_mode**: ``2000`` with ``"thread"``, and ``80`` with ``"tend"``.
      Default: ``0``
    * **servers** (:class:`list` [:class:`str`]): the DNS servers, as ``"ip"`` or ``"ip:port"``
      (``"[ipv6]:port"`` for IPv6). Default: the system's DNS servers.
* **aws** (:class:`dict`)
    Settings of the ``"aws-tags"`` provider:

    * **region** (:class:`str`): the AWS region of the instances, such as ``"us-east-1"``. Required.
    * **filters** (:class:`list` [:class:`dict`]): the filters of the EC2 ``DescribeInstances`` request, which
      an instance must all match. Required, with at least one filter. Each filter has a **name** (:class:`str`),
      such as ``"tag:Cluster"``, and **values** (:class:`list` [:class:`str`]), of which an instance matches any.
      A **name** cannot be empty, be ``"instance-state-name"``, which is always ``"running"``, or be used by two
      filters, and **values** cannot be empty.
    * **address_field** (:class:`str`): the field of the instance that is the address of the host:
      ``"private_ip"``, ``"public_ip"``, ``"private_dns"`` or ``"public_dns"``. Default: ``"private_ip"``
    * **port** (:class:`int`): the port of every host. Default: ``3000``
    * **tls_name** (:class:`str`): the TLS name of every host. Default: no TLS name.
    * **timeout_ms** (:class:`int`): the most time one refresh can take, in milliseconds, across all its
      requests. Must be at most **refresh_timeout_ms**. Default: ``5000``
    * **endpoint** (:class:`str`): the URL of the EC2 API, for example of a VPC interface endpoint, with the
      scheme ``"http"`` or ``"https"`` and no query. Default: the regional endpoint
      ``https://ec2.<region>.amazonaws.com``, or ``https://ec2.<region>.amazonaws.com.cn`` in a ``cn-`` region.
    * **ca_file** (:class:`str`): a PEM file of the certificate authorities trusted for the HTTPS requests of the
      provider, which include those for the credentials. Default: the system's certificate authorities.
    * **ca_path** (:class:`str`): a directory of hashed certificate authority files, trusted in addition to
      **ca_file**. Default: none.
    * **access_key_id** (:class:`str`), **secret_access_key** (:class:`str`) and **session_token** (:class:`str`):
      static AWS credentials. Set **access_key_id** and **secret_access_key** together or not at all, and
      **session_token** only with both. Default: the credentials chain in :ref:`aerospike_discovery_aws`.

The **execution_mode** values each provider supports:

* ``"static"``: either. It is never refreshed, so it starts no thread.
* ``"dns"``: ``"thread"`` or ``"tend"``. With ``"tend"``, the **timeout_ms** of **dns** must be at most
  **tend_refresh_deadline_ms**, and with the default of 100 ms only a local DNS server answers in time.
* ``"aws-tags"``: ``"thread"`` only, because a call to EC2 takes several hundred milliseconds.
* A :class:`~aerospike_helpers.discovery.SeedCandidateProvider` instance: ``"thread"`` only.

.. _aerospike_discovery_refresh_results:

If a refresh fails, for example because a :class:`~aerospike_helpers.discovery.SeedCandidateProvider` raised an
exception, the client keeps its previous seeds. A successful refresh is used even when it leaves no
seed host. While the client then has no node, it cannot reconnect until a later refresh returns a host, at most
**refresh_interval_ms** after the provider returns hosts again. To keep a fallback while discovery returns
nothing, use ``"merge"`` or ``"discovery_only"`` with **hosts**.

A refresh also fails, as if the provider raised an exception, when a host has an empty address, a port outside
1 to 65535, or an address longer than 255 bytes. The length check skips a host that is one of **hosts**,
returned as it is.

If connecting finds no seed host, because the first refresh failed or returned no host and **hosts** is empty,
:exc:`~aerospike.exception.SeedDiscoveryFailed` is raised. Its message names the provider, the **merge_policy**
and the number of **hosts**.

.. _aerospike_discovery_seed_addresses:

The client connects to the seed hosts that discovery returns as given. The **translation** does not apply to
them, only to the addresses that the nodes advertise after the client connects to a seed host. A provider must
therefore return hosts that the client can reach. The ``"static-map"`` translator is the exception for **hosts**:
it replaces the host of a seed host that has an entry, as **ip_map** describes, and a seed host without one is
used as is, whatever **on_miss** is.

How a :class:`~aerospike_helpers.discovery.SeedCandidateProvider` is called, including its use of the GIL and
when its :meth:`~aerospike_helpers.discovery.SeedCandidateProvider.close` method runs, is described in the
documentation of the class and its methods.

**translation** keys:

* **provider** (:class:`str`)
    The address translator:

    * ``"static-map"``: replace the host of an address with its entry in **static_map** or **ip_map**.
    * ``"port-map"``: replace an address with its entry in **port_map**.
    * ``"pass-through"``: use every address as is. No address is a miss.

    A translator written in Python isn't supported, so any other value raises
    :exc:`~aerospike.exception.ParamError`.

    A translator changes only the host and port of an address, never the TLS name; see
    :ref:`aerospike_discovery_tls`.

    Default: ``"static-map"``
* **on_miss** (:class:`str`)
    What to do with an address that the translator has no entry for:

    * ``"pass_through"``: use the address as is.
    * ``"strict"``: don't connect to the node, and log a warning that names the node, its address and the
      translator. A seed host is not used if every address that it reports for itself misses. If no seed host is
      left and **fail_if_not_connected** is true, connecting raises
      :exc:`~aerospike.exception.TranslationMiss`.

    Default: ``"pass_through"``
* **static_map** (:class:`dict` [:class:`str`, :class:`str`])
    The map of the ``"static-map"`` translator, in the same format as **ip_map**. Set only one of
    **static_map** and **ip_map**.
* **port_map** (:class:`dict` [:class:`str`, :class:`str`])
    The map of the ``"port-map"`` translator. Each key is either an address reported by the server as
    ``"host:port"``, or a node name. Each value is the ``"host:port"`` to connect to. IPv6 hosts must be in
    brackets, e.g. ``"[2001:db8::1]:3000"``. An address is looked up first, then the node name.

    Example: ``{"10.0.0.1:3000": "203.0.113.1:4000", "BB9020011AC4202": "203.0.113.2:4000"}``

.. code-block:: python

    import aerospike
    from aerospike_helpers.discovery import SeedCandidateProvider

    class MySeeds(SeedCandidateProvider):
        def refresh_seed_candidates(self, context):
            return [("10.0.0.1", 3000), ("10.0.0.2", 3000)]

        def needs_periodic_refresh(self):
            return True

    config = {
        "discovery": {"provider": MySeeds(), "merge_policy": "discovery_only"},
        "translation": {
            "provider": "port-map",
            "port_map": {"10.0.0.1:3000": "203.0.113.1:4000", "10.0.0.2:3000": "203.0.113.2:4000"},
        },
    }
    client = aerospike.client(config)

.. _aerospike_discovery_aws:

Amazon EC2 Seed Provider
^^^^^^^^^^^^^^^^^^^^^^^^

The ``"aws-tags"`` provider sends one ``DescribeInstances`` request to the EC2 API on every refresh, plus one per
additional page, and returns one host for each running instance that matches the **filters**. It lists only the
instances of the account and region of its credentials, so it is for Aerospike clusters that you run on EC2
yourself and not for Aerospike Cloud. A refresh that finds no running instance succeeds with no host, which
:ref:`is used <aerospike_discovery_refresh_results>` like any other result.

The credentials need this IAM policy:

.. code-block:: json

    {
      "Version": "2012-10-17",
      "Statement": [{"Effect": "Allow", "Action": ["ec2:DescribeInstances"], "Resource": "*"}]
    }

The provider uses the first of these sources that has credentials, read once when the client connects:

#. **access_key_id**, **secret_access_key** and **session_token** of **aws**.
#. The environment variables ``AWS_ACCESS_KEY_ID``, ``AWS_SECRET_ACCESS_KEY`` and ``AWS_SESSION_TOKEN``.
#. The static keys of the profile ``AWS_PROFILE``, or ``default``, in the file ``AWS_SHARED_CREDENTIALS_FILE``,
   or ``~/.aws/credentials``.
#. EKS web identity, with ``AWS_WEB_IDENTITY_TOKEN_FILE`` and ``AWS_ROLE_ARN``.
#. ECS container credentials, with ``AWS_CONTAINER_CREDENTIALS_RELATIVE_URI`` or
   ``AWS_CONTAINER_CREDENTIALS_FULL_URI``.
#. The EC2 instance profile, unless ``AWS_EC2_METADATA_DISABLED`` is ``true``.

AWS SSO, ``credential_process``, profiles with a ``role_arn`` and cross-account roles are not in this chain, and
this client has no way to supply them. Export their credentials as the environment variables above instead.
The client logs the source it used once, as ``AWS EC2 seed provider credentials from <source>``, and never logs a
key, a token or a role name.

If a refresh fails, the message starts with ``AWS EC2 seed provider:``. See
:ref:`above <aerospike_discovery_refresh_results>` for what the client then does.

.. code-block:: python

    config = {
        "hosts": [("seed.example.com", 3000)],
        "discovery": {
            "provider": "aws-tags",
            "aws": {
                "region": "us-east-1",
                "filters": [{"name": "tag:Cluster", "values": ["prod"]}],
            },
        },
    }

.. _aerospike_discovery_tls:

TLS Name
^^^^^^^^

Seed discovery and address translation change only the host and port the client connects to, never the TLS
name. The client authenticates each node as its TLS name, so the server certificate is checked against the TLS
name of the node and not against the host the client connected to. The TLS name is the one the server reports
for the node, or the TLS name of a seed host. A seed host without one gets the **cluster_name** of the client
config, or else its host name. That includes the hosts returned by a
:class:`~aerospike_helpers.discovery.SeedCandidateProvider` or the ``"dns"`` or ``"aws-tags"`` provider.

The client matches the TLS name against the subject alternative names (SAN) of the certificate, as RFC 9525
describes:

* A TLS name that is an IP address matches only an ``iPAddress`` entry with the same address.
* Any other TLS name matches only a ``dNSName`` entry, ignoring ASCII case. The only wildcard is a ``*`` that is
  the whole left-most label, and it matches exactly one label. ``*.example.com`` matches ``a.example.com``, but
  not ``example.com`` or ``a.b.example.com``.
* The subject common name (CN) is not used.

.. note::

    When that match fails, the client still accepts a certificate whose CN matches the TLS name, and a TLS name
    that is an IP address and matches a ``dNSName`` entry or the CN as text. It logs a warning once per TLS name
    per process. This fallback will be removed in the next major release, so issue certificates with a matching
    ``dNSName`` or ``iPAddress`` entry.

.. _aerospike_discovery_registered_providers:

Registered Seed Providers
^^^^^^^^^^^^^^^^^^^^^^^^^

The dynamic config file can select the seed provider by name, so an application can switch to another provider by
changing the file. The application registers the providers that the file can choose from in
**registered_providers** of the **discovery** dict, and the file selects one with
``static.client.discovery.provider``. The file is the one of the **config_provider** client config, or the one
that ``AEROSPIKE_CLIENT_CONFIG_URL`` names; see :class:`aerospike.ConfigProvider`.

.. testcode:: registered_providers

    import json
    import urllib.request

    import aerospike
    from aerospike_helpers.discovery import SeedCandidateContext, SeedCandidateProvider, SeedHost

    class ConsulSeeds(SeedCandidateProvider):
        def __init__(self, options: dict) -> None:
            self.service: str = options["service"]

        def refresh_seed_candidates(self, context: SeedCandidateContext) -> list[SeedHost]:
            # The health endpoint of the Consul agent on this host, for the instances that pass their checks
            url = f"http://127.0.0.1:8500/v1/health/service/{self.service}?passing"
            with urllib.request.urlopen(url, timeout=2) as response:
                entries = json.load(response)
            seeds: list[SeedHost] = []
            for entry in entries:
                # A service without an address of its own uses the address of its node
                address = entry["Service"]["Address"] or entry["Node"]["Address"]
                seeds.append((address, entry["Service"]["Port"]))
            return seeds

        def needs_periodic_refresh(self) -> bool:
            return True

    config = {
        "config_provider": aerospike.ConfigProvider("/etc/aerospike/client.yml"),
        "discovery": {"registered_providers": {"consul": ConsulSeeds}},
    }

Pass **config** to :func:`aerospike.client`, with the file below at the path of the **config_provider**:

.. code-block:: yaml

    version: 1.2.0
    static:
      client:
        discovery:
          provider: consul
          merge_policy: discovery_only
          service: aerospike

* The factory receives every other key of the ``discovery`` block of the file as an option, **merge_policy** and
  the other **discovery** keys included. The values are typed as YAML types them: :py:obj:`None`, :class:`bool`,
  :class:`int`, :class:`float`, :class:`str`, :class:`list`, and :class:`dict` for a map.
* The factory is called when the client is created, and again when :meth:`Client.connect` follows
  :meth:`Client.close`, with the same options. Each call must return a new provider. :meth:`Client.close` closes
  the provider that the factory built, unlike a provider that **provider** sets, which is closed when the client
  object is destroyed. If the factory fails when :meth:`Client.connect` calls it, connecting raises
  :exc:`~aerospike.exception.SeedDiscoveryFailed`.
* The provider follows the rules of a :class:`~aerospike_helpers.discovery.SeedCandidateProvider` that
  **provider** sets, including that **execution_mode** must be ``"thread"``. If the file sets it to ``"tend"``,
  connecting raises :exc:`~aerospike.exception.ParamError`.
* A provider that the file selects replaces the **provider** of the client config, and the client logs a warning.
  If the file selects none, the client config applies.
* The file is read when the client is created, so a change to the selected name or its options applies to a
  client that is created afterwards.
* **hosts** can be empty if the file selects a provider. If it does not, connecting raises
  :exc:`~aerospike.exception.ParamError`.
* When the client is created, a file that selects a name that is not registered, or whose factory raises an
  exception or does not return a :class:`~aerospike_helpers.discovery.SeedCandidateProvider`, is rejected as a
  whole: the client logs the error, and uses the client config without the file.

Constants
=========

Policy Options
--------------

.. _POLICY_COMMIT_LEVEL:

Commit Level Policy Options
^^^^^^^^^^^^^^^^^^^^^^^^^^^

Specifies the number of replicas required to be successfully committed before returning success in a write operation to
provide the desired consistency guarantee.

.. data:: POLICY_COMMIT_LEVEL_ALL

    Return success only after successfully committing all replicas

.. data:: POLICY_COMMIT_LEVEL_MASTER

    Return success after successfully committing the master replica


.. _POLICY_READ_MODE_AP:

AP Read Mode Policy Options
^^^^^^^^^^^^^^^^^^^^^^^^^^^

Read policy for AP (availability) namespaces.

.. data:: POLICY_READ_MODE_AP_ONE

    Involve single node in the read operation.

.. data:: POLICY_READ_MODE_AP_ALL

    Involve all duplicates in the read operation.

.. versionadded:: 3.7.0

.. _POLICY_READ_MODE_SC:

SC Read Mode Policy Options
^^^^^^^^^^^^^^^^^^^^^^^^^^^

Read policy for SC (strong consistency) namespaces.

.. data:: POLICY_READ_MODE_SC_SESSION

    Ensures this client will only see an increasing sequence of record versions. Server only reads from master.

.. data:: POLICY_READ_MODE_SC_LINEARIZE

    Ensures ALL clients will only see an increasing sequence of record versions. Server only reads from master.

.. versionadded:: 3.7.0

.. data:: POLICY_READ_MODE_SC_ALLOW_REPLICA

    Server may read from master or any full (non-migrating) replica. Increasing sequence of record versions is not guaranteed.

.. data:: POLICY_READ_MODE_SC_ALLOW_UNAVAILABLE

    Server may read from master or any full (non-migrating) replica or from unavailable partitions. Increasing sequence of record versions is not guaranteed.

.. _POLICY_EXISTS:

Existence Policy Options
^^^^^^^^^^^^^^^^^^^^^^^^

Specifies the behavior for writing the record depending whether or not it exists.

.. data:: POLICY_EXISTS_CREATE

    Only create a record given it doesn't exist

.. data:: POLICY_EXISTS_CREATE_OR_REPLACE

    Replace a record completely if it exists, otherwise create it

.. data:: POLICY_EXISTS_IGNORE

    Update a record if it exists, otherwise create it

.. data:: POLICY_EXISTS_REPLACE

    Only replace a record completely if it exists

.. data:: POLICY_EXISTS_UPDATE

    Only update a record if it exists

.. _POLICY_GEN:

Generation Policy Options
^^^^^^^^^^^^^^^^^^^^^^^^^

Specifies the behavior of record modifications with regard to the generation value.

.. data:: POLICY_GEN_IGNORE

    Write a record regardless of generation

.. data:: POLICY_GEN_EQ

    Write a record only if generations are equal

.. data:: POLICY_GEN_GT

    Write a record only if local generation is greater than remote generation

.. _POLICY_KEY:

Key Policy Options
^^^^^^^^^^^^^^^^^^

Specifies the behavior for whether keys or digests should be sent to the cluster.

.. data:: POLICY_KEY_DIGEST

    Calculate the digest on the client-side and send it to the server

.. data:: POLICY_KEY_SEND

    Send the key in addition to the digest. This policy causes a write operation to store the key on the server.

    .. note:: This option instructs the server to validate the digest by calculating it again from the key sent by the
        client. Unless this is the explicit intent of the developer, this should be avoided.

.. _POLICY_REPLICA:

Replica Options
^^^^^^^^^^^^^^^

Specifies which partition replica to read from.

.. data:: POLICY_REPLICA_SEQUENCE

    Always try node containing master partition first.

    If connection fails and the client is configured to retry, it will try the node containing prole partition.
    Currently restricted to master and one prole.

.. data:: POLICY_REPLICA_MASTER

    Read from the partition master replica node

.. data:: POLICY_REPLICA_ANY

    Distribute reads across nodes containing key's master and replicated partition in round-robin fashion.

    Currently restricted to master and one prole.

.. data:: POLICY_REPLICA_PREFER_RACK

    Try node on the same rack as the client first.

    If there are no nodes on the same rack, use :data:`POLICY_REPLICA_SEQUENCE` instead.

.. data:: POLICY_REPLICA_RANDOM

    Distribute reads and writes across all nodes in cluster in round-robin fashion.

    This option is useful on reads when the replication factor equals the number
    of nodes in the cluster and the overhead of requesting proles is not desired.

    This option could temporarily be useful on writes when the client can't connect
    to a node, but that node is reachable via a proxy from a different node.

    This option can also be used to test server proxies.

.. _TTL_CONSTANTS:

TTL Constants
-------------

Specifies the TTL constants.

.. data:: TTL_NAMESPACE_DEFAULT

    Use the namespace default TTL.

.. data:: TTL_NEVER_EXPIRE

    Set TTL to never expire.

.. data:: TTL_DONT_UPDATE

    Do not change the current TTL of the record.

.. data:: TTL_CLIENT_DEFAULT

    NOTE: only applies to the policies mentioned below.

    Use the applicable policy ttl in write, operate, batch write, and scan policies.
    If the policy is not defined for the command, use the default client-level policy's ttl.

.. _auth_mode:

Auth Mode Constants
-------------------

Specifies the type of authentication to be used when communicating with the server.

.. data:: AUTH_INTERNAL

    Use internal authentication only.

    Hashed password is stored on the server.
    Do not send clear password.

.. data:: AUTH_EXTERNAL

    Use external authentication (like LDAP).

    Specific external authentication is configured on server.
    If TLS defined, send clear password on node login via TLS.

    Throw exception if TLS is not defined.

.. data:: AUTH_EXTERNAL_INSECURE

    Use external authentication (like LDAP).

    Specific external authentication is configured on server.
    Send clear password on node login whether or not TLS is defined.

    .. warning::
        This mode should only be used for testing purposes because it is not secure authentication.

.. data:: AUTH_PKI

    Authentication and authorization based on a certificate.  No user name or
    password needs to be configured.  Requires TLS and a client certificate.

.. _aerospike_job_constants:

Job Constants
--------------

.. data:: JOB_SCAN

    Scan job type argument for the module parameter of :meth:`Client.job_info`

.. data:: JOB_QUERY

    Query job type argument for the module parameter of :meth:`Client.job_info`

.. _aerospike_job_constants_status:

Job Statuses
------------

.. data:: JOB_STATUS_UNDEF

.. data:: JOB_STATUS_INPROGRESS

.. data:: JOB_STATUS_COMPLETED

.. versionadded:: 1.0.50

.. _aerospike_serialization_constants:

Serialization Constants
-----------------------

.. data:: SERIALIZER_USER

    Use a user-defined serializer to handle unsupported types. Must have \
    been registered for the aerospike class or configured for the Client object

.. data:: SERIALIZER_NONE

    Do not serialize bins whose data type is unsupported (default)

.. versionadded:: 1.0.47

.. _send_bool_as_constants:

Send Bool Constants
-------------------

Specifies how the Python client will write Python booleans.

.. data:: INTEGER

    Write Python Booleans as `server integers <https://aerospike.com/docs/develop/data-types/scalar/#integer>`_.

.. data:: AS_BOOL

    Write Python Booleans as `server booleans <https://aerospike.com/docs/develop/data-types/scalar/#boolean>`_.

List
----

.. _aerospike_list_write_flag:

List Write Flags
^^^^^^^^^^^^^^^^

Flags used by list write flag.

.. data:: LIST_WRITE_DEFAULT

    Default. Allow duplicate values and insertions at any index.

.. data:: LIST_WRITE_ADD_UNIQUE

    Only add unique values.

.. data:: LIST_WRITE_INSERT_BOUNDED

    Enforce list boundaries when inserting. Do not allow values to be inserted at index outside current list boundaries.

    .. note:: Requires server version >= 4.3.0

.. data:: LIST_WRITE_NO_FAIL

    Do not raise error if a list item fails due to write flag constraints (always succeed).

    .. note:: Requires server version >= 4.3.0

.. data:: LIST_WRITE_PARTIAL

    Allow other valid list items to be committed if a list item fails due to write flag constraints.

.. _list_return_types:

List Return Types
^^^^^^^^^^^^^^^^^

Return types used by various list operations.

.. data:: LIST_RETURN_NONE

    Do not return any value.

.. data:: LIST_RETURN_INDEX

    Return key index order.

.. data:: LIST_RETURN_REVERSE_INDEX

    Return reverse key order.

.. data:: LIST_RETURN_RANK

    Return value order.

.. data:: LIST_RETURN_REVERSE_RANK

    Return reverse value order.

.. data:: LIST_RETURN_COUNT

    Return count of items selected.

.. data:: LIST_RETURN_VALUE

    Return value for single key read and value list for range read.

.. data:: LIST_RETURN_EXISTS

    Return true if count of items selected > 0.

.. _aerospike_list_order:

List Order
^^^^^^^^^^

Flags used by list order.

.. data:: LIST_UNORDERED

    List is not ordered. This is the default.

.. data:: LIST_ORDERED

    Ordered list.

.. note::
    See `this page <https://aerospike.com/docs/develop/data-types/collections/ordering/>`_ to learn more about list ordering.

.. _aerospike_list_sort_flag:

List Sort Flags
^^^^^^^^^^^^^^^

Flags used by list sort.

.. data:: LIST_SORT_DEFAULT

    Default. Sort the list in ascending order and preserve duplicates.

.. data:: LIST_SORT_DESCENDING

    Sort the list in descending order and preserve duplicates.

    This sorts the elements that are in the list at the time of the operation. It does not change the list order
    (:data:`LIST_UNORDERED` or :data:`LIST_ORDERED`), so an unordered list stays unordered, and an ordered list stays in
    ascending order.

    Combining this flag with :data:`LIST_SORT_DROP_DUPLICATES` is not supported and fails on the server.

.. data:: LIST_SORT_DROP_DUPLICATES

    Sort the list in ascending order and drop duplicate values.

Maps
----

.. _aerospike_map_write_flag:

Map Write Flag
^^^^^^^^^^^^^^

Flags used by map write flag.

.. note:: Requires server version >= 4.3.0

.. data:: MAP_WRITE_FLAGS_DEFAULT

    Default. Allow create or update.

.. data:: MAP_WRITE_FLAGS_CREATE_ONLY

    If the key already exists, the item will be denied. If the key does not exist, a new item will be created.

.. data:: MAP_WRITE_FLAGS_UPDATE_ONLY

    If the key already exists, the item will be overwritten. If the key does not exist, the item will be denied.

.. data:: MAP_WRITE_FLAGS_NO_FAIL

    Do not raise error if a map item is denied due to write flag constraints (always succeed).

.. data:: MAP_WRITE_FLAGS_PARTIAL

    Allow other valid map items to be committed if a map item is denied due to write flag constraints.

.. _aerospike_map_order:

Map Order
^^^^^^^^^

Flags used by map order.

.. data:: MAP_UNORDERED

    Map is not ordered. This is the default.

.. data:: MAP_KEY_ORDERED

    Order map by key.

.. data:: MAP_KEY_VALUE_ORDERED

    Order map by key, then value.

.. _map_return_types:

Map Return Types
^^^^^^^^^^^^^^^^

Return types used by various map operations.

.. data:: MAP_RETURN_NONE

    Do not return any value.

.. data:: MAP_RETURN_INDEX

    Return key index order.

.. data:: MAP_RETURN_REVERSE_INDEX

    Return reverse key order.

.. data:: MAP_RETURN_RANK

    Return value order.

.. data:: MAP_RETURN_REVERSE_RANK

    Return reserve value order.

.. data:: MAP_RETURN_COUNT

    Return count of items selected.

.. data:: MAP_RETURN_KEY

    Return key for single key read and key list for range read.

.. data:: MAP_RETURN_VALUE

    Return value for single key read and value list for range read.

.. data:: MAP_RETURN_KEY_VALUE

    Return key/value items.

    Note that key/value pairs will be returned as a list of keys and values next to each other:

        ``[key1, value1, key2, value2, ...]``

.. data:: MAP_RETURN_EXISTS

    Return true if count of items selected > 0.

.. data:: MAP_RETURN_UNORDERED_MAP

    Return unordered map.

    For the Python client, this return type returns the same results as :data:`aerospike.MAP_RETURN_ORDERED_MAP`.

.. data:: MAP_RETURN_ORDERED_MAP

    Return ordered map.

Bitwise
-------

.. _aerospike_bitwise_write_flag:

Bitwise Write Flags
^^^^^^^^^^^^^^^^^^^

.. data:: BIT_WRITE_DEFAULT

    Allow create or update (default).

.. data:: BIT_WRITE_CREATE_ONLY

    If bin already exists the operation is denied. Otherwise the bin is created.

.. data:: BIT_WRITE_UPDATE_ONLY

    If bin does not exist the operation is denied. Otherwise the bin is updated.

.. data:: BIT_WRITE_NO_FAIL

    Do not raise error if operation failed.

.. data:: BIT_WRITE_PARTIAL

    Allow other valid operations to be committed if this operation is denied due to
    flag constraints. i.e. If the number of bytes from the offset to the end of the existing
    Bytes bin is less than the specified number of bytes, then only apply operations
    from the offset to the end.

.. versionadded:: 3.9.0

.. _aerospike_bitwise_resize_flag:

Bitwise Resize Flags
^^^^^^^^^^^^^^^^^^^^

.. data:: BIT_RESIZE_DEFAULT

    Add/remove bytes from the end (default).

.. data:: BIT_RESIZE_FROM_FRONT

    Add/remove bytes from the front.

.. data:: BIT_RESIZE_GROW_ONLY

    Only allow the bitmap size to increase.

.. data:: BIT_RESIZE_SHRINK_ONLY

    Only allow the bitmap size to decrease.

.. _aerospike_bitwise_overflow:

.. versionadded:: 3.9.0

Bitwise Overflow
^^^^^^^^^^^^^^^^

.. data:: BIT_OVERFLOW_FAIL

    Operation will fail on overflow/underflow.

.. data:: BIT_OVERFLOW_SATURATE

    If add or subtract ops overflow/underflow, set to max/min value.
    Example: MAXINT + 1 = MAXINT.

.. data:: BIT_OVERFLOW_WRAP

    If add or subtract ops overflow/underflow, wrap the value.
    Example: MAXINT + 1 = MININT.

.. versionadded:: 3.9.0

.. _aerospike_hll_write_flags:

HyperLogLog Write Flags
-----------------------

.. data:: HLL_WRITE_DEFAULT

    Default. Allow create or update.

.. data:: HLL_WRITE_CREATE_ONLY

    If the bin already exists, the operation will be denied. If the bin does not exist, a new bin will be created.

.. data:: HLL_WRITE_UPDATE_ONLY

    If the bin already exists, the bin will be overwritten. If the bin does not exist, the operation will be denied.

.. data:: HLL_WRITE_NO_FAIL

    Do not raise error if operation is denied.

.. data:: HLL_WRITE_ALLOW_FOLD

    Allow the resulting set to be the minimum of provided index bits. For intersect_counts and similarity, allow the usage of less precise HLL algorithms when minhash bits of all participating sets do not match.

.. versionadded:: 3.11.0

.. _aerospike_expression_write_flags:

Write Expression Flags
----------------------
Flags used by :class:`~aerospike_helpers.operations.expression_operations.expression_write`.

.. data:: EXP_WRITE_DEFAULT

    Default. Allow create or update.

.. data:: EXP_WRITE_CREATE_ONLY

    If bin does not exist, a new bin will be created.
    If bin exists, the operation will be denied.
    If bin exists, fail with BinExistsError
    when EXP_WRITE_POLICY_NO_FAIL is not set.

.. data:: EXP_WRITE_UPDATE_ONLY

    If bin exists, the bin will be overwritten.
    If bin does not exist, the operation will be denied.
    If bin does not exist, fail with BinNotFound
    when EXP_WRITE_POLICY_NO_FAIL is not set.

.. data:: EXP_WRITE_ALLOW_DELETE

    If expression results in nil value, then delete the bin. Otherwise, return
    OpNotApplicable when EXP_WRITE_POLICY_NO_FAIL is not set.

.. data:: EXP_WRITE_POLICY_NO_FAIL

    Do not raise error if operation is denied.

.. data:: EXP_WRITE_EVAL_NO_FAIL

    Ignore failures caused by the expression resolving to unknown or a non-bin type.

.. _aerospike_expression_read_flags:

Read Expression Flags
---------------------
Flags used by :class:`~aerospike_helpers.operations.expression_operations.expression_read`.

.. data:: EXP_READ_DEFAULT

    Default.

.. data:: EXP_READ_EVAL_NO_FAIL

    Ignore failures caused by the expression resolving to unknown or a non-bin type.

.. _aerospike_bin_types:

Bin Types
---------

.. data:: AS_BYTES_UNDEF

    (int): 0

.. data:: AS_BYTES_INTEGER

    (int): 1

.. data:: AS_BYTES_DOUBLE

    (int): 2

.. data:: AS_BYTES_STRING

    (int): 3

.. data:: AS_BYTES_BLOB

    (int): 4

.. data:: AS_BYTES_JAVA

    (int): 7

.. data:: AS_BYTES_CSHARP

    (int): 8

.. data:: AS_BYTES_PYTHON

    (int): 9

.. data:: AS_BYTES_RUBY

    (int): 10

.. data:: AS_BYTES_PHP

    (int): 11

.. data:: AS_BYTES_ERLANG

    (int): 12

.. data:: AS_BYTES_VECTOR

    (int): 16

.. data:: AS_BYTES_BOOL

    (int): 17

.. data:: AS_BYTES_HLL

    (int): 18

.. data:: AS_BYTES_MAP

    (int): 19

.. data:: AS_BYTES_LIST

    (int): 20

.. data:: AS_BYTES_GEOJSON

    (int): 23

.. data:: AS_BYTES_TYPE_MAX

    (int): 24


.. _aerospike_index_datatypes:

Index data types
----------------
.. data:: INDEX_STRING

    An index whose values are of the aerospike string data type.

.. data:: INDEX_NUMERIC

    .. deprecated:: 19.3.0 Use :py:data:`~aerospike.INDEX_INTEGER` instead.

    An index whose values are of the aerospike integer data type.

.. data:: INDEX_BLOB

    An index whose values are of the aerospike blob data type.

.. data:: INDEX_GEO2DSPHERE

    An index whose values are of the aerospike GeoJSON data type.

.. data:: INDEX_INTEGER

    An index whose values are of the aerospike integer data type.

.. seealso:: `Data Types <https://aerospike.com/docs/develop/data-types/scalar/>`_.

.. _aerospike_index_types:

Index Types
-----------

.. data:: INDEX_TYPE_DEFAULT

    Index a single scalar value.

.. data:: INDEX_TYPE_LIST

    Index all of a list's values.

.. data:: INDEX_TYPE_MAPKEYS

    Index all of a map's keys.

.. data:: INDEX_TYPE_MAPVALUES

    Index all of a map's values.

.. _aerospike_misc_constants:

Miscellaneous
-------------

.. data:: UDF_TYPE_LUA

    UDF type is LUA (which is the only UDF type).

.. _aerospike_log_levels:

Log Level
---------

.. data:: LOG_LEVEL_TRACE

.. data:: LOG_LEVEL_DEBUG

.. data:: LOG_LEVEL_INFO

.. data:: LOG_LEVEL_WARN

.. data:: LOG_LEVEL_ERROR

.. data:: LOG_LEVEL_OFF


.. _aerospike_privileges:

Privileges
----------

Permission codes define the type of permission granted for a user's role.

.. data:: PRIV_READ

    The user is granted read access.

.. data:: PRIV_WRITE

    The user is granted write access.

.. data:: PRIV_READ_WRITE

    The user is granted read and write access.

.. data:: PRIV_READ_WRITE_UDF

    The user is granted read and write access, and the ability to invoke UDFs.

.. data:: PRIV_SYS_ADMIN

    The user is granted the ability to perform system administration operations. Global scope only.

.. data:: PRIV_USER_ADMIN

    The user is granted the ability to perform user administration operations. Global scope only.

.. data:: PRIV_DATA_ADMIN

    User can perform systems administration functions on a database that do not involve user administration. Examples include setting dynamic server configuration. Global scope only.

.. data:: PRIV_TRUNCATE

    User can truncate data only. Requires server 6.0+

.. data:: PRIV_UDF_ADMIN

    User can perform user defined function(UDF) administration actions. Examples include create/drop UDF. Global scope only. Global scope only. Requires server version 6.0+

.. data:: PRIV_SINDEX_ADMIN

    User can perform secondary index administration actions. Examples include create/drop index. Global scope only. Requires server version 6.0+

.. data:: PRIV_BACKUP_ADMIN

    User can perform backup administration actions. Examples include starting and aborting a backup. Global scope only.
    Requires server version 8.2.1+. In server version 8.2.1, the server only accepts this privilege when it is started
    with ``--preview backup-restore``. Otherwise, it raises :exc:`~aerospike.exception.InvalidPrivilege`.

.. data:: PRIV_RESTORE_ADMIN

    User can perform restore administration actions. Examples include starting and aborting a restore. Global scope only.
    See :data:`PRIV_BACKUP_ADMIN` for server version and preview requirements.


.. _regex_constants:

Regex Flag Values
------------------
Flags used by the :class:`aerospike_helpers.expressions.base.CmpRegex` Aerospike expression.
See :ref:`aerospike_operation_helpers.expressions` for more information.

.. data:: REGEX_NONE

    Use default behavior.

.. data:: REGEX_ICASE

    Do not differentiate case.

.. data:: REGEX_EXTENDED

    Use POSIX Extended Regular Expression syntax when interpreting regex.

.. data:: REGEX_NOSUB

    Do not report position of matches.

.. data:: REGEX_NEWLINE

    Match-any-character operators don't match a newline.

.. _query_duration_constants:

Query Duration
--------------

.. data:: QUERY_DURATION_LONG

     The query is expected to return more than 100 records per node. The server optimizes for a
     large record set in the following ways:

     * Allow query to be run in multiple threads using the server's query threading configuration.
     * Do not relax read consistency for AP namespaces.
     * Add the query to the server's query monitor.
     * Do not add the overall latency to the server's latency histogram.
     * Do not allow server timeouts.

.. data:: QUERY_DURATION_SHORT

     The query is expected to return less than 100 records per node. The server optimizes for a
     small record set in the following ways:

     * Always run the query in one thread and ignore the server's query threading configuration.
     * Allow query to be inlined directly on the server's service thread.
     * Relax read consistency for AP namespaces.
     * Do not add the query to the server's query monitor.
     * Add the overall latency to the server's latency histogram.
     * Allow server timeouts. The default server timeout for a short query is 1 second.

.. data:: QUERY_DURATION_LONG_RELAX_AP

     Treat query as a LONG query, but relax read consistency for AP namespaces.
     This value is treated exactly like :data:`aerospike.QUERY_DURATION_LONG` for server versions < 7.1.

.. _query_order_by_constants:

Query Order By / Top-K
-----------------------

Used with :meth:`~aerospike.Query.order_by` and :attr:`~aerospike.Query.top_k` to run a Top-K
(nearest-neighbor / vector similarity search) query.

.. class:: Query.BinDataType

    Order-key type for :meth:`~aerospike.Query.order_by`. Aerospike has no schema, so the
    caller declares which comparator the server should use.

    .. attribute:: INTEGER

        The bin holds an integer value.

    .. attribute:: DOUBLE

        The bin holds a double (float) value. Use this when ordering by a projected
        :class:`~aerospike_helpers.expressions.vector.VectorDistance` result bin.

    .. attribute:: STRING

        The bin holds a string value. Not supported yet: a Top-K query with this type raises
        :exc:`~aerospike.exception.ParamError` when it executes.

    .. attribute:: BYTES

        The bin holds a bytes value. Values are compared byte by byte, and a value that is a
        prefix of a longer one is the smaller of the two.

.. class:: Query.Order

    Sort direction for :meth:`~aerospike.Query.order_by`.

    .. attribute:: ASC

        Keep the records with the smallest order-key values, smallest first.

    .. attribute:: DESC

        Keep the records with the largest order-key values, largest first.

.. class:: QueryOrderByFlags

    STRING collation flags for :meth:`~aerospike.Query.order_by`. Flags are rejected for every
    type other than :attr:`Query.BinDataType.STRING`, which is not supported yet, so a Top-K query
    with any flag other than :attr:`DEFAULT` raises :exc:`~aerospike.exception.ParamError` when it
    executes.

    .. attribute:: DEFAULT

        Case and accents both count.

    .. attribute:: CASE_INSENSITIVE

        Accents count and case does not.

.. _mrt_commit_status_constants:

Transaction Commit Status
-------------------------

.. data:: COMMIT_OK

    Commit succeeded.

.. data:: COMMIT_ALREADY_COMMITTED

    Transaction has already been committed.

.. data:: COMMIT_ROLL_FORWARD_ABANDONED

    Client roll forward abandoned. Server will eventually commit the transaction.

.. data:: COMMIT_CLOSE_ABANDONED

    Transaction has been rolled forward, but client transaction close was abandoned.
    Server will eventually close the transaction.

.. _mrt_abort_status_constants:

Transaction Abort Status
------------------------

.. data:: ABORT_OK

    Abort succeeded.

.. data:: ABORT_ALREADY_ABORTED

    Transaction has already been aborted.

.. data:: ABORT_ROLL_BACK_ABANDONED

    Client roll back abandoned. Server will eventually abort the transaction.

.. data:: ABORT_CLOSE_ABANDONED

    Transaction has been rolled back, but client transaction close was abandoned.
    Server will eventually close the transaction.

.. data:: ABORT_COMMIT_FAILED

    Abort was refused because a commit failed in-doubt and may still advance.
    Retry the commit to resolve the transaction safely.

.. _mrt_state:

Transaction State
------------------------------

.. data:: TXN_STATE_OPEN

.. data:: TXN_STATE_VERIFIED

.. data:: TXN_STATE_COMMITTED

.. data:: TXN_STATE_ABORTED

.. data:: TXN_STATE_COMMIT_FAILED

    A commit failed in-doubt and may still advance, so abort is not allowed
    in this state. Retry the commit to resolve the transaction safely.

.. _exp_path_select_flags:

Path Expression Select Flags
----------------------------

.. data:: EXP_PATH_SELECT_MATCHING_TREE

    Return a tree from the root (bin) level to the bottom of the tree, with only non-filtered out nodes.

.. data:: EXP_PATH_SELECT_VALUE

    Return the list of the values of the nodes finally selected by the context.

    For maps, this returns the value of each (key, value) pair.

.. data:: EXP_PATH_SELECT_LIST_VALUE

    Return the list of the values of the nodes finally selected by the context.
    This is a synonym for :data:`aerospike.EXP_PATH_SELECT_VALUE` to make it clear in your
    source code that you're expecting a list.

.. data:: EXP_PATH_SELECT_MAP_VALUE

    Return the list of map values of the nodes finally selected by the context.
    This is a synonym for :data:`aerospike.EXP_PATH_SELECT_VALUE` to make it clear in your
    source code that you're expecting a map.  See also :data:`aerospike.EXP_PATH_SELECT_MAP_KEY_VALUE`.

.. data:: EXP_PATH_SELECT_MAP_KEY

    Return the list of map keys of the nodes finally selected by the context.

.. data:: EXP_PATH_SELECT_MAP_KEY_VALUE

    Returns the list of map (key, value) pairs of the nodes finally selected
    by the context. This is a synonym for setting both
    :data:`aerospike.EXP_PATH_SELECT_MAP_KEY` and :data:`aerospike.EXP_PATH_SELECT_MAP_VALUE` bits together.
    The list is formatted as ``[key0, value0, key1, value1...]``.

.. data:: EXP_PATH_SELECT_NO_FAIL

    If the expression in the context hits an invalid type (e.g selects as an integer when the value is a string),
    do not fail the operation; just ignore those elements. Interpret UNKNOWN as false instead.

.. _exp_path_modify_flags:

Path Expression Modify Flags
----------------------------

.. data:: EXP_PATH_MODIFY_DEFAULT

    If the expression in the context hits an invalid type, the operation
    will fail.  This is the default behavior.

.. data:: EXP_PATH_MODIFY_NO_FAIL

    If the expression in the context hits an invalid type (e.g., selects as an integer when the value is a string), do
    not fail the operation; just ignore those elements. Interpret UNKNOWN as false instead.

.. _exp_loopvar_metadata:

Path Expression Loop Variable Metadata
--------------------------------------

.. data:: EXP_LOOPVAR_KEY

    The key associated with this value if part of a key-value pair of a map.

.. data:: EXP_LOOPVAR_VALUE

    List item, or value from a map key-value pair.

.. data:: EXP_LOOPVAR_INDEX

    The index if this element was part of a list.

.. _error_detail_verbosity_levels:

Error Detail Verbosity Levels
-----------------------------

Set on :ref:`aerospike_base_policies` option ``error_detail_verbosity``.

.. data:: ERROR_DETAIL_NONE

    No error details requested (default).

.. data:: ERROR_DETAIL_SUBCODE

    Request subcode only from the server on error responses.

.. data:: ERROR_DETAIL_MESSAGE

    Request subcode and human-readable message from the server on error responses.

.. data:: ERROR_DETAIL_EXP_TRACE

    Request subcode and human-readable message from the server on error responses,
    as well as expression trace diagnostics appended to :py:attr:`aerospike.exception.AerospikeError.msg` when present.

    Expression trace text is best-effort diagnostic output. It may be truncated
    to fit the maximum number of characters for :py:attr:`aerospike.exception.AerospikeError.msg`, may include operand
    values, and is not a machine-readable API.

.. _subcodes:

Subcodes
--------

.. data:: SUB_NONE

    No dispatchable subcode. Used when the parent status alone fully identifies
    the condition. Reserved as 0 across all status families.

Subcodes paired with :py:exc:`~aerospike.exception.InvalidRequest`
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

.. data:: SUB_PARAM_TTL_INVALID

    Per-record TTL exceeds the namespace's max-ttl.

    App use: clamp the TTL to the namespace max and retry.

.. data:: SUB_PARAM_BITS_OFFSET_OUT_OF_RANGE

    Bit op offset lands past the blob (or above the proto cap).

    App use: refresh the bin size, recompute the offset, retry.

.. data:: SUB_PARAM_BITS_SIZE_OUT_OF_RANGE

    Bit op size is out of range (e.g. zero, or too large).

    App use: clamp the size dimension (vs. offset) and retry.

.. data:: SUB_PARAM_BITS_RESIZE_EXCEEDED

    Blob resize would exceed the max blob size allowed for a record.

    App use: backpressure or partition the dynamically-sized blob.

.. data:: SUB_PARAM_BIN_COUNT_TOO_LARGE

    Write would exceed the per-record bin-count limit.

    App use: prune least-valuable bins and retry.

.. data:: SUB_PARAM_STRING_OP_PARAMS_INVALID

    String modify op received invalid parameters (empty pad string, negative repeat count, negative pad target length,
        etc.).

    App use: validate pad/repeat arguments locally before sending.

.. data:: SUB_PARAM_STRING_CTX_MALFORMED

    String op ctx envelope is malformed.

    App use: verify the client emits ``[0xFF, ctx_list, [sub_op, args...]]``.

.. data:: SUB_PARAM_STRING_INDEX_OUT_OF_BOUNDS

    String overwrite resolved index is outside the string bounds.

    App use: double check the string length and recompute the index before retrying.

.. data:: SUB_PARAM_STRING_REGEX_INVALID

    String regex argument is invalid (non-ICU idiom or ICU compile failure at
    parse).

    The server deliberately uses the same subcode value for ICU compile failures and
    guided non-ICU rejections.

    App use: validate regex patterns against the ICU dialect before sending.

.. data:: SUB_PARAM_STRING_UTF8_INVALID

    Ill-formed UTF-8 in a string op argument.

    App use: validate application-supplied strings before packing the request.

Subcodes paired with :py:exc:`~aerospike.exception.ClusterError`
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

.. data:: SUB_UNAVAIL_INITIAL_BALANCE_UNRESOLVED

    Cluster is still resolving initial partition balance at startup.

    App use: wait a fixed backoff (~1s) and retry; failing over is
    pointless since every node is unresolved at once.

.. data:: SUB_UNAVAIL_REPLICA_UNAVAILABLE

    A needed replica is unavailable (likely a partition split).

    App use: an SC reader may downgrade to read-mode=any if safe, or
    back off longer than for transient unavailability.

Subcodes paired with :py:exc:`~aerospike.exception.UnsupportedFeature`
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

.. data:: SUB_UNSUPP_FEAT_MRT_REQUIRES_STRONG_CONSISTENCY

    MRT attempted against a non-SC (AP) namespace.

    App use: route the MRT to an SC namespace, or use a non-MRT path.

.. data:: SUB_UNSUPP_FEAT_GENERIC

    Requested feature is unsupported in this context (generic).

    App use: same dispatch as :py:data:`~aerospike.SUB_UNSUPP_FEAT_MRT_REQUIRES_STRONG_CONSISTENCY`; kept
    distinct to preserve the sole live emit (MRT-monitor AP check).

Subcodes paired with :py:exc:`~aerospike.exception.BinNotFound`
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

.. data:: SUB_BIN_NOT_FOUND_HLL_CANNOT_CREATE_WITH_OP

    HLL op needs an existing bin and can't auto-create one.

    App use: dispatch a one-time init op with default index_bits,
    then retry the count/fold.

Subcodes paired with :py:exc:`~aerospike.exception.BinNameError`
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

.. data:: SUB_BIN_NAME_COUNT_TOO_LARGE

    Write would exceed the per-record bin-count limit (UDF path).

    App use: prune least-valuable bins and retry.

Subcodes paired with :py:exc:`~aerospike.exception.ForbiddenError`
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

.. data:: SUB_FORBID_XDR_FILTER_BLOCKED

    Write bounced by an XDR ship filter at the destination.

    App use: suppress retry; optionally record the digest for audit.

.. data:: SUB_FORBID_SET_COUNT_STOP_WRITES

    Set-level record-count stop-writes limit reached.

    App use: route new records to another set, or archive old ones.

.. data:: SUB_FORBID_SET_SIZE_STOP_WRITES

    Set-level size stop-writes limit reached.

    App use: backpressure or route to a different set (not ns-wide).

.. data:: SUB_FORBID_CLOCK_SKEW_STOP_WRITES

    Writes stopped due to cluster clock skew.

    App use: page on-call to investigate NTP / time-source drift.

.. data:: SUB_FORBID_REPLACE_CONFLICT_RESOLVING

    REPLACE / CREATE_OR_REPLACE forbidden while resolving conflicts.

    App use: back off and retry once the cluster stabilizes.

.. data:: SUB_FORBID_TRUNCATED

    Write forbidden because the set/namespace is mid-truncate.

    App use: retry shortly after the truncate completes (transient).

.. data:: SUB_FORBID_MASKING_POLICY_BLOCKED

    Access blocked by a data-masking policy.

    App use: elevate role / impersonate, or route to an admin queue.

.. data:: SUB_FORBID_DURABILITY_VIOLATION

    Non-durable delete forbidden (would violate durability).

    App use: upgrade the delete to durable, or skip the shortcut.

.. data:: SUB_FORBID_MASKING_ROLE_VIOLATION

    Caller's role lacks unmasked access.

    App use: prompt the user to escalate / switch role (distinct
    from auth not configured).

Subcodes paired with :py:exc:`~aerospike.exception.OpNotApplicable`
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

.. data:: SUB_OPNOT_CDT_INDEX_OUT_OF_BOUNDS

    List index is outside the current element range.

    App use: refresh the cached list size, clamp the index, retry.

.. data:: SUB_OPNOT_CDT_RANK_OUT_OF_BOUNDS

    Requested rank is past the current population.

    App use: clamp top-N rank to the element count and retry.

.. data:: SUB_OPNOT_CDT_BOUNDED_LIST_OVERFLOW

    Insert would exceed an ordered+bounded list's cap.

    App use: roll to a fresh bin/key partition, or apply backpressure.

.. data:: SUB_OPNOT_HLL_INDEX_BITS_UNSET

    HLL op needs index_bits but the sketch has none set.

    App use: dispatch a one-time init with default index_bits, retry.

.. data:: SUB_OPNOT_HLL_CANNOT_REDUCE_INDEX_BITS

    Union needs to reduce index_bits but folding isn't allowed.

    App use: retry with :py:data:`aerospike.HLL_WRITE_ALLOW_FOLD`, or fold sources to the smaller
    precision first.

.. data:: SUB_OPNOT_HLL_CANNOT_REDUCE_MINHASH_BITS

    As above, for the minhash dimension.

    App use: retry with :py:data:`aerospike.HLL_WRITE_ALLOW_FOLD`, or align sources first.

.. data:: SUB_OPNOT_HLL_CANNOT_FOLD_MINHASH

    Fold blocked because the sketch carries minhash bits.

    App use: switch to a strip-minhash-then-fold path.

.. data:: SUB_OPNOT_HLL_FOLD_INDEX_BITS_TOO_LARGE

    Fold target index_bits >= current (fold can only reduce).

    App use: clamp target to current-1 and retry, or skip the fold.

.. data:: SUB_OPNOT_HLL_INTERSECT_MINHASH_MISMATCH

    Intersect inputs have mismatched minhash parameters.

    App use: harmonize sketches (fold/strip minhash) before retry.

.. data:: SUB_OPNOT_STRING_CONVERSION_FAILED

    String conversion failed.

    App use: inspect source and requested destination encoding/type.

.. data:: SUB_OPNOT_STRING_UTF8_INVALID

    Source blob/string is not valid UTF-8.

    App use: validate or transcode input before retry.

.. data:: SUB_OPNOT_STRING_REGEX_LIMIT_EXCEEDED

    Regex pattern exceeded a server limit for an ``OP_NOT_APPLICABLE`` string operation.

    App use: simplify the pattern or reduce input size before retry.

.. data:: SUB_OPNOT_STRING_B64_INVALID

    Base64 input is malformed for a string operation.

    App use: validate or sanitize base64 input before retry.

Subcodes paired with :py:exc:`~aerospike.exception.FilteredOut`
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

.. data:: SUB_FILTERED_META

    Record filtered out by a metadata-only filter expression.

    App use: treat as a normal expected miss (no-op).

.. data:: SUB_FILTERED_BINS

    Record filtered out by a bin-reading filter expression.

    App use: as :py:data:`~aerospike.SUB_FILTERED_META`; split out to meter metadata-vs-bin misses.

.. data:: SUB_FILTERED_META_EVAL_FAILED

    A metadata filter expression failed to evaluate.

    App use: treat as an expression bug - log digest, alert, no retry.

.. data:: SUB_FILTERED_BINS_EVAL_FAILED

    A bin filter expression failed to evaluate.

    App use: as :py:data:`~aerospike.SUB_FILTERED_META_EVAL_FAILED`.

Subcodes paired with server error code ``AEROSPIKE_MRT_BLOCKED``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

.. data:: SUB_MRT_BLOCKED_RECORD_LOCKED

    Record is provisionally locked by another MRT.

    App use: a non-MRT writer backs off with jittered retry until the
    MRT commits or expires.

.. data:: SUB_MRT_BLOCKED_ID_MISMATCH

    Op belongs to a different MRT than the one holding the lock.

    App use: abort the whole MRT - retrying this op alone can never
    succeed within the current MRT.
