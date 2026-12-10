.. _aerospike.Query:

.. currentmodule:: aerospike

========================================
:class:`aerospike.Query` --- Query Class
========================================

Overview
========

Constructing A Query
--------------------

The query object is used for executing queries over a secondary index of a specified set.
It can be created by calling :meth:`aerospike.Client.query`.

.. warning:: :meth:`aerospike.Query` should not be called directly to create a :class:`~aerospike.Query` object.

A query without a secondary index filter will apply to all records in the namespace,
similar to a :class:`~aerospike.Scan`.

Secondary Index Filters
-----------------------

The query can optionally be assigned one of the secondary index filters in :mod:`aerospike.predicates`
to filter out records using their bin values.
These secondary index filters are applied to the query using :meth:`~aerospike.Query.where`.

.. note::
    The secondary index filters in :mod:`aerospike.predicates` are **not** the same as
    the deprecated `predicate expressions`.
    For more details, read this `guide <https://aerospike.com/docs/develop/learn/queries/secondary-index>`_.

Filtering Bins
--------------

The returned bins can be filtered by using :meth:`~aerospike.Query.select`.

Background Queries
------------------

If a list of write operations is added to the query with :meth:`~aerospike.Query.add_ops`, \
they will be applied to each record processed by the query. \
See available write operations at :ref:`aerospike_operation_helpers.operations`.


Foreground Queries
------------------

Read operations can also be added in a foreground query using :meth:`~aerospike.Query.add_ops`.

Query Aggregations
------------------

A `stream UDF <https://aerospike.com/docs/database/advanced/udf/modules/stream/develop>`_ \
may be applied with :meth:`~aerospike.Query.apply`. It will aggregate results out of the \
records streaming back from the query.

Getting Results From Query
--------------------------

For performing write operations or applying record UDF's, :meth:`~aerospike.Query.execute_background` must be used.

Otherwise, the query is invoked using one of these synchronous methods:

- :meth:`~aerospike.Query.foreach`
- :meth:`~aerospike.Query.results`

.. seealso::
    `Queries <https://aerospike.com/docs/develop/learn/queries/>`_ and \
    `Managing Queries <https://aerospike.com/docs/database/manage/cluster/queries>`_.

Fields
======

.. class:: Query

    max_records (:class:`int`)
        Approximate number of records to return to client.

        This number is divided by the number of nodes involved in the scan.
        The actual number of records returned may be less than ``max_records`` if node record counts are small and unbalanced across nodes.

        Default: ``0`` (no limit)

        .. note::
            Requires server version >= 6.0.0

    records_per_second (:class:`int`)
        Limit the scan to process records at records_per_second.
        Requires server version >= 6.0.0

        Default: ``0`` (no limit)

    ttl (:class:`int`)
        The time-to-live (expiration) of the record in seconds. If set to :data:`aerospike.TTL_CLIENT_DEFAULT`, use the
        client's default write policy ttl.

        See :ref:`TTL_CONSTANTS` for more possible special values.

        .. note::
            Note that the TTL value will be employed ONLY on background query writes.

        Requires server version >= 6.0.0

        Default: ``0`` (record will adopt the default TTL value from the namespace)

    .. py:attribute:: top_k
        :type: int

        The number of records to return for a Top-K query (an ``ORDER BY <bin> LIMIT k`` query,
        e.g. a vector similarity / nearest-neighbor search). Must be paired with
        :meth:`~aerospike.Query.order_by`.

        Valid range: ``[1, 1000]``. Assigning ``top_k`` again replaces the limit and keeps
        the order keys set by :meth:`~aerospike.Query.order_by` and
        :meth:`~aerospike.Query.then_order_by`.

        .. note::
            Requires server version >= 8.2.1. A value of ``0`` or above ``1000`` raises
            :exc:`~aerospike.exception.ParamError` when the query executes. Assigning a value
            outside ``[0, 4294967295]`` raises :exc:`OverflowError`, and assigning a value that
            isn't an :class:`int` raises :exc:`TypeError`. A query with
            :meth:`~aerospike.Query.order_by` and no ``top_k`` is sent to the server, which
            rejects it with :exc:`~aerospike.exception.InvalidRequest`. See the notes in
            :meth:`~aerospike.Query.order_by` for the other checks.

        Default: ``0`` (not set)

Methods
=======

Assume this boilerplate code is run before all examples below:

.. testsetup:: default,paginate,get_partitions_status

    import aerospike
    import sys
    from aerospike import exception as ex

    config = {'hosts': [('127.0.0.1', 3000)]}

    # Create a client and connect it to the cluster
    try:
        client = aerospike.client(config)
        client.truncate('test', "demo", 0)
    except ex.ClientError as e:
        print("Error: {0} [{1}]".format(e.msg, e.code))
        sys.exit(1)

    # Remove old indices
    try:
        client.index_remove("test", "scoreIndex")
        client.index_remove("test", "eloIndex")
    except ex.AerospikeError as e:
        # Ignore if no indices found
        pass

    # Insert 4 records
    keyTuples = [("test", "demo", f"player{i}") for i in range(4)]
    bins = [
        {"score": 100, "elo": 1400},
        {"score": 20, "elo": 1500},
        {"score": 10, "elo": 1100},
        {"score": 200, "elo": 900}
    ]
    for keyTuple, bin in zip(keyTuples, bins):
        client.put(keyTuple, bin)

    query = client.query('test', 'demo')

    # Queries require a secondary index for each bin name
    client.index_single_value_create("test", "demo", "score", aerospike.INDEX_INTEGER, "scoreIndex")
    client.index_single_value_create("test", "demo", "elo", aerospike.INDEX_INTEGER, "eloIndex")

.. code-block:: Python

    import aerospike
    import sys
    from aerospike import exception as ex

    config = {'hosts': [('127.0.0.1', 3000)]}

    # Create a client and connect it to the cluster
    try:
        client = aerospike.client(config)
        client.truncate('test', "demo", 0)
    except ex.ClientError as e:
        print("Error: {0} [{1}]".format(e.msg, e.code))
        sys.exit(1)

    # Remove old indices
    try:
        client.index_remove("test", "scoreIndex")
        client.index_remove("test", "eloIndex")
    except ex.AerospikeError as e:
        # Ignore if no indices found
        pass

    # Insert 4 records
    keyTuples = [("test", "demo", f"player{i}") for i in range(4)]
    bins = [
        {"score": 100, "elo": 1400},
        {"score": 20, "elo": 1500},
        {"score": 10, "elo": 1100},
        {"score": 200, "elo": 900}
    ]
    for keyTuple, bin in zip(keyTuples, bins):
        client.put(keyTuple, bin)

    query = client.query('test', 'demo')

    # Queries require a secondary index for each bin name
    client.index_single_value_create("test", "demo", "score", aerospike.INDEX_INTEGER, "scoreIndex")
    client.index_single_value_create("test", "demo", "elo", aerospike.INDEX_INTEGER, "eloIndex")

.. class:: Query
    :noindex:

    .. method:: select(bin1[, bin2[, bin3..]])

        .. warning:: In the next major client release, calling this method after :meth:`Query.add_ops` was called on the same Query object will raise a :py:exc:`~aerospike.exception.ParamError` exception.

        Set a filter on the record bins resulting from :meth:`results` or :meth:`foreach`.

        If this method is called more than once on the same query instance, a :py:exc:`~aerospike.exception.ClientError` exception will be raised.

        If a selected bin does not exist in a record, it will not appear in the *bins* portion of that record tuple.

        If this method is called after :meth:`Query.add_ops` was called on the same Query object, the selected bins in
        this call will be ignored during the query.

    .. method:: where(predicate[, ctx])

        Set a where *predicate* for the query.

        You can only assign at most one predicate to the query.
        If this method is called more than once on the same query instance, a :py:exc:`~aerospike.exception.ClientError` exception will be raised.

        If this function isn't called, the query will behave similar to :class:`aerospike.Scan`.

        :param tuple predicate: the :class:`tuple` produced by either :meth:`~aerospike.predicates.equals` or :meth:`~aerospike.predicates.between`.
        :param list ctx: the :class:`list` produced by one of the :mod:`aerospike_helpers.cdt_ctx` methods.

    .. method:: where_with_expr(expr, predicate)

        Add an expression *predicate* to the query.

        Predicate must have the bin name set to :py:obj:`None`.

        You can only assign at most one predicate to the query.

        :param TypeExpression | str expr:
            Compiled aerospike expressions produced from :ref:`aerospike_operation_helpers.expressions`.
            Alternatively, you can pass in a base64 encoded string of an expression returned from asinfo when printing
            a list of secondary indexes based on expressions in the server.

        :param tuple predicate: the :class:`tuple` produced from :mod:`aerospike.predicates`

    .. method:: where_with_index_name(index_name, predicate)

        Add an index name *predicate* to the query.

        Predicate must have the bin name set to :py:obj:`None`.

        You can only assign at most one predicate to the query.

        :param str index_name: The name of the index.
        :param tuple predicate: the :class:`tuple` produced from :mod:`aerospike.predicates`

    .. method:: order_by(bin, type, direction[, flags])

        Set the ``ORDER BY <bin> LIMIT k`` clause for a Top-K query. Must be paired with setting
        :attr:`Query.top_k`. Calling ``order_by()`` again replaces the order keys, including a second
        key set by :meth:`Query.then_order_by`, and keeps ``top_k``.

        This is most commonly used for **vector similarity (nearest-neighbor) search**: project the
        distance between a stored :class:`~aerospike_helpers.Vector` bin and a query vector using
        :class:`~aerospike_helpers.expressions.vector.VectorDistance`, then order by that projected
        distance to retrieve the *k* nearest (or farthest, depending on the metric) records.

        A record whose order-by bin is missing, or holds a value of a different type than
        ``type``, still matches the filter and sorts as ``NIL``. In both ``ASC`` and ``DESC``
        those records sort after every type-matching record. With a second key
        from :meth:`Query.then_order_by`, this applies to each key on its own: records that are
        ``NIL`` on the first key rank after every record that isn't, and among themselves by the
        second key. Records that tie on every key rank by digest, ascending. For a ``DOUBLE``
        key, NaN ranks above every other value, and -0.0 equals 0.0. Over a large set, raise
        ``socket_timeout`` (or set it to 0); ``total_timeout`` still bounds the query.

        :param str bin: the name of the bin to order by, 1-15 UTF-8 bytes. This can be a stored bin, \
            or the name of a result bin produced by \
            :meth:`~aerospike_helpers.operations.expression_operations.expression_read` \
            in :meth:`Query.add_ops`, such as a projected \
            :class:`~aerospike_helpers.expressions.vector.VectorDistance`. \
            If a projection is set, the bin must be one of the projected names.
        :param type: :attr:`aerospike.Query.BinDataType.INTEGER`, :attr:`aerospike.Query.BinDataType.DOUBLE`, \
            or :attr:`aerospike.Query.BinDataType.BYTES`, for example \
            :attr:`aerospike.Query.BinDataType.DOUBLE` for a distance expression's float result. \
            :attr:`~aerospike.Query.BinDataType.STRING` is not supported yet.
        :param direction: :attr:`aerospike.Query.Order.ASC` or :attr:`aerospike.Query.Order.DESC`.
        :param flags: an :class:`~aerospike.QueryOrderByFlags` value. Valid only with \
            :attr:`aerospike.Query.BinDataType.STRING`, which is not supported yet. Defaults to \
            :attr:`aerospike.QueryOrderByFlags.DEFAULT`.
        :return: ``self``, so calls can be chained.
        :raises aerospike.exception.ParamError: ``type`` or ``direction`` is missing, or the bin \
            name contains a NUL character. A bin name, ``type``, ``direction``, or ``flags`` value \
            that is not valid raises this error when the query executes.

        .. note::
            If an operation from :meth:`Query.add_ops` fails on a record, for example a list operation on a
            bin that isn't a list, the server leaves the record out and the query still succeeds, so a record
            that would rank first can be missing from the results. A Top-K query with 32,769 to 65,535
            operations returns no records and no error, since the server leaves out every record. More
            than 65,535 operations raises :exc:`~aerospike.exception.ParamError` when the query executes.

        .. note::
            Requires server version >= 8.2.1 on every node. ``top_k`` of ``0`` or above ``1000``,
            ``max_records``, ``nobins``, :meth:`Query.paginate`, an aggregate UDF, a background
            query, or a partition filter with a ``digest`` or ``partition_status`` raises
            :exc:`~aerospike.exception.ParamError` before the query is sent. See
            :attr:`~aerospike.Query.top_k` for a query without ``top_k``. A cluster with an older
            node, or an order key that isn't projected or that more than one operation produces,
            also raises :exc:`~aerospike.exception.ParamError` before the query is sent.

        .. note::
            The client doesn't retry a Top-K query that fails with one of these errors, whatever the
            ``max_retries`` policy is, since a retry would only repeat the work, or add load to a node
            that refused it. Run the query again yourself, for example later and with backoff.

            * :exc:`~aerospike.exception.TimeoutError`: ``socket_timeout`` or ``total_timeout`` passed. A node
              sends no records until it has ranked every record it holds, so over a large set a socket timeout can
              expire first. A query that isn't a Top-K query still retries a socket timeout within
              ``max_retries``, until ``total_timeout`` passes.
            * :exc:`~aerospike.exception.QueryTimeout`: the server stopped the query because it ran longer than
              its ``query-max-run-time-ms`` setting. A stopped Top-K query returns no partial result.
            * :exc:`~aerospike.exception.ForbiddenError`: a node is at its limit on Top-K queries that run at
              once, and refuses a new one. Set the policy's ``error_detail_verbosity`` to
              :py:data:`aerospike.ERROR_DETAIL_MESSAGE` to get the server's reason in the error's ``msg``.

        Example: hybrid vector similarity search - among the records whose "category" bin is "shoes", find
        the 2 whose "embedding" :class:`~aerospike_helpers.Vector` bin is closest (by squared Euclidean
        distance) to a query vector:

        .. code-block:: python

            import aerospike
            from aerospike_helpers import Vector
            from aerospike_helpers import expressions as exp
            from aerospike_helpers.expressions.vector import VectorDistance, VectorDistanceMetric
            from aerospike_helpers.operations import expression_operations as exp_ops
            from aerospike_helpers.operations import operations as ops

            client = aerospike.client({"hosts": [("127.0.0.1", 3000)]})

            # Insert some records, each with an "embedding" Vector bin and a "category" bin.
            vectors = [[0.10, 0.20, 0.30, 0.40], [0.90, 0.80, 0.70, 0.60], [0.15, 0.22, 0.31, 0.42]]
            categories = ["shoes", "shoes", "hats"]
            for i, (values, category) in enumerate(zip(vectors, categories)):
                client.put(("test", "demo", i), {"embedding": Vector.of_float32(values), "category": category})

            # Project the distance between "embedding" and the query vector into a "dist" result bin.
            query_vector = Vector.of_float32([0.10, 0.20, 0.30, 0.40])
            dist_expr = VectorDistance(
                VectorDistanceMetric.EUCLIDEAN_SQUARED, query_vector, exp.VectorBin("embedding")
            ).compile()
            query = client.query("test", "demo")
            query.add_ops([ops.read("embedding"), exp_ops.expression_read("dist", dist_expr)])

            # EUCLIDEAN_SQUARED sorts ascending: smallest distance is the closest match.
            query.order_by("dist", aerospike.Query.BinDataType.DOUBLE, aerospike.Query.Order.ASC)
            query.top_k = 2

            # Rank only the records that pass the filter. The "hats" record is closer but is left out.
            only_shoes = exp.Eq(exp.StrBin("category"), "shoes").compile()
            records = query.results({"expressions": only_shoes})
            for _, _, bins in records:
                print(round(bins["dist"], 4), list(bins["embedding"].value))
            # 0.0 [0.10000000149011612, 0.20000000298023224, 0.30000001192092896, 0.4000000059604645]
            # 1.2 [0.8999999761581421, 0.800000011920929, 0.699999988079071, 0.6000000238418579]

            # Cleanup and close the connection to the Aerospike cluster.
            for i in range(len(vectors)):
                client.remove(("test", "demo", i))
            client.close()

        .. seealso:: :class:`~aerospike_helpers.Vector`, \
            :class:`~aerospike_helpers.expressions.vector.VectorDistance`, and \
            :class:`~aerospike_helpers.expressions.vector.VectorDistanceMetric` \
            for more on vector bins and computing distances between them.

    .. method:: then_order_by(bin, type, direction[, flags])

        Add a second order key, as in ``ORDER BY score DESC, ts ASC LIMIT k``. The second key
        decides only where the first key ties. It takes the same arguments and follows the same
        rules as :meth:`Query.order_by`, including the ``NIL`` ranking described there.

        Call :meth:`Query.order_by` first. :meth:`Query.order_by` replaces both keys.

        :param str bin: the name of the bin to break ties on. See :meth:`Query.order_by`.
        :param type: :attr:`aerospike.Query.BinDataType.INTEGER`, :attr:`aerospike.Query.BinDataType.DOUBLE`, \
            or :attr:`aerospike.Query.BinDataType.BYTES`. See :meth:`Query.order_by`.
        :param direction: :attr:`aerospike.Query.Order.ASC` or :attr:`aerospike.Query.Order.DESC`.
        :param flags: an :class:`~aerospike.QueryOrderByFlags` value. Valid only with \
            :attr:`aerospike.Query.BinDataType.STRING`, which is not supported yet. Defaults to \
            :attr:`aerospike.QueryOrderByFlags.DEFAULT`.
        :return: ``self``, so calls can be chained.
        :raises aerospike.exception.ParamError: the same cases as :meth:`Query.order_by`. Calling \
            ``then_order_by()`` before :meth:`Query.order_by`, even if :meth:`Query.order_by` is \
            called later, or adding a third order key, raises this error when the query executes.

        .. code-block:: python

            query = client.query("test", "demo")
            query.order_by("score", aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.DESC)
            # Among records with the same score, return the earliest first.
            query.then_order_by("ts", aerospike.Query.BinDataType.INTEGER, aerospike.Query.Order.ASC)
            query.top_k = 10
            records = query.results()

    .. method:: results([,policy [, options]]) -> list of (key, meta, bins)

        Buffer the records resulting from the query, and return them as a \
        :class:`list` of records.

        :param dict policy: optional :ref:`aerospike_query_policies`.
        :param dict options: optional :ref:`aerospike_query_options`.
        :return: a :class:`list` of :ref:`aerospike_record_tuple`.

        .. testcode::

            from aerospike import predicates

            query.select('score')
            query.where(predicates.equals('score', 100))

            records = query.results()
            # Matches one record
            print(records)

        .. testoutput::

            [(('test', 'demo', None, bytearray(b'...')), {'ttl': ..., 'gen': 1}, {'score': 100})]

        .. note:: As of client 7.0.0 and with server >= 6.0 results and the query policy
            "partition_filter" see :ref:`aerospike_partition_objects` can be used to specify which partitions/records
            results will query. See the example below.

            .. testcode::

                # This is an example of querying partitions 1000 - 1003.
                import aerospike


                query = client.query("test", "demo")

                policy = {
                    "partition_filter": {
                        "begin": 1000,
                        "count": 4
                    },
                }

            # NOTE that these will only be non 0 if there are records in partitions 1000 - 1003
            # results will be the records in partitions 1000 - 1003
            results = query.results(policy=policy)


    .. method:: foreach(callback[, policy [, options]])

        Invoke the *callback* function for each of the records streaming back from the query.

        A :ref:`aerospike_record_tuple` is passed as the argument to the callback function.
        If the query is using the "partition_filter" query policy the callback will receive two arguments
        The first is a :class:`int` representing partition id, the second is the same :ref:`aerospike_record_tuple`
        as a normal callback.

        :param typing.Callable callback: the function to invoke for each record.
        :param dict policy: optional :ref:`aerospike_query_policies`.
        :param dict options: optional :ref:`aerospike_query_options`.

        .. testcode::

            # Callback function
            # Calculates new elo for a player
            def updateElo(record):
                keyTuple, _, bins = record
                # Add score to elo
                bins["elo"] = bins["elo"] + bins["score"]
                client.put(keyTuple, bins)

            query.foreach(updateElo)

            # Player elos should be updated
            brs = client.batch_read(keyTuples)
            for br in brs.batch_records:
                # Print record bin
                print(br.record[2])

        .. testoutput::

            {'score': 100, 'elo': 1500}
            {'score': 20, 'elo': 1520}
            {'score': 10, 'elo': 1110}
            {'score': 200, 'elo': 1100}

        .. note:: To stop the stream return ``False`` from the callback function.

        .. testcode::

            # Adds record keys from a stream to a list
            # But limits the number of keys to "lim"
            def limit(lim: int, result: list):
                # Integers are immutable
                # so a list (mutable) is used for the counter
                c = [0]
                def key_add(record):
                    key, metadata, bins = record
                    if c[0] < lim:
                        result.append(key)
                        c[0] = c[0] + 1
                    else:
                        return False
                return key_add

            from aerospike import predicates as p

            keys = []
            query.foreach(limit(2, keys))
            print(len(keys))

        .. testoutput::

            2

        .. note:: As of client 7.0.0 and with server >= 6.0 foreach and the query policy
         "partition_filter" see :ref:`aerospike_partition_objects` can be used to specify which partitions/records
         foreach will query. See the example below.

         .. testcode::

            # This is an example of querying partitions 1000 - 1003.
            import aerospike


            partitions = []

            def callback(part_id, input_tuple):
                print(part_id)
                partitions.append(part_id)

            query = client.query("test", "demo")

            policy = {
                "partition_filter": {
                    "begin": 1000,
                    "count": 4
                },
            }

            query.foreach(callback, policy)


            # NOTE that these will only be non 0 if there are records in partitions 1000 - 1003
            print(len(partitions))
            print(partitions)

        .. testoutput::

            0
            []

    .. method:: apply(module, function[, arguments])

        Aggregate the :meth:`results` using a stream \
        `UDF <https://aerospike.com/docs/database/learn/architecture/udf/#stream-udfs>`_. If no \
        predicate is attached to the  :class:`~aerospike.Query` the stream UDF \
        will aggregate over all the records in the specified set.

        This function can also be used to apply a record UDF.

        This method cannot be used together with :meth:`~aerospike.Query.add_ops` on the same :class:`~aerospike.Query`
        object. Executing the query as either a foreground or background query will raise a
        :exc:`~aerospike.exception.ParamError` if both have been set.

        :param str module: the name of the Lua module.
        :param str function: the name of the Lua function within the *module*.
        :param list arguments: optional arguments to pass to the *function*. NOTE: these arguments must be types supported by Aerospike See: `supported data types <https://aerospike.com/docs/develop/client/python/data-types/>`_.
            If you need to use an unsupported type, (e.g. set or tuple) you must use your own serializer.

        .. seealso:: `Developing Stream UDFs <https://aerospike.com/docs/database/advanced/udf/modules/stream/develop>`_

        Example: find the first name distribution of users who are 21 or older using \
        a query aggregation:

        .. include:: examples/lua/example.lua
            :code: Lua

        Assume the example code above is in a file called "example.lua", and is the same folder as the following script.

        .. testcode::

            import aerospike

            config = {'hosts': [('127.0.0.1', 3000)],
                        'lua': {'system_path':'/usr/local/aerospike/lua/',
                                'user_path':'./'}}
            client = aerospike.client(config)
            client.udf_put("./examples/lua/example.lua")

            # Remove index if it already exists
            from aerospike import exception as ex
            try:
                client.index_remove("test", "ageIndex")
            except ex.IndexNotFound:
                pass

            bins = [
                {"name": "Jeff", "age": 20},
                {"name": "Derek", "age": 24},
                {"name": "Derek", "age": 21},
                {"name": "Derek", "age": 29},
                {"name": "Jeff", "age": 29},
            ]
            keys = [("test", "users", f"user{i}") for i in range(len(bins))]
            for key, recordBins in zip(keys, bins):
                client.put(key, recordBins)

            client.index_single_value_create("test", "users", "age", aerospike.INDEX_INTEGER, "ageIndex")

            query = client.query('test', 'users')
            query.apply('example', 'group_count', ['name', 'age', 21])
            names = query.results()

            # we expect a dict (map) whose keys are names, each with a count value
            print(names)
            # One of the Jeffs is excluded because he is under 21

            # Cleanup
            client.index_remove("test", "ageIndex")
            client.batch_remove(keys)

        .. testoutput::

            [{'Derek': 3, 'Jeff': 1}]

        With stream UDFs, the final reduce steps (which ties
        the results from the reducers of the cluster nodes) executes on the
        client-side. Explicitly setting the Lua ``user_path`` in the
        config helps the client find the local copy of the module
        containing the stream UDF. The ``system_path`` is constructed when
        the Python package is installed, and contains system modules such
        as ``aerospike.lua``, ``as.lua``, and ``stream_ops.lua``.
        The default value for the Lua ``system_path`` is
        ``/usr/local/aerospike/lua``.

    .. method:: add_ops(ops)

        .. warning:: In the next major client release, if this is called after :meth:`~Query.select` was called on the same object, an :exc:`~aerospike.exception.ParamError` will be raised.

        Add a list of operations to the query.

        For background queries, only write operations are allowed.
        For foreground queries, only read operations are allowed.

        For server versions < 8.1.2, basic read operations are allowed in foreground queries. Otherwise with this
        server version, using a non-basic read operation will raise a :exc:`~aerospike.exception.ParamError`.

        If no predicate is attached to the Query it will apply ops to all the records in the specified set.

        If there are selected bins in this Query object via :meth:`~Query.select`, those selected bins will be ignored
        during the query.

        This method cannot be used together with :meth:`~aerospike.Query.apply` on the same :class:`~aerospike.Query`
        object. Executing the query as either a foreground or background query will raise a
        :exc:`~aerospike.exception.ParamError` if both have been set.

        :param ops: `list` A list of operations generated from :ref:`aerospike_operation_helpers.operations`.

        .. note::
            Requires server version >= 4.7.0.

    .. method:: execute_background([, policy])

        Execute a record UDF or write operations on records found by the query in the background. This method returns before the query has completed.
        A UDF or a list of write operations must have been added to the query with :meth:`Query.apply` or :meth:`Query.add_ops` respectively.

        :param dict policy: optional :ref:`aerospike_write_policies`.

        :return: a job ID that can be used with :meth:`~aerospike.Client.job_info` to track the status of the :py:data:`aerospike.JOB_QUERY` , as it runs in the background.

        Continuing from the results of the :meth:`~aerospike.Query.foreach` code example:

        .. testcode::

            import time
            def wait_for_job_completion(job_id):
                while True:
                    response = client.job_info(job_id, aerospike.JOB_QUERY)
                    if response["status"] != aerospike.JOB_STATUS_INPROGRESS:
                        break
                    time.sleep(0.1)

            # EXAMPLE 1: Increase everyone's score by 100

            from aerospike_helpers.operations import operations
            ops = [
                operations.increment("score", 100)
            ]
            query = client.query("test", "demo")
            query.add_ops(ops)
            id = query.execute_background()

            wait_for_job_completion(id)

            for key in keyTuples:
                _, _, bins = client.get(key)
                print(bins)
            print()

            # EXAMPLE 2: Increase score by 100 again for those with elos > 1000
            # Use write policy to select players by elo
            import aerospike_helpers.expressions as expr
            eloGreaterOrEqualTo1000 = expr.GE(expr.IntBin("elo"), 1000).compile()
            writePolicy = {
                "expressions": eloGreaterOrEqualTo1000
            }
            id = query.execute_background(policy=writePolicy)

            wait_for_job_completion(id)

            for i, key in enumerate(keyTuples):
                _, _, bins = client.get(key)
                print(bins)

        .. testoutput::

            {'score': 200, 'elo': 1500}
            {'score': 120, 'elo': 1520}
            {'score': 110, 'elo': 1110}
            {'score': 300, 'elo': 1100}

            {'score': 300, 'elo': 1500}
            {'score': 220, 'elo': 1520}
            {'score': 210, 'elo': 1110}
            {'score': 400, 'elo': 1100}

    .. method:: paginate()

        Makes a query instance a paginated query.
        Call this if you are using the max_records and you need to query data in pages.

        .. note::
            Calling .paginate() on a query instance causes it to save its partition state.
            This can be retrieved later using .get_partitions_status(). This can also been done by
            using the partition_filter policy.

        .. testcode:: paginate

            # After inserting 4 records...
            # Query 3 pages of 2 records each.

            pages = 3
            page_size = 2

            query = client.query("test", "demo")
            query.max_records = 2
            query.paginate()

            all_records = []

            # NOTE: The number of pages queried and records returned per page can differ
            # if record counts are small or unbalanced across nodes.
            for page in range(pages):
                records = query.results()
                print("got page: " + str(page))
                print("Page size:", len(records))
                all_records.extend(records)

                if query.is_done():
                    print("all done")
                    break

            all_records = sorted(all_records)
            for record in all_records:
                print(record)

        .. testoutput:: paginate

            got page: 0
            Page size: 2
            got page: 1
            Page size: 2
            got page: 2
            Page size: 0
            all done
            (('test', 'demo', None, bytearray(b'HD\xd1\xfa$L\xa0\xf5\xa2~\xd6\x1dv\x91\x9f\xd6\xfa\xad\x18\x00')), {'ttl': ..., 'gen': 1}, {'score': 20, 'elo': 1500})
            (('test', 'demo', None, bytearray(b'f\xa4\t"\xa9uc\xf5\xce\x97\xf0\x16\x9eI\xab\x89Q\xb8\xef\x0b')), {'ttl': ..., 'gen': 1}, {'score': 10, 'elo': 1100})
            (('test', 'demo', None, bytearray(b'j>@\xfe\xe0\x94\xd5?\n\xd7\xc3\xf2\xd7\x045\xbc*\x07 \x1a')), {'ttl': ..., 'gen': 1}, {'score': 100, 'elo': 1400})
            (('test', 'demo', None, bytearray(b'\xb6\x9f\xf5\x7f\xfarb.IeaVc\x17n\xf4\x9b\xad\xa7T')), {'ttl': ..., 'gen': 1}, {'score': 200, 'elo': 900})

    .. method:: is_done()

        If using query pagination, did the previous paginated or partition_filter query using this query instance return all records?

        :return: A :class:`bool` signifying whether this paginated query instance has returned all records.

    .. method:: get_partitions_status()

        Get this query instance's partition status. That is which partitions have been queried and which have not.
        If the query instance is not tracking its partitions, the returned :class:`dict` will be empty.

        .. note::
            A query instance must have had .paginate() called on it, or been used with a partition filter, in order retrieve its
            partition status. If .paginate() was not called, or partition_filter was not used, the query instance will not save partition status.

        :return: See :ref:`aerospike_partition_objects` for a description of the partition status return value.

        .. testcode:: get_partitions_status

            import aerospike
            # Configure the client
            config = {
                'hosts': [('127.0.0.1', 3000)]
            }

            # Create a client and connect it to the cluster
            client = aerospike.client(config)


            # Only read 2 records

            recordCount = 0
            def callback(record):
                global recordCount
                if recordCount == 2:
                    return False
                recordCount += 1

                print(record)

            # Query is set to read ALL records
            query = client.query("test", "demo")
            query.paginate()
            query.foreach(callback)


            # Use this to resume query where we left off
            partition_status = query.get_partitions_status()

            # Callback must include partition_id parameter
            # if partition_filter is included in policy
            def resume_callback(partition_id, record):
                print(partition_id, "->", record)

            policy = {
                "partition_filter": {
                    "partition_status": partition_status
                },
            }

            query.foreach(resume_callback, policy)

        .. testoutput:: get_partitions_status

            (('test', 'demo', None, bytearray(b'...')), {'ttl': ..., 'gen': 1}, {'score': ..., 'elo': ...})
            (('test', 'demo', None, bytearray(b'...')), {'ttl': ..., 'gen': 1}, {'score': ..., 'elo': ...})
            ... -> (('test', 'demo', None, bytearray(b'...')), {'ttl': ..., 'gen': 1}, {'score': ..., 'elo': ...})
            ... -> (('test', 'demo', None, bytearray(b'...')), {'ttl': ..., 'gen': 1}, {'score': ..., 'elo': ...})

.. _aerospike_query_policies:

Policies
========

.. object:: policy

    A :class:`dict` of optional query policies which are applicable to :meth:`Query.results` and :meth:`Query.foreach`. See :ref:`aerospike_policies`.

    See :ref:`aerospike_base_policies` as well.

    .. hlist::
        :columns: 1

        * **deserialize** :class:`bool`
            | Should raw bytes representing a list or map be deserialized to a list or dictionary.
            | Set to `False` for backup programs that just need access to raw bytes.
            |
            | Default: ``True``
        * **expected_duration**
            | Expected query duration. The server treats the query in different ways depending on the expected duration.
            | This field is ignored for aggregation queries, background queries and server versions < 6.0.
            |
            | See :ref:`query_duration_constants` for possible values.
            |
            | Default: :data:`aerospike.QUERY_DURATION_LONG`
        * **short_query** :class:`bool`
            **Deprecated**: Use ``"expected_duration"`` instead.

            For backwards compatibility: If ``"short_query"`` is true, the query is treated as a short query and
            ``"expected_duration"`` is ignored. If ``"short_query"`` is false, ``"expected_duration"`` is used
            and defaults to :data:`aerospike.QUERY_DURATION_LONG`.

            Is query expected to return less than 100 records.

            If True, the server will optimize the query for a small record set.

            This field is ignored for aggregation queries, background queries
            and server versions less than 6.0.0.

            Mutually exclusive with records_per_second

            Default: ``False``
        * **partition_filter** :class:`dict`
            | A dictionary of partition information used by the client
            | to perform partiton queries. Useful for resuming terminated queries and
            | querying particular partitons/records.
            |
            |   See :ref:`aerospike_partition_objects` for more information.
            |
            | Default: ``{}`` (All partitions will be queried).

            .. note:: Requires Aerospike server version >= 6.0

        * **replica**
            | One of the :ref:`POLICY_REPLICA` values such as :data:`aerospike.POLICY_REPLICA_MASTER`
            |
            | Default: :py:data:`aerospike.POLICY_REPLICA_SEQUENCE`

.. _aerospike_query_options:

Options
=======

.. object:: options

    A :class:`dict` of optional query options which are applicable to :meth:`Query.foreach` and :meth:`Query.results`.

    .. hlist::
        :columns: 1

        * **nobins** :class:`bool`
            | Whether to return the *bins* portion of the :ref:`aerospike_record_tuple`.
            |
            | Default ``False``.

    .. versionadded:: 3.0.0
