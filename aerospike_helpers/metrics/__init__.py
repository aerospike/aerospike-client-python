##########################################################################
# Copyright 2013-2026 Aerospike, Inc.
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

"""Classes used for metrics.

:class:`ConnectionStats`, :class:`NamespaceMetrics`, :class:`Node`, and :class:`Cluster` do not have a constructor
because they are not meant to be created by the user. They are only meant to be returned from :class:`MetricsListeners`
callbacks for reading data about the server and client. :class:`MetricsListeners` is deprecated.

:class:`MetricsSnapshot`, :class:`NodeSnapshot`, :class:`NamespaceSnapshot`, and :class:`LatencySnapshot` are
returned to metrics exporters. They are copies of one export and stay valid after ``export`` returns. This client
does not run asynchronous commands, so snapshots do not include event-loop gauges or asynchronous connection pools.

:class:`NodeStats` and :class:`ClusterStats` also do not have a constructor because they are meant to be returned using
a Python client API method.
"""

import warnings
from typing import Optional, Callable, Protocol

#: Millisecond latency histogram buckets. This is the default ``MetricsPolicy.latency_unit``.
LATENCY_MILLISECONDS = 0

#: Microsecond latency histogram buckets.
LATENCY_MICROSECONDS = 1


class ConnectionStats:
    """Connection statistics.

    A node that leaves and rejoins the cluster is a new node, so the counters "since node creation" start again.
    :attr:`NodeSnapshot.sync` is the exception. See it.

    Attributes:
        in_use (int): Connections actively being used in database commands on this node.
            There can be multiple pools per node. This value is a summary of those pools on this node.
        in_pool (int): Connections residing in pool(s) on this node.
            There can be multiple pools per node. This value is a summary of those pools on this node.
        opened (int): Total number of node connections opened since node creation.
        closed (int): Total number of node connections closed since node creation.
        recovered (int): Total number of recovered connections since node creation. A recovered connection is a
            connection that timed out on a socket read and then independently drained (read all incoming
            data) so the connection can be put back into the connection pool. The recovery process is
            attempted when the ``timeout_delay`` policy is greater than zero.
        aborted (int): Total number of aborted connections since node creation. An aborted connection is a connection
            that timed out on a socket read and the drain (read all incoming data) failed. The drain failure is
            mostly likely due a downed node and results in the connection being closed. The recovery process
            is attempted when the ``timeout_delay`` policy is greater than zero.
        """
    pass


_ERROR_COUNT_DOCSTRING = "Command error count since node was initialized. If the error is retryable, multiple errors \
    per command may occur."
_TIMEOUT_COUNT_DOCSTRING = "Command timeout count since node was initialized. If the timeout is retryable \
    (i.e socket_timeout), multiple timeouts per command may occur."
_KEY_BUSY_COUNT_DOCSTRING = "Command key busy error count since node was initialized."


class NamespaceMetrics:
    """
    Namespace metrics.

    Each command group has its own histogram (i.e list of latency buckets).
    Latency histogram counts are cumulative and not reset on each metrics snapshot interval.

    Attributes:
        ns (str): namespace. A batch is recorded under the namespace of its keys. If a node's part of a batch has
            keys in more than one namespace, its latency, errors and timeouts are recorded under an empty string.
        bytes_in (int): Bytes received from the server by sampled commands. Added only when the command
            succeeds. If a node's part of a batch has keys in more than one namespace, its bytes are split between
            those namespaces in proportion to the size of their rows. Same counter as
            :attr:`NamespaceSnapshot.bytes_in`.
        bytes_out (int): Bytes sent to the server by sampled commands. Same rules as ``bytes_in``. Same counter as
            :attr:`NamespaceSnapshot.bytes_out`.
        error_count (int): {}
        timeout_count (int): {}
        key_busy_count (int): {}
        conn_latency (list[int]): Deprecated. Connection latency is no longer recorded per namespace,
            so every bucket is 0. Connection latency is :attr:`NodeSnapshot.conn_latency`.
        write_latency (list[int])
        read_latency (list[int])
        batch_latency (list[int])
        query_latency (list[int])
    """
    pass


if isinstance(NamespaceMetrics.__doc__, str):
    NamespaceMetrics.__doc__ = NamespaceMetrics.__doc__.format(
        _ERROR_COUNT_DOCSTRING,
        _TIMEOUT_COUNT_DOCSTRING,
        _KEY_BUSY_COUNT_DOCSTRING
    )


class Node:
    """Server node representation.

    Attributes:
        name (str): The name of the node.
        address (str): The IP address / host name of the node (not including the port number).
        port (int): Port number of the node's address.
        conns (:py:class:`ConnectionStats`): Synchronous connection stats on this node.
        metrics (list[:py:class:`NamespaceMetrics`]): Node/namespace metrics
    """
    pass


class Cluster:
    """Cluster of server nodes.

    Attributes:
        cluster_name (Optional[str]): Expected cluster name for all nodes. May be :py:obj:`None`.
        app_id (str): Application identifier. Will be set to the client's username if not set to a string in the client
            config's ``app_id`` option. If the client does not have a username, this will be set to ``not-set``.
        invalid_node_count (int): Count of seeds and peers that failed to connect or failed node validation.
            Cumulative since metrics were last turned on.
        command_count (int): Command count. The value is cumulative and not reset per metrics interval.
        retry_count (int): Command retry count. There can be multiple retries for a single command.
            The value is cumulative and not reset per metrics interval.
        nodes (list[:py:class:`Node`]): Active nodes in cluster.
    """
    pass


# as_node_stats has a reference to the corresponding as_node object
# Here, we are using specific as_node fields to identify that as_node instead of storing the full as_node.
# Since as_node has a ton of fields, we don't want to return the whole as_node.
#
# We also don't want to have a reference to a Node class instance
# because our Node class has fields we don't want to expose when returning ClusterStats to the user
# i.e Node's namespace metrics when extended metrics is disabled.
class NodeStats:
    """Node statistics.

    Attributes:
        name: The name of the node.
        address: The IP address / host name of the node (not including the port number).
        port: Port number of the node's address.
        conns: Synchronous connection stats on this node.
        error_count: {}
        timeout_count: {}
        key_busy_count: {}
    """
    name: str
    address: str
    port: int
    conns: ConnectionStats
    error_count: int
    timeout_count: int
    key_busy_count: int


if isinstance(NodeStats.__doc__, str):
    NodeStats.__doc__ = NodeStats.__doc__.format(
        _ERROR_COUNT_DOCSTRING,
        _TIMEOUT_COUNT_DOCSTRING,
        _KEY_BUSY_COUNT_DOCSTRING
    )


# - We don't need to expose as_cluster_stats.nodes_size since len(nodes) represents the number of nodes.
class ClusterStats:
    """
    Cluster statistics.

    Attributes:
        nodes: Statistics for all nodes.
        retry_count: Count of command retries since cluster was started.
        thread_pool_queued_tasks: Count of sync batch/scan/query tasks awaiting execution.
            If the count is greater than zero, then all threads in the thread pool are active.
        recover_queue_size: Count of sync sockets currently in timeout recovery.
    """
    nodes: list[NodeStats]
    retry_count: int
    thread_pool_queued_tasks: int
    recover_queue_size: int


class LatencySnapshot:
    """One latency histogram copied into a metrics snapshot.

    Values are cumulative since metrics were last turned on and use the histogram unit in
    :attr:`MetricsSnapshot.latency_unit`. Each sample is truncated to that unit, so a sample shorter than
    one unit is recorded as 0. Bucket order for the default shape is ``<= 1 ms``,
    ``> 1 ms``, ``> 2 ms``, ``> 4 ms``, ``> 8 ms``, ``> 16 ms``, ``> 32 ms``.

    Attributes:
        buckets (list[int]): Sample count in each bucket. Empty when the histogram was not collected.
        sum (int): Sum of all recorded samples.
        count (int): Number of recorded samples. Equal to the sum of ``buckets``.
        min (int): Smallest recorded sample. Zero when ``count`` is zero.
        max (int): Largest recorded sample. Zero when ``count`` is zero.
    """
    pass


class NamespaceSnapshot:
    """Per-namespace counters and latency histograms copied into a metrics snapshot.

    Present only when operational metrics are enabled. Each failed attempt of a sampled command increments
    one of ``errors``, ``client_timeouts``, ``server_timeouts``, ``key_busy``, ``record_too_big``, or
    ``device_overload``, including an attempt that a later retry recovers. These are not ``error_count``,
    ``timeout_count``, or ``key_busy_count`` in :class:`NodeStats` and :class:`NamespaceMetrics`, which count
    failed attempts of every command without the split.

    Attributes:
        name (str): Namespace name. Empty for a node's part of a batch that has keys in more than one
            namespace.
        errors (int): Command errors since metrics were last turned on. Counted on each failed attempt of a
            sampled command. Timeouts, key busy, record too big, and device overload are not included.
        client_timeouts (int): Client timeouts (connect, socket, or total) since metrics were last turned on.
            Counted on each client timeout attempt of a sampled command.
            Not included in ``errors`` or ``server_timeouts``.
        server_timeouts (int): Server timeouts since metrics were last turned on. Counted on each server
            timeout attempt of a sampled command. Not included in ``errors`` or ``client_timeouts``.
        key_busy (int): Key busy errors since metrics were last turned on. Counted on each key busy attempt
            of a sampled command. Not included in ``errors``.
        record_too_big (int): Record too big errors since metrics were last turned on. Counted on each record
            too big attempt of a sampled command. Not included in ``errors``.
        device_overload (int): Device overload errors since metrics were last turned on. Counted on each
            device overload attempt of a sampled command. Not included in ``errors``.
        bytes_in (int): Bytes received from the server for this namespace by sampled commands. Added only
            when the command or batch sub-batch succeeds, so a failed attempt adds no bytes. A query or scan
            adds its bytes once when that node's request completes.
        bytes_out (int): Bytes sent to the server for this namespace by sampled commands. Same rules as
            ``bytes_in``.
        latencies (dict[str, :class:`LatencySnapshot`]): Namespace latency histograms keyed by ``conn``,
            ``write``, ``read``, ``batch``, and ``query``. Read, write, batch, and query record one sample
            per successful RPC of a sampled command. A retry is a new RPC, so the sample starts at the
            attempt that succeeded. A batch sub-batch re-sent to its node is one RPC that includes the
            re-sends. Command latency is :attr:`MetricsSnapshot.command_latencies`.
            The ``conn`` entry is deprecated and always zeros; connection latency is
            :attr:`NodeSnapshot.conn_latency`.
    """
    pass


class NodeSnapshot:
    """Per-node metrics copied into a metrics snapshot.

    :class:`NodeStats` ``error_count``, ``timeout_count``, and ``key_busy_count`` are not copied here.
    The sampled per-attempt split is in :attr:`namespaces`. See :class:`NamespaceSnapshot`.

    Attributes:
        name (str): Node name.
        address (str): Node address, without the port.
        port (int): Node service port.
        sync (:class:`ConnectionStats`): Synchronous connection pool. ``in_use`` and ``in_pool`` are the values at
            snapshot time. ``opened``, ``closed``, ``recovered``, and ``aborted`` keep counting when the node rejoins
            the cluster, unlike the "since node creation" counters in :class:`ConnectionStats`.
            See :attr:`MetricsSnapshot.nodes_departed`.
        conn_open_failures (int): Failed attempts to open a connection, including TLS
            and authentication failures. Cumulative and not sampler-gated. Zero unless
            operational metrics are enabled.
        conn_tls_handshake_failures (int): Failed TLS handshakes. Also included in
            ``conn_open_failures``. Cumulative and not sampler-gated. Zero unless
            operational metrics are enabled.
        conn_auth_failures (int): Failed authentications. Also included in
            ``conn_open_failures``. Cumulative and not sampler-gated. Zero unless
            operational metrics are enabled.
        conn_latency (:class:`LatencySnapshot`): Latency histogram of successful connection opens to this node.
            Recorded when operational metrics are enabled. Not sampler-gated. The learn-metrics
            file writes this series as the ``conn`` entry of each namespace on the node.
        namespaces (list[:class:`NamespaceSnapshot`]): Namespace metrics on this node.
            Empty unless operational metrics are enabled.
    """
    pass


class MetricsSnapshot:
    """Point-in-time metrics snapshot passed to each exporter.

    The object is a copy. It remains valid after ``export`` returns. Counters and histogram
    buckets are cumulative since metrics were last turned on, so they restart each time
    :meth:`~aerospike.Client.enable_metrics` turns metrics on after they were off. Gauges are the values at
    snapshot time.

    Enabling metrics does not turn on usage metrics. Set :attr:`MetricsPolicy.usage_enabled` for
    ``api_blocking``, ``api_deferred``, and ``api_background``. See
    :attr:`MetricsPolicy.operational_enabled` for when operational metrics are on.

    Attributes:
        timestamp (str): Local time, ``YYYY-MM-DD HH:MM:SS``. Same clock as the learn-metrics log.
        metrics_enabled (bool): True when periodic metrics were enabled while this snapshot was built.
        operational_metrics_enabled (bool): True when latency, namespace error and byte counters, CPU,
            and memory in this snapshot were collected.
        usage_metrics_enabled (bool): True when ``feature.api`` usage counters in this snapshot were collected.
            The learn-metrics file does not write them.
        cluster_name (str): Cluster name. Empty when the cluster has no name.
        client_type (str): Client language. ``python`` for this client.
        client_version (str): Client version.
        app_id (str): Application identifier. When the client config ``app_id`` is not set, this is the
            client user name, or ``not-set`` without one.
        labels (dict[str, str]): Static labels from the metrics policy.
        recover_queue_size (int): Sync sockets currently in timeout recovery.
        invalid_node_count (int): Seeds and peers that failed to connect or failed node validation.
            Cumulative since metrics were last turned on.
        validation_open_failures (int): Pre-node connect failures, including TLS and
            authentication. Cumulative. Zero unless operational metrics are enabled.
        validation_tls_handshake_failures (int): Pre-node TLS handshake failures. Also
            included in ``validation_open_failures``. Cumulative. Zero unless operational metrics
            are enabled.
        validation_auth_failures (int): Pre-node authentication failures. Also included
            in ``validation_open_failures``. Cumulative. Zero unless operational metrics are enabled.
        delay_queue_timeout_count (int): Commands that timed out in the delay queue. Cumulative since
            metrics were last turned on.
        command_count (int): User calls chosen by the operational sampler. Cumulative since metrics were
            last turned on. Increments only while operational metrics are enabled.
        retry_count (int): Retries of sampled commands since metrics were last turned on. There can be
            multiple retries for one command. Increments only while operational metrics are enabled.
        api_blocking (int): Public synchronous data command calls: single-record, batch, scan, and query
            commands. Cumulative. Increments only while metrics and usage are enabled.
        api_deferred (int): Public asynchronous API calls. Cumulative. This client does
            not run asynchronous commands, so this stays at zero.
        api_background (int): Public background scan and query API calls. Cumulative.
            Increments only while metrics and usage are enabled.
        cpu (int): Process CPU percent. Zero unless operational metrics are enabled.
        mem (int): Process resident set size in bytes. Zero unless operational metrics
            are enabled.
        nodes (list[:class:`NodeSnapshot`]): Nodes still in the cluster.
        nodes_departed (list[:class:`NodeSnapshot`]): Final samples for nodes that left, one
            entry per node name. Each exporter receives an entry until one of its exports succeeds, so an
            exporter that fails or is suspended still gets the final sample later. An entry is removed after
            every exporter has exported it. On-demand snapshots include every entry that is kept and do not
            remove any. Entries are kept when no exporter is installed. A node that rejoins before that export
            leaves this list, and its entry in ``nodes`` continues the counters and histograms from before it
            left.
        nodes_departed_possibly_truncated (bool): True when ``nodes_departed`` has reached its
            cap of 256 entries. Nodes that departed after that, before every exporter exported the earlier
            entries, may be missing from the list.
        latency_columns (int): Number of elapsed time range buckets in each latency histogram.
        latency_shift (int): Power of 2 multiple between latency histogram buckets, starting at bucket 3.
        latency_unit (int): Bucket unit for the latency histograms in this snapshot.
            :data:`~aerospike_helpers.metrics.LATENCY_MILLISECONDS` or
            :data:`~aerospike_helpers.metrics.LATENCY_MICROSECONDS`.
        command_latencies (dict[str, :class:`LatencySnapshot`]): Command latency histograms keyed
            by ``conn``, ``write``, ``read``, ``batch``, and ``query``. One sample per successful sampled
            user call for total elapsed time, including retries. A batch, scan, or query records one sample
            that covers all of its nodes. A failed call records no sample. A retry can move the command to
            another node, so
            this series is cluster-wide. Recorded while operational metrics are enabled. An on-demand
            snapshot after :meth:`~aerospike.Client.disable_metrics` still returns the last values.
            The learn-metrics file does not write this series. The ``conn`` entry is
            deprecated and always zeros; connection latency is :attr:`NodeSnapshot.conn_latency`.
    """
    pass


class MetricsExporter(Protocol):
    """Receives one metrics snapshot per export interval.

    Any object with an ``export`` method can be registered. Inheriting from this protocol is optional.
    One exporter raising an exception does not skip the others. After 3 consecutive failures the client
    suspends that exporter and offers it a snapshot every 10th export interval until one export succeeds.

    ``export`` is called on the client's metrics thread, never on the thread that called
    :meth:`~aerospike.Client.enable_metrics`, and it holds the GIL while it runs. The metrics thread waits
    for ``export`` to return before the next export, so an exporter that blocks delays later exports.
    An exporter that sends snapshots over the network should give up within 10 seconds and raise, so the
    client counts the export as failed.
    """

    def export(self, snapshot: MetricsSnapshot) -> None:
        """Handle one snapshot. The snapshot may be retained after this method returns."""


def _require_exporter(exporter: object) -> None:
    if not hasattr(exporter, "export"):
        raise TypeError("exporter must have an export(snapshot) method")
    if not callable(exporter.export):
        raise TypeError("exporter.export must be callable")


class MetricsListeners:
    """Metrics listener callbacks.

    .. deprecated::
        Prefer :meth:`MetricsPolicy.add_exporter`. ``MetricsListeners`` remains until the next
        major release.

    All callbacks must be set.

    Attributes:
        enable_listener (Callable[[], None]): Periodic extended metrics has been enabled for the given cluster.
        snapshot_listener (Callable[[Cluster], None]): A metrics snapshot has been requested for the given cluster.
        node_close_listener (Callable[[Node], None]): A node is being dropped from the cluster.
        disable_listener (Callable[[Cluster], None]): Periodic extended metrics has been disabled for the given cluster.
    """
    def __init__(
            self,
            enable_listener: Callable[[], None],
            snapshot_listener: Callable[[Cluster], None],
            node_close_listener: Callable[[Node], None],
            disable_listener: Callable[[Cluster], None]
    ):
        warnings.warn(
            "MetricsListeners is deprecated and will be removed in the next major release. "
            "Register a metrics exporter with MetricsPolicy.add_exporter().",
            DeprecationWarning,
            stacklevel=2,
        )
        self.enable_listener = enable_listener
        self.snapshot_listener = snapshot_listener
        self.node_close_listener = node_close_listener
        self.disable_listener = disable_listener


class MetricsPolicy:
    """Client periodic metrics configuration.

    Attributes:
        metrics_listeners (Optional[:py:class:`MetricsListeners`]): Deprecated four-callback listener.
            If set, those callbacks are used and ``report_dir`` does not also install the file exporter.
            Prefer :meth:`add_exporter`.
        exporters (list): Exporters that receive each metrics snapshot. Append with :meth:`add_exporter`.
            The application owns the exporters. When this list is empty, no exporter was registered with
            :meth:`aerospike.Client.add_metrics_exporter`, listeners are not set, and ``report_dir`` is
            non-empty, enabling metrics installs the built-in learn-metrics file exporter.
            When dynamic configuration sets ``metrics.exporter``, ``custom`` calls these exporters, ``file``
            uses the built-in file exporter instead, and ``none`` calls no exporter.
        report_dir (str): Directory for the built-in learn-metrics file exporter.
            A non-empty path installs that exporter when no exporter has been added here or with
            :meth:`aerospike.Client.add_metrics_exporter` and
            ``metrics_listeners`` is not set. An empty string installs nothing. Collection can still run
            with no exporter. The default ``"."`` writes log files in the current directory.
            Dynamic configuration ``metrics.report_dir`` replaces this value. ``metrics.exporter: file``
            with no ``metrics.report_dir`` installs the file exporter, using ``"."`` when this is empty.
        report_size_limit (int): Metrics file size soft limit in bytes for listeners that write logs.
            When report_size_limit is reached or exceeded, the current metrics file is closed and a new
            metrics file is created with a new timestamp. If report_size_limit is zero, the metrics file
            size is unbounded and the file will only be closed when :py:meth:`~aerospike.Client.disable_metrics` or
            :py:meth:`~aerospike.Client.close()` is called.
        interval (int): How often the metrics thread exports, measured in cluster tend intervals.
            The thread sleeps ``interval * tend_interval`` milliseconds (default 30 * 1000).
            Used only when ``export_interval`` is empty. Prefer ``export_interval``. Export does not run
            on the tend thread.
        export_interval (str): How often the metrics thread exports, as a magnitude and unit.
            Examples: ``"30s"``, ``"1500ms"``, ``"30m"``, ``"1h"``. A bare number is seconds.
            An empty string uses ``interval``. When set, this overrides ``interval``. Dynamic
            configuration ``metrics.export_interval`` replaces this value, including an empty string.
        latency_columns (int): Number of elapsed time range buckets in latency histograms.
        latency_shift (int): Power of 2 multiple between each range bucket in latency histograms starting at column 3.
            The bucket units are in milliseconds by default. The first 2 buckets are "<=1ms" and ">1ms".
        latency_unit (int): Histogram bucket unit.
            :data:`~aerospike_helpers.metrics.LATENCY_MILLISECONDS` (default) or
            :data:`~aerospike_helpers.metrics.LATENCY_MICROSECONDS`.
        operational_enabled (Optional[bool]): Record command-path operational metrics: latency, namespace
            errors and bytes, CPU, and memory. When off, commands are not timed. :py:obj:`None` (default)
            turns them on when
            :meth:`~aerospike.Client.enable_metrics` is called with this policy, and leaves them off for the
            client config ``metrics`` policy, so dynamic configuration ``metrics.enabled`` alone does not
            turn them on. The :meth:`~aerospike.Client.enable_metrics` default intentionally differs from
            dynamic configuration, where ``metrics.extended.operational.enabled`` defaults to false, so
            applications that already call it keep their latency and namespace metrics. When that key is set
            in the dynamic configuration file, it overrides this attribute. See :ref:`aerospike.ConfigProvider`.
            Otherwise, the legacy ``metrics.enable`` key turns them on, and ``metrics.enabled`` leaves this
            attribute as set. When dynamic configuration does not enable metrics,
            :meth:`~aerospike.Client.enable_metrics` turns them on if the built-in learn-metrics file exporter
            or deprecated listeners are used, because both read these fields. Connection pool gauges are
            collected whenever metrics are enabled.
        usage_enabled (bool): Record ``api_blocking``, ``api_deferred``, and ``api_background``.
            Other feature usage names are not recorded. Off until explicitly enabled.
        sampler_range (int): Operational command-path sampler modulus. A command is recorded when
            operational metrics are enabled, ``sampler_threshold`` is greater than zero, and
            ``draw % sampler_range < sampler_threshold``. Must be at least 1. Default ``1``.
        sampler_threshold (int): Operational command-path sampler threshold, from 0 through
            ``sampler_range``. ``0`` records nothing. The default range ``1`` and threshold ``1``
            record every command. Range ``10`` and threshold ``1`` record about 10 percent.
        labels (dict[str, str]): List of name/value labels that is applied when exporting metrics.

            Example:

            .. testcode::

                # latencyColumns=7 latencyShift=1
                # <=1ms >1ms >2ms >4ms >8ms >16ms >32ms

                # latencyColumns=5 latencyShift=3
                # <=1ms >1ms >8ms >64ms >512ms
    """
    def __init__(
            self,
            metrics_listeners: Optional[MetricsListeners] = None,
            report_dir: str = ".",
            report_size_limit: int = 0,
            interval: int = 30,
            latency_columns: int = 7,
            latency_shift: int = 1,
            labels: dict[str, str] = {},
            exporters: Optional[list] = None,
            latency_unit: int = LATENCY_MILLISECONDS,
            operational_enabled: Optional[bool] = None,
            usage_enabled: bool = False,
            export_interval: str = "",
            sampler_range: int = 1,
            sampler_threshold: int = 1,
    ):
        self.metrics_listeners = metrics_listeners
        self.report_dir = report_dir
        self.report_size_limit = report_size_limit
        self.interval = interval
        self.export_interval = export_interval
        self.latency_columns = latency_columns
        self.latency_shift = latency_shift
        self.latency_unit = latency_unit
        self.operational_enabled = operational_enabled
        self.usage_enabled = usage_enabled
        self.sampler_range = sampler_range
        self.sampler_threshold = sampler_threshold
        self.labels = labels
        self.exporters: list[MetricsExporter] = []
        if exporters:
            for exporter in exporters:
                self.add_exporter(exporter)

    def add_exporter(self, exporter) -> None:
        """Append an exporter. Exporters are called in registration order with the same snapshot.

        Enabling metrics does not take ownership of the exporter object.
        :meth:`~aerospike.Client.disable_metrics` stops calling the exporter. It does not close the
        exporter or remove it from this policy. Pass this policy to :meth:`~aerospike.Client.enable_metrics`
        to resume.
        """
        _require_exporter(exporter)
        self.exporters.append(exporter)

    def set_sampler_probability(self, probability: float) -> None:
        """Set the operational sampler to approximately ``probability``.

        ``sampler_range`` becomes 1000000 and ``sampler_threshold`` becomes
        ``round(probability * 1000000)``. ``probability`` must be from 0 through 1.
        """
        if isinstance(probability, bool):
            raise TypeError("sampler probability must be a float, not a bool")
        if not isinstance(probability, (int, float)):
            raise TypeError(f"sampler probability must be a float, not {type(probability).__name__}")
        if probability != probability:
            raise ValueError("sampler probability must not be NaN")
        if probability < 0.0 or probability > 1.0:
            raise ValueError(f"sampler probability must be from 0 through 1, got {probability}")
        self.sampler_range = 1000000
        scaled = probability * 1000000.0 + 0.5
        self.sampler_threshold = int(scaled)
