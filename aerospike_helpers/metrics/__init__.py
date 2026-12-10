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

:class:`ConnectionStats`, :class:`NodeStats`, and :class:`ClusterStats` do not have a constructor because they are
meant to be returned by a Python client API method.
"""


class ConnectionStats:
    """Connection statistics.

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


# as_node_stats has a reference to the corresponding as_node object
# Here, we are using specific as_node fields to identify that as_node instead of storing the full as_node.
# Since as_node has a ton of fields, we don't want to return the whole as_node.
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


class MetricsPolicy:
    """Client periodic metrics configuration.

    Attributes:
        report_dir (str): Directory path for metrics log files.
        report_size_limit (int): Metrics file size soft limit in bytes.
            When report_size_limit is reached or exceeded, the current metrics file is closed and a new
            metrics file is created with a new timestamp. If report_size_limit is zero, the metrics file
            size is unbounded and the file will only be closed when :py:meth:`~aerospike.Client.disable_metrics` or
            :py:meth:`~aerospike.Client.close()` is called.
        export_interval (str): How often the metrics thread exports, as a magnitude and unit.
            Examples: ``"30s"``, ``"1500ms"``, ``"30m"``, and ``"1h"``. A bare number is seconds.
        latency_columns (int): Number of elapsed time range buckets in latency histograms.
        latency_shift (int): Power of 2 multiple between each range bucket in latency histograms starting at column 3.
            The bucket units are in milliseconds. The first 2 buckets are "<=1ms" and ">1ms".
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
            report_dir: str = ".",
            report_size_limit: int = 0,
            export_interval: str = "30s",
            latency_columns: int = 7,
            latency_shift: int = 1,
            labels: dict[str, str] = {},
    ):
        self.report_dir = report_dir
        self.report_size_limit = report_size_limit
        self.export_interval = export_interval
        self.latency_columns = latency_columns
        self.latency_shift = latency_shift
        self.labels = labels
