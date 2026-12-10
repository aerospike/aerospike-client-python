from aerospike import exception as e
from aerospike_helpers.metrics import MetricsPolicy
import pytest
import shutil
import glob
import os
import time
import re
from importlib.metadata import version

class TestMetrics:
    @pytest.fixture(autouse=True)
    def setup(self, as_connection, request):
        # Set defaults (in case they were overwritten by a test)
        self.metrics_log_folder = "."

        def teardown():
            # Close any file descriptors for metrics logs before we remove the files
            self.as_connection.disable_metrics()

            # Remove all metrics log files
            metrics_log_files = f"{self.metrics_log_folder}/metrics-*.log"
            for item in glob.glob(metrics_log_files):
                os.remove(item)
            # Remove folder containing log files if we used one
            if self.metrics_log_folder != '.' and os.path.exists(self.metrics_log_folder):
                shutil.rmtree(self.metrics_log_folder)

        request.addfinalizer(teardown)

    def test_enable_metrics(self):
        retval = self.as_connection.enable_metrics()
        assert retval is None

    def test_enable_metrics_extra_args(self):
        with pytest.raises(TypeError):
            self.as_connection.enable_metrics(None, 1)

    @pytest.mark.parametrize(
        "policy",
        [
            MetricsPolicy(),
            None
        ]
    )
    def test_enable_metrics_with_valid_arg_types(self, policy):
        self.as_connection.enable_metrics(policy=policy)

    @pytest.mark.parametrize(
        "policy",
        [
            1,
        ]
    )
    def test_enable_metrics_with_invalid_arg(self, policy):
        with pytest.raises(e.ParamError) as excinfo:
            self.as_connection.enable_metrics(policy)
        assert excinfo.value.msg == "policy parameter must be an aerospike_helpers.MetricsPolicy type"

    def test_metrics_writer(self):
        policy = MetricsPolicy(
            export_interval="1s"
        )
        self.as_connection.enable_metrics(policy)
        time.sleep(3)
        self.as_connection.disable_metrics()

        # A metrics log file should've been created
        metrics_log_filenames = glob.glob("./metrics-*.log")
        assert len(metrics_log_filenames) > 0

        # The client language and version should be correct
        try:
            with open(metrics_log_filenames[0]) as f:
                # Skip header
                f.readline()
                # Each line will show the client language and version
                data = f.readline()
            # Each line includes cluster[cluster_name,client_language,client_version,...
            # cluster_name can be empty
            regex = re.search(pattern=r"cluster\[[a-zA-Z0-9_\-$,]*,([A-Za-z]+),([0-9.a-zA-Z+]+),", string=data)
            client_language, client_version = regex.groups()

            assert client_language == "python"
            assert client_version == version("aerospike")
        finally:
            for item in metrics_log_filenames:
                os.remove(item)

    def test_setting_metrics_policy_custom_settings(self):
        self.metrics_log_folder = "./metrics-logs"
        policy = MetricsPolicy(
            report_dir=self.metrics_log_folder,
            report_size_limit=1_000_000,
            export_interval="1s",
            latency_columns=5,
            latency_shift=2,
            labels={"a": "b"},
        )

        self.as_connection.enable_metrics(policy=policy)
        time.sleep(2)
        self.as_connection.disable_metrics()

        metrics_log_filenames = glob.glob(f"{self.metrics_log_folder}/metrics-*.log")
        assert metrics_log_filenames

    @pytest.mark.parametrize(
        # Policy containing field with invalid type
        # The last 2 parameters are for the expected error message
        "policy, field_name, expected_field_type", [
            (
                MetricsPolicy(report_dir=1),
                "report_dir",
                "str"
            ),
            (
                MetricsPolicy(report_size_limit="1"),
                "report_size_limit",
                "unsigned 64-bit integer"
            ),
            (
                MetricsPolicy(export_interval=1),
                "export_interval",
                "str"
            ),
            (
                MetricsPolicy(latency_columns="1"),
                "latency_columns",
                "unsigned 8-bit integer"
            ),
            (
                MetricsPolicy(latency_shift="1"),
                "latency_shift",
                "unsigned 8-bit integer"
            ),
            # Pass in an integer larger than allowed for an unsigned 8-bit integer
            (
                MetricsPolicy(latency_shift=2**8),
                "latency_shift",
                "unsigned 8-bit integer"
            ),
            # Invalid labels
            (
                MetricsPolicy(labels={1: "a"}),
                "labels",
                "dict[str, str]"
            ),
            (
                MetricsPolicy(labels={"a": 1}),
                "labels",
                "dict[str, str]"
            ),
            (
                MetricsPolicy(labels=[]),
                "labels",
                "dict[str, str]"
            ),
        ]
    )
    def test_metrics_policy_invalid_args(self, policy, field_name, expected_field_type):
        with pytest.raises(e.ParamError) as excinfo:
            self.as_connection.enable_metrics(policy=policy)
        assert excinfo.value.msg == f"MetricsPolicy.{field_name} must be a {expected_field_type} type"

    @pytest.mark.parametrize(
        "field_name",
        [
            "report_dir",
            "report_size_limit",
            "export_interval",
            "latency_columns",
            "latency_shift",
            "labels",
        ],
    )
    def test_metrics_policy_missing_attribute(self, field_name: str) -> None:
        policy = MetricsPolicy()
        delattr(policy, field_name)

        with pytest.raises(e.ParamError) as excinfo:
            self.as_connection.enable_metrics(policy=policy)
        assert excinfo.value.msg == f"Unable to fetch {field_name} attribute"

    def test_metrics_policy_report_dir_too_long(self):
        policy = MetricsPolicy(report_dir=str('.' * 257))
        with pytest.raises(e.ParamError) as excinfo:
            self.as_connection.enable_metrics(policy=policy)
        assert excinfo.value.msg == "MetricsPolicy.report_dir must be less than 256 chars"

    def test_metrics_policy_export_interval_too_long(self):
        policy = MetricsPolicy(export_interval="1" * 32)
        with pytest.raises(e.ParamError) as excinfo:
            self.as_connection.enable_metrics(policy=policy)
        assert excinfo.value.msg == "MetricsPolicy.export_interval must be less than 32 chars"

    def test_metrics_policy_export_interval_must_be_a_duration(self):
        policy = MetricsPolicy(export_interval="30x")
        with pytest.raises(e.ParamError) as excinfo:
            self.as_connection.enable_metrics(policy=policy)
        assert excinfo.value.msg == "Invalid metrics export_interval"

    # Use default metrics writer implementation
    # We are checking that enable_metrics() does not seg fault
    def test_enable_metrics_with_invalid_report_size_limit(self):
        policy = MetricsPolicy(report_size_limit=1)
        with pytest.raises(e.ClientError):
            self.as_connection.enable_metrics(policy=policy)

    def test_disable_metrics(self):
        retval = self.as_connection.disable_metrics()
        assert retval is None

    def test_disable_metrics_invalid_args(self):
        with pytest.raises(TypeError):
            self.as_connection.disable_metrics(1)
