"""Curated Capella metrics: the cluster and Agent Memory collectors, and extra labels."""

import os
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import MagicMock

# cbagent.collectors imports perfrunner.helpers.worker, which configures celery on import
# and refuses to load without a worker type. Importing does not connect to anything.
os.environ.setdefault("WORKER_TYPE", "local")

from cbagent.collectors.capella_metrics import (  # noqa: E402
    AgentMemoryCapellaMetrics,
    CapellaControlPlaneMetrics,
)
from cbagent.promstore import PromStore  # noqa: E402


def collector(cls, **attrs):
    """Build a collector with only the state reconstruct() reads: no settings or test."""
    instance = cls.__new__(cls)
    instance.rest = SimpleNamespace(
        tenant_id="org-1",
        project_id="proj-1",
        dedicated_client=SimpleNamespace(internal_url="https://api.sbx"),
        hostname_to_cluster_id=lambda host: "cluster-1",
    )
    instance.cluster = "cluster1"
    instance.master_node = "node-1"
    instance.phase_start = 1000.0
    instance.store = MagicMock()
    for name, value in attrs.items():
        setattr(instance, name, value)
    return instance


def result(name, metric_labels, values):
    return {
        "metricName": name,
        "data": {"result": [{"metric": metric_labels, "values": values}]},
    }


def pushed_rows(instance) -> list:
    return [row for call in instance.store.append_batch.call_args_list for row in call.args[0]]


class PromStoreLabelsTest(TestCase):
    def test_extra_labels_follow_the_fixed_ones(self):
        store = PromStore(snapshot_id="snap")
        labels = store._build_labels(server="ams-1", extra={"endpoint": "/search"})
        self.assertEqual(labels, '{job="snap",instance="ams-1",endpoint="/search"}')

    def test_extra_labels_never_replace_fixed_ones(self):
        store = PromStore(snapshot_id="snap")
        labels = store._build_labels(extra={"job": "other", "instance": None})
        self.assertEqual(labels, '{job="snap"}')

    def test_invalid_label_names_are_dropped(self):
        store = PromStore(snapshot_id="snap")
        labels = store._build_labels(extra={"__name__": "x", "status-code": "200", "1st": "a"})
        self.assertEqual(labels, '{job="snap"}')


class AgentMemoryCapellaMetricsTest(TestCase):
    def test_queries_the_deployment_resource(self):
        instance = collector(AgentMemoryCapellaMetrics, ams_id="ams-1")
        self.assertEqual(
            instance._batch_url(instance.resource_id()),
            "https://api.sbx/v2/organizations/org-1/resourcetype/agentmemory"
            "/resourceid/ams-1/batch_metrics/query_range",
        )

    def test_rows_keep_grouping_labels_under_the_deployment(self):
        instance = collector(AgentMemoryCapellaMetrics, ams_id="ams-1")
        instance._fetch = MagicMock(return_value={
            "agentmemory_request_duration_seconds:{}": result(
                "agentmemory_request_duration_seconds",
                {"endpoint": "/memory/search", "job": "dp-observer", "instance": "10.0.0.1"},
                [[1060.0, "0.41"], [1120.0, "NaN"]],
            ),
        })
        instance.reconstruct()

        rows = pushed_rows(instance)
        self.assertEqual(len(rows), 1)  # the NaN gap marker is dropped
        self.assertEqual(rows[0]["data"], {"agentmemory_request_duration_p99_seconds": 0.41})
        self.assertEqual(rows[0]["server"], "ams-1")
        self.assertEqual(rows[0]["labels"], {"endpoint": "/memory/search"})
        self.assertEqual(rows[0]["timestamp"], 1060000)

    def test_missing_deployment_id_skips_the_query(self):
        instance = collector(AgentMemoryCapellaMetrics, ams_id="")
        instance._fetch = MagicMock()
        instance.reconstruct()
        instance._fetch.assert_not_called()
        instance.store.append_batch.assert_not_called()


class CapellaControlPlaneMetricsTest(TestCase):
    def test_cluster_rows_take_the_node_label_and_no_others(self):
        instance = collector(CapellaControlPlaneMetrics)
        instance._fetch = MagicMock(return_value={
            "disk_iops_total:{}": result(
                "disk_iops_total", {"couchbaseNode": "node-1", "volume": "data"}, [[1060.0, "7"]]
            ),
        })
        instance.reconstruct()

        instance._fetch.assert_called_once()
        self.assertEqual(instance._fetch.call_args.args[0], "cluster-1")
        rows = pushed_rows(instance)
        self.assertEqual(rows[0]["data"], {"disk_iops_all": 7.0})
        self.assertEqual(rows[0]["server"], "node-1")
        self.assertEqual(rows[0]["labels"], {})
