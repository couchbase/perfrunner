"""Parsing of `/pools/default/buckets/@query/stats` in `N1QLStats`."""

import os
from types import SimpleNamespace
from unittest import TestCase

from perfrunner.remote import api


class N1QLStatsTest(TestCase):
    @classmethod
    def setUpClass(cls):
        """Import the collector here, and undo its import-time writes to the shared remote env.

        See `test_kvstore_stats.McstatHistogramCollectorTest.setUpClass` for why.
        """
        env_before = vars(api.env).copy()
        cls.addClassCleanup(vars(api.env).update, env_before)
        cls.addClassCleanup(vars(api.env).clear)

        os.environ.setdefault("WORKER_TYPE", "local")

        from cbagent.collectors.n1ql_stats import N1QLStats

        cls.N1QLStats = N1QLStats

    def collector_for(self, samples: dict):
        collector = self.N1QLStats.__new__(self.N1QLStats)
        collector.cluster = "cluster-1"
        collector.reported = []
        collector.get_http = lambda path: {"op": {"samples": samples}}
        collector.update_metric_metadata = lambda *args, **kwargs: None
        collector.store = SimpleNamespace(
            append=lambda stats, **kwargs: collector.reported.append(stats)
        )
        return collector

    def stats_for(self, samples: dict) -> dict:
        return self.collector_for(samples)._get_n1ql_stats()

    def test_latest_sample_of_each_metric(self):
        stats = self.stats_for(
            {"query_requests": [1, 2, 3], "query/avg_req_time": [5, 7], "timestamp": [10, 20]}
        )
        self.assertEqual(stats, {"query_requests": 3, "query_avg_req_time": 7, "timestamp": 20})

    def test_cluster_without_query_service(self):
        self.assertEqual(self.stats_for({"timestamp": []}), {})

    def test_cluster_without_query_service_stores_nothing(self):
        collector = self.collector_for({"query_requests": [], "timestamp": []})

        collector.sample()

        self.assertEqual(collector.reported, [])
