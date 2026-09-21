"""Characterisation of the legacy MetricHelper ids and titles that the KPIs replace.

Delete the legacy-wrapper tests together with the legacy `rebalance_time`, `percentile_kv_latency`,
`avg_ops` and `max_ops` wrappers when their callers move to KPIs. The `KPI` tests stay.
"""

import os
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

os.environ.setdefault("WORKER_TYPE", "local")

from perfrunner.helpers.metrics import KPI, MetricHelper, TimeseriesWindow  # noqa: E402

WINDOWS = [
    TimeseriesWindow(0, 1, label="full"),
    TimeseriesWindow(0, 1, label="during:scale_up_4"),
]


def make_helper(stat_groups=(), clusters=1) -> MetricHelper:
    helper = object.__new__(MetricHelper)
    helper.test = SimpleNamespace(
        cbmonitor_clusters=list(range(clusters)), cbmonitor_snapshots=["snap"]
    )
    helper.test_config = SimpleNamespace(
        name="cfg",
        showfast=SimpleNamespace(title="Title, X", order_by="ob"),
        cluster=SimpleNamespace(mem_quota=100, initial_nodes=[4]),
        collection=SimpleNamespace(collection_stat_groups=list(stat_groups)),
        load_settings=SimpleNamespace(items=5),
        rebalance_settings=SimpleNamespace(nodes_after=[3]),
    )
    helper.cluster_spec = SimpleNamespace(capella_infrastructure=False)
    return helper


def fake_stats(avg_value, percentile_values):
    def stats(stat_fn, operation, collector, windows, stat_group="", cluster_idx=0):
        value = avg_value if stat_fn.__name__ == "calc_avg" else percentile_values
        return [(window, value) for window in windows]

    return stats


def ids_and_titles(metrics):
    return [(info["id"], info["title"]) for _, _, info in metrics]


class LegacyMetricIdTest(TestCase):
    def test_rebalance_time(self):
        value, snapshots, info = make_helper().rebalance_time(120)
        self.assertEqual((value, snapshots), (2.0, ["snap"]))
        self.assertEqual((info["id"], info["title"], info["chirality"]), ("cfg", "Title, X", -1))
        self.assertEqual(info["orderBy"], "004000000000000000005003ob")

    def test_kv_latency_without_stat_groups(self):
        helper = make_helper()
        with patch.object(helper, "_calculate_timeseries_stats", fake_stats(1.5, [2.5, 3.5])):
            pct = helper.percentile_kv_latency("get", percentiles=[50, 99.9], windows=WINDOWS)
        self.assertEqual(
            ids_and_titles(pct)[:3],
            [
                ("cfg_get_50th_full", "50th percentile GET (full) Title, X"),
                ("cfg_get_999th_full", "99.9th percentile GET (full) Title, X"),
                (
                    "cfg_get_50th_during:scale_up_4",
                    "50th percentile GET (during:scale_up_4) Title, X",
                ),
            ],
        )
        info = pct[1][2]
        self.assertEqual(
            {k: info[k] for k in ("operation", "percentile", "window", "statGroup", "chirality")},
            {
                "operation": "get",
                "percentile": 99.9,
                "window": "full",
                "statGroup": "",
                "chirality": -1,
            },
        )
        self.assertEqual([m[0] for m in pct[:2]], [2.5, 3.5])

    def test_kv_latency_with_stat_groups_and_clusters(self):
        helper = make_helper(("g1", "g2"), clusters=2)
        with patch.object(helper, "_calculate_timeseries_stats", fake_stats(1.5, [2.5, 3.5])):
            pct = helper.percentile_kv_latency(
                "set", percentiles=[99.9], windows=WINDOWS[:1], cluster_idx=1
            )
        self.assertEqual(
            ids_and_titles(pct)[0],
            (
                "cfg_set_g1_999th_full_cluster2",
                "99.9th percentile SET (g1) (full) (cluster 2) Title, X",
            ),
        )

    def test_avg_ops(self):
        helper = make_helper()
        with patch.object(helper, "_avg_ops", return_value=100):
            metrics = helper.avg_ops()
        self.assertEqual(ids_and_titles(metrics), [("cfg", "Title, X")])
        self.assertEqual(metrics[0][2]["chirality"], 0)

        helper = make_helper(("g1", "g2"), clusters=2)
        with patch.object(helper, "_avg_ops", return_value=100):
            metrics = helper.avg_ops(cluster_idx=1)
        self.assertEqual(
            ids_and_titles(metrics),
            [
                ("cfg_cluster2", "Average Throughput (ops/sec), Title, X (cluster 2)"),
                (
                    "cfg_g1_cluster2",
                    "Average Throughput (ops/sec) per collection (g1), Title, X (cluster 2)",
                ),
                (
                    "cfg_g2_cluster2",
                    "Average Throughput (ops/sec) per collection (g2), Title, X (cluster 2)",
                ),
            ],
        )

    def test_max_ops(self):
        helper = make_helper()
        with patch.object(helper, "_max_ops", return_value=50):
            metrics = helper.max_ops(percentiles=[90, 99.9])
        # The doubled underscore and the blank title suffix are legacy quirks.
        self.assertEqual(
            ids_and_titles(metrics),
            [
                ("cfg__90th", "90th percentile  Title, X"),
                ("cfg__999th", "99.9th percentile  Title, X"),
            ],
        )

        helper = make_helper(("g1",), clusters=2)
        with patch.object(helper, "_max_ops", return_value=50):
            metrics = helper.max_ops(percentiles=[90], cluster_idx=1)
        self.assertEqual(
            ids_and_titles(metrics),
            [("cfg__g1_90th_cluster2", "90th percentile _g1 (cluster 2) Title, X")],
        )
        self.assertEqual(metrics[0][2]["statGroup"], "g1")


class KPITest(TestCase):
    def test_key_must_be_non_empty_and_use_allowed_characters(self):
        KPI(key=("kv_latency", "get", "999th", "during", "scale_up-4"), value=1, title="t")
        for key in [(), ("",), ("a.b",), ("a b",), ("a:b",)]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                KPI(key=key, value=1, title="t")


class KPITitleTest(TestCase):
    def info(self, helper, kpi, *args):
        return helper.kpi_metric_info(kpi, *args)

    def test_the_title_is_kpi_then_scope_then_test(self):
        helper = make_helper()
        kpi = KPI(("k",), 1, "KPI")
        self.assertEqual(self.info(helper, kpi, "seg")["title"], "KPI, seg, Title, X")
        self.assertEqual(
            self.info(helper, kpi, "seg", "Seg title")["title"], "KPI, Seg title, Title, X"
        )
        self.assertEqual(self.info(helper, kpi, None)["title"], "KPI, Title, X")

        kpi = KPI(("k",), 1, "KPI", scope_title="Window")
        self.assertEqual(
            self.info(helper, kpi, "seg", "Seg title")["title"], "KPI, Window, Title, X"
        )

    def test_a_reporter_title_replaces_the_showfast_title_and_is_provider_formatted(self):
        helper = make_helper()
        helper.cluster_spec = SimpleNamespace(capella_infrastructure=True, capella_backend="aws")
        helper.test_config.showfast.title = "Test on {provider}"
        kpi = KPI(("k",), 1, "KPI")
        self.assertEqual(self.info(helper, kpi, "s")["title"], "KPI, s, Test on AWS")
        self.assertEqual(
            self.info(helper, kpi, "s", None, "Mine on {provider}")["title"], "KPI, s, Mine on AWS"
        )

    def test_kv_latency_and_throughput_kpis_describe_themselves(self):
        helper = make_helper(("g1",))
        window = TimeseriesWindow(0, 1, label="before:up", title="before scale-up")
        with patch.object(helper, "_calculate_timeseries_stats", fake_stats(1.5, [2.5])):
            (kpi,) = helper.percentile_kv_latency_kpis("get", [99], windows=[window])
        info = self.info(helper, kpi, "seg", "Seg title")
        self.assertEqual(
            info["title"], "99th percentile GET latency (ms) (g1), before scale-up, Title, X"
        )
        with patch.object(helper, "_avg_ops", return_value=1), patch.object(
            helper, "_max_ops", return_value=2
        ):
            avg, max_ = helper.avg_ops_kpis()[0], helper.max_ops_kpis(percentiles=[90])[0]
        self.assertEqual(avg.title, "Avg Throughput (ops/sec)")
        self.assertEqual(max_.title, "90th percentile Throughput (ops/sec) (g1)")


class KPICoreTest(TestCase):
    def test_kpi_cores_build_scoped_ids(self):
        helper = make_helper(("g1",), clusters=2)

        def info_id(kpi, scope="seg"):
            return helper.kpi_metric_info(kpi, scope)["id"]

        with patch.object(helper, "_calculate_timeseries_stats", fake_stats(1.5, [2.5, 3.5])):
            avg = helper.avg_kv_latency_kpis("get", windows=WINDOWS, cluster_idx=1)
            pct = helper.percentile_kv_latency_kpis("get", [50, 99.9], windows=WINDOWS[:1])
        self.assertEqual(
            [info_id(k) for k in avg],
            [
                "cfg_seg_kv_latency_get_g1_avg_full_cluster2",
                "cfg_seg_kv_latency_get_g1_avg_during_scale_up_4_cluster2",
            ],
        )
        self.assertEqual(pct[1].key, ("kv_latency", "get", "g1", "999th", "full", "cluster1"))
        info = helper.kpi_metric_info(avg[1], "seg")
        self.assertEqual(
            info["title"], "Average GET latency (ms) (g1) (cluster 2), seg, Title, X"
        )
        self.assertEqual(
            (info["window"], info["statGroup"], info["chirality"]),
            ("during:scale_up_4", "g1", -1),
        )

        kpi = helper.rebalance_time_kpi(120)
        info = helper.kpi_metric_info(kpi, None)
        self.assertEqual(
            (kpi.value, info["id"], info["title"]),
            (2.0, "cfg_rebalance_time", "Rebalance time (min), Title, X"),
        )
        self.assertEqual(info["orderBy"], "ob")

        helper.cluster_spec = SimpleNamespace(capella_infrastructure=True, capella_backend="aws")
        self.assertEqual(
            helper.kpi_metric_info(helper.rebalance_time_kpi(120), None)["title"],
            "Scaling time (min), Title, X",
        )

        with patch.object(helper, "_avg_ops", return_value=100):
            self.assertEqual(
                [info_id(k) for k in helper.avg_ops_kpis(cluster_idx=1)],
                ["cfg_seg_avg_ops_cluster2", "cfg_seg_avg_ops_g1_cluster2"],
            )
        with patch.object(helper, "_max_ops", return_value=50):
            self.assertEqual(
                [info_id(k) for k in helper.max_ops_kpis(percentiles=[99.9])],
                ["cfg_seg_max_ops_g1_999th_cluster1"],
            )
