"""`get_settled_storage_bytes` settle loop; extended because importing analytics.py needs celery."""

import json
import os
import tempfile
import time
from unittest import TestCase, mock

os.environ.setdefault("WORKER_TYPE", "local")

import numpy as np  # noqa: E402

from perfrunner.helpers.metrics import per_query_recall  # noqa: E402
from perfrunner.settings import ColumnarVectorSettings, TestConfig  # noqa: E402
from perfrunner.tests.analytics import ColumnarVectorSearchTest, VectorIndexDef  # noqa: E402


class SettledStorageTest(TestCase):
    def _test(self, sizes, pending_ok=True):
        class Stub(ColumnarVectorSearchTest):
            analytics_nodes = ["n1"]

        test = object.__new__(Stub)
        test.monitor = mock.Mock()
        test.monitor.monitor_cbas_pending_ops.return_value = pending_ok
        test.get_columnar_storage_bytes = mock.Mock(side_effect=sizes)
        return test

    def test_waits_for_identical_reads(self):
        test = self._test([10, 20, 30, 30, 30, 99])
        with mock.patch("perfrunner.tests.analytics.time.sleep"):
            self.assertEqual(test.get_settled_storage_bytes("x"), 30)
        self.assertEqual(test.get_columnar_storage_bytes.call_count, 5)

    def test_timeout_returns_last_reading(self):
        test = self._test(list(range(1, 100)))
        clock = iter(range(0, 100000, 1000))
        with (
            mock.patch("perfrunner.tests.analytics.time.sleep"),
            mock.patch("perfrunner.tests.analytics.time.time", side_effect=lambda: next(clock)),
        ):
            size = test.get_settled_storage_bytes("x")
        self.assertLess(test.get_columnar_storage_bytes.call_count, 10)
        self.assertEqual(size, test.get_columnar_storage_bytes.call_count)

    def test_unavailable_storage(self):
        test = self._test([None])
        self.assertIsNone(test.get_settled_storage_bytes("x"))


class VectorIndexClusteringOptionTest(TestCase):

    def _with_clause(self, **kwargs) -> dict:
        index = VectorIndexDef(
            name="ix",
            collection="c",
            vector_field="emb",
            dimension=384,
            similarity="cosine",
            train_list_fraction=0.1,
            **kwargs,
        )
        return json.loads(index.create_statement().split(" WITH ", 1)[1])

    def test_train_list_fraction_by_default(self):
        self.assertEqual(self._with_clause()["train_list_fraction"], 0.1)
        self.assertNotIn("num_clusters", self._with_clause())

    def test_num_clusters_replaces_train_list_fraction(self):
        opts = self._with_clause(num_clusters=5000)
        self.assertEqual(opts["num_clusters"], 5000)
        self.assertNotIn("train_list_fraction", opts)

    def test_sweep_variant_may_set_either(self):
        variants = ColumnarVectorSettings._parse_index_param_variants(
            "num_clusters=5000 | train_list_fraction=0.5"
        )
        self.assertEqual(
            [params for _, params in variants],
            [{"num_clusters": 5000}, {"train_list_fraction": 0.5}],
        )

    def test_sweep_variant_setting_both_is_rejected(self):
        with self.assertRaises(ValueError):
            ColumnarVectorSettings._parse_index_param_variants(
                "num_clusters=5000,train_list_fraction=0.5"
            )


class QueryPhaseStatsTest(TestCase):

    def test_query_profile_config_enables_it(self):
        from perfrunner.settings import TestConfig

        for name, expected in (("query_profile_1n", True), ("filtered_1n", False)):
            tc = TestConfig()
            tc.parse(f"tests/cloud/analytics/vector_search_amazon_100M_columnar_{name}.test", [])
            self.assertIs(tc.columnar_vector_settings.query_phase_stats, expected)


class AnnQueryFailFastTest(TestCase):

    N = 60

    def _test(self, side_effect):
        class Stub(ColumnarVectorSearchTest):
            analytics_nodes = ["n1"]
            analytics_node = "n1"
            vector_settings = mock.Mock(scenario_budget_s=3600)

        test = object.__new__(Stub)
        test._build_ann_query = mock.Mock(return_value="SELECT 1")
        test.capture_query_plan = mock.Mock()
        test._extract_doc_ids = mock.Mock(return_value=[])
        effects = iter(side_effect) if isinstance(side_effect, list) else None

        def slow_query(*_):
            time.sleep(0.01)
            effect = next(effects) if effects is not None else side_effect
            if isinstance(effect, BaseException):
                raise effect
            return effect

        test._run_single_query = mock.Mock(side_effect=slow_query)
        return test

    def _run(self, test):
        return test.run_ann_queries([[0.0]] * self.N, 0.1, concurrency=1)

    def test_all_failing_scenario_is_abandoned(self):
        test = self._test(RuntimeError("HTTP 500: 25000 Internal error"))
        _, _, _, completed, _ = self._run(test)
        self.assertEqual(completed, [])
        self.assertLessEqual(
            test._run_single_query.call_count, ColumnarVectorSearchTest.FAIL_FAST_ERRORS + 2
        )

    def test_failures_after_a_success_do_not_abandon(self):
        ok = ([], 1.0, 1.0, None, None)
        effects = [ok] + [RuntimeError("transient")] * 15 + [ok] * (self.N - 16)
        test = self._test(effects)
        _, _, _, completed, _ = self._run(test)
        self.assertEqual(len(completed), self.N - 15)
        self.assertEqual(test._run_single_query.call_count, self.N)

    def test_worker_system_exit_does_not_wait_for_the_queue(self):
        test = self._test(SystemExit(1))
        with self.assertRaises(SystemExit):
            self._run(test)
        self.assertLess(test._run_single_query.call_count, 5)

    def test_single_query_reports_the_server_error(self):
        class Stub(ColumnarVectorSearchTest):
            analytics_node = "n1"
            vector_settings = mock.Mock(query_timeout="300s", query_timeout_s=300.0)

        test = object.__new__(Stub)
        resp = mock.Mock(ok=False, status_code=500)
        resp.json.return_value = {"errors": [{"code": 25000, "msg": "Internal error"}]}
        test.exec_analytics_statement = mock.Mock(return_value=resp)
        with self.assertRaisesRegex(RuntimeError, "HTTP 500: 25000 Internal error"):
            test._run_single_query("SELECT 1")
        self.assertIs(test.exec_analytics_statement.call_args.kwargs["with_retry"], False)
        self.assertEqual(
            test.exec_analytics_statement.call_args.kwargs["request_timeout"],
            300 + ColumnarVectorSearchTest.CLIENT_TIMEOUT_GRACE_S,
        )


class PredicateSelectivityTest(TestCase):

    def _check(self, want: int, actual: int):
        class Stub(ColumnarVectorSearchTest):
            analytics_node = "n1"
            vector_collection = "reviews"
            filtered_predicates = {"p": "r.rating = 6"}

        with tempfile.TemporaryDirectory() as tmp:
            with open(f"{tmp}/selectivity.json", "w") as f:
                json.dump({"predicates": {"p": {"count": want}}}, f)
            test = object.__new__(Stub)
            test.vector_settings = mock.Mock()
            test.GROUND_TRUTH_DIR = tmp
            resp = mock.Mock()
            resp.json.return_value = {"results": [actual]}
            test.exec_analytics_statement = mock.Mock(return_value=resp)
            with mock.patch("perfrunner.tests.analytics.logger") as log:
                test.assert_predicate_selectivity()
        return log.interrupt

    def test_rows_selected_by_a_zero_row_mask_fail(self):
        self._check(want=0, actual=42).assert_called_once()

    def test_zero_rows_for_a_zero_row_mask_pass(self):
        self._check(want=0, actual=0).assert_not_called()

    def test_matching_count_passes(self):
        self._check(want=1000, actual=1000).assert_not_called()

    def test_count_outside_tolerance_fails(self):
        self._check(want=1000, actual=1100).assert_called_once()


class AnalyticsRequestTimeoutTest(TestCase):

    def _exec(self, **kwargs):
        test = object.__new__(ColumnarVectorSearchTest)
        test.rest = mock.Mock()
        test.rest._get_api_url.return_value = "http://n1:8095/analytics/service"
        test.long_query_session = mock.Mock(return_value="session")
        test.exec_analytics_statement("n1", "SELECT 1", with_retry=False, **kwargs)
        return test.rest._session_post.call_args.kwargs

    def test_timeout_is_forwarded(self):
        self.assertEqual(self._exec(request_timeout=360)["timeout"], 360)

    def test_no_timeout_by_default(self):
        self.assertNotIn("timeout", self._exec())

    def test_server_elapsed_ms(self):
        elapsed = ColumnarVectorSearchTest._server_elapsed_ms
        self.assertAlmostEqual(elapsed({"metrics": {"elapsedTime": "40.5ms"}}), 40.5)
        self.assertAlmostEqual(elapsed({"metrics": {"elapsedTime": "1.5s"}}), 1_500)
        self.assertIsNone(elapsed({"metrics": {}}))
        self.assertIsNone(elapsed({}))


class KpiIdTest(TestCase):

    def _suffix(self, variant, *parts):
        test = object.__new__(ColumnarVectorSearchTest)
        test._metric_id_suffix = variant
        return test._kpi_suffix(*parts)

    def test_default_scenario_keeps_the_unsuffixed_id(self):
        self.assertIsNone(self._suffix(None, None, None))

    def test_swept_dimensions_join_the_id(self):
        self.assertEqual(self._suffix(None, "unfiltered_medium", "probe0.4"),
                         "unfiltered_medium_probe04")
        self.assertEqual(self._suffix("epsilon=0.5,cross_pollination_m=8", None),
                         "epsilon05_cross_pollination_m8")

    def test_recall_at_swept_k(self):
        truth = np.arange(200).reshape(2, 100)
        perfect_top10 = [list(range(10)), list(range(100, 110))]
        self.assertEqual(list(per_query_recall(perfect_top10, truth, 10)), [1.0, 1.0])
        self.assertEqual(list(per_query_recall(perfect_top10, truth, 100)), [0.1, 0.1])


class ScanSweepConfigTest(TestCase):

    def test_sweep_values_are_scan_test_configs(self):
        sweep_config = TestConfig()
        sweep_config.parse("tests/analytics/sql_suites_4n.test")
        for test_name in sweep_config.sweep_settings.values:
            path = f"tests/analytics/{test_name}.test"
            self.assertTrue(os.path.isfile(path), path)
            suite_config = TestConfig()
            suite_config.parse(path)
            self.assertTrue(suite_config.config.has_option("access", "sql_suite"), path)
