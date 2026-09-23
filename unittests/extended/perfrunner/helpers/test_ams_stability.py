"""Agent Memory latency-stability grading from k6 samples."""

import csv
import gzip
import os
import tempfile
from unittest import TestCase

from perfrunner.helpers.ams_stability import p99, read_samples, reliability, stability


def steady(start: int, secs: int, ms: float, per_sec: int = 2) -> list[tuple[float, float]]:
    return [(float(start + s), ms) for s in range(secs) for _ in range(per_sec)]


class StabilityTest(TestCase):
    def test_p99_nearest_rank(self):
        self.assertEqual(p99(list(range(1, 101))), 99)
        self.assertEqual(p99([5.0]), 5.0)

    def test_steady_load_passes(self):
        result = stability(steady(0, 5400, 100.0))
        self.assertTrue(result["passed"])
        self.assertAlmostEqual(result["max_ratio"], 1.0)
        self.assertGreater(result["evaluations"], 0)

    def test_spike_fails(self):
        samples = steady(0, 4800, 100.0)
        # Five minutes at 5x latency after the first hour
        samples += steady(4800, 300, 500.0)
        result = stability(samples)
        self.assertFalse(result["passed"])
        self.assertGreater(result["max_ratio"], 2.0)

    def test_short_run_is_not_graded(self):
        result = stability(steady(0, 1800, 100.0))
        self.assertIsNone(result["passed"])
        self.assertEqual(result["evaluations"], 0)

    def test_sparse_windows_are_skipped(self):
        # One request every 30 s: 10 per 5-minute window, below the 20-request gate
        samples = [(float(t), 100.0) for t in range(0, 5400, 30)]
        result = stability(samples)
        self.assertIsNone(result["passed"])
        self.assertGreater(result["skipped"], 0)

    def test_read_samples_filters_op_and_failures(self):
        header = ["metric_name", "timestamp", "metric_value", "expected_response", "extra_tags"]
        rows = [
            ["http_req_duration", "10", "12.5", "true", "stage=vu0005&op=read"],
            ["http_req_duration", "11", "40.0", "true", "op=write&stage=vu0005"],
            ["http_req_duration", "12", "99.0", "false", "op=read"],
            ["http_reqs", "12", "1", "true", "op=read"],
        ]
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "k6_raw.csv.gz")
            with gzip.open(path, "wt", newline="") as file:
                writer = csv.writer(file)
                writer.writerow(header)
                writer.writerows(rows)
            self.assertEqual(list(read_samples(path, "read")), [(10.0, 12.5)])


class ReliabilityTest(TestCase):
    def test_clean_run_passes(self):
        outcomes = [(float(t), False) for t in range(1200) for _ in range(5)]
        result = reliability(outcomes)
        self.assertTrue(result["passed"])
        self.assertEqual(result["worst_rate"], 0.0)

    def test_burst_of_failures_fails(self):
        outcomes = [(float(t), False) for t in range(1200) for _ in range(5)]
        # 50 failures in one minute: 50 / ~1550 requests in its 5-minute window, above 2%
        outcomes += [(600.0 + i / 50, True) for i in range(50)]
        result = reliability(outcomes)
        self.assertFalse(result["passed"])
        self.assertGreater(result["worst_rate"], 0.02)

    def test_few_failures_are_gated(self):
        # 5 failures among 20 requests is 25%, but under the 10-failure gate
        outcomes = [(float(t), t % 4 == 0) for t in range(0, 600, 30)]
        result = reliability(outcomes)
        self.assertTrue(result["passed"])
        self.assertEqual(result["gated"], 0)
