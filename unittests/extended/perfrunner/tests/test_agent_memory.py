"""Agent Memory sizing ladder: how one step's k6 summary is scored against the SLO."""

import json
import os
import tempfile
from types import SimpleNamespace
from unittest import TestCase

# perfrunner.tests imports perfrunner.helpers.worker, which configures celery on import and
# refuses to load without a worker type. Importing does not connect to anything.
os.environ.setdefault("WORKER_TYPE", "local")

# Imported as a module: a bare AgentMemoryTest name would be collected by pytest
from perfrunner.tests import agent_memory  # noqa: E402


def score(passes: int, fails: int = 0, unavailable: int = 0, p95: float = 400.0) -> dict:
    summary = {
        "root_group": {"checks": [
            {"name": "ok (200/201)", "passes": passes, "fails": fails},
            {"name": "503 (queue full / pressure)", "passes": unavailable, "fails": 0},
        ]},
        "state": {"testRunDurationMs": 120000},
        "metrics": {"http_req_duration": {"values": {"p(95)": p95, "p(99)": p95 * 1.2}}},
    }
    test = SimpleNamespace(pam_settings=SimpleNamespace(max_error_rate=0.01, max_p95_ms=1000))
    with tempfile.TemporaryDirectory() as tmp:
        with open(os.path.join(tmp, "k6_summary.json"), "w") as file:
            json.dump(summary, file)
        return agent_memory.AgentMemoryTest._score_step(test, tmp, 5)


class ScoreStepTest(TestCase):
    def test_clean_step(self):
        step = score(passes=6000)
        self.assertTrue(step["clean"])
        self.assertEqual(step["ok_per_sec"], 50.0)
        self.assertEqual(step["shed_rate"], 0.0)

    def test_shedding_server_is_not_clean(self):
        # An unhealthy model: most requests get a fast 503, which keeps p95 low and leaves
        # the ok check with no failures
        step = score(passes=460, unavailable=15833, p95=37.0)
        self.assertEqual(step["error_rate"], 0.0)
        self.assertGreater(step["shed_rate"], 0.9)
        self.assertFalse(step["clean"])

    def test_occasional_shedding_stays_clean(self):
        step = score(passes=6000, unavailable=30)
        self.assertTrue(step["clean"])

    def test_slow_step_is_not_clean(self):
        self.assertFalse(score(passes=6000, p95=1200.0)["clean"])


def sweep_reseeds(failed_vus: set[int]) -> list[bool]:
    """Run one row over three levels and return the reseed flag each step ran with."""
    reseeds = []

    def score_step(local_dir: str, vus: int) -> dict:
        if vus in failed_vus:
            return {"vus": vus, "clean": False, "failed": True}
        return {"vus": vus, "clean": True}

    test = SimpleNamespace(
        pam_settings=SimpleNamespace(vu_levels=[5, 10, 25], stop_on_breach=False),
        ams_endpoint="https://ams.example",
        seeded=False,
        _driver_settings=lambda env, reseed: reseeds.append(reseed),
        _run_driver=lambda settings: None,
        collect_results=lambda local_dir: local_dir,
        _score_step=score_step,
    )
    agent_memory.AgentMemoryTest._sweep_row(test, "row", {})
    return reseeds


class SweepSeedingTest(TestCase):
    def test_seeds_only_the_first_step(self):
        self.assertEqual(sweep_reseeds(set()), [True, False, False])

    def test_reseeds_after_a_step_without_results(self):
        self.assertEqual(sweep_reseeds({5}), [True, True, False])


class RatedStepTest(TestCase):
    def test_highest_clean_step(self):
        steps = [
            {"vus": 5, "clean": True},
            {"vus": 10, "clean": True},
            {"vus": 25, "clean": False},
        ]
        self.assertEqual(agent_memory.AgentMemoryTest._rated_step(steps)["vus"], 10)

    def test_no_clean_step(self):
        steps = [{"vus": 5, "clean": False, "failed": True}]
        self.assertIsNone(agent_memory.AgentMemoryTest._rated_step(steps))
