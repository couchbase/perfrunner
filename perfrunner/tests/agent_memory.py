import copy
import json
import os
import shutil
import time
from functools import partial
from typing import Callable, Optional

import requests

from logger import logger
from perfrunner.helpers import ams_stability, local
from perfrunner.helpers.cbmonitor import with_stats
from perfrunner.helpers.misc import pretty_dict
from perfrunner.helpers.worker import perf_agentmemory_task
from perfrunner.metrics.promagent import PrometheusAgent
from perfrunner.settings import (
    CONFIG_MANAGER_HOST,
    AgentMemoryTargetSettings,
    ClusterSpec,
    PerfAgentMemorySettings,
    TestConfig,
)
from perfrunner.tests import PerfTest
from perfrunner.utils.terraform import ControlPlaneManager

RESULTS_DIR = "ams_results"
# k6's own --summary-export; the driver's k6_summary.json is a different shape
NATIVE_SUMMARY = "k6_summary_native.json"


class AgentMemoryTest(PerfTest):
    """Drive perf-agentmemory scenarios against a Capella-managed AMS deployment.

    The AMS endpoint comes from the [agent_memory] section the deployer wrote back
    into the cluster spec; the per-tier bearer tokens come from the creds file the
    deployer populated at API-key creation time.
    """

    COLLECTORS = {
        "agentmemory_stats": True,
        "agentmemory_capella_metrics": True,
        "capella_cp_metrics": True,
    }

    def __init__(self, cluster_spec: ClusterSpec, test_config: TestConfig, verbose: bool):
        super().__init__(cluster_spec, test_config, verbose)
        self.pam_settings = self.test_config.perf_agentmemory_settings

        ams_spec = self.cluster_spec.infrastructure_agent_memory
        self.ams_endpoint = ams_spec.get("endpoint", "")
        if not self.ams_endpoint:
            logger.interrupt("No AMS endpoint recorded in the cluster spec [agent_memory] section")
        # The deployment shape is owned by the cluster spec and labels every metric
        self.ams_label = (
            f"{ams_spec.get('instance_type', 'small')}_n{ams_spec.get('instance_capacity', '1')}"
        )

        rw_key = ControlPlaneManager.get_ams_api_key("ams_rw")
        admin_key = ControlPlaneManager.get_ams_api_key("ams_admin")
        if not rw_key.get("secret"):
            logger.interrupt("No ams_rw API key found in the creds file")

        # Read by the agentmemory_stats collector, which is forked at phase start
        self.ams_id = ams_spec.get("ams_id", "")
        self.ams_stats_token = rw_key.get("secret", "")
        self.ams_tls_verify = not self.pam_settings.tls_skip_verify

        first_bucket = self.test_config.buckets[0] if self.test_config.buckets else ""
        self.target_iterator = [
            AgentMemoryTargetSettings(
                host="",
                bucket=first_bucket,
                endpoint=self.ams_endpoint,
                auth_token=rw_key.get("secret", ""),
                auth_token_admin=admin_key.get("secret", ""),
            )
        ]

    def download_perf_agentmemory(self):
        """Clone the driver locally and, with remote workers, deploy it to the clients."""
        local.clone_perf_agentmemory(repo=self.pam_settings.repo, branch=self.pam_settings.branch)

        if not self.worker_manager.is_remote:
            return

        # Celery's cwd on a client is WORKER_HOME/perfrunner
        self.pam_settings.driver_dir = os.path.join("..", local.PERF_AGENTMEMORY_DIR)
        self.worker_manager.remote.clean_perf_agentmemory_clients()
        local.copy_perf_agentmemory_to_remote(
            hosts=self.cluster_spec.workers,
            user=self.cluster_spec.ssh_credentials[0],
            password=self.cluster_spec.ssh_credentials[1],
            worker_home=self.worker_manager.WORKER_HOME,
        )
        self.worker_manager.remote.update_pyenv_and_install_python(
            py_version=self.worker_manager.remote.PERF_AGENTMEMORY_PYTHON
        )
        self.worker_manager.remote.build_perf_agentmemory_on_clients(
            worker_home=self.worker_manager.WORKER_HOME
        )

    def _driver_settings(self, env: dict, reseed: bool) -> PerfAgentMemorySettings:
        """Per-run copy of the driver settings: extra env, reseed flag, remote-write target."""
        settings = copy.copy(self.pam_settings)
        settings.driver_env = {**self.pam_settings.driver_env, **env}
        settings.reseed = reseed
        if self.collector_agent and self.collector_agent.snapshot_id:
            settings.prom_rw_url = f"http://{CONFIG_MANAGER_HOST}/vmagent/api/v1/write"
            settings.prom_rw_job = self.collector_agent.snapshot_id
        return settings

    def _run_driver(self, settings: PerfAgentMemorySettings):
        if self.worker_manager.is_remote:
            # Celery may pick any client and results are fetched from all of them, so only
            # the client that runs this step may hold a results/latest
            self.worker_manager.remote.clean_perf_agentmemory_results(
                worker_home=self.worker_manager.WORKER_HOME
            )
        phase = self.generic_phase(
            phase_name="perf_agentmemory",
            default_settings=settings,
            default_mixed_settings=None,
            task=perf_agentmemory_task,
        )
        self.worker_manager.run_fg_phases(phase)

    @with_stats
    def run_perf_agentmemory(self):
        logger.info(
            f"Running perf-agentmemory scenario {self.pam_settings.scenario} "
            f"against {self.ams_endpoint}"
        )
        self._run_driver(self._driver_settings({}, self.pam_settings.reseed))

    def _stats_phase(self, name: str, fn: Callable):
        """Run ``fn`` as one cbmonitor2 phase called ``name``.

        ``with_stats`` names a phase after the decorated method, and a ladder wants
        one per row so each row's window is marked in the snapshot.
        """
        agent = self.collector_agent
        if not isinstance(agent, PrometheusAgent):
            return fn()
        agent.set_phase(name)
        agent.add_custom_collectors(self)
        with agent:
            return fn()

    def run_sizing_ladder(self):
        """Run every row over vu_levels, one phase per row."""
        settings = self.pam_settings
        self.ladder = {}
        # Seed the corpus once and reuse it across rows and steps: reseeding per step would
        # add seeding time and cold-index latency to every measurement
        self.seeded = not settings.reseed
        rows = settings.rows or {settings.scenario: {}}
        for index, (row, row_env) in enumerate(rows.items()):
            if index:
                self._wait_for_queue_drain()
            sweep = partial(self._sweep_row, row, row_env)
            self.ladder[row] = self._stats_phase(row, sweep)

    def _wait_for_queue_drain(self):
        """Wait for the server's extraction queue to empty before the next row.

        Writes are acknowledged before extraction runs, so a row near its ceiling can
        leave a backlog (thousands of blocks for summary every 10 turns) that keeps
        loading the cluster through the next row's first steps.
        """
        timeout_secs = self.pam_settings.drain_timeout_mins * 60
        url = f"{self.ams_endpoint.rstrip('/')}/health/async-batch-processor-stats"
        headers = {"Authorization": f"Bearer {self.ams_stats_token}"}
        t0 = time.time()
        while time.time() - t0 < timeout_secs:
            try:
                resp = requests.get(url, headers=headers, timeout=10, verify=self.ams_tls_verify)
                queue = resp.json().get("queue") or {}
            except (requests.RequestException, ValueError) as e:
                logger.warning(f"Extraction queue stats unavailable: {e}")
                queue = {}
            size, processing = queue.get("size"), queue.get("processing")
            if size == 0 and processing == 0:
                logger.info(f"Extraction queue drained in {time.time() - t0:.0f}s")
                return
            logger.info(f"Waiting for the extraction queue: size={size}, processing={processing}")
            time.sleep(15)
        logger.warning(
            f"Extraction queue not drained after {timeout_secs / 60:.0f} mins, "
            "starting the next row anyway"
        )

    def _sweep_row(self, row: str, row_env: dict) -> list[dict]:
        steps = []
        for vus in self.pam_settings.vu_levels:
            logger.info(f"Sizing {row}: {vus} VUs against {self.ams_endpoint}")
            env = {**row_env, "STEP_VUS": str(vus)}
            self._run_driver(self._driver_settings(env, reseed=not self.seeded))
            local_dir = self.collect_results(os.path.join(RESULTS_DIR, row, f"vu{vus:04d}"))
            step = self._score_step(local_dir, vus)
            # A step that produced no results may have died before seeding
            self.seeded = self.seeded or not step.get("failed")
            steps.append(step)
            logger.info(f"Sizing {row} at {vus} VUs: {pretty_dict(step)}")
            if not step["clean"] and self.pam_settings.stop_on_breach:
                break
        return steps

    def _score_step(self, local_dir: str, vus: int) -> dict:
        """Score one step the way the driver's scrape/find_breakpoint.py does.

        The error rate counts only failures of the "ok (200/201)" check: 429s and 503s
        are deliberate shedding and have checks of their own. Shedding is still load the
        server refused, so a step that sheds more than ``max_error_rate`` of its requests
        is not clean either. Throughput is ok responses per second over the step.
        """
        path = os.path.join(local_dir, "k6_summary.json")
        if not os.path.exists(path):
            logger.error(f"No k6 summary for {vus} VUs in {local_dir} - the driver failed")
            return {"vus": vus, "clean": False, "failed": True}
        with open(path) as file:
            summary = json.load(file)

        checks = {c.get("name"): c for c in (summary.get("root_group") or {}).get("checks") or []}
        ok = checks.get("ok (200/201)", {})
        passes, fails = ok.get("passes", 0), ok.get("fails", 0)
        duration_s = ((summary.get("state") or {}).get("testRunDurationMs") or 0) / 1000
        metrics = summary.get("metrics", {})
        values = (metrics.get("http_req_duration") or {}).get("values") or {}
        step = {
            "vus": vus,
            "ok_per_sec": passes / duration_s if duration_s else 0.0,
            "error_rate": fails / (passes + fails) if passes + fails else 0.0,
            "p95_ms": values.get("p(95)"),
            "p99_ms": values.get("p(99)"),
            "rate_limited": checks.get("rate limited", {}).get("passes", 0),
            "unavailable": checks.get("503 (queue full / pressure)", {}).get("passes", 0),
        }
        shed = step["rate_limited"] + step["unavailable"]
        step["shed_rate"] = shed / (passes + fails + shed) if passes + fails + shed else 0.0
        # Per operation (read = search, write = add_memory), where the scenario exposes the
        # sub-metrics: the PRD grades search P99 on its own, not mixed with writes
        for op, name in (("read", "search"), ("write", "add")):
            latency = (metrics.get(f"http_req_duration{{op:{op}}}") or {}).get("values") or {}
            failed = (metrics.get(f"http_req_failed{{op:{op}}}") or {}).get("values") or {}
            step[f"{name}_p95_ms"] = latency.get("p(95)")
            step[f"{name}_p99_ms"] = latency.get("p(99)")
            step[f"{name}_error_rate"] = failed.get("rate")
        step["clean"] = bool(
            passes
            and step["error_rate"] <= self.pam_settings.max_error_rate
            and step["shed_rate"] <= self.pam_settings.max_error_rate
            and step["p95_ms"] is not None
            and step["p95_ms"] <= self.pam_settings.max_p95_ms
        )
        return step

    def collect_results(self, local_dir: str) -> str:
        """Bring the latest driver run's files into ``local_dir``, emptied first."""
        shutil.rmtree(local_dir, ignore_errors=True)
        os.makedirs(local_dir)

        if self.worker_manager.is_remote:
            # Celery round-robins tasks, so try every client
            for host in self.cluster_spec.workers:
                self.worker_manager.remote.get_perf_agentmemory_result_files(
                    host=host,
                    worker_home=self.worker_manager.WORKER_HOME,
                    local_path=local_dir,
                )
        else:
            src = os.path.join(local.PERF_AGENTMEMORY_DIR, "results", "latest")
            if os.path.isdir(src):
                for name in os.listdir(src):
                    path = os.path.join(src, name)
                    if os.path.isfile(path):
                        shutil.copy(path, local_dir)
        return local_dir

    @staticmethod
    def _k6_kpis(summary: dict) -> dict:
        """Extract successful-request throughput and latency, and the error rate."""
        metrics = summary.get("metrics", {})
        kpis = {}
        error_rate = metrics.get("http_req_failed", {}).get("value")
        if error_rate is not None:
            kpis["error_rate"] = error_rate
        if rate := metrics.get("http_reqs", {}).get("rate"):
            kpis["throughput_rps"] = rate * (1 - (error_rate or 0))
        duration = metrics.get("http_req_duration{expected_response:true}") or metrics.get(
            "http_req_duration", {}
        )
        for percentile in ("p(95)", "p(99)"):
            if (value := duration.get(percentile)) is not None:
                kpis[percentile] = value
        return kpis

    def _report_kpi(self):
        if self.pam_settings.vu_levels:
            self._report_ladder()
        else:
            self._report_single()

    @property
    def single_label(self) -> str:
        return f"{self.pam_settings.scenario}_{self.ams_label}"

    def _report_single(self):
        label = self.single_label
        path = os.path.join(self.results_dir, NATIVE_SUMMARY)
        with open(path) as file:
            kpis = self._k6_kpis(json.load(file))
        logger.info(f"KPIs from {path}: {pretty_dict(kpis)}")

        if throughput := kpis.get("throughput_rps"):
            self.reporter.post(*self.metrics.ams_throughput(label, throughput))
        if (p95 := kpis.get("p(95)")) is not None:
            self.reporter.post(*self.metrics.ams_latency(label, "p95", p95))
        if (error_rate := kpis.get("error_rate")) is not None:
            self.reporter.post(*self.metrics.ams_error_rate(label, error_rate))

        # Search on its own, when the scenario exposes the per-operation sub-metrics
        driver_summary = os.path.join(self.results_dir, "k6_summary.json")
        if os.path.exists(driver_summary):
            with open(driver_summary) as file:
                metrics = json.load(file).get("metrics", {})
            search = (metrics.get("http_req_duration{op:read}") or {}).get("values") or {}
            if (search_p99 := search.get("p(99)")) is not None:
                logger.info(f"Search p99 over the run: {search_p99:.0f} ms")
                self.reporter.post(*self.metrics.ams_latency(label, "search p99", search_p99))

        self._report_stability(label, self.results_dir)

    def _report_stability(self, label: str, local_dir: str):
        """Grade the latency-stability KPI for search from k6's per-sample output.

        Only a run with ``K6_RAW_OUT=true`` in driver_env and over an hour of steady
        load produces a result; anything shorter is logged as not graded.
        """
        path = os.path.join(local_dir, "k6_raw.csv.gz")
        if not os.path.exists(path):
            return

        # Reliability: every 5-minute window at <= 2% errors, gated at 10 failures
        errors = ams_stability.reliability(ams_stability.read_outcomes(path))
        logger.info(f"Reliability over 5-minute windows: {pretty_dict(errors)}")
        if errors["worst_rate"] is not None:
            self.reporter.post(
                *self.metrics.ams_error_rate(f"{label}_worst_5min", errors["worst_rate"])
            )

        result = ams_stability.stability(ams_stability.read_samples(path, "read"))
        logger.info(f"Search latency stability: {pretty_dict(result)}")
        if result["passed"] is None:
            logger.warning("Search latency stability not graded: under an hour of samples")
            return
        self.reporter.post(*self.metrics.ams_latency_stability(label, result["max_ratio"]))

    @staticmethod
    def _rated_step(steps: list[dict]) -> Optional[dict]:
        """Return the highest-VU step within the SLO, or None."""
        clean = [s for s in steps if s["clean"]]
        return max(clean, key=lambda s: s["vus"]) if clean else None

    def _write_sizing_summary(self):
        """Write the per-step table to ams_results/sizing_summary.md."""
        settings = self.pam_settings
        lines = [
            f"# Sizing, {self.ams_label} (SLO: error rate <= {settings.max_error_rate:.0%}, "
            f"p95 <= {settings.max_p95_ms:.0f} ms)",
            "",
            "| Row | VUs | ok req/s | p95 ms | p99 ms | Search p99 ms | Add p99 ms | Error rate "
            "| 429s | 503s | Within SLO |",
            "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |",
        ]
        for row, steps in self.ladder.items():
            for s in steps:
                if s.get("failed"):
                    lines.append(f"| {row} | {s['vus']} | driver failed | | | | | | | | no |")
                    continue

                def ms(key: str) -> str:
                    return f"{s[key]:.0f}" if s.get(key) is not None else ""

                lines.append(
                    f"| {row} | {s['vus']} | {s['ok_per_sec']:.2f} "
                    f"| {ms('p95_ms')} | {ms('p99_ms')} "
                    f"| {ms('search_p99_ms')} | {ms('add_p99_ms')} "
                    f"| {s['error_rate']:.2%} | {s['rate_limited']} | {s['unavailable']} "
                    f"| {'yes' if s['clean'] else 'no'} |"
                )
            if rated := self._rated_step(steps):
                logger.info(
                    f"Sizing {row}: rated {rated['ok_per_sec']:.2f} req/s at {rated['vus']} VUs"
                )
            else:
                logger.error(f"Sizing {row}: no step met the SLO")

        os.makedirs(RESULTS_DIR, exist_ok=True)
        summary = "\n".join(lines) + "\n"
        with open(os.path.join(RESULTS_DIR, "sizing_summary.md"), "w") as file:
            file.write(summary)
        logger.info(f"Sizing summary:\n{summary}")

    def _report_ladder(self):
        """Post each row's rated load and its latencies and error rate at that step."""
        for row, steps in self.ladder.items():
            if not (rated := self._rated_step(steps)):
                continue

            label = f"{row}_{self.ams_label}"
            self.reporter.post(*self.metrics.ams_rated_throughput(label, rated["ok_per_sec"]))
            self.reporter.post(*self.metrics.ams_rated_vus(label, rated["vus"]))
            self.reporter.post(*self.metrics.ams_latency(label, "p95", rated["p95_ms"]))
            if rated["p99_ms"] is not None:
                self.reporter.post(*self.metrics.ams_latency(label, "p99", rated["p99_ms"]))
            if rated.get("search_p99_ms") is not None:
                self.reporter.post(
                    *self.metrics.ams_latency(label, "search p99", rated["search_p99_ms"])
                )
            self.reporter.post(*self.metrics.ams_error_rate(label, rated["error_rate"]))

    def run(self):
        self.download_perf_agentmemory()
        # The driver runs under warn_only so it cannot kill the celery worker: its failures
        # are raised here, whether or not KPIs are reported
        if self.pam_settings.vu_levels:
            self.run_sizing_ladder()
            self._write_sizing_summary()
            self.report_kpi()
            if not any(self._rated_step(steps) for steps in self.ladder.values()):
                raise RuntimeError("No sizing row produced a rated load")
        else:
            self.run_perf_agentmemory()
            self.results_dir = self.collect_results(os.path.join(RESULTS_DIR, self.single_label))
            if not os.path.exists(os.path.join(self.results_dir, NATIVE_SUMMARY)):
                raise RuntimeError(
                    "No perf-agentmemory results collected - the driver failed; "
                    "see perf_agentmemory.log"
                )
            self.report_kpi()
