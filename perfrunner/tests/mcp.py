"""MCP server (couchbase-mcp-server) performance tests.

Reporting model (per label = mix/concurrency/scale):
- throughput = peak accepted rps over rungs the server did not fail on, plus the rung it occurred at
  and the first breach rung/reason. Pinned labels (cN) give the closed-loop ceiling of N clients.
  The elastic-pool label (celastic) gives server capacity. An elastic ladder that never breaches
  posts no throughput (ladder too short). A ladder the server failed on every rung posts neither
  throughput nor latency and fails the run.
- latency = p50/p95/p99 at the peak rung.
- success rate = over admitted calls for the whole ladder; shed (arrivals the driver could not
  issue) is its own metric.
At scale > 1 the instances' ladders are combined rung by rung. A scale level missing data for any
instance posts per-instance values and fails the run.
"""

import json
import os
import uuid

from logger import logger
from perfrunner.helpers import local
from perfrunner.helpers.cbmonitor import with_stats
from perfrunner.helpers.mcp_ladder import (
    LADDER_EXHAUSTED,
    NO_CAPACITY,
    classify_ladder,
    combine_ladders,
    ladder_capacity,
    ladder_totals,
)
from perfrunner.helpers.worker import mcp_http_task
from perfrunner.settings import CONFIG_MANAGER_HOST, MCPTargetSettings
from perfrunner.tests import PerfTest
from perfrunner.workloads.mcp import mcp_run_id


def _read_levels_jsonl(filename: str) -> list[dict]:
    levels = []
    with open(filename) as fh:
        for line in fh:
            line = line.strip()
            if line:
                levels.append(json.loads(line))
    return levels


class MCPTestBase(PerfTest):
    """Shared base for MCPHttpTest/MCPStdioTest."""

    WORKER_HOME = "/tmp/perfrunner"

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        # Labels whose KPIs could not be fully reported; raised at the end of
        # _report_kpi so everything that did exist is posted first.
        self._kpi_failures: list[str] = []

    def tear_down(self):
        # Runs even if run() raised before access() fetched anything, so collect
        # run.sh's server and driver logs here for diagnosis.
        self._collect_mcp_logs()
        super().tear_down()
        self.remote.stop_mcp_server(worker_home=self.WORKER_HOME)

    def _collect_mcp_logs(self):
        for host in self.cluster_spec.mcp_servers:
            self.remote.get_mcp_result_files(
                host=host,
                worker_home=self.WORKER_HOME,
                local_path=f"mcp_results/teardown_server_{host}/",
            )
        for host in self.cluster_spec.workers:
            self.remote.get_mcp_result_files(
                host=host,
                worker_home=self.WORKER_HOME,
                local_path=f"mcp_results/teardown_client_{host}/",
            )

    @staticmethod
    def _label(mix: str, concurrency: int, scale: int = None) -> str:
        # concurrency 0 = k6's elastic VU pool (capacity run), see settings.
        parts = [mix, "celastic" if concurrency == 0 else f"c{concurrency}"]
        if scale is not None:
            parts.append(f"s{scale}")
        return "_".join(parts)

    def _post_capacity(self, label: str, capacity: dict, totals: dict, elastic: bool = False):
        self.reporter.post(
            *self.metrics.mcp_success_rate(label, totals["admitted"], totals["success"])
        )
        self.reporter.post(*self.metrics.mcp_shed_rate(label, totals["shed"], totals["offered"]))
        self.reporter.post(*self.metrics.mcp_rung(label, "breach", capacity["breach_rung"]))

        kind = classify_ladder(capacity, elastic)
        if kind == NO_CAPACITY:
            logger.error(
                f"{label}: server failed every rung from {capacity['breach_rung']:g} "
                f"({capacity['breach_reason']}); no throughput or latency posted"
            )
            self._log_breach_detail(label, capacity)
            self._kpi_failures.append(label)
            return

        summary = capacity["capacity_summary"]
        for percentile, key in ((50, "p50"), (95, "p95"), (99, "p99")):
            latency_ms = summary["latency_ms"][key]
            self.reporter.post(*self.metrics.mcp_latency(label, latency_ms, percentile))

        if elastic and capacity["breach_reason"] == "shed_rate":
            logger.info(
                f"{label}: elastic pool hit its VU cap at rung {capacity['breach_rung']:g} "
                f"with no server errors: server saturated on latency"
            )
        if elastic and kind == LADDER_EXHAUSTED:
            # Top rung still clean: the peak is a lower bound, not capacity.
            logger.warning(
                f"{label}: ladder exhausted, accepted {capacity['peak_rps']:.1f} rps at top "
                f"rung {capacity['capacity_rung']:g} with no breach; extend rps_levels. "
                f"No throughput posted."
            )
        else:
            self.reporter.post(*self.metrics.mcp_throughput(label, capacity["peak_rps"]))
            self.reporter.post(*self.metrics.mcp_rung(label, "capacity", capacity["capacity_rung"]))
        logger.info(
            f"{label}: {kind} {capacity['peak_rps']:.1f} rps at rung "
            f"{capacity['capacity_rung']:g}; breach rung {capacity['breach_rung']:g} "
            f"({capacity['breach_reason'] or 'none'}); ladder totals {totals}"
        )
        self._log_breach_detail(label, capacity)

    @staticmethod
    def _log_breach_detail(label: str, capacity: dict):
        """Log the driver's failure breakdown at the breach rung, if any."""
        summary = capacity.get("breach_summary")
        if not summary:
            return
        detail = {
            key: summary[key]
            for key in ("offered", "offered_expected", "shed", "tool_error", "exception")
            if key in summary
        }
        if summary.get("http_status"):
            detail["http_status"] = summary["http_status"]
        logger.warning(f"{label}: breach detail at rung {summary.get('target_rps', 0):g}: {detail}")
        for sample in summary.get("sample_errors") or []:
            logger.warning(f"{label}: sample error: {sample}")

    def _report_levels(self, levels: list[dict], label: str, elastic: bool = False):
        """levels: parsed rows from one perf-mcp levels.jsonl (single target)."""
        capacity = ladder_capacity(levels)
        if capacity is None:
            logger.error(f"No levels found for '{label}'. Nothing to report")
            self._kpi_failures.append(label)
            return
        self._post_capacity(label, capacity, ladder_totals(levels), elastic)

    def _raise_if_kpi_failures(self):
        if self._kpi_failures:
            raise RuntimeError(
                f"KPI reporting incomplete for {len(self._kpi_failures)} label(s): "
                f"{', '.join(self._kpi_failures)}"
            )


class MCPStdioTest(MCPTestBase):
    """STDIO transport non-Celery (`use_workers = 0` in the .test file).

    Runs perf-mcp/run.sh directly over SSH. STDIO's driver spawns its own co-located
    MCP-server subprocess(es), so it must run there.
    """

    @with_stats
    def access(self, concurrency: int, seed: bool = False) -> list[dict]:
        mcp_settings = self.test_config.mcp_server_settings
        workload_settings = self.test_config.mcp_workload_settings
        host = self.cluster_spec.mcp_master_node
        bucket = mcp_settings.bucket or (
            self.test_config.buckets[0] if self.test_config.buckets else ""
        )
        username, password = self.cluster_spec.rest_credentials

        self.remote.run_mcp_stdio_workload(
            host=host,
            connection_string=f"couchbase://{self.master_node}",
            username=username,
            password=password,
            bucket=bucket,
            tier=mcp_settings.tier,
            mix=workload_settings.mix,
            concurrency=concurrency,
            rps_levels=" ".join(str(r) for r in workload_settings.rps_levels),
            step_duration=workload_settings.time,
            worker_home=self.WORKER_HOME,
            no_seed=not seed,
            n_seed_docs=workload_settings.n_seed_docs,
            log_level=mcp_settings.log_level,
        )
        local_path = f"mcp_results/stdio_{concurrency}/"
        self.remote.get_mcp_result_files(
            host=host, worker_home=self.WORKER_HOME, local_path=local_path
        )
        # run_mcp_stdio_workload is warn_only: a hard failure (e.g. run.sh OOM-killed outright
        # before any level even ran) leaves no levels.jsonl to fetch, treat that as "no data for
        # this concurrency" rather than crashing.
        fname = f"{local_path}levels.jsonl"
        return _read_levels_jsonl(fname) if os.path.exists(fname) else []

    def run(self):
        workload_settings = self.test_config.mcp_workload_settings
        results = {}
        seeded = False
        for concurrency in workload_settings.concurrencies:
            if concurrency == 0:
                # stdio is always pinned (one subprocess per client).
                logger.warning("Skipping 'elastic' concurrency: stdio has no elastic pool")
                continue
            logger.info(
                f"Running MCP STDIO workload: mix={workload_settings.mix} concurrency={concurrency}"
            )
            # Seed on the first level that returns results and reuse it across the sweep.
            # Seeding upserts, so retrying it after a failed level is safe.
            results[concurrency] = self.access(concurrency, seed=not seeded)
            seeded = seeded or bool(results[concurrency])
        self.report_kpi(results)

    def _report_kpi(self, results: dict[int, list[dict]]):
        workload_settings = self.test_config.mcp_workload_settings
        for concurrency, levels in results.items():
            label = self._label(workload_settings.mix, concurrency)
            self._report_levels(levels, label)
        self._raise_if_kpi_failures()


class MCPHttpTest(MCPTestBase):
    """Streamable HTTP transport, Celery-driven (`use_workers = 1`).

    Each (scale, concurrency) combination dispatches one task per target MCP-server host,
    unless [mcp_server] lb_enabled is set, in which case it's one task through a shared
    HAProxy fronting all of that scale level's backends instead (see _configure_lb).
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.run_tag = uuid.uuid4().hex[:8]

    def tear_down(self):
        super().tear_down()
        if self.test_config.mcp_server_settings.lb_enabled:
            self.remote.stop_haproxy()

    def download_mcp_driver_to_clients(self):
        """Deploy perf-mcp onto [clients] hosts, where the HTTP driver role runs."""
        if not self.worker_manager.is_remote:
            return
        # A previous crashed/timed-out task can leave a stale k6 driver process running
        self.worker_manager.remote.clean_mcp_clients()
        self.worker_manager.remote.clean_mcp_client_results(worker_home=self.WORKER_HOME)
        mcp_settings = self.test_config.mcp_server_settings
        local.clone_mcp_driver(repo=mcp_settings.repo, branch=mcp_settings.branch)
        local.copy_mcp_driver_to_remote(
            hosts=self.cluster_spec.workers,
            user=self.cluster_spec.ssh_credentials[0],
            password=self.cluster_spec.ssh_credentials[1],
            worker_home=self.worker_manager.WORKER_HOME,
        )
        self.worker_manager.remote.update_pyenv_and_install_python(
            py_version=self.worker_manager.remote.MCP_PYTHON_VERSION
        )
        self.worker_manager.remote.build_mcp_driver_on_clients(
            worker_home=self.worker_manager.WORKER_HOME
        )
        if self.test_config.mcp_server_settings.lb_enabled:
            self.worker_manager.remote.install_haproxy()

    def _configure_lb(self, backend_hosts: list[str]) -> str:
        """(Re)configure HAProxy on the client host to front backend_hosts, return its host.

        Called once per access() (i.e. per scale/concurrency combination). backend_hosts only
        changes across scale levels, so this redundantly restarts HAProxy with an identical config
        across a scale's concurrency sweep. Restart is idempotent, config generation is cheap, and
        simpler than caching the last-applied backend list.
        """
        mcp_settings = self.test_config.mcp_server_settings
        lb_host = self.cluster_spec.workers[0]
        backends = [f"{host}:{mcp_settings.port}" for host in backend_hosts]
        self.remote.configure_haproxy(
            worker_home=self.WORKER_HOME, backends=backends, listen_port=mcp_settings.lb_port
        )
        return lb_host

    @with_stats
    def access(self, scale: int, concurrency: int) -> dict[str, list[dict]]:
        mcp_settings = self.test_config.mcp_server_settings
        workload_settings = self.test_config.mcp_workload_settings
        workload_settings.workers = concurrency
        workload_settings.scale = scale
        workload_settings.run_tag = self.run_tag
        workload_settings.oauth_enabled = mcp_settings.oauth_enabled
        if self.collector_agent and self.collector_agent.snapshot_id:
            workload_settings.prom_rw_url = f"http://{CONFIG_MANAGER_HOST}/vmagent/api/v1/write"
            workload_settings.prom_rw_job = self.collector_agent.snapshot_id

        backend_hosts = self.cluster_spec.mcp_servers[:scale]
        bucket = mcp_settings.bucket or (
            self.test_config.buckets[0] if self.test_config.buckets else ""
        )
        if mcp_settings.lb_enabled:
            hosts = [self._configure_lb(backend_hosts)]
            port = mcp_settings.lb_port
        else:
            hosts = backend_hosts
            port = mcp_settings.port
        target_iterator = [MCPTargetSettings(host, bucket, port) for host in hosts]

        phase = self.generic_phase(
            phase_name="mcp_http",
            default_settings=workload_settings,
            default_mixed_settings=None,
            task=mcp_http_task,
            target_iterator=target_iterator,
        )
        self.worker_manager.run_fg_phases(phase)

        per_target_levels = {}
        for mcp_host in hosts:
            run_id = mcp_run_id(workload_settings.run_tag, mcp_host, scale, concurrency)
            levels = []
            for client_host in self.cluster_spec.workers:
                local_path = f"mcp_results/http_s{scale}_c{concurrency}_{mcp_host}_{client_host}/"
                self.remote.get_mcp_result_files(
                    host=client_host,
                    worker_home=self.WORKER_HOME,
                    local_path=local_path,
                    run_id=run_id,
                )
                fname = f"{local_path}levels.jsonl"
                if os.path.exists(fname):
                    levels.extend(_read_levels_jsonl(fname))
            per_target_levels[mcp_host] = levels
        return per_target_levels

    def run(self):
        self.download_mcp_driver_to_clients()
        workload_settings = self.test_config.mcp_workload_settings
        results = {}
        for scale in workload_settings.scale_levels:
            for concurrency in workload_settings.concurrencies:
                logger.info(
                    f"Running MCP HTTP workload: mix={workload_settings.mix} "
                    f"scale={scale} concurrency={concurrency}"
                )
                results[(scale, concurrency)] = self.access(scale, concurrency)
        self.report_kpi(results)

    def _report_kpi(self, results: dict[tuple[int, int], dict[str, list[dict]]]):
        workload_settings = self.test_config.mcp_workload_settings
        for (scale, concurrency), per_target_levels in results.items():
            label = self._label(workload_settings.mix, concurrency, scale)
            self._report_aggregated_levels(per_target_levels, label, elastic=(concurrency == 0))
        self._raise_if_kpi_failures()

    def _report_aggregated_levels(
        self, per_target_levels: dict[str, list[dict]], label: str, elastic: bool = False
    ):
        """Combine a scale level's independently-driven instances into one KPI."""
        capacities = {host: ladder_capacity(levels) for host, levels in per_target_levels.items()}
        missing = [host for host, cap in capacities.items() if cap is None]
        expected = len(per_target_levels)
        self.reporter.post(
            *self.metrics.mcp_instances_reported(label, expected - len(missing), expected)
        )

        if missing:
            logger.error(
                f"'{label}': no levels from {len(missing)}/{expected} instance(s) "
                f"({', '.join(missing)}); posting per-instance values only"
            )
            for host, cap in capacities.items():
                if cap is not None:
                    host_label = f"{label}_{host.replace('.', '_')}"
                    self._post_capacity(
                        host_label, cap, ladder_totals(per_target_levels[host]), elastic
                    )
            self._kpi_failures.append(label)
            return

        # The combined ladder has no per-instance failure breakdown; log it per instance.
        for host, cap in capacities.items():
            self._log_breach_detail(f"{label}_{host.replace('.', '_')}", cap)

        combined = ladder_capacity(combine_ladders(list(per_target_levels.values())))
        combined["breach_summary"] = None
        totals = {"offered": 0, "admitted": 0, "success": 0, "shed": 0}
        for levels in per_target_levels.values():
            for key, value in ladder_totals(levels).items():
                totals[key] += value
        self._post_capacity(label, combined, totals, elastic)
