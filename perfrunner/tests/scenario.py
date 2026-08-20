import dataclasses
import re
import time
import traceback
from collections import Counter
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from functools import partial
from typing import Callable, ClassVar, Optional, TypeVar, Union

from logger import logger
from perfrunner.helpers.cbmonitor import prepare_stats_agent
from perfrunner.helpers.cluster import ClusterManagerType
from perfrunner.helpers.metrics import KPI, TimeseriesWindow
from perfrunner.helpers.misc import pretty_dict
from perfrunner.helpers.monitor import Monitor
from perfrunner.helpers.rest import RestType
from perfrunner.metrics.cbagent import CbAgent
from perfrunner.metrics.promagent import PrometheusAgent
from perfrunner.settings import (
    AccessSettings,
    ClusterSpec,
    PhaseSettings,
    RebalanceSettings,
    ScenarioKPISettings,
    ScenarioPhase,
    ScenarioSettings,
    TestConfig,
)
from perfrunner.tests import PerfTest
from perfrunner.utils.terraform import CapellaProvisionedDeployer


@dataclass
class PhaseRecord:
    name: str
    type: str
    index: int = -1  # position in the plan; -1 for phases that are not in it
    stats_label: Optional[str] = None
    title: Optional[str] = None
    start_ts_ms: int = 0
    end_ts_ms: int = 0
    failed: bool = False
    error: Optional[str] = None
    metadata: dict = field(default_factory=dict)


@dataclass
class StatsSegmentRecord:
    index: int
    label: str
    start_ts_ms: int
    title: Optional[str] = None
    end_ts_ms: int = 0
    phases: list[PhaseRecord] = field(default_factory=list)
    snapshots: list[str] = field(default_factory=list)
    prometheus_phase: Optional[str] = None
    failed: bool = False


@dataclass
class ScenarioState:
    """Engine history only; services own their own state."""

    phase_records: list[PhaseRecord] = field(default_factory=list)
    stats_segments: list[StatsSegmentRecord] = field(default_factory=list)
    failed: bool = False
    error: Optional[str] = None


class ScenarioConfigError(ValueError):
    """An invalid scenario config, found while building the plan."""


@dataclass
class PlanDiagnostics:
    """Problems found while building a scenario plan, reported together once it is built."""

    errors: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)

    def check(self):
        """Log the warnings, then raise `ScenarioConfigError` if there are errors."""
        for warning in self.warnings:
            logger.warning(warning)
        if self.errors:
            raise ScenarioConfigError("Invalid scenario:\n" + "\n".join(self.errors))


@dataclass(frozen=True)
class PlannedSegment:
    label: str
    indices: tuple[int, ...]
    title: Optional[str] = None


@dataclass
class ScenarioPlan:
    """The phases to run with their commands (a step's index is its position), segments and KPIs."""

    steps: list[tuple[ScenarioPhase, "PhaseCommand"]] = field(default_factory=list)
    segments: list[PlannedSegment] = field(default_factory=list)
    reporters: list["ScenarioReporter"] = field(default_factory=list)
    # Indices of the steps the run leaves out, set by `[scenario] skip`.
    skipped: frozenset[int] = frozenset()

    @property
    def collectors(self) -> set[str]:
        """The collector flags the selected reporters need."""
        return {name for reporter in self.reporters for name in reporter.COLLECTORS}


NAME_PATTERN = re.compile(r"[A-Za-z0-9_]+")


def plan_segments(phases: list[ScenarioPhase]) -> list[PlannedSegment]:
    """Group consecutive stats phases with the same label (`stats_label` or name) into segments.

    A phase without stats, or a different label, ends the segment. A segment is titled like the
    phase it is named after, if there is one.
    """
    titles = {phase.name: phase.title for phase in phases}
    segments = []
    label, indices = None, []
    for index, phase in enumerate(phases):
        new_label = (phase.stats_label or phase.name) if phase.stats else None
        if new_label != label and indices:
            segments.append(PlannedSegment(label, tuple(indices), titles.get(label)))
            indices = []
        label = new_label
        if label is not None:
            indices.append(index)
    if indices:
        segments.append(PlannedSegment(label, tuple(indices), titles.get(label)))
    return segments


class Registered:
    """Registers each subclass that sets its own `NAME` in the base class's `REGISTRY`.

    A subclass without `NAME` of its own (an abstract base or a test fake) is not registered. A
    name that is already taken raises rather than silently replacing the class.
    """

    REGISTRY: ClassVar[dict[str, type]]
    NAME: ClassVar[str] = ""

    def __init_subclass__(cls, **kwargs):
        super().__init_subclass__(**kwargs)
        if not cls.__dict__.get("NAME"):
            return
        if (existing := cls.REGISTRY.setdefault(cls.NAME, cls)) is not cls:
            raise TypeError(f"{cls.__name__} and {existing.__name__} are both named '{cls.NAME}'")


class PhaseCommand(Registered):
    """One configured scenario phase.

    Built at plan time from the phase options by `from_phase`, then run by `execute` with the
    services it needs. Subclasses are frozen dataclasses, so one instance per phase holds that
    phase's options and nothing else.

    `from_phase` gets its own copy of the phase and pops every option it reads from
    `phase.options`; whatever is left is warned about as unknown. Invalid options raise
    `ValueError` (usually `ScenarioConfigError`) and are reported with the other plan errors.
    """

    REGISTRY: ClassVar[dict[str, type["PhaseCommand"]]] = {}

    @classmethod
    def from_phase(cls, phase: ScenarioPhase, test_config: TestConfig) -> "PhaseCommand":
        return cls()

    @classmethod
    def check_plan(cls, steps: list[tuple[ScenarioPhase, "PhaseCommand"]]) -> list[str]:
        """Return the errors in how the whole plan uses this command; none by default.

        Called once per command class in the plan, for rules `from_phase` cannot check because
        they span phases.
        """
        return []

    def execute(self, services: "ScenarioServices", state: ScenarioState, record: PhaseRecord):
        raise NotImplementedError


class ScenarioProcedure(Registered):
    """A composite phase, expanded into child phases at plan time.

    Like `PhaseCommand.from_phase`, `expand` pops the parent options it reads.
    """

    REGISTRY: ClassVar[dict[str, type["ScenarioProcedure"]]] = {}

    @classmethod
    def expand(cls, parent: ScenarioPhase) -> list[ScenarioPhase]:
        raise NotImplementedError


class WorkloadServices:
    """Workload calls for scenarios.

    These call `PerfTest`'s own implementations, never the test's, so a subclass override (often
    `@with_stats`, which would nest a second stats agent inside the segment) is never on a
    scenario's path. The bodies move into this service as legacy classes migrate.
    """

    def __init__(self, test: PerfTest):
        self.test = test
        self.test_config = test.test_config
        self.background_workload: Optional[str] = None

    def load(self):
        if self.test_config.load_settings.items > 0:
            PerfTest.load(self.test)
        else:
            logger.info("Skipping load phase (load.items=0 interpreted as data already loaded)")

    def access(self, settings: Optional[AccessSettings] = None):
        PerfTest.access(self.test, settings=settings)

    def access_bg(self, workload: str, settings: AccessSettings):
        if workload == self.background_workload:
            return
        self.stop_all()
        PerfTest.access_bg(self.test, settings=settings)
        self.background_workload = workload

    def teardown(self):
        self.stop_all()

    def stop_all(self):
        if manager := getattr(self.test, "worker_manager", None):
            manager.abort_all_tasks()
        self.background_workload = None

    def wait_for_persistence(self):
        PerfTest.wait_for_persistence(self.test)

    def check_num_items(self, tolerance_percent: Optional[float] = None):
        PerfTest.check_num_items(self.test, tolerance_percent=tolerance_percent)

    def wait_for_magma_data_compactions(self):
        if self.test_config.bucket.backend_storage != "magma":
            logger.info("Buckets are not magma; skipping waiting for magma data compactions")
            return

        for bucket in self.test_config.buckets:
            self.test.monitor.wait_for_magma_data_compactions(self.test.master_node, bucket)

    def overwrite(self, extra_fraction: float = 0):
        """Overwrite docs until fragmentation reaches the magma fragmentation threshold.

        `extra_fraction` of [load] items is overwritten on top, even when fragmentation is already
        within 5 points of the threshold, to push every vbucket past it.
        """
        compaction_settings = self.test.rest.get_auto_compaction_settings(self.test.master_node)
        compaction_threshold = compaction_settings["autoCompactionSettings"][
            "magmaFragmentationPercentage"
        ]
        logger.info(f"Magma fragmentation threshold: {compaction_threshold:.1f}%")

        # TODO: account for multi-bucket tests
        bucket = self.test_config.buckets[0]
        bucket_stats = self.test.rest.get_bucket_stats(self.test.master_node, bucket)
        actual_frag = int(bucket_stats["op"]["samples"]["couch_docs_fragmentation"][-1])
        logger.info(f"{bucket} fragmentation: {actual_frag:.1f}%")

        items = self.test_config.load_settings.items
        overwrite_ops = int(items * extra_fraction)
        if actual_frag < (compaction_threshold - 5):
            target_fraction_overwritten = min(
                compaction_threshold / (100 - compaction_threshold), 1
            )
            fraction_overwritten = actual_frag / (100 - actual_frag)
            overwrite_ops += int(items * (target_fraction_overwritten - fraction_overwritten))
        elif not overwrite_ops:
            logger.info("Fragmentation within 5% points of threshold. Skipping overwrite phase.")
            return

        if (overwrite_ops % 100_000) != 0:
            overwrite_ops = 100_000 * ((overwrite_ops // 100_000) + 1)
        logger.info(f"Running overwrite phase with {overwrite_ops} ops")

        overwrite_settings = self.test_config.access_settings
        overwrite_settings.time = PhaseSettings.TIME
        overwrite_settings.creates = 0
        overwrite_settings.reads = 0
        overwrite_settings.updates = 100
        overwrite_settings.deletes = 0
        overwrite_settings.ops = overwrite_ops
        overwrite_settings.throughput = float("inf")
        overwrite_settings.workers = self.test_config.load_settings.workers
        # Fragmentation must be spread evenly over the whole key space, so ignore any skewed
        # key distribution (power law, zipf or working set) configured for the access phases.
        overwrite_settings.power_alpha = 0
        overwrite_settings.zipf_alpha = 0
        overwrite_settings.working_set = PhaseSettings.WORKING_SET
        overwrite_settings.working_set_move_time = PhaseSettings.WORKING_SET_MOVE_TIME
        PerfTest.access(self.test, settings=overwrite_settings)


class TopologyService:
    """Cluster membership and rebalancing, for self-managed and Capella clusters.

    Tracks which hosts are in each cluster, so a rebalance after a swap acts on the servers that
    are really in the cluster rather than on a prefix of the spec. Nothing else in the scenario
    framework mutates the cluster spec.
    """

    def __init__(
        self,
        cluster_spec: ClusterSpec,
        test_config: TestConfig,
        rest: RestType,
        monitor: Monitor,
        cluster: ClusterManagerType,
    ):
        self.cluster_spec = cluster_spec
        self.test_config = test_config
        self.rest = rest
        self.monitor = monitor
        self.cluster = cluster
        self.members: dict[str, list[str]] = {
            name: servers[:initial]
            for (name, servers), initial in zip(
                cluster_spec.clusters, test_config.cluster.initial_nodes
            )
        }

    @property
    def node_counts(self) -> list[int]:
        return [len(servers) for servers in self.members.values()]

    def rebalance(self, settings: RebalanceSettings):
        default_timeout = self.monitor.rebalance_timeout
        if settings.rebalance_timeout:
            self.monitor.rebalance_timeout = settings.rebalance_timeout

        try:
            if self.cluster_spec.capella_infrastructure:
                self._scale_capella(settings)
            else:
                self._rebalance_self_managed(settings)
        finally:
            self.monitor.rebalance_timeout = default_timeout

    def _rebalance_self_managed(self, settings: RebalanceSettings):
        public_to_private_ip = self.cluster_spec.servers_public_to_private_ip
        group_map = self.cluster_spec.server_group_map

        for (name, servers), after in zip(self.cluster_spec.clusters, settings.nodes_after):
            members = self.members[name]
            before = len(members)
            candidates = [server for server in servers if server not in members]

            new_nodes = []
            ejected_nodes = []
            if after > before:
                new_nodes = candidates[: after - before]
            elif after < before:
                ejected_nodes = members[after:]
            elif settings.swap:
                new_nodes = candidates[: settings.swap]
                ejected_nodes = members[-settings.swap :]
            else:
                continue

            master = members[0]
            known_nodes = members + new_nodes

            if self.cluster_spec.using_private_cluster_ips:
                new_nodes = [public_to_private_ip[node] for node in new_nodes]
            for node in new_nodes:
                if group_map:
                    self.rest.add_node_to_group(master, node, group=group_map[node])
                else:
                    self.rest.add_node(master, node)

            if (ejected_nodes and not new_nodes) and settings.reb_out_one_by_one:
                remaining = list(known_nodes)
                for node in ejected_nodes:
                    self.rest.rebalance(master, remaining, [node])
                    self.monitor.monitor_rebalance(master)
                    remaining.remove(node)
            else:
                self.rest.rebalance(master, known_nodes, ejected_nodes)
                self.monitor.monitor_rebalance(master)

            self.members[name] = [s for s in servers if s in known_nodes and s not in ejected_nodes]

    def _scale_capella(self, settings: RebalanceSettings):
        masters = list(self.cluster_spec.masters)
        clusters_schemas = list(self.cluster_spec.clusters_schemas or [])
        if not clusters_schemas:
            raise RuntimeError("Scenario rebalance currently requires Capella clusters_schemas")

        for master, (_, schemas), before, after in zip(
            masters, clusters_schemas, self.node_counts, settings.nodes_after
        ):
            if before == after:
                logger.info(f"Cluster at {master} already has {after} nodes; skipping.")
                continue

            new_cluster_config = {
                "specs": CapellaProvisionedDeployer.construct_capella_server_groups(
                    self.cluster_spec, schemas[:after]
                )[0]
            }
            self.rest.update_cluster_configuration(master, new_cluster_config)
            self.monitor.wait_for_rebalance_to_complete(master)

        self._refresh_from_capella()

    def _refresh_from_capella(self):
        new_clusters = self.rest.get_all_cluster_nodes()
        logger.info(f"Cluster nodes: {pretty_dict(new_clusters)}")

        for cluster_name, new_nodes in new_clusters.items():
            self.cluster_spec.config.set("clusters", cluster_name, "\n" + "\n".join(new_nodes))
        self.cluster_spec.update_spec_file()
        self.members = dict(self.cluster_spec.clusters)

    def set_kv_file_based_rebalance_state(self, fbr_enabled: bool):
        self.cluster.configure_internal_settings(
            {"dataServiceFileBasedRebalanceEnabled": str(fbr_enabled).lower()}
        )

    def set_cache_transfer_state(self, enabled: bool) -> bool:
        """Set `dcpCacheTransferEnabled` on every bucket and restart the buckets if it changed.

        Returns whether the buckets were restarted.
        """
        key = "dcpCacheTransferEnabled"
        # A bucket without the key has the server default, which is on.
        current = {
            str(self.rest.get_bucket_info(master, bucket).get(key, True)).lower() == "true"
            for master in self.cluster_spec.masters
            for bucket in self.test_config.buckets
        }
        if current == {enabled}:
            logger.info(f"Cache transfer is already {'on' if enabled else 'off'}")
            return False

        self.cluster.configure_bucket_internal_settings({key: str(enabled).lower()})
        # MB-75063: a DCP connection keeps the CacheTransfer control it negotiated when it was
        # opened, and ns_server waits forever for CacheTransferEnd on one that no longer sends
        # it. Restarting the buckets reopens every connection with the new setting.
        self.cluster.restart_buckets()
        return True


class StatsServices:
    def __init__(self, test: PerfTest):
        self.test = test

    @property
    def enabled(self) -> bool:
        return bool(self.test.test_config.stats_settings.enabled)

    @property
    def use_prometheus(self) -> bool:
        return self.test.use_prometheus

    @property
    def collector_agent(self) -> Optional[PrometheusAgent]:
        return self.test.collector_agent

    @property
    def snapshots(self) -> list[str]:
        return list(self.test.cbmonitor_snapshots)

    def open_agent(self, label: str) -> Optional[Union[CbAgent, PrometheusAgent]]:
        if not self.enabled:
            return None

        agent = prepare_stats_agent(self.test, label)
        agent.__enter__()
        return agent

    def close_agent(self, agent: Optional[Union[CbAgent, PrometheusAgent]]):
        if agent is not None:
            agent.__exit__(None, None, None)

    def prometheus_phase(self, label: str) -> Optional[str]:
        if self.use_prometheus and self.collector_agent:
            return label
        return None


class MetricsServices:
    def __init__(self, test: PerfTest):
        self.test = test
        self.test_config = test.test_config
        self.metrics = test.metrics
        self.reporter = test.reporter
        self.stats = StatsServices(test)

    @contextmanager
    def metric_scope(self, segment: StatsSegmentRecord):
        snapshots = list(self.test.cbmonitor_snapshots)
        previous_phase_name = None
        previous_phase_label = None
        if self.test.use_prometheus and self.test.collector_agent:
            previous_phase_name = self.test.collector_agent.phase_name
            previous_phase_label = self.test.collector_agent.phase_label

        try:
            if segment.snapshots:
                self.test.cbmonitor_snapshots = list(segment.snapshots)
            if self.test.use_prometheus and self.test.collector_agent and segment.prometheus_phase:
                self.test.collector_agent.set_phase(segment.prometheus_phase)
            yield
        finally:
            self.test.cbmonitor_snapshots = snapshots
            if (
                self.test.use_prometheus
                and self.test.collector_agent
            ):
                if previous_phase_name is not None:
                    self.test.collector_agent.phase_name = previous_phase_name
                if previous_phase_label is not None:
                    self.test.collector_agent.phase_label = previous_phase_label


class ScenarioTeardownError(RuntimeError):
    """One or more service teardown hooks failed."""


@dataclass
class ScenarioServices:
    topology: TopologyService
    workloads: WorkloadServices
    metrics: MetricsServices

    def teardown(self):
        """Call every service's `teardown` hook, last service first, and report all failures.

        A hook that raises does not stop the rest. The failures are raised together at the end.
        """
        errors = []
        for service_field in reversed(dataclasses.fields(self)):
            if not (hook := getattr(getattr(self, service_field.name), "teardown", None)):
                continue
            try:
                hook()
            except Exception as error:
                logger.exception(f"Scenario {service_field.name} teardown failed")
                errors.append(f"{service_field.name}: {error!r}")
        if errors:
            raise ScenarioTeardownError("Scenario teardown failed:\n" + "\n".join(errors))

    @classmethod
    def from_test(cls, test: PerfTest) -> "ScenarioServices":
        return cls(
            topology=TopologyService(
                cluster_spec=test.cluster_spec,
                test_config=test.test_config,
                rest=test.rest,
                monitor=test.monitor,
                cluster=test.cluster,
            ),
            workloads=WorkloadServices(test),
            metrics=MetricsServices(test),
        )


class ScenarioReporter(Registered):
    """Turns scenario history into `KPI`s; the KPI manager names, scopes and posts them.

    `SCOPE` is "phase", "segment" or "scenario", and `report` gets a `PhaseRecord`, a
    `StatsSegmentRecord` or the `ScenarioState` accordingly. `PHASE_COMMANDS` are the commands of
    the phases a phase reporter reports on, or whose names a segment reporter puts into keys.

    The manager sets `selected` (plan indices of phases, or segment labels) and, for segment
    reporters, `key_phases` (plan indices of the phases matching `PHASE_COMMANDS` in the selected
    segments) at plan time. They are only read at run time.
    """

    REGISTRY: ClassVar[dict[str, type["ScenarioReporter"]]] = {}
    SCOPE: ClassVar[str] = ""
    PHASE_COMMANDS: ClassVar[tuple[type[PhaseCommand], ...]] = ()
    # Collector flags the reporter needs on, set on the test before the scenario starts.
    COLLECTORS: ClassVar[frozenset[str]] = frozenset()

    def __init__(self, name: str, settings: ScenarioKPISettings):
        self.name = name
        self.settings = settings
        self.selected: frozenset = frozenset()
        self.key_phases: frozenset[int] = frozenset()

    def report(self, scope, state: ScenarioState, metrics: MetricsServices) -> list[KPI]:
        raise NotImplementedError


class ScenarioKPIError(RuntimeError):
    """Scenario KPIs that could not be reported, raised once the scenario itself succeeded."""


class ScenarioKPIManager:
    """Selects reporters at plan time, then runs and posts their KPIs as scopes finish.

    A phase's KPIs post when it completes, or when its stats segment closes. A segment's post when
    it closes, unless one of its phases failed. The scenario's post when it completes. Ids are
    `{config}_{scope label}_{kpi key}`, with the phase name or segment label as the scope label.

    A reporter's `category` and `title` override `[showfast]`'s for its KPIs. A `{index}` in the
    `[showfast] orderby` is the KPI's 1-based position among those posted in its category.

    Nothing a reporter or a post raises escapes: it is recorded in `errors` and the rest still
    reports, so the runner can fail the run at the end.
    """

    def __init__(self, metrics: MetricsServices):
        self.metrics = metrics
        self.reporters: list[ScenarioReporter] = []
        self.errors: list[str] = []
        self._posted: set[str] = set()
        self._positions: Counter = Counter()
        self._in_segment: set[int] = set()

    def start(self, plan: ScenarioPlan):
        self.reporters = plan.reporters
        self._in_segment = {index for segment in plan.segments for index in segment.indices}

    def on_phase_complete(self, record: PhaseRecord, state: ScenarioState):
        # Inside a segment, the phase reports when the segment closes.
        if record.failed or record.index in self._in_segment:
            return
        self._report_phase(record, state, self._unscoped_snapshots())

    def on_segment_close(self, segment: StatsSegmentRecord, state: ScenarioState):
        def report():
            with self.metrics.metric_scope(segment):
                snapshots = segment.snapshots or self.metrics.stats.snapshots
                for record in segment.phases:
                    if not record.failed:
                        self._report_phase(record, state, snapshots)
                if not segment.failed:
                    self._report("segment", segment, segment.label, state, snapshots)

        self._attempt(f"segment '{segment.label}'", report)

    def on_scenario_complete(self, state: ScenarioState):
        self._report("scenario", state, None, state, self._unscoped_snapshots())

    def _unscoped_snapshots(self) -> list[str]:
        stats = self.metrics.stats
        return stats.snapshots if stats.use_prometheus else []

    def _report_phase(self, record: PhaseRecord, state: ScenarioState, snapshots: list[str]):
        self._report("phase", record, record.name, state, snapshots, record.index)

    def _report(self, scope_type, scope, label, state, snapshots, selector=None):
        for reporter in self.reporters:
            if reporter.SCOPE != scope_type:
                continue
            if scope_type == "phase" and selector not in reporter.selected:
                continue
            if scope_type == "segment" and label not in reporter.selected:
                continue

            where = f"KPI '{reporter.name}' on {scope_type} '{label or 'scenario'}'"
            kpis = self._attempt(where, partial(reporter.report, scope, state, self.metrics))
            for kpi in kpis or []:
                scope_title = getattr(scope, "title", None)
                post = partial(self._post, kpi, label, snapshots, scope_title, reporter.settings)
                self._attempt(f"{where}, {'_'.join(kpi.key)}", post)

    def _post(
        self,
        kpi: KPI,
        label: Optional[str],
        snapshots: list[str],
        scope_title: Optional[str],
        settings: ScenarioKPISettings,
    ):
        info = self.metrics.metrics.kpi_metric_info(kpi, label, scope_title, settings.title)
        if info["id"] in self._posted:
            raise ScenarioConfigError(f"duplicate KPI id '{info['id']}'")
        self._posted.add(info["id"])

        category = settings.category or self.metrics.test_config.showfast.category
        if settings.category:
            info["category"] = category
        # ponytail: a reporter that raises shifts the positions after it for this run; the run
        # fails anyway and the next good run restores the order.
        self._positions[category] += 1
        info["orderBy"] = info["orderBy"].format(index=self._positions[category])
        # ShowFastReporter.post modifies the info it is given.
        self.metrics.reporter.post(kpi.value, snapshots, dict(info))

    def _attempt(self, description: str, fn: Callable):
        try:
            return fn()
        except Exception as error:
            logger.error(f"Scenario {description} failed: {error!r}")
            self.errors.append(f"{description}: {error!r}\n{traceback.format_exc()}")


def duplicate_name_errors(steps: list, indices) -> list[str]:
    names = Counter(steps[i][0].name for i in indices)
    return [
        f"phase name '{name}' is used by {count} reported phases"
        for name, count in names.items()
        if count > 1
    ]


def select_reporters(
    plan: ScenarioPlan,
    diagnostics: PlanDiagnostics,
    test_config: TestConfig,
    reporters: dict[str, type[ScenarioReporter]],
) -> list[ScenarioReporter]:
    """Build the reporters named in [scenario_kpis] and resolve what each selects.

    Every problem is a plan error.
    """
    configured = test_config.scenario_kpis_settings
    named_options = test_config.named_sections("kpi")

    selected_reporters = []
    selections: dict[type, set] = {}
    for reporter_name in configured.reporters if configured else []:
        options = named_options.get(reporter_name, {})
        try:
            settings = ScenarioKPISettings.from_options(reporter_name, options)
        except ValueError as error:
            diagnostics.errors.append(f"Scenario KPI '{reporter_name}': {error}")
            continue
        reporter_type = settings.type or reporter_name
        if (reporter_cls := reporters.get(reporter_type)) is None:
            diagnostics.errors.append(
                f"Scenario KPI '{reporter_name}' has unknown reporter type '{reporter_type}'"
            )
            continue

        reporter = reporter_cls(reporter_name, settings)
        errors = select_for_reporter(reporter, plan)
        overlap = selections.setdefault(reporter_cls, set()) & reporter.selected
        if not errors and overlap:
            names = sorted(overlap, key=str)
            errors.append(f"overlaps another '{reporter_type}' KPI on {names}")
        selections[reporter_cls] |= reporter.selected
        diagnostics.errors.extend(f"Scenario KPI '{reporter_name}': {e}" for e in errors)
        selected_reporters.append(reporter)
    return selected_reporters


def select_for_reporter(reporter: ScenarioReporter, plan: ScenarioPlan) -> list[str]:
    settings = reporter.settings
    errors = []
    steps = plan.steps
    if reporter.SCOPE == "phase":
        if settings.segments:
            errors.append("'segments' does not apply to a phase KPI, use 'phases'")
        candidates = {
            i
            for i, (_, command) in enumerate(steps)
            if isinstance(command, reporter.PHASE_COMMANDS)
        }
        selected = set(candidates)
        if settings.phases:
            selected = set()
            for entry in settings.phases:
                matching = {
                    i
                    for i, (phase, _) in enumerate(steps)
                    if phase.name == entry or phase.name.startswith(f"{entry}-")
                }
                if not matching:
                    errors.append(f"phase '{entry}' does not exist")
                elif not matching & candidates:
                    errors.append(f"phase '{entry}' is not a phase this KPI can report on")
                selected |= matching & candidates
        errors += duplicate_name_errors(steps, selected)
    elif reporter.SCOPE == "segment":
        if settings.phases:
            errors.append("'phases' does not apply to a segment KPI, use 'segments'")
        labels = [segment.label for segment in plan.segments]
        errors += [
            f"segment '{entry}' does not exist"
            for entry in settings.segments
            if entry not in labels
        ]
        selected = set(settings.segments or labels) & set(labels)
        key_phases = {
            i
            for segment in plan.segments
            if segment.label in selected
            for i in segment.indices
            if isinstance(steps[i][1], reporter.PHASE_COMMANDS)
        }
        errors += duplicate_name_errors(steps, key_phases)
        reporter.key_phases = frozenset(key_phases)
    else:
        if settings.phases or settings.segments:
            errors.append("'phases' and 'segments' do not apply to a scenario KPI")
        selected = {"scenario"}

    if not selected:
        errors.append("selects nothing")
    reporter.selected = frozenset(selected)
    return errors


class ScenarioStatsManager:
    """Opens and closes stats segments where the plan says, and hands closed ones to the KPIs."""

    def __init__(self, stats: StatsServices, kpi_manager: ScenarioKPIManager):
        self.stats = stats
        self.kpi_manager = kpi_manager
        self._open_segment: Optional[StatsSegmentRecord] = None
        self._open_agent = None
        self._first: dict[int, PlannedSegment] = {}
        self._last: set[int] = set()

    def start(self, plan: ScenarioPlan):
        self._first = {segment.indices[0]: segment for segment in plan.segments}
        self._last = {segment.indices[-1] for segment in plan.segments}

    def before_phase(self, index: int, state: ScenarioState):
        if segment := self._first.get(index):
            self.open_segment(segment.label, state, segment.title)

    def after_phase(self, record: PhaseRecord, state: ScenarioState):
        if self._open_segment is None:
            return

        self._open_segment.phases.append(record)
        self._open_segment.failed |= record.failed
        if record.index in self._last:
            self.close_segment(state)

    def finalize(self, state: ScenarioState):
        self.close_segment(state)

    def open_segment(self, label: str, state: ScenarioState, title: Optional[str] = None):
        segment = StatsSegmentRecord(
            index=len(state.stats_segments) + 1,
            label=label,
            start_ts_ms=int(time.time() * 1000),
            title=title,
        )
        logger.info(f"Opening stats segment: {segment}")
        state.stats_segments.append(segment)
        self._open_segment = segment
        self._open_agent = self.stats.open_agent(label)

    def close_segment(self, state: ScenarioState):
        if self._open_segment is None:
            return

        self._open_segment.end_ts_ms = int(time.time() * 1000)
        logger.info(f"Closing stats segment: {self._open_segment}")
        self.stats.close_agent(self._open_agent)
        self._open_agent = None

        self._open_segment.snapshots = self.stats.snapshots
        self._open_segment.prometheus_phase = self.stats.prometheus_phase(self._open_segment.label)

        segment, self._open_segment = self._open_segment, None
        self.kpi_manager.on_segment_close(segment, state)


class ScenarioRunner:
    def __init__(
        self,
        plan: ScenarioPlan,
        services: ScenarioServices,
        stats_manager: Optional[ScenarioStatsManager] = None,
        kpi_manager: Optional[ScenarioKPIManager] = None,
    ):
        self.plan = plan
        self.services = services
        self.stats_manager = stats_manager
        self.kpi_manager = kpi_manager

    def run(self) -> ScenarioState:
        plan = self.plan
        state = ScenarioState()

        logger.info(f"Scenario plan: {plan}")

        if self.kpi_manager:
            self.kpi_manager.start(plan)
        if self.stats_manager:
            self.stats_manager.start(plan)

        finalized = False
        succeeded = False
        try:
            if plan.skipped:
                skipped = [f"[{i}] {plan.steps[i][0].name}" for i in sorted(plan.skipped)]
                logger.warning(f"Skipping {', '.join(skipped)}; posting to ShowFast is off")

            for index, (phase, command) in enumerate(plan.steps):
                # No remaining segment holds a skipped step, so none is left open or half-run.
                if index in plan.skipped:
                    continue

                if self.stats_manager:
                    self.stats_manager.before_phase(index, state)

                record = PhaseRecord(
                    name=phase.name,
                    type=phase.type,
                    index=index,
                    stats_label=phase.stats_label or phase.name if phase.stats else None,
                    title=phase.title,
                    start_ts_ms=int(time.time() * 1000),
                )
                try:
                    command.execute(self.services, state, record)
                # BaseException: perfrunner fails a phase through logger.interrupt (SystemExit).
                except BaseException as error:
                    record.failed = True
                    record.error = str(error)
                    raise
                finally:
                    record.end_ts_ms = int(time.time() * 1000)
                    state.phase_records.append(record)
                    if self.stats_manager:
                        self.stats_manager.after_phase(record, state)
                    if self.kpi_manager:
                        self.kpi_manager.on_phase_complete(record, state)

            if self.stats_manager:
                self.stats_manager.finalize(state)
            if self.kpi_manager:
                self.kpi_manager.on_scenario_complete(state)
            finalized = True
            if self.kpi_manager and self.kpi_manager.errors:
                raise ScenarioKPIError(
                    "Scenario KPIs failed:\n" + "\n".join(self.kpi_manager.errors)
                )
            succeeded = True
            return state
        except BaseException as error:
            state.failed = True
            state.error = str(error)
            if not finalized and self.stats_manager:
                self.stats_manager.finalize(state)
            if self.kpi_manager and not isinstance(error, ScenarioKPIError):
                for kpi_error in self.kpi_manager.errors:
                    logger.error(f"Scenario KPI failed: {kpi_error}")
            raise
        finally:
            logger.info(f"Scenario ended with state: {state}")

            # A teardown failure fails a green run. Otherwise the original exception (or
            # interrupt) propagates, and the teardown failures are already logged.
            try:
                self.services.teardown()
            except ScenarioTeardownError:
                if succeeded:
                    raise


def build_plan(
    test_config: TestConfig,
    commands: Optional[dict[str, type[PhaseCommand]]] = None,
    procedures: Optional[dict[str, type[ScenarioProcedure]]] = None,
    reporters: Optional[dict[str, type[ScenarioReporter]]] = None,
) -> tuple[ScenarioPlan, PlanDiagnostics]:
    """Expand procedures, configure a command for every phase and select KPIs, before anything runs.

    Every problem is collected rather than raised, so one run reports them all; call `check()` on
    the diagnostics to raise. The registries default to the global ones.
    """
    commands = PhaseCommand.REGISTRY if commands is None else commands
    procedures = ScenarioProcedure.REGISTRY if procedures is None else procedures
    reporters = ScenarioReporter.REGISTRY if reporters is None else reporters

    diagnostics = PlanDiagnostics()
    plan = ScenarioPlan()
    scenario = test_config.scenario_settings
    named_phases = test_config.named_sections("scenario")
    if not (scenario and scenario.phases):
        diagnostics.errors.append("Scenario is missing [scenario] phases")
        return plan, diagnostics

    diagnostics.errors.extend(unreferenced_section_errors(test_config, scenario))

    # `from_options` pops from the options, and a phase may be listed more than once.
    phases = [
        ScenarioPhase.from_options(name, dict(named_phases.get(name, {})))
        for name in scenario.phases
    ]
    for phase in phases:
        if not NAME_PATTERN.fullmatch(phase.name):
            diagnostics.errors.append(
                f"Scenario phase name '{phase.name}' must match [A-Za-z0-9_]+"
            )

    # The `phases` entry each step comes from, for `[scenario] skip`.
    step_entries = []
    expanded = [
        (entry, step)
        for entry, phase in enumerate(phases)
        for step in expand_scenario([phase], diagnostics, procedures)
    ]
    for entry, phase in expanded:
        if not phase.type:
            diagnostics.errors.append(f"Scenario phase '{phase.name}' is missing 'type'")
        elif not (command_cls := commands.get(phase.type)):
            diagnostics.errors.append(
                f"Scenario phase '{phase.name}' has unknown type '{phase.type}'"
            )
        else:
            parse = partial(command_cls.from_phase, test_config=test_config)
            if (command := parse_phase(phase, parse, diagnostics)) is not None:
                plan.steps.append((phase, command))
                step_entries.append(entry)

    for command_cls in dict.fromkeys(type(command) for _, command in plan.steps):
        diagnostics.errors += command_cls.check_plan(plan.steps)

    labels = dict.fromkeys(phase.stats_label for phase, _ in plan.steps if phase.stats_label)
    for label in labels:
        if not NAME_PATTERN.fullmatch(label):
            diagnostics.errors.append(f"Stats label '{label}' must match [A-Za-z0-9_]+")

    plan.segments = plan_segments([phase for phase, _ in plan.steps])
    for label, count in Counter(segment.label for segment in plan.segments).items():
        if count > 1:
            diagnostics.errors.append(
                f"Stats label '{label}' is used by {count} separate stats segments"
            )

    plan.reporters = select_reporters(plan, diagnostics, test_config, reporters)
    resolve_skip(plan, step_entries, scenario, diagnostics)
    return plan, diagnostics


def unreferenced_section_errors(test_config: TestConfig, scenario: ScenarioSettings) -> list[str]:
    """Flag a [scenario:X] or [kpi:X] that the test file or an override defines, but nobody uses.

    A section inherited from a scenario file may go unused: a variant leaves out a base phase.
    """
    configured = test_config.scenario_kpis_settings
    reporters = configured.reporters if configured else []
    used = {"scenario": set(scenario.phases), "kpi": set(reporters)}
    local = test_config.local_sections
    if local is None:
        local = set(test_config.config.sections())

    errors = []
    for section in sorted(local):
        kind, _, name = section.partition(":")
        if kind in used and name and ":" not in name and name not in used[kind]:
            what = "phases" if kind == "scenario" else "reporters"
            errors.append(f"Section [{section}] is not listed in {what}")
    return errors


def resolve_skip(
    plan: ScenarioPlan,
    step_entries: list[int],
    scenario: ScenarioSettings,
    diagnostics: PlanDiagnostics,
):
    """Resolve `[scenario] skip` to step indices and take them out of the plan.

    A name without '-' is an entry of `phases`: it skips the entry's expanded steps. A name with
    '-' is one expanded step. `name#N` picks the Nth occurrence, in plan order. A stats segment
    holding a skipped step is dropped, and a reporter left selecting nothing is too.
    """
    skipped = set()
    for token in scenario.skip:
        name, _, number = token.partition("#")
        if "#" in token and not (number.isdigit() and int(number) >= 1):
            diagnostics.errors.append(f"Skip '{token}': '#N' must be a positive number")
            continue

        if "-" in name:
            matches = [{i} for i, (phase, _) in enumerate(plan.steps) if phase.name == name]
        else:
            matches = [
                {i for i, entry in enumerate(step_entries) if entry == position}
                for position, entry_name in enumerate(scenario.phases)
                if entry_name == name
            ]
        if not matches:
            diagnostics.errors.append(f"Skip '{token}': no such phase or step")
        elif not number:
            skipped.update(*matches)
        elif int(number) > len(matches):
            diagnostics.errors.append(
                f"Skip '{token}': there are only {len(matches)} occurrences of '{name}'"
            )
        else:
            skipped.update(matches[int(number) - 1])

    if not skipped:
        return

    dropped = {segment.label for segment in plan.segments if skipped & set(segment.indices)}
    for segment in plan.segments:
        if segment.label in dropped:
            diagnostics.warnings.append(
                f"Dropping stats segment '{segment.label}': a step in it is skipped"
            )
    plan.segments = [segment for segment in plan.segments if segment.label not in dropped]
    plan.skipped = frozenset(skipped)

    kept = []
    for reporter in plan.reporters:
        reporter.selected = frozenset(
            item
            for item in reporter.selected
            if item not in skipped and item not in dropped
        )
        reporter.key_phases -= skipped
        if reporter.selected:
            kept.append(reporter)
        else:
            diagnostics.warnings.append(
                f"Scenario KPI '{reporter.name}' selects nothing once phases are skipped, "
                "so it will not report"
            )
    plan.reporters = kept


def expand_scenario(
    phases: list[ScenarioPhase],
    diagnostics: PlanDiagnostics,
    procedures: dict[str, type[ScenarioProcedure]],
    stack: Optional[list[str]] = None,
) -> list[ScenarioPhase]:
    stack = stack or []
    expanded_phases = []

    for phase in phases:
        if phase.type != "procedure":
            expanded_phases.append(phase)
            continue

        procedure_name = phase.procedure or phase.name
        if procedure_name in stack:
            cycle = " -> ".join(stack + [procedure_name])
            diagnostics.errors.append(f"Procedure recursion detected: {cycle}")
        elif not (procedure_cls := procedures.get(procedure_name)):
            diagnostics.errors.append(
                f"Scenario phase '{phase.name}' references unknown procedure '{procedure_name}'"
            )
        else:
            nested_phases = parse_phase(phase, procedure_cls.expand, diagnostics) or []
            expanded_phases.extend(
                expand_scenario(nested_phases, diagnostics, procedures, stack + [procedure_name])
            )

    return expanded_phases


T = TypeVar("T")


def parse_phase(
    phase: ScenarioPhase, parse: Callable[[ScenarioPhase], T], diagnostics: PlanDiagnostics
) -> Optional[T]:
    """Run `parse` on a copy of `phase`, recording its error or any options it did not pop."""
    scratch = replace(phase, options=dict(phase.options))
    try:
        result = parse(scratch)
    except ValueError as error:
        diagnostics.errors.append(f"Scenario phase '{phase.name}' ({phase.type}): {error}")
        return None

    if unknown := sorted(scratch.options):
        diagnostics.warnings.append(
            f"Scenario phase '{phase.name}' ({phase.type}) ignores unknown options: {unknown}"
        )
    return result


def phase_from_parent(parent: ScenarioPhase, phase_name: str, options: dict) -> ScenarioPhase:
    child_name = f"{parent.name}-{phase_name}"
    child_options = dict(options)
    if parent.stats:
        child_options.setdefault("stats", "true")
        if parent.stats_label:
            child_options.setdefault("stats_label", parent.stats_label)
    return ScenarioPhase.from_options(child_name, child_options)


class LoadAndVerifyProcedure(ScenarioProcedure):
    NAME = "load_and_verify"

    @classmethod
    def expand(cls, parent: ScenarioPhase) -> list[ScenarioPhase]:
        return [
            phase_from_parent(parent, "load", {"type": "load"}),
            phase_from_parent(parent, "wait_for_persistence", {"type": "wait_for_persistence"}),
            phase_from_parent(parent, "check_num_items", {"type": "check_num_items"}),
        ]


class KvFbrRebalanceProcedure(ScenarioProcedure):
    """A setup rebalance: file-based, with cache transfer on, whatever the test measures.

    It is one `rebalance` step that takes the `[rebalance:<name>]` options except for these two,
    which the procedure forces.
    """

    NAME = "kv_fbr_rebalance"

    @classmethod
    def expand(cls, parent: ScenarioPhase) -> list[ScenarioPhase]:
        return [
            phase_from_parent(
                parent,
                "rebalance",
                {
                    "type": "rebalance",
                    "rebalance": parent.options.pop("rebalance", None) or parent.name,
                    "enable_kv_fbr": "true",
                    "enable_cache_transfer": "true",
                },
            )
        ]


@dataclass(frozen=True)
class WaitCommand(PhaseCommand):
    NAME = "wait"
    time: int = 0

    @classmethod
    def from_phase(cls, phase: ScenarioPhase, test_config: TestConfig) -> "WaitCommand":
        return cls(time=int(phase.options.pop("time", 0)))

    def execute(self, services: ScenarioServices, state: ScenarioState, record: PhaseRecord):
        if self.time > 0:
            logger.info(f"Waiting {self.time} seconds")
            time.sleep(self.time)


@dataclass(frozen=True)
class NoopCommand(PhaseCommand):
    NAME = "noop"

    def execute(self, services: ScenarioServices, state: ScenarioState, record: PhaseRecord):
        return


@dataclass(frozen=True)
class LoadCommand(PhaseCommand):
    NAME = "load"

    def execute(self, services: ScenarioServices, state: ScenarioState, record: PhaseRecord):
        services.workloads.load()


@dataclass(frozen=True)
class AccessCommand(PhaseCommand):
    NAME = "access"
    settings: Optional[AccessSettings] = field(default=None, repr=False)

    @classmethod
    def from_phase(cls, phase: ScenarioPhase, test_config: TestConfig) -> "AccessCommand":
        workload = phase.options.pop("workload", None)
        return cls(settings=resolve_access_settings(workload, test_config))

    def execute(self, services: ScenarioServices, state: ScenarioState, record: PhaseRecord):
        services.workloads.access(settings=self.settings)


@dataclass(frozen=True)
class BackgroundAccessCommand(PhaseCommand):
    NAME = "access_bg"
    # Raw option value: a null workload ("none") means stop the running one.
    workload: Optional[str] = None
    settings: Optional[AccessSettings] = field(default=None, repr=False)
    time: int = 0

    @classmethod
    def from_phase(cls, phase: ScenarioPhase, test_config: TestConfig) -> "BackgroundAccessCommand":
        workload = phase.options.pop("workload", None) or None
        return cls(
            workload=workload,
            settings=resolve_access_settings(workload, test_config),
            time=int(phase.options.pop("time", 0)),
        )

    def execute(self, services: ScenarioServices, state: ScenarioState, record: PhaseRecord):
        if self.workload:
            if is_null_workload(self.workload):
                services.workloads.stop_all()
            else:
                services.workloads.access_bg(self.workload, self.settings)

        if self.time > 0:
            logger.info(f"Waiting {self.time} seconds while running background workload")
            time.sleep(self.time)


@dataclass(frozen=True)
class StopWorkloadCommand(PhaseCommand):
    NAME = "stop_workload"
    time: int = 0

    @classmethod
    def from_phase(cls, phase: ScenarioPhase, test_config: TestConfig) -> "StopWorkloadCommand":
        return cls(time=int(phase.options.pop("time", 0)))

    def execute(self, services: ScenarioServices, state: ScenarioState, record: PhaseRecord):
        if self.time > 0:
            logger.info(f"Waiting {self.time} seconds before stopping background workload")
            time.sleep(self.time)
        services.workloads.stop_all()


@dataclass(frozen=True)
class WaitForPersistenceCommand(PhaseCommand):
    NAME = "wait_for_persistence"

    def execute(self, services: ScenarioServices, state: ScenarioState, record: PhaseRecord):
        services.workloads.wait_for_persistence()


@dataclass(frozen=True)
class WaitForMagmaDataCompactionsCommand(PhaseCommand):
    NAME = "wait_for_magma_data_compactions"

    def execute(self, services: ScenarioServices, state: ScenarioState, record: PhaseRecord):
        services.workloads.wait_for_magma_data_compactions()


@dataclass(frozen=True)
class CheckNumItemsCommand(PhaseCommand):
    NAME = "check_num_items"
    # None means use [load] items_tolerance_percent.
    tolerance_percent: Optional[float] = None

    @classmethod
    def from_phase(cls, phase: ScenarioPhase, test_config: TestConfig) -> "CheckNumItemsCommand":
        if (tolerance_percent := phase.options.pop("tolerance_percent", None)) is not None:
            tolerance_percent = float(tolerance_percent)
        return cls(tolerance_percent=tolerance_percent)

    def execute(self, services: ScenarioServices, state: ScenarioState, record: PhaseRecord):
        services.workloads.check_num_items(self.tolerance_percent)


def resolve_rebalance_settings(
    name: str, phase_options: dict, test_config: TestConfig
) -> RebalanceSettings:
    """Return the settings of rebalance `name`: its `[rebalance:<name>]` section over `[rebalance]`.

    `enable_kv_fbr` and `enable_cache_transfer` in `phase_options` are popped and win over both.
    """
    options = test_config.named_sections("rebalance", base="rebalance").get(name)
    if options is None:
        raise ScenarioConfigError(f"unknown rebalance '{name}'")
    options = dict(options)
    for option in ("enable_kv_fbr", "enable_cache_transfer"):
        if (value := phase_options.pop(option, None)) is not None:
            options[option] = value
    return RebalanceSettings(options)


@dataclass(frozen=True)
class OverwriteCommand(PhaseCommand):
    NAME = "overwrite"
    # Fraction of [load] items to overwrite past the magma fragmentation threshold.
    extra_fraction: float = 0

    @classmethod
    def from_phase(cls, phase: ScenarioPhase, test_config: TestConfig) -> "OverwriteCommand":
        extra_fraction = float(phase.options.pop("extra_fraction", 0))
        if extra_fraction < 0:
            raise ScenarioConfigError(f"extra_fraction must not be negative, got {extra_fraction}")
        return cls(extra_fraction=extra_fraction)

    def execute(self, services: ScenarioServices, state: ScenarioState, record: PhaseRecord):
        services.workloads.overwrite(self.extra_fraction)


@dataclass(frozen=True)
class RebalanceCommand(PhaseCommand):
    """Run the rebalance named by the `rebalance` option (default: the phase name).

    `enable_kv_fbr` and `enable_cache_transfer` are resolved per rebalance. Precedence, highest
    first: the phase's own option, `[rebalance:<name>]`, `[rebalance]`, the default. FBR is set
    just before the rebalance. Cache transfer is not: changing it takes a bucket restart, so a
    `set_cache_transfer_state` phase applies it, and the plan check rejects a mismatch.
    """

    NAME = "rebalance"
    name: str
    settings: RebalanceSettings = field(repr=False)

    @classmethod
    def from_phase(cls, phase: ScenarioPhase, test_config: TestConfig) -> "RebalanceCommand":
        rebalance_name = phase.options.pop("rebalance", None) or phase.name
        settings = resolve_rebalance_settings(rebalance_name, phase.options, test_config)
        if len(settings.nodes_after) != len(test_config.cluster.initial_nodes):
            raise ScenarioConfigError(f"nodes_after mismatch in rebalance '{rebalance_name}'")
        return cls(name=rebalance_name, settings=settings)

    @classmethod
    def check_plan(cls, steps: list[tuple[ScenarioPhase, PhaseCommand]]) -> list[str]:
        """Check that every rebalance finds cache transfer in the state it needs.

        The state starts as on (the server default) and each `set_cache_transfer_state` phase
        changes it.
        """
        errors = []
        cache_transfer = True
        for phase, command in steps:
            if isinstance(command, SetCacheTransferStateCommand):
                cache_transfer = command.enabled
            elif isinstance(command, cls):
                if (wanted := command.settings.enable_cache_transfer) != cache_transfer:
                    errors.append(
                        f"Scenario phase '{phase.name}': rebalance '{command.name}' needs cache "
                        f"transfer {'on' if wanted else 'off'} but it is "
                        f"{'on' if cache_transfer else 'off'} here; add a "
                        "set_cache_transfer_state phase for it before the warm-up"
                    )
        return errors

    def execute(self, services: ScenarioServices, state: ScenarioState, record: PhaseRecord):
        record.metadata["rebalance"] = self.name
        services.topology.set_kv_file_based_rebalance_state(self.settings.enable_kv_fbr)
        nodes_before = services.topology.node_counts
        start_time = time.time()
        services.topology.rebalance(self.settings)
        record.metadata.update(
            nodes_before=nodes_before,
            nodes_after=services.topology.node_counts,
            rebalance_time=time.time() - start_time,
        )


@dataclass(frozen=True)
class SetCacheTransferStateCommand(PhaseCommand):
    """Apply the `enable_cache_transfer` of the rebalance named by `rebalance`.

    The buckets restart if the value changes, so put this phase before the warm-up that refills
    the cache, and after anything the restart must not interrupt.
    """

    NAME = "set_cache_transfer_state"
    rebalance: str
    enabled: bool

    @classmethod
    def from_phase(
        cls, phase: ScenarioPhase, test_config: TestConfig
    ) -> "SetCacheTransferStateCommand":
        if not (rebalance_name := phase.options.pop("rebalance", None)):
            raise ScenarioConfigError("missing 'rebalance'")
        settings = resolve_rebalance_settings(rebalance_name, {}, test_config)
        return cls(rebalance=rebalance_name, enabled=settings.enable_cache_transfer)

    def execute(self, services: ScenarioServices, state: ScenarioState, record: PhaseRecord):
        restarted = services.topology.set_cache_transfer_state(self.enabled)
        record.metadata.update(cache_transfer=self.enabled, bucket_restarted=restarted)


class RebalanceTimeReporter(ScenarioReporter):
    NAME = "rebalance_time"
    SCOPE = "phase"
    PHASE_COMMANDS = (RebalanceCommand,)

    def report(
        self, scope: PhaseRecord, state: ScenarioState, metrics: MetricsServices
    ) -> list[KPI]:
        if (rebalance_time := scope.metadata.get("rebalance_time")) is None:
            return []
        return [metrics.metrics.rebalance_time_kpi(rebalance_time)]


def window_title(position: str, phase: PhaseRecord) -> str:
    return f"{position} {phase.title or phase.name}"


class KVLatencyReporter(ScenarioReporter):
    NAME = "kv_latency"
    COLLECTORS = frozenset({"latency"})
    SCOPE = "segment"
    PHASE_COMMANDS = (RebalanceCommand,)
    DEFAULT_OPERATIONS = ("get", "set", "durable_set")

    def report(
        self, scope: StatsSegmentRecord, state: ScenarioState, metrics: MetricsServices
    ) -> list[KPI]:
        operations = self.settings.operations or list(self.DEFAULT_OPERATIONS)
        percentiles = self.settings.percentiles
        if percentiles is None:
            percentiles = metrics.test_config.access_settings.latency_percentiles
        windows = self._build_windows(scope)

        kpis = []
        for operation in operations if windows else []:
            if self.settings.average:
                kpis += metrics.metrics.avg_kv_latency_kpis(operation=operation, windows=windows)
            if percentiles:
                kpis += metrics.metrics.percentile_kv_latency_kpis(
                    operation=operation, percentiles=percentiles, windows=windows
                )
        return kpis

    def _build_windows(self, segment: StatsSegmentRecord) -> list[TimeseriesWindow]:
        rebalance_phases = [phase for phase in segment.phases if phase.index in self.key_phases]
        windows: list[TimeseriesWindow] = []

        requested = set(self.settings.windows or ["full", "before", "during", "after"])
        if "full" in requested or not rebalance_phases:
            windows.append(TimeseriesWindow(segment.start_ts_ms, segment.end_ts_ms, label="full"))

        if rebalance_phases and requested.intersection({"before", "during", "after"}):
            cursor = segment.start_ts_ms
            for phase in rebalance_phases:
                if "before" in requested and phase.start_ts_ms > cursor:
                    windows.append(
                        TimeseriesWindow(
                            cursor,
                            phase.start_ts_ms,
                            label=f"before:{phase.name}",
                            title=window_title("before", phase),
                        )
                    )
                if "during" in requested:
                    windows.append(
                        TimeseriesWindow(
                            phase.start_ts_ms,
                            phase.end_ts_ms,
                            label=f"during:{phase.name}",
                            title=window_title("during", phase),
                        )
                    )
                cursor = phase.end_ts_ms

            if "after" in requested and cursor < segment.end_ts_ms:
                windows.append(
                    TimeseriesWindow(
                        cursor,
                        segment.end_ts_ms,
                        label=f"after:{rebalance_phases[-1].name}",
                        title=window_title("after", rebalance_phases[-1]),
                    )
                )

        return windows


class KVThroughputReporter(ScenarioReporter):
    NAME = "kv_throughput"
    COLLECTORS = frozenset({"ns_server"})
    SCOPE = "segment"

    def report(
        self, scope: StatsSegmentRecord, state: ScenarioState, metrics: MetricsServices
    ) -> list[KPI]:
        percentiles = self.settings.percentiles
        if percentiles is None:
            percentiles = metrics.test_config.access_settings.throughput_percentiles
        kpis = metrics.metrics.avg_ops_kpis() if self.settings.average else []
        return kpis + metrics.metrics.max_ops_kpis(percentiles=percentiles)


NULL_WORKLOADS = {"none", "null"}


def is_null_workload(workload: Optional[str]) -> bool:
    return bool(workload) and workload.lower() in NULL_WORKLOADS


def resolve_access_settings(
    workload: Optional[str], test_config: TestConfig
) -> Optional[AccessSettings]:
    """Return the [access:<workload>] settings, or None for no workload or a null workload."""
    if not workload or is_null_workload(workload):
        return None

    if (options := test_config.named_sections("access", base="access").get(workload)) is None:
        raise ScenarioConfigError(f"unknown workload '{workload}'")
    settings = AccessSettings(options)
    settings.configure(test_config)
    settings.workload_name = workload
    return settings


# DEBUG
class ScenarioDebugTest(PerfTest):
    COLLECTORS = {"latency": True}

    def run(self):
        self.run_scenario()
