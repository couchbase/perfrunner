"""Scenario plan building and the built-in phase commands, run against mocked services."""

import os
import shutil
import tempfile
from pathlib import Path
from unittest import TestCase
from unittest.mock import ANY, DEFAULT, MagicMock, Mock, call, patch

# perfrunner.tests imports perfrunner.helpers.worker, which refuses to load unless it knows which
# kind of worker it is configuring. Importing it does not connect to a broker or start anything.
os.environ.setdefault("WORKER_TYPE", "local")

from perfrunner.helpers.metrics import KPI  # noqa: E402
from perfrunner.metrics.promagent import PrometheusAgent  # noqa: E402
from perfrunner.settings import (  # noqa: E402
    PhaseSettings,
    RebalanceSettings,
    ScenarioKPISettings,
    ScenarioPhase,
    TestConfig,
)
from perfrunner.tests import PerfTest, scenario  # noqa: E402
from perfrunner.tests.scenario import (  # noqa: E402
    KVLatencyReporter,
    KVThroughputReporter,
    PhaseRecord,
    PlanDiagnostics,
    ScenarioConfigError,
    ScenarioKPIError,
    ScenarioKPIManager,
    ScenarioReporter,
    ScenarioRunner,
    ScenarioServices,
    ScenarioState,
    ScenarioStatsManager,
    ScenarioTeardownError,
    StatsSegmentRecord,
    StatsServices,
    TopologyService,
    WorkloadServices,
    build_plan,
    plan_segments,
)


def parse_config(text: str, unreferenced_check: bool = False, override=None) -> TestConfig:
    """Parse config text.

    Fixtures share bases that define more sections than each test lists, as a scenario file does,
    so by default no section counts as local: the unreferenced-section check is off.
    """
    with tempfile.NamedTemporaryFile("w", suffix=".test", delete=False) as config_file:
        config_file.write(text)
    try:
        test_config = TestConfig()
        test_config.parse(config_file.name, override=override)
        if not unreferenced_check:
            test_config.local_sections = set()
        return test_config
    finally:
        os.remove(config_file.name)


def run_scenario(text: str) -> tuple[ScenarioState, Mock]:
    services = Mock()
    plan, diagnostics = build_plan(parse_config(text))
    diagnostics.check()
    state = ScenarioRunner(plan, services).run()
    return state, services


CACHE_TRANSFER_CONFIG = """
[cluster]
initial_nodes = 1

[rebalance:measured]
nodes_after = 1
enable_cache_transfer = false

[rebalance:setup_reb]
nodes_after = 1
"""
SET_CT_PHASE = """
[scenario:set_ct]
type = set_cache_transfer_state
rebalance = measured
"""
MEASURED_PHASE = """
[scenario:measured]
type = rebalance
"""
SETUP_PHASE = """
[scenario:setup]
type = procedure
procedure = kv_fbr_rebalance
rebalance = setup_reb
"""


class ScenarioCommandTest(TestCase):
    def test_each_rebalance_sets_fbr_from_phase_then_named_then_base(self):
        _, services = run_scenario(
            """
[cluster]
initial_nodes = 1

[rebalance]
enable_kv_fbr = false

[rebalance:base]
nodes_after = 1

[rebalance:named]
nodes_after = 1
enable_kv_fbr = true

[scenario]
phases = from_base, from_named, from_phase

[scenario:from_base]
type = rebalance
rebalance = base

[scenario:from_named]
type = rebalance
rebalance = named

[scenario:from_phase]
type = rebalance
rebalance = base
enable_kv_fbr = true
"""
        )

        self.assertEqual(
            services.topology.set_kv_file_based_rebalance_state.call_args_list,
            [call(False), call(True), call(True)],
        )

    def test_fbr_procedure_forces_fbr_and_cache_transfer_on_in_one_rebalance(self):
        text = """
[cluster]
initial_nodes = 1

[rebalance]
enable_kv_fbr = false
enable_cache_transfer = false

[rebalance:r]
nodes_after = 1

[scenario]
phases = fbr

[scenario:fbr]
type = procedure
procedure = kv_fbr_rebalance
rebalance = r
"""
        plan, diagnostics = build_plan(parse_config(text))
        diagnostics.check()

        [(phase, command)] = plan.steps
        self.assertEqual(phase.name, "fbr-rebalance")
        self.assertEqual(command.name, "r")
        self.assertIs(command.settings.enable_kv_fbr, True)
        self.assertIs(command.settings.enable_cache_transfer, True)

    def test_fbr_procedure_without_rebalance_uses_the_one_named_after_it(self):
        text = """
[cluster]
initial_nodes = 1

[rebalance:fbr]
nodes_after = 1

[scenario]
phases = fbr

[scenario:fbr]
type = procedure
procedure = kv_fbr_rebalance
"""
        plan, diagnostics = build_plan(parse_config(text))
        diagnostics.check()

        [(phase, command)] = plan.steps
        self.assertEqual(phase.name, "fbr-rebalance")
        self.assertEqual(command.name, "fbr")

    def test_set_cache_transfer_state_applies_the_rebalances_setting(self):
        state, services = run_scenario(
            CACHE_TRANSFER_CONFIG + "[scenario]\nphases = set_ct\n" + SET_CT_PHASE
        )

        services.topology.set_cache_transfer_state.assert_called_once_with(False)
        [record] = state.phase_records
        self.assertEqual(record.metadata["cache_transfer"], False)

    def test_a_rebalance_needing_a_different_cache_transfer_state_is_a_plan_error(self):
        errors = plan_errors(
            CACHE_TRANSFER_CONFIG + "[scenario]\nphases = measured\n" + MEASURED_PHASE
        )
        self.assertEqual(len(errors), 1)
        self.assertIn("rebalance 'measured' needs cache transfer off but it is on here", errors[0])

        for phases in ("set_ct, measured", "setup, set_ct, measured"):
            with self.subTest(phases=phases):
                text = CACHE_TRANSFER_CONFIG + f"[scenario]\nphases = {phases}\n"
                text += SET_CT_PHASE + MEASURED_PHASE + SETUP_PHASE
                self.assertEqual(plan_errors(text), [])

        # The setup rebalance forces cache transfer on, so it needs it back after a switch off.
        text = CACHE_TRANSFER_CONFIG + "[scenario]\nphases = set_ct, setup\n"
        errors = plan_errors(text + SET_CT_PHASE + SETUP_PHASE)
        self.assertEqual(len(errors), 1)
        self.assertIn("rebalance 'setup_reb' needs cache transfer on", errors[0])

    def test_set_cache_transfer_state_needs_a_known_rebalance(self):
        for option, fragment in (("", "missing 'rebalance'"), ("rebalance = nope\n", "unknown")):
            with self.subTest(option=option):
                text = (
                    CACHE_TRANSFER_CONFIG
                    + "[scenario]\nphases = p\n[scenario:p]\ntype = set_cache_transfer_state\n"
                    + option
                )
                self.assertTrue(any(fragment in e for e in plan_errors(text)))

    def test_check_num_items_passes_tolerance_only_when_set(self):
        _, services = run_scenario(
            """
[cluster]
initial_nodes = 1

[scenario]
phases = from_load, exact, loose

[scenario:from_load]
type = check_num_items

[scenario:exact]
type = check_num_items
tolerance_percent = 0

[scenario:loose]
type = check_num_items
tolerance_percent = 2
"""
        )

        self.assertEqual(
            services.workloads.check_num_items.call_args_list,
            [call(None), call(0.0), call(2.0)],
        )

    def test_procedure_expands_into_child_phases(self):
        state, services = run_scenario(
            """
[cluster]
initial_nodes = 1

[scenario]
phases = setup

[scenario:setup]
type = procedure
procedure = load_and_verify
stats = true
stats_label = warmup
"""
        )

        self.assertEqual(
            [(record.name, record.type, record.stats_label) for record in state.phase_records],
            [
                ("setup-load", "load", "warmup"),
                ("setup-wait_for_persistence", "wait_for_persistence", "warmup"),
                ("setup-check_num_items", "check_num_items", "warmup"),
            ],
        )
        self.assertEqual(
            services.workloads.mock_calls,
            [call.load(), call.wait_for_persistence(), call.check_num_items(None)],
        )

    def test_options_nothing_reads_warn_and_the_phases_still_run(self):
        with patch.object(scenario.logger, "warning") as warning:
            state, _ = run_scenario(
                """
[cluster]
initial_nodes = 1

[rebalance:same]
nodes_after = 1

[scenario]
phases = pause, fbr

[scenario:pause]
type = wait
tme = 5

[scenario:fbr]
type = procedure
procedure = kv_fbr_rebalance
rebalance = same
reblance = same
"""
            )

        self.assertCountEqual(
            [warning_call.args[0] for warning_call in warning.call_args_list],
            [
                "Scenario phase 'pause' (wait) ignores unknown options: ['tme']",
                "Scenario phase 'fbr' (procedure) ignores unknown options: ['reblance']",
            ],
        )
        self.assertEqual(
            [record.name for record in state.phase_records],
            ["pause", "fbr-rebalance"],
        )

    def test_every_invalid_phase_is_reported_before_any_phase_runs(self):
        services = Mock()
        _, diagnostics = build_plan(
            parse_config(
                """
[cluster]
initial_nodes = 1

[scenario]
phases = first, no_workload, no_rebalance, bad_time, no_type, no_procedure

[scenario:first]
type = load

[scenario:no_workload]
type = access
workload = missing

[scenario:no_rebalance]
type = rebalance
rebalance = missing

[scenario:bad_time]
type = wait
time = soon

[scenario:no_type]
type = teleport

[scenario:no_procedure]
type = procedure
procedure = missing
"""
            )
        )

        with self.assertRaises(ScenarioConfigError) as raised:
            diagnostics.check()

        for error in (
            "Scenario phase 'no_workload' (access): unknown workload 'missing'",
            "Scenario phase 'no_rebalance' (rebalance): unknown rebalance 'missing'",
            "Scenario phase 'bad_time' (wait): invalid literal for int() with base 10: 'soon'",
            "Scenario phase 'no_type' has unknown type 'teleport'",
            "Scenario phase 'no_procedure' references unknown procedure 'missing'",
        ):
            self.assertIn(error, str(raised.exception))
        self.assertEqual(services.mock_calls, [])

    def test_background_access_with_null_workload_stops_the_running_one(self):
        state, services = run_scenario(
            """
[cluster]
initial_nodes = 1

[access:bg_1k]
throughput = 1000

[scenario]
phases = start, stop

[scenario:start]
type = access_bg
workload = bg_1k

[scenario:stop]
type = access_bg
workload = none
"""
        )

        self.assertEqual(
            services.workloads.mock_calls,
            [call.access_bg("bg_1k", ANY), call.stop_all()],
        )

    def test_scenario_configs_build_a_plan_without_diagnostics(self):
        # Registers the Fusion commands, procedures and reporters.
        import perfrunner.tests.fusion  # noqa: F401

        # A config may take its scenario from a scenario file, so select by the merged settings.
        configs = []
        for path in sorted(Path("tests").rglob("*.test")):
            if "scenario" in path.read_text():
                test_config = TestConfig()
                test_config.parse(str(path))
                if test_config.scenario_settings:
                    configs.append((path, test_config))
        self.assertTrue(configs, "No scenario configs found; this test is now vacuous")

        for path, test_config in configs:
            with self.subTest(config=str(path)):
                plan, diagnostics = build_plan(test_config)

                self.assertEqual(diagnostics, PlanDiagnostics())
                self.assertTrue(plan.steps)


CHAIN_CONFIG = """
[cluster]
initial_nodes = 4

[rebalance:in_to_5]
nodes_after = 5

[rebalance:out_to_4]
nodes_after = 4

[rebalance:swap_1]
nodes_after = 4
swap = 1

[rebalance:out_to_3]
nodes_after = 3
rebalance_timeout = 99
"""


class TopologyServiceTest(TestCase):
    def build(self):
        test_config = parse_config(CHAIN_CONFIG)
        spec = Mock(
            clusters=[("c1", [f"s{i}" for i in range(6)])],
            capella_infrastructure=False,
            using_private_cluster_ips=False,
            server_group_map={},
        )
        rest, monitor = Mock(), Mock(rebalance_timeout=5)
        topology = TopologyService(spec, test_config, rest, monitor, Mock())
        settings = {
            name: RebalanceSettings(options)
            for name, options in test_config.named_sections("rebalance").items()
        }
        return topology, settings, rest, monitor

    def test_rebalance_after_a_swap_uses_the_servers_in_the_cluster(self):
        topology, settings, rest, _ = self.build()

        for name in ("in_to_5", "out_to_4", "swap_1", "out_to_3"):
            topology.rebalance(settings[name])

        self.assertEqual(
            rest.mock_calls,
            [
                call.add_node("s0", "s4"),
                call.rebalance("s0", ["s0", "s1", "s2", "s3", "s4"], []),
                call.rebalance("s0", ["s0", "s1", "s2", "s3", "s4"], ["s4"]),
                call.add_node("s0", "s4"),
                call.rebalance("s0", ["s0", "s1", "s2", "s3", "s4"], ["s3"]),
                call.rebalance("s0", ["s0", "s1", "s2", "s4"], ["s4"]),
            ],
        )
        self.assertEqual(topology.members, {"c1": ["s0", "s1", "s2"]})
        self.assertEqual(topology.node_counts, [3])

    def test_step_rebalance_timeout_applies_during_the_rebalance_only(self):
        topology, settings, _, monitor = self.build()
        seen = []
        monitor.monitor_rebalance.side_effect = lambda _: seen.append(monitor.rebalance_timeout)

        topology.rebalance(settings["in_to_5"])
        topology.rebalance(settings["out_to_3"])

        self.assertEqual(seen, [5, 99])
        self.assertEqual(monitor.rebalance_timeout, 5)


class CacheTransferTopologyTest(TestCase):
    def build(self, bucket_info: dict):
        spec = Mock(clusters=[("c1", ["s0"])], masters=["s0"])
        rest, cluster = Mock(), Mock()
        rest.get_bucket_info.return_value = bucket_info
        topology = TopologyService(
            spec, parse_config(CACHE_TRANSFER_CONFIG), rest, Mock(), cluster
        )
        return topology, cluster

    def test_no_change_is_not_applied(self):
        for info, enabled in (({}, True), ({"dcpCacheTransferEnabled": False}, False)):
            with self.subTest(info=info):
                topology, cluster = self.build(info)

                self.assertFalse(topology.set_cache_transfer_state(enabled))
                self.assertEqual(cluster.mock_calls, [])

    def test_a_change_is_applied_and_the_buckets_restarted_once(self):
        for info, enabled in (({}, False), ({"dcpCacheTransferEnabled": False}, True)):
            with self.subTest(info=info):
                topology, cluster = self.build(info)

                self.assertTrue(topology.set_cache_transfer_state(enabled))
                self.assertEqual(
                    cluster.mock_calls,
                    [
                        call.configure_bucket_internal_settings(
                            {"dcpCacheTransferEnabled": str(enabled).lower()}
                        ),
                        call.restart_buckets(),
                    ],
                )


class WorkloadServicesTest(TestCase):
    def test_background_workload_restarts_only_when_it_changes(self):
        test = Mock()
        workloads = WorkloadServices(test)

        with patch.object(PerfTest, "access_bg") as access_bg:
            workloads.access_bg("a", "settings_a")
            workloads.access_bg("a", "settings_a")
            self.assertEqual(access_bg.call_count, 1)

            workloads.access_bg("b", "settings_b")
            self.assertEqual(test.worker_manager.abort_all_tasks.call_count, 2)
            self.assertEqual(
                access_bg.call_args_list,
                [call(test, settings="settings_a"), call(test, settings="settings_b")],
            )
        self.assertEqual(workloads.background_workload, "b")

        workloads.stop_all()
        self.assertIsNone(workloads.background_workload)

    def test_workload_calls_bypass_subclass_overrides(self):
        names = ["load", "access", "access_bg", "wait_for_persistence", "check_num_items"]

        def boom(self, *args, **kwargs):
            raise AssertionError("subclass override must not be called")

        overriding_cls = type("OverridingPerfTest", (PerfTest,), {n: boom for n in names})
        test = object.__new__(overriding_cls)
        test.test_config = Mock()
        test.test_config.load_settings.items = 1
        test.worker_manager = Mock()
        workloads = WorkloadServices(test)

        with patch.multiple(PerfTest, **{n: DEFAULT for n in names}) as mocks:
            workloads.load()
            workloads.access("settings")
            workloads.access_bg("bg", "settings")
            workloads.wait_for_persistence()
            workloads.check_num_items()

        for name in names:
            mocks[name].assert_called_once()
            self.assertIs(mocks[name].call_args.args[0], test)

    def test_perftest_workload_methods_are_not_decorated(self):
        # A decorator-package wrapper (@with_stats, @timeit, ...) sets __wrapped__.
        for name in ["load", "access", "access_bg", "wait_for_persistence", "check_num_items"]:
            self.assertFalse(hasattr(vars(PerfTest)[name], "__wrapped__"), name)


class OverwriteTest(TestCase):
    """Overwrite up to the fragmentation threshold, plus `extra_fraction` of the items."""

    ITEMS = 750_000_000

    def overwrite_settings(self, fragmentation: int, extra_fraction: float):
        test = Mock()
        test.rest.get_auto_compaction_settings.return_value = {
            "autoCompactionSettings": {"magmaFragmentationPercentage": 50}
        }
        test.rest.get_bucket_stats.return_value = {
            "op": {"samples": {"couch_docs_fragmentation": [fragmentation]}}
        }
        test.test_config.buckets = ["bucket-1"]
        test.test_config.load_settings.items = self.ITEMS
        test.test_config.access_settings = Mock()

        with patch.object(PerfTest, "access") as access:
            WorkloadServices(test).overwrite(extra_fraction)
        return access.call_args.kwargs["settings"] if access.called else None

    def overwrite_ops(self, fragmentation: int, extra_fraction: float) -> int:
        settings = self.overwrite_settings(fragmentation, extra_fraction)
        return settings.ops if settings else 0

    def test_ignores_the_configured_key_skew(self):
        settings = self.overwrite_settings(0, 0)

        self.assertEqual(settings.power_alpha, 0)
        self.assertEqual(settings.zipf_alpha, 0)
        self.assertEqual(settings.working_set, PhaseSettings.WORKING_SET)
        self.assertEqual(settings.working_set_move_time, PhaseSettings.WORKING_SET_MOVE_TIME)

    def test_overwrites_up_to_the_threshold(self):
        self.assertEqual(self.overwrite_ops(0, 0), self.ITEMS)

    def test_extra_fraction_goes_past_the_threshold(self):
        self.assertEqual(self.overwrite_ops(0, 0.1), 825_000_000)

    def test_skips_near_the_threshold(self):
        self.assertEqual(self.overwrite_ops(49, 0), 0)

    def test_extra_fraction_is_the_minimum_near_the_threshold(self):
        self.assertEqual(self.overwrite_ops(49, 0.1), 75_000_000)

    def test_ops_round_up_to_100k(self):
        self.assertEqual(self.overwrite_ops(49, 0.00001), 100_000)

    def test_negative_extra_fraction_is_a_plan_error(self):
        errors = plan_errors(
            "[cluster]\ninitial_nodes = 1\n[scenario]\nphases = frag\n"
            "[scenario:frag]\ntype = overwrite\nextra_fraction = -0.1\n"
        )
        self.assertTrue(any("must not be negative" in error for error in errors), errors)


class StatsServicesTest(TestCase):
    def test_segment_drains_spring_files_before_its_agent_starts(self):
        test = Mock()
        test.test_config.stats_settings.enabled = True
        test.COLLECTORS = {"latency": True}
        test.stats_settings.extra_collectors = []
        test.collector_agent = MagicMock(spec=PrometheusAgent)
        agent = test.collector_agent

        def assert_not_entered():
            agent.__enter__.assert_not_called()

        test.cleanup_spring_data_files.side_effect = assert_not_entered

        stats = StatsServices(test)
        opened = stats.open_agent("seg")

        self.assertIs(opened, agent)
        test.cleanup_spring_data_files.assert_called_once()
        agent.__enter__.assert_called_once()

        stats.close_agent(opened)
        agent.__exit__.assert_called_once()
        test.cleanup_spring_data_files.assert_called_once()


KPI_BASE = """
[cluster]
initial_nodes = 1

[rebalance:r]
nodes_after = 1

[scenario:reb]
type = rebalance
rebalance = r

[scenario:seg_reb]
type = rebalance
rebalance = r
stats = true
stats_label = seg_a

[scenario:seg_noop]
type = noop
stats = true
stats_label = seg_a
"""


def plan_errors(text: str, **kwargs) -> list[str]:
    return build_plan(parse_config(text, **kwargs))[1].errors


class ScenarioPlanValidationTest(TestCase):
    def assert_error(self, text: str, fragment: str):
        errors = plan_errors(text)
        self.assertTrue(any(fragment in e for e in errors), f"{fragment!r} not in {errors}")

    def test_names_must_use_the_allowed_characters(self):
        self.assert_error(
            KPI_BASE + "[scenario]\nphases = reb, bad.name\n[scenario:bad.name]\ntype = noop\n",
            "'bad.name' must match",
        )
        self.assert_error(
            KPI_BASE
            + "[scenario]\nphases = a\n[scenario:a]\ntype = noop\nstats = true\n"
            + "stats_label = x.y\n",
            "Stats label 'x.y' must match",
        )

    def test_a_stats_label_cannot_be_reused_by_separate_segments(self):
        self.assert_error(
            KPI_BASE + "[scenario]\nphases = seg_reb, reb, seg_noop\n", "'seg_a' is used by 2"
        )

    def test_unknown_reporter_and_wrong_kind_of_filter(self):
        base = KPI_BASE + "[scenario]\nphases = reb, seg_reb\n[scenario_kpis]\nreporters = k\n"
        self.assert_error(base + "[kpi:k]\ntype = nope\n", "unknown reporter type 'nope'")
        self.assert_error(
            base + "[kpi:k]\ntype = kv_throughput\nphases = reb\n", "'phases' does not apply"
        )
        self.assert_error(
            base + "[kpi:k]\ntype = rebalance_time\nsegments = seg_a\n",
            "'segments' does not apply",
        )

    def test_a_statistic_that_is_not_a_number_is_a_plan_error(self):
        base = KPI_BASE + "[scenario]\nphases = reb\n[scenario_kpis]\nreporters = k\n"
        self.assert_error(
            base + "[kpi:k]\ntype = rebalance_time\nstatistics = avg, p9x\n",
            "Scenario KPI 'k': could not convert",
        )

    def test_filters_must_match_something_the_kpi_can_report_on(self):
        base = KPI_BASE + "[scenario]\nphases = reb, seg_reb, seg_noop\n"
        base += "[scenario_kpis]\nreporters = k\n[kpi:k]\n"
        self.assert_error(base + "type = rebalance_time\nphases = missing\n", "does not exist")
        self.assert_error(
            base + "type = rebalance_time\nphases = seg_noop\n", "not a phase this KPI can"
        )
        self.assert_error(base + "type = kv_throughput\nsegments = missing\n", "does not exist")

    def test_empty_selection_and_overlapping_instances_are_errors(self):
        base = KPI_BASE + "[scenario]\nphases = seg_noop\n[scenario_kpis]\nreporters = k\n"
        self.assert_error(base + "[kpi:k]\ntype = rebalance_time\n", "selects nothing")

        base = KPI_BASE + "[scenario]\nphases = reb\n[scenario_kpis]\nreporters = k1, k2\n"
        self.assert_error(
            base + "[kpi:k1]\ntype = rebalance_time\n[kpi:k2]\ntype = rebalance_time\n",
            "overlaps",
        )

    def test_a_reported_phase_cannot_be_listed_twice_but_an_unreported_one_can(self):
        base = KPI_BASE + "[scenario_kpis]\nreporters = k\n"
        base += "[kpi:k]\ntype = rebalance_time\nphases = reb\n"
        self.assert_error(base + "[scenario]\nphases = reb, seg_noop, reb\n", "used by 2")
        self.assertEqual(
            plan_errors(base + "[scenario]\nphases = reb, seg_noop, seg_noop, seg_noop\n"),
            [],
        )

    def test_a_procedure_parent_selects_its_rebalance_child(self):
        errors = plan_errors(
            KPI_BASE
            + """
[scenario]
phases = fbr
[scenario:fbr]
type = procedure
procedure = kv_fbr_rebalance
rebalance = r
[scenario_kpis]
reporters = k
[kpi:k]
type = rebalance_time
phases = fbr
"""
        )
        self.assertEqual(errors, [])


class FakeReporter(ScenarioReporter):
    fail = False

    def report(self, scope, state, metrics):
        if self.fail:
            raise RuntimeError("boom")
        return [KPI((self.KEY,), 1, "T")]


class FakePhaseReporter(FakeReporter):
    SCOPE = "phase"
    PHASE_COMMANDS = (scenario.RebalanceCommand,)
    KEY = "pk"


class FakeSegmentReporter(FakeReporter):
    SCOPE = "segment"
    KEY = "sk"


class FakeScenarioReporter(FakeReporter):
    SCOPE = "scenario"
    KEY = "ck"


FAKE_REGISTRY = {
    "phase_rep": FakePhaseReporter,
    "segment_rep": FakeSegmentReporter,
    "scenario_rep": FakeScenarioReporter,
}

KPI_RUN = (
    KPI_BASE
    + """
[scenario_kpis]
reporters = phase_rep, segment_rep, scenario_rep
"""
)


def run_with_kpis(text, services=None, post=None, override=None):
    """Return (posted (id, snapshots) pairs, KPI manager, runner) for a scenario with fake KPIs."""
    test_config = parse_config(text, override=override)
    stats = Mock(snapshots=["snap"], use_prometheus=False)
    stats.prometheus_phase.return_value = None
    metrics = MagicMock(test_config=test_config, stats=stats)
    metrics.metrics.kpi_metric_info.side_effect = lambda kpi, label, scope_title, title: {
        "id": "_".join(["cfg", *([label] if label else []), *kpi.key]),
        "orderBy": "o{index}",
        "scope_title": scope_title,
        "title": title,
    }
    posted = []
    metrics.reporter.post.side_effect = post or (
        lambda value, snapshots, info: posted.append((info["id"], snapshots))
    )
    manager = ScenarioKPIManager(metrics)
    plan, diagnostics = build_plan(test_config, reporters=FAKE_REGISTRY)
    diagnostics.check()
    runner = ScenarioRunner(plan, services or Mock(), ScenarioStatsManager(stats, manager), manager)
    return posted, manager, runner


class ScenarioKPIManagerTest(TestCase):
    def test_kpis_post_as_soon_as_their_scope_finishes(self):
        posted, _, runner = run_with_kpis(KPI_RUN + "[scenario]\nphases = reb, seg_reb, seg_noop\n")
        runner.run()

        self.assertEqual(
            posted,
            [
                ("cfg_reb_pk", []),  # outside a segment: at once
                ("cfg_seg_reb_pk", ["snap"]),  # inside one: when it closes, with its snapshots
                ("cfg_seg_a_sk", ["snap"]),
                ("cfg_ck", []),  # scenario scope has no scope label
            ],
        )

    def test_a_failed_phase_and_its_segment_are_skipped_but_earlier_ones_post(self):
        services = Mock()
        services.workloads.load.side_effect = [None, RuntimeError("load failed")]
        posted, manager, runner = run_with_kpis(
            KPI_RUN
            + """
[scenario]
phases = seg_reb, seg_load, other_reb, other_load
[scenario:seg_load]
type = load
stats = true
stats_label = seg_a
[scenario:other_reb]
type = rebalance
rebalance = r
stats = true
stats_label = seg_b
[scenario:other_load]
type = load
stats = true
stats_label = seg_b
""",
            services,
        )
        with self.assertRaisesRegex(RuntimeError, "load failed"):
            runner.run()

        self.assertEqual(
            [i for i, _ in posted], ["cfg_seg_reb_pk", "cfg_seg_a_sk", "cfg_other_reb_pk"]
        )
        self.assertEqual(manager.errors, [])

    def test_a_phase_that_exits_is_failed_like_one_that_raises(self):
        # logger.interrupt, e.g. "Rebalance failed", raises SystemExit, which is not an Exception.
        services = Mock()
        services.workloads.load.side_effect = SystemExit(1)
        posted, manager, runner = run_with_kpis(
            KPI_RUN + "[scenario]\nphases = reb, seg_reb, ld\n[scenario:ld]\ntype = load\n"
            "stats = true\nstats_label = seg_a\n",
            services,
        )
        with self.assertRaises(SystemExit):
            runner.run()

        # seg_reb passed, so its KPI posts. The segment's KPI does not, because its last phase
        # failed, and neither do the scenario's.
        self.assertEqual([i for i, _ in posted], ["cfg_reb_pk", "cfg_seg_reb_pk"])
        self.assertEqual(manager.errors, [])
        services.teardown.assert_called_once_with()

    def test_a_rebalance_that_exits_posts_no_kpi(self):
        services = Mock()
        services.topology.rebalance.side_effect = SystemExit(1)
        # No segment here, so only the phase and scenario reporters are selected.
        posted, manager, runner = run_with_kpis(
            KPI_BASE + "[scenario_kpis]\nreporters = phase_rep, scenario_rep\n"
            "[scenario]\nphases = reb\n",
            services,
        )
        with self.assertRaises(SystemExit):
            runner.run()

        self.assertEqual(posted, [])
        self.assertEqual(manager.errors, [])

    def test_a_reporter_that_raises_does_not_stop_the_others(self):
        posted, manager, runner = run_with_kpis(
            KPI_RUN + "[scenario]\nphases = seg_reb, seg_noop\n"
        )
        FakePhaseReporter.fail = True
        try:
            with self.assertRaises(ScenarioKPIError) as raised:
                runner.run()
        finally:
            FakePhaseReporter.fail = False

        self.assertEqual([i for i, _ in posted], ["cfg_seg_a_sk", "cfg_ck"])
        self.assertIn("boom", str(raised.exception))
        self.assertEqual(len(manager.errors), 1)

    def test_a_failed_post_is_not_fatal_until_the_end(self):
        calls = []

        def post(value, snapshots, info):
            calls.append(info["id"])
            if len(calls) == 1:
                raise OSError("showfast down")

        _, manager, runner = run_with_kpis(
            KPI_RUN + "[scenario]\nphases = seg_reb, seg_noop\n", post=post
        )
        with self.assertRaisesRegex(ScenarioKPIError, "showfast down"):
            runner.run()

        self.assertEqual(calls, ["cfg_seg_reb_pk", "cfg_seg_a_sk", "cfg_ck"])

    def test_a_duplicate_id_is_refused(self):
        posted, manager, runner = run_with_kpis(
            KPI_RUN + "[scenario]\nphases = seg_reb, seg_noop\n"
        )
        FakeSegmentReporter.report = lambda self, scope, state, metrics: [
            KPI(("sk",), 1, "T"),
            KPI(("sk",), 2, "T"),
        ]
        try:
            with self.assertRaisesRegex(ScenarioKPIError, "duplicate KPI id 'cfg_seg_a_sk'"):
                runner.run()
        finally:
            del FakeSegmentReporter.report

        self.assertEqual(posted.count(("cfg_seg_a_sk", ["snap"])), 1)

    def test_scenario_kpis_are_not_posted_when_the_scenario_fails(self):
        services = Mock()
        services.workloads.load.side_effect = RuntimeError("load failed")
        posted, _, runner = run_with_kpis(
            KPI_RUN + "[scenario]\nphases = reb, seg_reb, ld\n[scenario:ld]\ntype = load\n",
            services,
        )
        with self.assertRaisesRegex(RuntimeError, "load failed"):
            runner.run()

        self.assertEqual([i for i, _ in posted], ["cfg_reb_pk", "cfg_seg_reb_pk", "cfg_seg_a_sk"])


class ScenarioKPIShowFastTest(TestCase):
    def post_all(self, text):
        infos = []
        _, _, runner = run_with_kpis(
            KPI_RUN + text, post=lambda value, snapshots, info: infos.append(info)
        )
        runner.run()
        return infos

    def test_a_reporter_can_set_the_category_and_title(self):
        infos = self.post_all(
            "[scenario]\nphases = seg_reb, seg_noop\n"
            "[kpi:phase_rep]\ncategory = scaling\ntitle = Mine\n"
            "[kpi:segment_rep]\ncategory = latency\n"
        )

        self.assertEqual(
            [(i["id"], i.get("category"), i["title"]) for i in infos],
            [
                ("cfg_seg_reb_pk", "scaling", "Mine"),
                ("cfg_seg_a_sk", "latency", None),
                ("cfg_ck", None, None),
            ],
        )

    def test_the_order_by_index_counts_the_kpis_of_each_category(self):
        infos = self.post_all(
            "[scenario]\nphases = reb, seg_reb, seg_noop\n"
            "[kpi:phase_rep]\ncategory = scaling\n"
            "[kpi:segment_rep]\ncategory = scaling\n"
        )

        # reb and seg_reb post pk, then the segment's sk: three in "scaling"; ck is in no category.
        self.assertEqual(
            [(i["id"], i["orderBy"]) for i in infos],
            [
                ("cfg_reb_pk", "o1"),
                ("cfg_seg_reb_pk", "o2"),
                ("cfg_seg_a_sk", "o3"),
                ("cfg_ck", "o1"),
            ],
        )

    def test_a_phase_title_titles_its_kpis_and_the_segment_named_after_it(self):
        infos = self.post_all(
            "[scenario]\nphases = seg_a, seg_noop\n"
            "[scenario:seg_a]\ntype = rebalance\nrebalance = r\nstats = true\n"
            "title = Scale up\n"
        )

        self.assertEqual(
            [(i["id"], i["scope_title"]) for i in infos],
            [("cfg_seg_a_pk", "Scale up"), ("cfg_seg_a_sk", "Scale up"), ("cfg_ck", None)],
        )

    def test_a_segment_not_named_after_a_phase_has_no_title(self):
        phases = [
            ScenarioPhase.from_options("a", {"type": "noop", "stats": "true", "title": "A"}),
            ScenarioPhase.from_options(
                "b", {"type": "noop", "stats": "true", "stats_label": "seg", "title": "B"}
            ),
        ]
        self.assertEqual([s.title for s in plan_segments(phases)], ["A", None])


class StatisticsSettingsTest(TestCase):
    def parse(self, options):
        settings = ScenarioKPISettings.from_options("k", options)
        return settings.average, settings.percentiles

    def test_without_statistics_the_reporter_chooses(self):
        self.assertEqual(self.parse({}), (True, None))

    def test_statistics_lists_avg_and_percentiles_in_order(self):
        self.assertEqual(self.parse({"statistics": "avg,50,99.9"}), (True, [50, 99.9]))
        self.assertEqual(self.parse({"statistics": "99, 50"}), (False, [99, 50]))
        self.assertEqual(self.parse({"statistics": "AVG"}), (True, []))


def stats_reporter(cls, **options):
    reporter = cls("k", ScenarioKPISettings.from_options("k", options))
    metrics = MagicMock()
    metrics.test_config.access_settings.latency_percentiles = [99.9]
    metrics.test_config.access_settings.throughput_percentiles = [90]
    return reporter, metrics


class KPIReporterStatisticsTest(TestCase):
    def latency_calls(self, **options):
        reporter, metrics = stats_reporter(KVLatencyReporter, operations="get", **options)
        segment = StatsSegmentRecord(1, "seg", 0, end_ts_ms=10)
        reporter.report(segment, ScenarioState(), metrics)
        helper = metrics.metrics
        return (
            helper.avg_kv_latency_kpis.call_count,
            [c.kwargs["percentiles"] for c in helper.percentile_kv_latency_kpis.call_args_list],
        )

    def test_latency_without_statistics_posts_avg_and_the_access_percentiles(self):
        self.assertEqual(self.latency_calls(), (1, [[99.9]]))

    def test_latency_statistics_choose_what_is_posted_and_in_which_order(self):
        self.assertEqual(self.latency_calls(statistics="99, 50"), (0, [[99, 50]]))
        self.assertEqual(self.latency_calls(statistics="avg"), (1, []))

    def test_throughput_statistics(self):
        def calls(**options):
            reporter, metrics = stats_reporter(KVThroughputReporter, **options)
            reporter.report(StatsSegmentRecord(1, "seg", 0), ScenarioState(), metrics)
            helper = metrics.metrics
            return helper.avg_ops_kpis.call_count, helper.max_ops_kpis.call_args.kwargs

        self.assertEqual(calls(), (1, {"percentiles": [90]}))
        self.assertEqual(calls(statistics="avg"), (1, {"percentiles": []}))
        self.assertEqual(calls(statistics="50,99"), (0, {"percentiles": [50, 99]}))

    def test_windows_are_titled_after_their_rebalance_phase(self):
        reporter, _ = stats_reporter(KVLatencyReporter)
        reporter.key_phases = frozenset({1})
        segment = StatsSegmentRecord(1, "seg", 0, end_ts_ms=30)
        segment.phases = [
            PhaseRecord("up", "rebalance", 1, title="scale-up", start_ts_ms=10, end_ts_ms=20)
        ]
        self.assertEqual(
            [(w.label, w.title) for w in reporter._build_windows(segment)],
            [
                ("full", ""),
                ("before:up", "before scale-up"),
                ("during:up", "during scale-up"),
                ("after:up", "after scale-up"),
            ],
        )
        segment.phases[0].title = None
        self.assertEqual(reporter._build_windows(segment)[2].title, "during up")


class RegistryTest(TestCase):
    def test_a_duplicate_name_raises_and_keeps_the_first_class(self):
        registry = {}

        class Base(scenario.Registered):
            REGISTRY = registry

        class First(Base):
            NAME = "same"

        with self.assertRaisesRegex(TypeError, "Second and First are both named 'same'"):

            class Second(Base):
                NAME = "same"

        self.assertEqual(registry, {"same": First})

    def test_a_subclass_without_its_own_name_is_not_registered(self):
        registry = {}

        class Base(scenario.Registered):
            REGISTRY = registry

        class Named(Base):
            NAME = "named"

        class Inherits(Named):
            pass

        self.assertEqual(registry, {"named": Named})

    def test_the_built_in_names_are_registered(self):
        self.assertIs(scenario.PhaseCommand.REGISTRY["rebalance"], scenario.RebalanceCommand)
        self.assertIs(
            scenario.ScenarioProcedure.REGISTRY["load_and_verify"],
            scenario.LoadAndVerifyProcedure,
        )
        self.assertIs(scenario.ScenarioReporter.REGISTRY["kv_latency"], scenario.KVLatencyReporter)


class PlanCollectorsTest(TestCase):
    CONFIG = KPI_BASE + "[scenario]\nphases = seg_reb, seg_noop\n[scenario_kpis]\nreporters = {}\n"

    def collectors(self, reporters: str) -> set[str]:
        plan, diagnostics = build_plan(parse_config(self.CONFIG.format(reporters)))
        self.assertEqual(diagnostics.errors, [])
        return plan.collectors

    def test_the_latency_collector_is_needed_only_with_kv_latency(self):
        self.assertEqual(self.collectors("kv_latency"), {"latency"})
        self.assertEqual(self.collectors("kv_throughput"), {"ns_server"})
        self.assertEqual(self.collectors("rebalance_time"), set())


LOAD_CONFIG = "[scenario]\nphases = ld\n[scenario:ld]\ntype = load\n"


class RunScenarioTest(TestCase):
    def test_kubernetes_clusters_are_rejected_before_anything_runs(self):
        test = Mock(dynamic_infra=True)
        with self.assertRaises(SystemExit):
            PerfTest.run_scenario(test)
        test.build_scenario_services.assert_not_called()


class ScenarioTeardownTest(TestCase):
    def test_every_hook_runs_in_reverse_order_and_every_failure_is_reported(self):
        order = []
        topology, workloads = Mock(), Mock()
        topology.teardown.side_effect = lambda: (order.append("topology"), {}["missing"])
        workloads.teardown.side_effect = lambda: (order.append("workloads"), 1 / 0)
        services = ScenarioServices(topology, workloads, Mock(spec=[]))  # metrics: no hook

        with self.assertRaises(ScenarioTeardownError) as raised:
            services.teardown()

        self.assertEqual(order, ["workloads", "topology"])
        self.assertIn("workloads: ZeroDivisionError", str(raised.exception))
        self.assertIn("topology: KeyError", str(raised.exception))

    def test_the_runner_tears_down_after_success_and_after_failure(self):
        for error in (None, RuntimeError("load failed")):
            with self.subTest(error=error):
                services = Mock()
                services.workloads.load.side_effect = error
                plan, _ = build_plan(parse_config(LOAD_CONFIG))
                runner = ScenarioRunner(plan, services)

                if error:
                    with self.assertRaisesRegex(RuntimeError, "load failed"):
                        runner.run()
                else:
                    runner.run()
                services.teardown.assert_called_once_with()

    def test_a_teardown_error_fails_a_green_run_but_not_a_failed_one(self):
        plan, _ = build_plan(parse_config(LOAD_CONFIG))
        services = Mock()
        services.teardown.side_effect = ScenarioTeardownError("stuck")

        with self.assertRaisesRegex(ScenarioTeardownError, "stuck"):
            ScenarioRunner(plan, services).run()

        services.workloads.load.side_effect = RuntimeError("load failed")
        with self.assertRaisesRegex(RuntimeError, "load failed"):
            ScenarioRunner(plan, services).run()


SKIP_CONFIG = (
    KPI_BASE
    + """
[scenario:fbr]
type = procedure
procedure = kv_fbr_rebalance
rebalance = r
[scenario]
phases = reb, seg_reb, seg_noop, fbr, reb, fbr
"""
)
# Steps: 0 reb, 1 seg_reb, 2 seg_noop, 3 fbr (rebalance), 4 reb, 5 fbr (rebalance).
# Steps 1 and 2 form the stats segment seg_a.


class ScenarioSkipTest(TestCase):
    def skipped(self, *entries: str) -> frozenset:
        test_config = parse_config(SKIP_CONFIG, override=[f"scenario.skip.{','.join(entries)}"])
        plan, diagnostics = build_plan(test_config, reporters=FAKE_REGISTRY)
        diagnostics.check()
        return plan.skipped

    def skip_errors(self, entry: str) -> list[str]:
        override = [f"scenario.skip.{entry}"]
        return build_plan(parse_config(SKIP_CONFIG, override=override), reporters=FAKE_REGISTRY)[
            1
        ].errors

    def test_a_bare_name_skips_every_occurrence_and_name_hash_n_the_nth(self):
        self.assertEqual(self.skipped("reb"), {0, 4})
        self.assertEqual(self.skipped("reb#1"), {0})
        self.assertEqual(self.skipped("reb#2"), {4})
        self.assertEqual(self.skipped("seg_noop", "reb#2"), {2, 4})

    def test_skipping_a_procedure_skips_its_expanded_steps(self):
        self.assertEqual(self.skipped("fbr"), {3, 5})
        self.assertEqual(self.skipped("fbr#2"), {5})

    def test_an_expanded_step_is_matched_by_its_full_name(self):
        self.assertEqual(self.skipped("fbr-rebalance"), {3, 5})
        self.assertEqual(self.skipped("fbr-rebalance#1"), {3})
        self.assertEqual(self.skipped("fbr-rebalance#2"), {5})

    def test_skip_errors(self):
        for entry, fragment in [
            ("nope", "no such phase or step"),
            ("fbr-nope", "no such phase or step"),
            ("reb#3", "only 2 occurrences"),
            ("reb#0", "positive number"),
            ("reb#x", "positive number"),
            ("fbr-rebalance#5", "only 2 occurrences"),
        ]:
            with self.subTest(entry):
                errors = self.skip_errors(entry)
                self.assertTrue(any(fragment in e for e in errors), f"{fragment!r} not in {errors}")

    def test_a_segment_holding_a_skipped_step_is_dropped_and_reporters_lose_it(self):
        text = KPI_RUN + "[scenario]\nphases = reb, seg_reb, seg_noop\n"
        test_config = parse_config(text, override=["scenario.skip.seg_noop"])
        plan, diagnostics = build_plan(test_config, reporters=FAKE_REGISTRY)

        self.assertEqual(plan.segments, [])
        self.assertTrue(any("seg_a" in w for w in diagnostics.warnings), diagnostics.warnings)
        # The segment reporter selected only seg_a, so it is gone; the others stay.
        self.assertEqual(
            [reporter.name for reporter in plan.reporters], ["phase_rep", "scenario_rep"]
        )
        self.assertTrue(any("segment_rep" in w for w in diagnostics.warnings))
        self.assertNotIn(2, plan.reporters[0].selected)
        self.assertIn(1, plan.reporters[0].selected)  # seg_reb still runs

    def test_skipped_steps_do_not_run_and_their_segment_is_never_opened(self):
        text = KPI_RUN + "[scenario]\nphases = reb, seg_reb, seg_noop\n"
        posted, manager, runner = run_with_kpis(text, override=["scenario.skip.seg_reb"])

        with patch.object(scenario.logger, "warning") as warning:
            state = runner.run()

        self.assertEqual([record.name for record in state.phase_records], ["reb", "seg_noop"])
        self.assertEqual(state.stats_segments, [])
        runner.stats_manager.stats.open_agent.assert_not_called()
        self.assertEqual(posted, [("cfg_reb_pk", []), ("cfg_ck", [])])
        self.assertTrue(any("[1] seg_reb" in str(c) for c in warning.call_args_list))

    def test_unskipped_phases_keep_their_segment(self):
        text = KPI_RUN + "[scenario]\nphases = reb, seg_reb, seg_noop\n"
        posted, _, runner = run_with_kpis(text, override=["scenario.skip.reb"])

        state = runner.run()

        self.assertEqual([record.name for record in state.phase_records], ["seg_reb", "seg_noop"])
        self.assertEqual(
            posted, [("cfg_seg_reb_pk", ["snap"]), ("cfg_seg_a_sk", ["snap"]), ("cfg_ck", [])]
        )


class UnreferencedSectionTest(TestCase):
    TEST = """
[cluster]
initial_nodes = 1

[scenario]
phases = a

[scenario:a]
type = noop
"""

    def test_a_local_section_that_nothing_lists_is_an_error(self):
        errors = plan_errors(
            self.TEST + "[scenario:typo]\ntype = noop\n", unreferenced_check=True
        )
        self.assertEqual(errors, ["Section [scenario:typo] is not listed in phases"])

        errors = plan_errors(self.TEST + "[kpi:typo]\ntype = x\n", unreferenced_check=True)
        self.assertEqual(errors, ["Section [kpi:typo] is not listed in reporters"])

    def test_an_override_of_an_unlisted_phase_is_an_error(self):
        errors = plan_errors(
            self.TEST, unreferenced_check=True, override=["scenario:typo.type.noop"]
        )
        self.assertEqual(errors, ["Section [scenario:typo] is not listed in phases"])

    def test_a_section_inherited_from_a_scenario_file_may_go_unused(self):
        directory = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, directory, ignore_errors=True)
        (directory / "base.scenario").write_text(
            "[test_case]\ntest = perfrunner.tests.scenario.ScenarioDebugTest\n"
            "[scenario]\nphases = a, b\n[scenario:a]\ntype = noop\n[scenario:b]\ntype = noop\n"
        )
        test_path = directory / "case.test"
        test_path.write_text(
            f"[test_case]\nscenario = {directory / 'base.scenario'}\n"
            "[scenario]\nphases = a\n"
        )
        test_config = TestConfig()
        test_config.parse(str(test_path))

        plan, diagnostics = build_plan(test_config)

        self.assertEqual(diagnostics, PlanDiagnostics())
        self.assertEqual([phase.name for phase, _ in plan.steps], ["a"])
