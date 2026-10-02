import time
from dataclasses import dataclass
from typing import Optional

from logger import logger
from perfrunner.helpers.cluster import ClusterManagerType
from perfrunner.helpers.metrics import KPI
from perfrunner.helpers.misc import maybe_atoi
from perfrunner.helpers.monitor import Monitor
from perfrunner.helpers.rest import RestType
from perfrunner.settings import ClusterSpec, ScenarioPhase, TargetIterator, TestConfig
from perfrunner.tests import PerfTest
from perfrunner.tests.scenario import (
    LoadAndVerifyProcedure,
    MetricsServices,
    PhaseCommand,
    PhaseRecord,
    ScenarioProcedure,
    ScenarioReporter,
    ScenarioServices,
    ScenarioState,
    phase_from_parent,
)


class FusionService:
    def __init__(
        self,
        test_config: TestConfig,
        cluster_spec: ClusterSpec,
        cluster: ClusterManagerType,
        rest: RestType,
        monitor: Monitor,
    ):
        self.test_config = test_config
        self.cluster_spec = cluster_spec
        self.cluster = cluster
        self.rest = rest
        self.monitor = monitor
        # The scenario can change the state, so the config is only where it starts
        self.enabled = bool(test_config.cluster.enable_fusion)

    def set_fusion_state(self, enable_fusion: Optional[bool] = None):
        if enable_fusion is None:
            enable_fusion = self.test_config.cluster.enable_fusion
        self.cluster.set_fusion_state(enable_fusion=enable_fusion)
        self.enabled = bool(enable_fusion)

    def enable_fusion(self):
        self.cluster.set_fusion_state(
            enable_fusion=True, timeout_secs=3600 * 10, polling_interval_secs=30
        )
        self.enabled = True

    def disable_fusion(self):
        self.cluster.set_fusion_state(enable_fusion=False)
        self.enabled = False

    def sync_log_store(self):
        if not self.enabled:
            logger.info("Fusion is disabled; skipping fusion sync")
            return

        for master in self.cluster_spec.masters:
            logger.info(f"Syncing Fusion log store for {master}")
            self.rest.trigger_fusion_sync(master)

        sync_timeout = self.test_config.fusion_settings.sync_timeout_secs
        for master in self.cluster_spec.masters:
            self.monitor.wait_for_fusion_sync_complete(master, sync_timeout)

    def set_fusion_migration_settings(
        self,
        rate_limit_bytes_per_sec: Optional[int] = None,
        num_migrator_threads: Optional[int] = None,
    ):
        payload = {
            "fusion_migration_rate_limit": rate_limit_bytes_per_sec,
            "fusion_num_migrator_threads": num_migrator_threads,
        }
        if not any(payload.values()):
            return

        self.cluster.set_memcached_global_settings(payload)

    def wait_for_background_migration(self):
        if not self.enabled:
            logger.info("Fusion is disabled; skipping waiting for background migration")
            return

        self.set_fusion_migration_settings(
            self.test_config.fusion_settings.migration_rate_limit_bytes_per_sec,
            self.test_config.fusion_settings.num_migrator_threads,
        )

        migration_timeout = self.test_config.fusion_settings.migration_timeout_secs
        for master in self.cluster_spec.masters:
            self.monitor.wait_for_fusion_background_migration(master, migration_timeout)

        self.set_fusion_migration_settings(
            self.test_config.fusion_settings.MIGRATION_RATE_LIMIT_BYTES_PER_SEC,
            self.test_config.fusion_settings.NUM_MIGRATOR_THREADS,
        )


@dataclass
class FusionScenarioServices(ScenarioServices):
    fusion: FusionService

    @classmethod
    def from_test(cls, test: PerfTest) -> "FusionScenarioServices":
        return cls(
            **vars(ScenarioServices.from_test(test)),
            fusion=FusionService(
                test_config=test.test_config,
                cluster_spec=test.cluster_spec,
                cluster=test.cluster,
                rest=test.rest,
                monitor=test.monitor,
            ),
        )


class FusionSetupAndLoadProcedure(ScenarioProcedure):
    """Set the Fusion state, load and verify, optionally overwrite, then sync the log store.

    `overwrite = true` adds an overwrite phase to build fragmentation before the sync. It goes
    past the magma fragmentation threshold and waits for the data compactions that triggers, so
    the measured phases start at the bottom of magma's fragmentation sawtooth instead of hitting
    the first data compaction at a point set by how many updates they deliver.
    """

    NAME = "fusion_setup_and_load"
    # A full overwrite leaves magma at ~49% fragmentation. About 4.4% more of the items crosses
    # the 50% threshold, and about 19% more would trigger a second data compaction.
    EXTRA_OVERWRITE_FRACTION = 0.1

    @classmethod
    def expand(cls, parent: ScenarioPhase) -> list[ScenarioPhase]:
        overwrite = bool(maybe_atoi(parent.options.pop("overwrite", "false")))
        return [
            phase_from_parent(parent, "set_fusion_state", {"type": "set_fusion_state"}),
            *LoadAndVerifyProcedure.expand(parent),
            *(
                [
                    phase_from_parent(
                        parent,
                        "overwrite",
                        {"type": "overwrite", "extra_fraction": str(cls.EXTRA_OVERWRITE_FRACTION)},
                    ),
                    phase_from_parent(
                        parent, "wait_after_overwrite", {"type": "wait_for_persistence"}
                    ),
                    phase_from_parent(
                        parent,
                        "wait_for_data_compactions",
                        {"type": "wait_for_magma_data_compactions"},
                    ),
                ]
                if overwrite
                else []
            ),
            phase_from_parent(parent, "sync_log_store", {"type": "sync_log_store"}),
        ]


@dataclass(frozen=True)
class SetFusionStateCommand(PhaseCommand):
    NAME = "set_fusion_state"
    # None means use [cluster] enable_fusion.
    enable_fusion: Optional[bool] = None

    @classmethod
    def from_phase(cls, phase: ScenarioPhase, test_config: TestConfig) -> "SetFusionStateCommand":
        if enable_fusion := (phase.options.pop("enable_fusion", None) or None):
            enable_fusion = bool(maybe_atoi(enable_fusion))
        return cls(enable_fusion=enable_fusion)

    def execute(
        self, services: FusionScenarioServices, state: ScenarioState, record: PhaseRecord
    ):
        services.fusion.set_fusion_state(self.enable_fusion)


@dataclass(frozen=True)
class EnableFusionCommand(PhaseCommand):
    NAME = "enable_fusion"

    def execute(
        self, services: FusionScenarioServices, state: ScenarioState, record: PhaseRecord
    ):
        start_time = time.time()
        services.fusion.enable_fusion()
        enable_time = time.time() - start_time
        record.metadata["fusion_enable_time"] = enable_time
        logger.info(f"Time to enable Fusion (seconds): {enable_time:.2f}")


@dataclass(frozen=True)
class DisableFusionCommand(PhaseCommand):
    NAME = "disable_fusion"

    def execute(
        self, services: FusionScenarioServices, state: ScenarioState, record: PhaseRecord
    ):
        services.fusion.disable_fusion()


@dataclass(frozen=True)
class SyncLogStoreCommand(PhaseCommand):
    NAME = "sync_log_store"

    def execute(
        self, services: FusionScenarioServices, state: ScenarioState, record: PhaseRecord
    ):
        services.fusion.sync_log_store()


@dataclass(frozen=True)
class WaitForBackgroundMigrationCommand(PhaseCommand):
    NAME = "wait_for_background_migration"

    def execute(
        self, services: FusionScenarioServices, state: ScenarioState, record: PhaseRecord
    ):
        services.fusion.wait_for_background_migration()


class FusionEnableTimeReporter(ScenarioReporter):
    NAME = "fusion_enable_time"
    SCOPE = "phase"
    PHASE_COMMANDS = (EnableFusionCommand,)

    def report(
        self, scope: PhaseRecord, state: ScenarioState, metrics: MetricsServices
    ) -> list[KPI]:
        if (enable_time := scope.metadata.get("fusion_enable_time")) is None:
            return []
        return [
            KPI(
                key=("fusion_enable_time",),
                value=round(enable_time, 1),
                title="Fusion Enable Time (seconds)",
                chirality=-1,
            )
        ]


class FusionTestBase(PerfTest):
    COLLECTORS = {
        "disk": True,
        "net": True,
        "kvstore": True,
        "cbstats_memory": True,
        "cbstats_all": True,
        "latency": True,
        "mcstat_histogram": True,
    }

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.target_iterator = TargetIterator(
            self.cluster_spec, self.test_config, self.test_config.load_settings.key_prefix
        )

    def build_scenario_services(self) -> FusionScenarioServices:
        return FusionScenarioServices.from_test(self)


class FusionScenarioKVTest(FusionTestBase):
    def run(self):
        self.run_scenario()
