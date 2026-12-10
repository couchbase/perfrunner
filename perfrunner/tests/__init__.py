import copy
import glob
import os
import shutil
import time
import traceback
from collections.abc import Iterable
from contextlib import contextmanager
from multiprocessing import set_start_method
from typing import Callable, Optional

from logger import logger
from perfrunner.helpers import local
from perfrunner.helpers.cluster import ClusterManager
from perfrunner.helpers.jwt_auth import JWTIssuer
from perfrunner.helpers.local_stats import SPRING_LATENCY_LIVE_DIR
from perfrunner.helpers.memcached import MemcachedHelper
from perfrunner.helpers.metrics import MetricHelper
from perfrunner.helpers.misc import create_build_tuple, pretty_dict, read_json
from perfrunner.helpers.monitor import Monitor
from perfrunner.helpers.profiler import ProfilerHelper
from perfrunner.helpers.remote import RemoteHelper
from perfrunner.helpers.reporter import ShowFastReporter
from perfrunner.helpers.rest import RestHelper
from perfrunner.helpers.server import ServerInfoManager
from perfrunner.helpers.worker import WorkerManager, WorkloadPhase, spring_task
from perfrunner.helpers.x509 import SSLCertificate
from perfrunner.metrics import PrometheusMetricsHelper
from perfrunner.metrics.promagent import PrometheusAgent
from perfrunner.settings import (
    ClusterSpec,
    PhaseSettings,
    TargetIterator,
    TestConfig,
)

# Encrypted (TLS) memcached port, used when n2n encryption hides the direct port.
MEMCACHED_TLS_PORT = 11207

try:
    set_start_method("fork")
except Exception as ex:
    print(ex)


class PerfTest:

    COLLECTORS = {}

    ROOT_CERTIFICATE = 'root.pem'

    # ssl_modes served by the cluster's own CA. `auth` is deliberately absent: it authenticates
    # with the x.509 client material this run generated, which is staged separately.
    CA_SSL_MODES = ("data", "n2n", "capella")

    def __init__(self,
                 cluster_spec: ClusterSpec,
                 test_config: TestConfig,
                 verbose: bool):
        self.cluster_spec = cluster_spec
        self.test_config = test_config
        self.dynamic_infra = self.cluster_spec.dynamic_infrastructure
        self.cloud_infra = self.cluster_spec.cloud_infrastructure
        self.capella_infra = self.cluster_spec.capella_infrastructure
        self.target_iterator = TargetIterator(cluster_spec, test_config)
        self.cluster = ClusterManager(cluster_spec, test_config)
        self.remote = RemoteHelper(cluster_spec, verbose)
        self.profiler = ProfilerHelper(cluster_spec, test_config)
        self.memcached = MemcachedHelper(cluster_spec, test_config)
        self.rest = RestHelper(cluster_spec, bool(test_config.cluster.enable_n2n_encryption))
        # At this point, the server info manager has already been initialised by the ClusterManager.
        # First cluster info can then be retrieved from the server info manager.
        self.server_info = ServerInfoManager().get_server_info()
        self.master_node = self.server_info.master_node
        self.build = self.server_info.build
        self.is_columnar = self.server_info.is_columnar
        self.is_community = self.server_info.is_community
        self.monitor = Monitor(
            cluster_spec,
            self.rest,
            self.remote,
            test_config.cluster.query_awr_bucket,
            test_config.cluster.query_awr_scope,
            test_config.rebalance_settings.rebalance_timeout
        )

        # Identify if we are using Prometheus metrics or CbAgent metrics
        self.stats_settings = self.test_config.stats_settings
        self.use_prometheus = (
            self.stats_settings.use_prometheus_metrics
            and self.stats_settings.enabled
        )
        # Initialise metrics collector agent and reporting
        self.cbmonitor_snapshots = []
        self.cbmonitor_clusters = []
        self.spring_latency_snapshot_dirs = {}
        self.collector_agent = None
        self.init_metrics_and_collector_agent()
        self.reporter = ShowFastReporter(cluster_spec, test_config, self.build)

        if self.test_config.test_case.use_workers:
            self.worker_manager = WorkerManager(cluster_spec, test_config, verbose)

        if test_config.test_case.use_workers:
            self.setup_client_tls()

        if self.test_config.app_telemetry_settings.enabled:
            # If app telemetry is enabled, we also collect app telemetry metrics
            self.COLLECTORS["app_telemetry"] = True

        self.fts_index_map = {}  # Workaround to avoid checking at runtime

    def build_scenario_services(self):
        from perfrunner.tests.scenario import ScenarioServices

        return ScenarioServices.from_test(self)

    def run_scenario(self):
        if self.dynamic_infra:
            logger.interrupt("Scenario tests do not support Kubernetes (dynamic infrastructure)")

        from perfrunner.tests.scenario import (
            ScenarioKPIManager,
            ScenarioRunner,
            ScenarioStatsManager,
            build_plan,
        )

        plan, diagnostics = build_plan(self.test_config)
        diagnostics.check()

        # An instance copy, so the class dict is never written. The collectors are read each
        # time a stats segment opens, so this is early enough.
        self.COLLECTORS = {**self.COLLECTORS, **dict.fromkeys(plan.collectors, True)}

        services = self.build_scenario_services()
        kpi_manager = ScenarioKPIManager(services.metrics)
        stats_manager = ScenarioStatsManager(services.metrics.stats, kpi_manager)
        return ScenarioRunner(plan, services, stats_manager, kpi_manager).run()

    def init_metrics_and_collector_agent(self):
        if not self.use_prometheus:
            self.metrics = MetricHelper(self)
            return

        # This will give us a snapshot ID, which we will use to manage the snapshot.
        logger.info("Using Prometheus to collect metrics")
        self.collector_agent = PrometheusAgent(self.cluster_spec, self.stats_settings, self.rest)
        self.cbmonitor_snapshots.append(self.collector_agent.snapshot_id)
        for cluster_name, _ in self.cluster_spec.clusters:
            self.cbmonitor_clusters.append(
                self.cluster_spec.cbmonitor_snapshot_cluster_name(cluster_name)
            )

        self.metrics = PrometheusMetricsHelper(self)

    def _cleanup_collector_agent(self):
        if not self.use_prometheus:
            return

        if self.collector_agent:
            self.collector_agent.stop_background_worker()
            self.collector_agent.delete_snapshot()
            self.collector_agent = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_type or exc_val or exc_tb:
            logger.info(f"{exc_type=}")
            logger.info(f"{exc_val=}")
            logger.info(f"traceback: {''.join(traceback.format_tb(exc_tb))}")

        # Collect and report mctimings latencies if enabled in the test config
        self.post_mctimings_latencies(self.metrics.mctimings_latency)

        self._cleanup_collector_agent()

        failure = self.debug()

        self.tear_down()

        if isinstance(exc_type, KeyboardInterrupt):
            logger.warning("The test was interrupted")
            return True

        if failure:
            logger.interrupt(failure)

    @property
    def data_nodes(self) -> list[str]:
        return self.rest.get_active_nodes_by_role(self.master_node, 'kv')

    @property
    def query_nodes(self) -> list[str]:
        return self.rest.get_active_nodes_by_role(self.master_node, 'n1ql')

    @property
    def index_nodes(self) -> list[str]:
        return self.rest.get_active_nodes_by_role(self.master_node, 'index')

    @property
    def fts_nodes(self) -> list[str]:
        return self.rest.get_active_nodes_by_role(self.master_node, 'fts')

    @property
    def analytics_nodes(self) -> list[str]:
        return self.rest.get_active_nodes_by_role(self.master_node, 'cbas')

    @property
    def eventing_nodes(self) -> list[str]:
        return self.rest.get_active_nodes_by_role(self.master_node, 'eventing')

    @property
    def has_remote_workers(self) -> bool:
        """True when workloads run on remote worker machines rather than locally.

        ``worker_manager`` only exists when the test config enables workers, so the
        attribute check stands in for ``test_case.use_workers``. Safe to read from code
        that may run for a test with no workers at all.
        """
        return bool((wm := getattr(self, "worker_manager", None)) and wm.is_remote)

    def tear_down(self):
        if self.test_config.profiling_settings.linux_perf_profile_flag:
            self.collect_linux_perf_profiles()

        if self.test_config.test_case.use_workers:
            self.worker_manager.download_celery_logs()
            self.worker_manager.terminate()
            if self.worker_manager.is_remote:
                self.remote.get_pprof_files(self.worker_manager.WORKER_HOME)

        if self.cluster_spec.stellar_gateways:
            self.remote.get_cng_logs()

        if self.test_config.uses_jwt:
            self.remote.stop_jwks_server()

        if self.test_config.cluster.online_cores:
            self.remote.enable_cpu()

        if self.test_config.cluster.kernel_mem_limit:
            self.collect_logs()

            self.reset_memory_settings()

    def collect_linux_perf_profiles(self):
        self.remote.generate_linux_perf_script()
        self.remote.get_linuxperf_files()

    def collect_logs(self):
        self.remote.collect_info(
            timeout=self.test_config.access_settings.cbcollect_timeout,
            task_regexp=self.test_config.access_settings.cbcollect_regexp,
        )
        for hostname in self.cluster_spec.servers:
            for fname in glob.glob(f"{hostname}/*.zip"):
                shutil.move(fname, f"{hostname}.zip")

    def reset_memory_settings(self):
        if self.capella_infra or self.dynamic_infra:
            return

        if self.test_config.cluster.kernel_mem_limit:
            for service in self.test_config.cluster.kernel_mem_limit_services:
                for server in self.cluster_spec.servers_by_role(service):
                    self.remote.reset_memory_settings(host_string=server)
            self.monitor.wait_for_servers()

    def debug(self) -> str:
        failure = self.check_core_dumps()
        failure = self.check_rebalance() or failure
        return self.check_failover() or failure

    def download_certificate(self):
        cert = self.rest.get_certificate(self.master_node)
        with open(self.ROOT_CERTIFICATE, 'w') as fh:
            fh.write(cert)

    def download_ycsb(self):
        if self.worker_manager.is_remote:
            self.remote.init_ycsb(
                    repo=self.test_config.ycsb_settings.repo,
                    branch=self.test_config.ycsb_settings.branch,
                    worker_home=self.worker_manager.WORKER_HOME,
                    sdk_version=self.test_config.ycsb_settings.sdk_version)
        else:
            local.clone_git_repo(
                repo=self.test_config.ycsb_settings.repo,
                branch=self.test_config.ycsb_settings.branch,
                target_dir="YCSB",
            )

    def build_ycsb(self, ycsb_client):
        if self.worker_manager.is_remote:
            self.remote.build_ycsb(self.worker_manager.WORKER_HOME, ycsb_client)
        else:
            local.build_ycsb(ycsb_client)

    def generate_keystore(self, certificate: Optional[str] = None,
                          client_bundle: Optional[str] = None,
                          phase_settings: Optional[PhaseSettings] = None):
        """Build the keystore `phase_settings` (the access phase by default) will use."""
        phase = phase_settings or self.test_config.access_settings
        certificate = certificate or self.ROOT_CERTIFICATE
        keystore_file = phase.ssl_keystore_file
        storepass = phase.ssl_keystore_password
        if self.worker_manager.is_remote:
            self.worker_manager.remote.generate_ssl_keystore(
                certificate,
                keystore_file,
                storepass,
                self.worker_manager.WORKER_HOME,
                client_bundle,
            )
        else:
            local.generate_ssl_keystore(certificate, keystore_file, storepass, client_bundle)

    def _stage_x509_client_creds(self) -> tuple[str, str]:
        """Locate this run's own CA and client bundle, staging them on remote workers."""
        # This run's own CA, rather than the REST bundle of every CA the cluster trusts
        certificate = SSLCertificate.CA_CERT_PATH
        client_bundle = SSLCertificate.CLIENT_BUNDLE_PATH
        for file in (certificate, client_bundle):
            if not os.path.exists(file):
                logger.interrupt(
                    f"{file} is missing. It is generated by `cluster` when "
                    "ssl_mode = auth, so re-run the cluster setup step for this test."
                )
        if self.worker_manager.is_remote:
            for file in (certificate, client_bundle):
                self.remote.cloud_put_certificate(file, self.worker_manager.WORKER_HOME)
            # The spring workload reads these from `certificates/inbox`, as it does on the driver.
            self.remote.cloud_put_x509_client_files(self.worker_manager.WORKER_HOME)
        return certificate, client_bundle

    def _stage_jwt_tokens(self, phases: list[WorkloadPhase]):
        """Sign the tokens the JWT phases about to run need, staging them on remote workers."""
        jwt_phases = [
            phase for phase in phases if getattr(phase.task_settings, "ssl_mode", None) == "jwt"
        ]
        if not jwt_phases:
            return
        # The other workloads are only given a username and password, so cannot present a token.
        if any(phase.task is not spring_task for phase in jwt_phases):
            logger.interrupt("ssl_mode = jwt is only supported by the spring workload")
        python_client = self.test_config.client_settings.python_client
        try:
            sdk_too_old = create_build_tuple(python_client) < JWTIssuer.MIN_PYTHON_SDK
        except (TypeError, ValueError):
            # Unset, or a URL, commit or Gerrit reference, which cannot be compared.
            sdk_too_old = python_client is None
        if sdk_too_old:
            logger.interrupt(
                "ssl_mode = jwt needs python_client = 4.6.0 or later in the [clients] section; "
                "a workload on an older Python SDK cannot connect"
            )
        jwt_settings = [phase.task_settings for phase in jwt_phases]
        lifetime = min(settings.jwt_token_lifetime for settings in jwt_settings)
        if lifetime < 2 * JWTIssuer.REFRESH_MARGIN:
            logger.interrupt(
                f"jwt_token_lifetime = {lifetime} is too short: a workload replaces its token "
                f"{JWTIssuer.REFRESH_MARGIN}s before it expires"
            )
        # Async KV workers use the SDK's Twisted cluster, which has no set_authenticator. Only a
        # timed phase has a known length to check. A test config sets `run_async`, spring reads
        # `async`.
        if any(
            (
                getattr(phase.task_settings, "run_async", False)
                or getattr(phase.task_settings, "async", None)
            )
            and phase.timer
            and phase.timer >= lifetime
            for phase in jwt_phases
        ):
            logger.interrupt(
                "A timed async KV phase cannot replace its JWT, so jwt_token_lifetime has to be "
                "longer than the phase's time"
            )
        # Signed here rather than at test start, so that a token's lifetime starts with its phase.
        JWTIssuer().generate_tokens(lifetime, max(settings.time for settings in jwt_settings))
        if self.worker_manager.is_remote:
            self.remote.cloud_put_jwt_tokens(self.worker_manager.WORKER_HOME)

    def setup_client_tls(self):
        """Stage the TLS material the workers need and build the keystores from it.

        The constructor calls this, so no test class has to. Every step is guarded on
        `ssl_mode`, so a test with no TLS in play does no work beyond reading the config.

        The load and access phases can disagree on `ssl_mode`, and `auth` uses a different
        keystore file from `data`, so each distinct keystore is built separately.
        """
        if self._needs_cluster_ca():
            self.download_certificate()
            if self.worker_manager.is_remote or self.cluster_spec.cloud_infrastructure:
                self.remote.cloud_put_certificate(self.ROOT_CERTIFICATE,
                                                  self.worker_manager.WORKER_HOME)

        built = set()
        for phase in (self.test_config.load_settings, self.test_config.access_settings):
            if phase.ssl_mode not in ('data', 'auth') or phase.ssl_keystore_file in built:
                continue
            built.add(phase.ssl_keystore_file)
            if phase.ssl_mode == 'data':
                # `data` is in CA_SSL_MODES, so the CA is already downloaded and staged.
                self.generate_keystore(phase_settings=phase)
            else:
                certificate, client_bundle = self._stage_x509_client_creds()
                self.generate_keystore(certificate, client_bundle, phase_settings=phase)

        # `jwt` needs no keystore: the SDK reads the CA and the tokens directly, and the tokens
        # are signed when their phase starts.
        if self.test_config.uses_jwt and not os.path.exists(JWTIssuer.PRIVATE_KEY_PATH):
            logger.interrupt(
                f"{JWTIssuer.PRIVATE_KEY_PATH} is missing. It is generated by `cluster` when "
                "ssl_mode = jwt, so re-run the cluster setup step for this test."
            )

    def _needs_cluster_ca(self) -> bool:
        """Whether this run has to fetch the cluster's own CA and stage it on the workers."""
        return bool(
            self.test_config.cluster.enable_n2n_encryption or
            self.test_config.uses_jwt or
            self.test_config.load_settings.ssl_mode in self.CA_SSL_MODES or
            self.test_config.access_settings.ssl_mode in self.CA_SSL_MODES
        )

    def check_rebalance(self) -> str:
        if self.dynamic_infra:
            return

        for master in self.cluster_spec.masters:
            if not self.rest.is_balanced(master):
                return "The cluster is not balanced"

    def check_failover(self) -> Optional[str]:
        if self.dynamic_infra:
            return

        if hasattr(self, 'rebalance_settings'):
            if self.rebalance_settings.failover or \
                    self.rebalance_settings.graceful_failover:
                return

        for master in self.cluster_spec.masters:
            num_failovers = self.rest.get_failover_counter(master)
            if num_failovers:
                return f"Failover happened {num_failovers} time(s)"

    def check_core_dumps(self) -> str:
        if self.capella_infra:
            return ''
        dumps_per_host = self.remote.detect_core_dumps()
        core_dumps = {
            host: dumps for host, dumps in dumps_per_host.items() if dumps
        }
        if core_dumps:
            return pretty_dict(core_dumps)

    def restore(self):
        logger.info('Restoring data')
        self.remote.purge_restore_progress(
            self.test_config.restore_settings.backup_storage,
            self.test_config.restore_settings.backup_repo
        )
        self.remote.restore_data(
            self.test_config.restore_settings.backup_storage,
            self.test_config.restore_settings.backup_repo,
        )

    def fts_collections_restore(self):
        restore_mapping = self.test_config.restore_settings.map_data
        collection_map = self.test_config.collection.collection_map
        for target in self.target_iterator:
            if restore_mapping is None and not collection_map.get(
                    target.bucket, {}).get("_default", {}).get("_default", {}).get('load', 0):
                restore_mapping = (
                    f"{target.bucket}._default._default={target.bucket}.scope-1.collection-1"
                )

            logger.info('Restoring data')
            self.remote.purge_restore_progress(
                self.test_config.restore_settings.backup_storage,
                self.test_config.restore_settings.backup_repo
            )
            self.remote.restore_data(
                self.test_config.restore_settings.backup_storage,
                self.test_config.restore_settings.backup_repo,
                map_data=restore_mapping
            )

    def fts_cbimport(self):
        logger.info('Restoring data into collections')
        num_collections = self.test_config.jts_access_settings.collections_number
        scope_prefix = self.test_config.jts_access_settings.scope_prefix
        collection_prefix = self.test_config.jts_access_settings.collection_prefix
        scope = self.test_config.jts_access_settings.scope_number
        name_of_backup = self.test_config.restore_settings.backup_repo
        self.remote.export_data(num_collections, collection_prefix, scope_prefix,
                                scope, name_of_backup)

    def restore_local(self):
        logger.info('Restoring data')
        local.require_cb_tools()
        local.purge_restore_progress(
            self.cluster_spec,
            archive=self.test_config.restore_settings.backup_storage,
            repo=self.test_config.restore_settings.backup_repo
        )
        local.cbbackupmgr_restore(
            master_node=self.master_node,
            cluster_spec=self.cluster_spec,
            threads=self.test_config.restore_settings.threads,
            archive=self.test_config.restore_settings.backup_storage,
            repo=self.test_config.restore_settings.backup_repo,
            include_data=self.test_config.restore_settings.include_data,
            map_data=self.test_config.restore_settings.map_data,
            use_tls=self.test_config.restore_settings.use_tls,
            disable_analytics=(
                True if self.test_config.access_settings.sql_suite is not None else False
            ),
            env_vars=self.test_config.restore_settings.env_vars,
        )

    def load_tpcds_json_data(self):
        logger.info('Importing data')
        if self.test_config.collection.collection_map is not None:
            cm = self.test_config.collection.collection_map
            for bucket in self.test_config.buckets:
                for scope in cm[bucket]:
                    for collection in cm[bucket][scope]:
                        if cm[bucket][scope][collection]['load'] == 1:
                            self.remote.load_tpcds_data_json_collection(
                                self.test_config.import_settings.import_file,
                                bucket,
                                scope,
                                collection,
                                self.test_config.import_settings.docs_per_collections
                            )
        else:
            for bucket in self.test_config.buckets:
                self.remote.load_tpcds_data_json(
                    self.test_config.import_settings.import_file, bucket,
                )

    def compact_bucket(self, wait: bool = True):
        if not self.cluster_spec.capella_infrastructure:
            for target in self.target_iterator:
                self.rest.trigger_bucket_compaction(target.node, target.bucket)

            if wait:
                for target in self.target_iterator:
                    self.monitor.monitor_task(target.node, 'bucket_compaction')

    def wait_for_persistence(self):
        bucket_replica = self.test_config.bucket.replica_number
        for target in self.target_iterator:
            self.monitor.monitor_disk_queues(target.node, target.bucket)
            self.monitor.monitor_dcp_queues(target.node, target.bucket, bucket_replica)
            self.monitor.monitor_replica_count(target.node, target.bucket)

    def wait_for_indexing(self, index_nodes: list[str] = [], statements: list[str] = []):
        index_nodes = index_nodes or self.index_nodes
        if statements or self.test_config.index_settings.statements:
            for server in index_nodes:
                self.monitor.monitor_indexing(server)

    def check_num_items(
        self,
        bucket_items: Optional[dict] = None,
        max_retry: Optional[int] = None,
        target_iterator: Optional[TargetIterator] = None,
        tolerance_percent: Optional[float] = None,
    ):
        target_iterator = target_iterator or self.target_iterator
        bucket_replica = self.test_config.bucket.replica_number
        if tolerance_percent is None:
            tolerance_percent = self.test_config.load_settings.items_tolerance_percent

        target_items: list[tuple[str, str, int]] = []

        if bucket_items:
            target_items = [
                (target.node, target.bucket, bucket_items[target.bucket])
                for target in target_iterator
                if target.bucket in bucket_items
            ]
        elif getattr(self.test_config.load_settings, "collections", None):
            for target in target_iterator:
                target_scope_colls = self.test_config.load_settings.collections[target.bucket]
                total_load_distribution_ratio = sum(
                    options.get("ratio", 1)
                    for coll in target_scope_colls.values()
                    for options in coll.values()
                    if options["load"] == 1
                )
                active_items = (
                    self.test_config.load_settings.items // total_load_distribution_ratio
                ) * total_load_distribution_ratio

                target_items.append((target.node, target.bucket, active_items))
        else:
            active_items = self.test_config.load_settings.items
            target_items = [
                (target.node, target.bucket, active_items) for target in target_iterator
            ]

        for host, bucket, active_items in target_items:
            self.monitor.monitor_num_items(
                host,
                bucket,
                active_items * (1 + bucket_replica),
                tolerance_percent,
                max_retry,
            )

    def reset_kv_stats(self):
        master_node = next(self.cluster_spec.masters)
        if self.test_config.cluster.enable_n2n_encryption:
            uname, pwd = self.cluster_spec.rest_credentials
            local.run_cbstats("reset", self.master_node, 11210, uname, pwd)
        else:
            for bucket in self.test_config.buckets:
                for server in self.rest.get_server_list(master_node, bucket):
                    port = self.rest.get_memcached_port(server)
                    self.memcached.reset_stats(server, port, bucket)

    def collect_and_log_mctimings(
        self,
        operations: Optional[list[str]] = None,
        output_file: str = "YCSB/mctimings_histogram.log",
    ) -> dict[str, list[tuple[float, int]]]:
        logger.info("Collecting mctimings histogram data from KV nodes")
        mctimings_data = self.collect_mctimings(operations=operations)
        if not mctimings_data:
            logger.warning("No mctimings data collected")
            return {}

        self.metrics.log_mctimings_histogram(
            mctimings_data,
            bucket_size_us=self.test_config.access_settings.histogram_bucket_size,
            output_file=output_file,
        )
        return mctimings_data

    def post_mctimings_latencies(self, metric_fn, operations: Optional[list[str]] = None):
        if not self.test_config.stats_settings.collect_mctimings:
            return

        if not local.cb_tools_available():
            logger.warning("Couchbase tools are unavailable; skipping mctimings latencies")
            return

        logger.info("Posting mctimings latency metrics")
        mctimings_data = self.collect_and_log_mctimings(operations=operations)
        if not mctimings_data:
            return

        post_average = self.test_config.ycsb_settings.average_latency == 1
        for op, label, latency_ms in self.metrics.get_mctimings_latency_histogram(
            mctimings_data,
            latency_percentiles=self.test_config.ycsb_settings.latency_percentiles,
        ):
            if label != "avg":
                self.reporter.post(*metric_fn(f"mctimings {label} {op}", latency_ms))
            elif post_average:
                self.reporter.post(*metric_fn(f"mctimings Average {op}", latency_ms))

    def collect_mctimings(self, operations: Optional[list[str]] = None
                          ) -> dict[str, list[tuple[float, int]]]:
        if not operations:
            operations = ["GET", "SET"]
        master_node = next(self.cluster_spec.masters)
        uname, pwd = self.cluster_spec.rest_credentials
        tls = bool(self.test_config.cluster.enable_n2n_encryption)
        aggregated: dict[str, dict[float, int]] = {}

        for bucket in self.test_config.buckets:
            for server in self.rest.get_server_list(master_node, bucket):
                port = MEMCACHED_TLS_PORT if tls else self.rest.get_memcached_port(server)
                logger.info(f"Collecting mctimings from {server}:{port} bucket={bucket}")
                stdout, rc = local.run_mctimings(server, port, uname, pwd,
                                                 bucket, operations, tls=tls)
                if rc != 0:
                    logger.warning(f"mctimings failed on {server}:{port} (rc={rc})")
                    continue

                parsed = self.metrics.parse_mctimings_histogram(stdout)
                for op, rows in parsed.items():
                    bucket_counts = aggregated.setdefault(op, {})
                    for upper_bound_us, count in rows:
                        bucket_counts[upper_bound_us] = (
                            bucket_counts.get(upper_bound_us, 0) + count
                        )

        return {op: sorted(counts_by_ub.items()) for op, counts_by_ub in aggregated.items()}

    def create_indexes(self, query_node: Optional[str] = None):
        logger.info('Creating and building indexes')
        query_node = query_node or self.query_nodes[0]

        if not self.test_config.index_settings.couchbase_fts_index_name:
            create_statements = []
            build_statements = []

            for statement in self.test_config.index_settings.statements:
                check_stmt = statement.replace(" ", "").upper()
                if 'CREATEINDEX' in check_stmt \
                        or 'CREATEPRIMARYINDEX' in check_stmt:
                    create_statements.append(statement)
                elif 'BUILDINDEX' in check_stmt:
                    build_statements.append(statement)

            for statement in create_statements:
                logger.info('Creating index: ' + statement)
                self.rest.exec_n1ql_statement(query_node, statement)
                cont = False
                while not cont:
                    building = 0
                    index_status = self.rest.get_index_status(self.index_nodes[0])
                    index_list = index_status['status']
                    for index in index_list:
                        if index['status'] != "Ready" and index['status'] != "Created":
                            building += 1
                    if building < 10:
                        cont = True
                    else:
                        time.sleep(10)

            for statement in build_statements:
                logger.info('Building index: ' + statement)
                self.rest.exec_n1ql_statement(query_node, statement)
                cont = False
                while not cont:
                    building = 0
                    index_status = self.rest.get_index_status(self.index_nodes[0])
                    index_list = index_status['status']
                    for index in index_list:
                        if index['status'] != "Ready" and index['status'] != "Created":
                            building += 1
                    if building < 10:
                        cont = True
                    else:
                        time.sleep(10)

            logger.info('Index Create and Build Complete')
        else:
            self.create_fts_index_n1ql()

    def create_fts_index_n1ql(self):
        logger.info("Creating FTS index")
        definition = read_json(self.test_config.index_settings.couchbase_fts_index_configfile)
        bucket_name = self.test_config.buckets[0]
        definition.update({
            'name': self.test_config.index_settings.couchbase_fts_index_name
        })
        if self.test_config.collection.collection_map:
            collection_map = self.test_config.collection.collection_map
            definition["params"]["doc_config"]["mode"] = "scope.collection.type_field"
            scope_name = list(collection_map[bucket_name].keys())[1:][0]
            collection_name = list(collection_map[bucket_name][scope_name].keys())[0]
            ind_type_mapping = \
                copy.deepcopy(definition["params"]["mapping"]["default_mapping"])
            definition["params"]["mapping"]["default_mapping"]["enabled"] = False
            new_type_mapping_name = f"{scope_name}.{collection_name}"
            definition["params"]["mapping"]["types"] = {new_type_mapping_name: ind_type_mapping}

        logger.info(f"Index definition: {pretty_dict(definition)}")
        index_name = self.test_config.index_settings.couchbase_fts_index_name
        created_name = self.rest.create_fts_index(self.fts_nodes[0], index_name, definition)
        self.monitor.monitor_fts_indexing_queue(
            self.fts_nodes[0],
            created_name,
            int(self.test_config.access_settings.items))

        if index_info := self.fts_index_map.get(index_name):
            index_info["full_index_name"] = created_name

        if created_name != index_name:
            access_options = self.test_config._get_options_as_dict('access')
            for query_name in access_options.get('n1ql_queries', '').strip().split(','):
                query_name = query_name.strip()
                if not query_name:
                    continue
                section = f"n1ql-{query_name}"
                if not self.test_config.config.has_section(section):
                    continue
                statement = self.test_config.config.get(section, 'statement', fallback=None)
                if statement and index_name in statement:
                    self.test_config.config.set(section, 'statement',
                                                statement.replace(index_name, created_name))
                    logger.info(
                        f"Updated FTS index name in query [{section}]: "
                        f"'{index_name}' -> '{created_name}'"
                    )

    def create_functions(self):
        logger.info('Creating n1ql functions')

        for statement in self.test_config.n1ql_function_settings.statements:
            self.rest.exec_n1ql_statement(self.query_nodes[0], statement)

    def sleep(self):
        access_settings = self.test_config.access_settings
        logger.info(f"Running phase for {access_settings.time} seconds")
        time.sleep(access_settings.time)

    def log_task_settings(self, phases: Iterable[WorkloadPhase]):
        def phase_settings_encoder(obj):
            settings_dict = copy.deepcopy(obj.__dict__)
            settings_dict.pop("vector_query_map", None)  # exclude vector_query_map from log dump
            settings_dict.pop("sparse_query_map", None)  # same for the sparse query map
            if isinstance(obj, PhaseSettings) and obj.collections:
                # Replace a collection map with `CollectionSettings` definition
                settings_dict.update({"collections": self.test_config.collection.get_definition()})
            return settings_dict

        if len(phases) > 1:
            common_task_settings, diff_task_settings = PhaseSettings.compare_phase_settings(
                [ph.task_settings for ph in phases]
            )

            # Print out all the settings which are the same for each task
            if common_task_settings.get("collections"):
                # Replace the collections with their definition
                common_task_settings["collections"] = self.test_config.collection.get_definition()
            logger.info(f"Common settings: {pretty_dict(common_task_settings)}")

            # For each task, print out the settings which are different
            logger.info("Individual task settings:")
            for d in diff_task_settings:
                logger.info(pretty_dict(d))
        else:
            logger.info(
                f"""Task settings: {
                    pretty_dict(phases[0].task_settings, encoder=phase_settings_encoder)
                }"""
            )

    def generic_phase(
        self,
        phase_name: str,
        default_settings: PhaseSettings,
        default_mixed_settings: Iterable[PhaseSettings],
        task: Callable = spring_task,
        settings: PhaseSettings = None,
        source_iterator: Iterable = None,
        target_iterator: Iterable = None,
        mixed_tasks: Iterable[Callable] = None,
        mixed_settings: Iterable[PhaseSettings] = None,
        mixed_target_iterators: Iterable[Iterable] = None,
        use_timers: bool = False,
    ) -> list[WorkloadPhase]:
        if settings is None:
            settings = default_settings

        phases = []

        if not settings.workload_mix and not mixed_settings:
            # Do non-mixed workload
            if target_iterator is None:
                target_iterator = self.target_iterator

            timer = settings.time if use_timers else None

            phases = [WorkloadPhase(task, target_iterator, settings,
                                    source_iterator, timer=timer)]
        else:
            # Do mixed workload
            if mixed_settings is None:
                mixed_settings = default_mixed_settings

            if mixed_target_iterators is None:
                mixed_target_iterators = [
                    TargetIterator(self.cluster_spec, self.test_config,
                                   buckets=task_settings.bucket_list)
                    for task_settings in mixed_settings
                ]

            if mixed_tasks is None:
                mixed_tasks = [task for _ in mixed_settings]

            phases = [
                WorkloadPhase(task, t_iter, task_settings,
                              timer=task_settings.time if use_timers else None)
                for task, t_iter, task_settings in zip(
                    mixed_tasks, mixed_target_iterators, mixed_settings
                )
            ]

        logger.info(f"Running {phase_name} phase")
        self.log_task_settings(phases)
        self._stage_jwt_tokens(phases)

        return phases

    def load(self,
             task: Callable = spring_task,
             settings: PhaseSettings = None,
             target_iterator: Iterable = None,
             mixed_tasks: Iterable[Callable] = None,
             mixed_settings: Iterable[PhaseSettings] = None,
             mixed_target_iterators: Iterable[Iterable] = None):
        phases = self.generic_phase(
            phase_name='load',
            default_settings=self.test_config.load_settings,
            default_mixed_settings=self.test_config.mixed_load_settings,
            task=task,
            settings=settings,
            target_iterator=target_iterator,
            mixed_tasks=mixed_tasks,
            mixed_settings=mixed_settings,
            mixed_target_iterators=mixed_target_iterators
        )
        self.worker_manager.run_fg_phases(phases)

    def load_bg(self,
                task: Callable = spring_task,
                settings: PhaseSettings = None,
                target_iterator: Iterable = None,
                mixed_tasks: Iterable[Callable] = None,
                mixed_settings: Iterable[PhaseSettings] = None,
                mixed_target_iterators: Iterable[Iterable] = None):
        phases = self.generic_phase(
            phase_name='background load',
            default_settings=self.test_config.load_settings,
            default_mixed_settings=self.test_config.mixed_load_settings,
            task=task,
            settings=settings,
            target_iterator=target_iterator,
            mixed_tasks=mixed_tasks,
            mixed_settings=mixed_settings,
            mixed_target_iterators=mixed_target_iterators,
        )
        self.worker_manager.run_bg_phases(phases)

    def hot_load(self,
                 task: Callable = spring_task,
                 settings: PhaseSettings = None,
                 target_iterator: Iterable = None,
                 mixed_tasks: Iterable[Callable] = None,
                 mixed_settings: Iterable[PhaseSettings] = None,
                 mixed_target_iterators: Iterable[Iterable] = None):
        phases = self.generic_phase(
            phase_name='hot load',
            default_settings=self.test_config.hot_load_settings,
            default_mixed_settings=self.test_config.mixed_hot_load_settings,
            task=task,
            settings=settings,
            target_iterator=target_iterator,
            mixed_tasks=mixed_tasks,
            mixed_settings=mixed_settings,
            mixed_target_iterators=mixed_target_iterators
        )
        self.worker_manager.run_fg_phases(phases)

    def xattr_load(self,
                   task: Callable = spring_task,
                   target_iterator: Iterable = None,
                   mixed_tasks: Iterable[Callable] = None,
                   mixed_target_iterators: Iterable[Iterable] = None):
        phases = self.generic_phase(
            phase_name='xattr load',
            default_settings=self.test_config.xattr_load_settings,
            default_mixed_settings=self.test_config.mixed_xattr_load_settings,
            task=task,
            settings=None,
            target_iterator=target_iterator,
            mixed_tasks=mixed_tasks,
            mixed_settings=None,
            mixed_target_iterators=mixed_target_iterators
        )
        self.worker_manager.run_fg_phases(phases)

    def access(self,
               task: Callable = spring_task,
               settings: PhaseSettings = None,
               source_iterator: Iterable = None,
               target_iterator: Iterable = None,
               mixed_tasks: Iterable[Callable] = None,
               mixed_settings: Iterable[PhaseSettings] = None,
               mixed_target_iterators: Iterable[Iterable] = None):
        phases = self.generic_phase(
            phase_name='access',
            default_settings=self.test_config.access_settings,
            default_mixed_settings=self.test_config.mixed_access_settings,
            task=task,
            settings=settings,
            source_iterator=source_iterator,
            target_iterator=target_iterator,
            mixed_tasks=mixed_tasks,
            mixed_settings=mixed_settings,
            mixed_target_iterators=mixed_target_iterators,
            use_timers=True
        )
        if self.test_config.stats_settings.collect_mctimings:
            # mctimings histograms are cumulative; reset so the posted latencies
            # reflect only the access phase, not the preceding load.
            self.reset_kv_stats()
        self.worker_manager.run_fg_phases(phases)

    def access_bg(self,
                  task: Callable = spring_task,
                  settings: PhaseSettings = None,
                  target_iterator: Iterable = None,
                  mixed_tasks: Iterable[Callable] = None,
                  mixed_settings: Iterable[PhaseSettings] = None,
                  mixed_target_iterators: Iterable[Iterable] = None):
        phases = self.generic_phase(
            phase_name='background access',
            default_settings=self.test_config.access_settings,
            default_mixed_settings=self.test_config.mixed_access_settings,
            task=task,
            settings=settings,
            target_iterator=target_iterator,
            mixed_tasks=mixed_tasks,
            mixed_settings=mixed_settings,
            mixed_target_iterators=mixed_target_iterators,
            use_timers=True
        )
        if self.test_config.stats_settings.collect_mctimings:
            # mctimings histograms are cumulative; reset so the posted latencies
            # reflect only the access phase, not the preceding load.
            self.reset_kv_stats()
        self.worker_manager.run_bg_phases(phases)

    def report_kpi(self, *args, **kwargs):
        if self.test_config.stats_settings.enabled:
            self._report_kpi(*args, **kwargs)

    def _report_kpi(self, *args, **kwargs):
        pass

    @contextmanager
    def snapshots_of(self, snapshots: Optional[list]):
        """Temporarily attach KPI posts to a specific, already-finished phase.

        cbmonitor_snapshots reflects whichever @with_stats phase finished
        most recently, so a test that runs more than one such phase (e.g.
        backup then restore) and then reports KPIs for both at the end would
        otherwise file every metric under the last phase's snapshot. Callers
        capture ``list(self.cbmonitor_snapshots)`` right after the earlier
        phase completes, then wrap that phase's reporter.post() calls with
        this to restore the right attribution.

        A snapshots value of None is a no-op (nothing was captured, e.g.
        stats collection is disabled), so callers can pass it through
        unconditionally.
        """
        if snapshots is None:
            yield
            return

        previous = self.cbmonitor_snapshots
        self.cbmonitor_snapshots = snapshots
        try:
            yield
        finally:
            self.cbmonitor_snapshots = previous

    def _measure_curr_ops_rest(self) -> int:
        ops = 0
        samples = self.rest.get_kv_ops(self.master_node)
        for data in samples['data']:
            if data['metric']['op'] in ['get', 'set']:
                ops += int(data['values'][-1][-1])
        return ops

    def _measure_curr_ops_mc(self) -> int:
        ops = 0
        for bucket in self.test_config.buckets:
            for server in self.rest.get_active_nodes_by_role(self.master_node, "kv"):
                port = self.rest.get_memcached_port(server)

                stats = self.memcached.get_stats(server, port, bucket)
                for stat in 'cmd_get', 'cmd_set':
                    ops += int(stats[stat])
        return ops

    def _measure_billable_units(self) -> int:
        bus = 0
        samples = self.rest.get_metering_stats(self.master_node)
        for data in samples:
            for metric in data['data']:
                bus += int(metric['values'][-1][-1])
        return bus

    def _measure_disk_ops(self):
        ret_stats = {}
        for bucket in self.test_config.buckets:
            for server in self.rest.get_active_nodes_by_role(self.master_node, "kv"):
                ret_stats[server] = {}
                port = self.rest.get_memcached_port(server)

                stats = self.memcached.get_stats(server, port, bucket)
                ret_stats[server]["get_ops"] = int(stats['ep_bg_fetched'])
                sets = \
                    int(stats['vb_active_ops_create']) \
                    + int(stats['vb_replica_ops_create']) \
                    + int(stats['vb_pending_ops_create']) \
                    + int(stats['vb_active_ops_update']) \
                    + int(stats['vb_replica_ops_update']) \
                    + int(stats['vb_pending_ops_update'])
                ret_stats[server]["set_ops"] = sets
        return ret_stats

    def get_rebalance_timings(self):
        """Get times in seconds for the last successful rebalance/failover task."""
        logger.info("getting rebalance report")
        rebalance_report = self.rest.get_rebalance_report(self.master_node)
        time_map = {}
        time_map["total_time"] = rebalance_report["timeTaken"]/1000
        stage_info = rebalance_report["stageInfo"]
        for service, progress in stage_info.items():
            time_map[service] = progress["timeTaken"] / 1000
        logger.info(f"rebalance timing(s): {pretty_dict(time_map)}")
        return time_map

    def cleanup_spring_data_files(self):
        logger.info(
            f"Cleaning up spring latency data files from {SPRING_LATENCY_LIVE_DIR} on all workers."
        )
        if self.has_remote_workers:
            self.remote.cleanup_spring_data_files(
                self.worker_manager.WORKER_HOME, SPRING_LATENCY_LIVE_DIR
            )

        local.cleanup_spring_data_files(SPRING_LATENCY_LIVE_DIR)
