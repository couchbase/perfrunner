import random
import time
from collections.abc import Iterable
from datetime import datetime, timedelta, timezone
from typing import Optional, Union
from uuid import uuid4

from logger import logger
from perfrunner.helpers import local
from perfrunner.helpers.config_files import (
    CAOCouchbaseBucketFile,
    CAOCouchbaseClusterFile,
    CAOSyncgatewayDeploymentFile,
    LoadBalancerControllerFile,
    record_time,
)
from perfrunner.helpers.jwt_auth import JWTIssuer
from perfrunner.helpers.memcached import MemcachedHelper
from perfrunner.helpers.misc import (
    SGPortRange,
    get_azure_storage_account_key,
    maybe_atoi,
    pretty_dict,
    remove_nulls,
    run_aws_cli_command,
    run_local_shell_command,
    set_azure_capella_subscription,
    set_azure_perf_subscription,
)
from perfrunner.helpers.monitor import Monitor
from perfrunner.helpers.remote import RemoteHelper
from perfrunner.helpers.rest import RestHelper
from perfrunner.helpers.server import ServerInfoManager
from perfrunner.helpers.x509 import SSLCertificate
from perfrunner.remote.kubernetes import RemoteKubernetes
from perfrunner.settings import (
    ClientCertAuthState,
    ClusterSpec,
    CRLMode,
    JWTKeySource,
    TestConfig,
)


class ClusterManager:
    def __new__(cls, cluster_spec: ClusterSpec, test_config: TestConfig, verbose: bool = False):
        if cluster_spec.dynamic_infrastructure:
            return KubernetesClusterManager(cluster_spec, test_config)
        elif cluster_spec.capella_infrastructure:
            return CapellaClusterManager(cluster_spec, test_config, verbose)
        else:
            return DefaultClusterManager(cluster_spec, test_config, verbose)


class ClusterManagerBase:
    def __init__(self, cluster_spec: ClusterSpec, test_config: TestConfig, verbose: bool = False):
        self.cluster_spec = cluster_spec
        self.test_config = test_config
        self.capella_infra = self.cluster_spec.capella_infrastructure
        cluster = test_config.cluster
        self.rest = RestHelper(cluster_spec, bool(cluster.enable_n2n_encryption))
        self.remote = RemoteHelper(cluster_spec, verbose)
        self.memcached = MemcachedHelper(cluster_spec, test_config)
        self.initial_nodes = [
            num_nodes
            for i, num_nodes in enumerate(test_config.cluster.initial_nodes)
            if i not in self.cluster_spec.inactive_cluster_idxs
        ]

        self.server_info = ServerInfoManager(self.cluster_spec, self.rest).get_server_info()

        self.monitor = Monitor(
            cluster_spec, self.rest, self.remote, cluster.query_awr_bucket, cluster.query_awr_scope
        )
        self.master_node = self.server_info.master_node
        self.build_tuple = self.server_info.build_tuple
        self.is_columnar = self.server_info.is_columnar
        self.is_community = self.server_info.is_community

    def has_clusters(self):
        """Check if there are any clusters by checking if the first cluster is a valid cluster."""
        return self.server_info.is_valid()

    def configure_internal_settings(self, settings: Optional[dict] = None):
        settings_from_config = self.test_config.internal_settings
        if self.build_tuple >= (8, 1, 0, 1529):
            settings_from_config["dataServiceFileBasedRebalanceEnabled"] = str(
                self.test_config.rebalance_settings.enable_kv_fbr
            ).lower()

        if not (settings := settings or settings_from_config):
            return

        for master in self.cluster_spec.masters:
            self.rest.set_internal_settings(master, settings)
            new_settings = self.rest.get_internal_settings(master)
            changed = {k: v for k, v in new_settings.items() if k in settings}
            logger.info(f"Changed internal settings for {master}: {pretty_dict(changed)}")

    def set_memcached_global_settings(self, settings: Optional[dict] = None):
        if not (settings := settings or self.test_config.memcached_global_settings):
            return

        for master in self.cluster_spec.masters:
            self.rest.set_memcached_global_settings(master, settings)
            new_settings = self.rest.get_memcached_global_settings(master)
            changed = {k: v for k, v in new_settings.items() if k in settings}
            logger.info(f"Changed memcached global settings for {master}: {pretty_dict(changed)}")

    def configure_bucket_internal_settings(self, settings: Optional[dict] = None):
        if not (settings := settings or self.test_config.bucket_internal_settings):
            return

        if self.build_tuple < (8, 1, 0, 0):
            logger.warning(
                "Skipping bucket internal settings: requires CB 8.1+ "
                f"(cluster build {self.build_tuple})"
            )
            return

        for master in self.cluster_spec.masters:
            for bucket in self.test_config.buckets:
                self.rest.set_bucket_internal_settings(master, bucket, settings)
                bucket_info = self.rest.get_bucket_info(master, bucket)
                changed = {k: bucket_info[k] for k in settings if k in bucket_info}
                logger.info(
                    f"Changed internal bucket settings for '{bucket}' at {master}: "
                    f"{pretty_dict(changed)}"
                )

    def set_analytics_settings(self):
        replica_analytics = self.test_config.analytics_settings.replica_analytics
        if replica_analytics:
            self.rest.set_analytics_replica(self.master_node, replica_analytics)
            self.rebalance()
            check_replica = self.rest.get_analytics_settings(self.master_node)
            logger.info(f"Analytics replica setting: {check_replica}")

        if not (analytics_nodes := self.cluster_spec.servers_by_role("cbas")):
            return

        analytics_node = analytics_nodes[0]
        if not (config_settings := self.test_config.analytics_settings.config_settings):
            return

        service_settings = self.rest.get_analytics_config(analytics_node, "service")
        node_settings = self.rest.get_analytics_config(analytics_node, "node")

        new_service_settings, new_node_settings = {}, {}
        for setting, value in config_settings.items():
            if setting in node_settings:
                new_node_settings[setting] = value
            elif setting in service_settings:
                new_service_settings[setting] = value
            else:
                logger.warning(f"Unrecognised analytics config setting: {setting}")

        if not (new_service_settings or new_node_settings):
            return

        if new_service_settings:
            self.rest.set_analytics_config_settings(analytics_node, "service", new_service_settings)

        if new_node_settings:
            for node in analytics_nodes:
                self.rest.set_analytics_config_settings(node, "node", new_node_settings)

        self.rest.restart_analytics_cluster(analytics_node)

        if new_service_settings:
            self.rest.validate_analytics_settings(analytics_node, "service", new_service_settings)

        if new_node_settings:
            for node in analytics_nodes:
                self.rest.validate_analytics_settings(node, "node", new_node_settings)

    def set_index_settings(self):
        logger.info('Setting index settings')
        index_nodes = self.cluster_spec.servers_by_role('index')
        if index_nodes:
            settings = self.test_config.gsi_settings.settings
            if settings:
                for cluster_index_servers in self.cluster_spec.servers_by_cluster_and_role("index"):
                    index_node = cluster_index_servers[0]
                    self.rest.set_index_settings(index_node,
                                                    self.test_config.gsi_settings.settings)
                    cluster_settings = pretty_dict(self.rest.get_index_settings(index_node))
                    logger.info(f"Index settings: {cluster_settings}")

    def flush_buckets(self):
        for master in self.cluster_spec.masters:
            for bucket_name in self.test_config.buckets:
                self.rest.flush_bucket(host=master, bucket=bucket_name)

    def delete_buckets(self):
        for master in self.cluster_spec.masters:
            for bucket_name in self.test_config.buckets:
                self.rest.delete_bucket(host=master, name=bucket_name)

    def create_collections(self):
        collection_map = self.test_config.collection.collection_map
        for master in self.cluster_spec.masters:
            if collection_map is not None:
                if self.test_config.collection.use_bulk_api:
                    for bucket, scopes in collection_map.items():
                        create_scopes = []
                        for scope, collections in scopes.items():
                            create_collections = []
                            for collection, options in collections.items():
                                create_collection = {"name": collection}
                                if "history" in options:
                                    create_collection["history"] = bool(options["history"])
                                create_collections.append(create_collection)
                            create_scope = {"name": scope, "collections": create_collections}
                            create_scopes.append(create_scope)

                        self.rest.set_collection_map(master, bucket, {"scopes": create_scopes})
                else:
                    for bucket, scopes in collection_map.items():
                        # If transactions are enabled, we need to keep the default collection
                        # Otherwise, we can delete it if it is not specified in the collection map
                        delete_default = (
                            not self.test_config.access_settings.transactionsenabled
                        ) and "_default" not in scopes.get("_default", {})

                        if delete_default:
                            self.rest.delete_collection(master, bucket, "_default", "_default")

                        for scope, collections in scopes.items():
                            if scope != "_default":
                                self.rest.create_scope(master, bucket, scope)
                            for collection, options in collections.items():
                                if collection != "_default":
                                    history = (
                                        bool(options["history"]) if "history" in options else None
                                    )
                                    self.rest.create_collection(
                                        master, bucket, scope, collection, history
                                    )

    def create_query_awr_collection(self):
        for master in self.cluster_spec.masters:
            bucket = self.test_config.cluster.query_awr_bucket
            scope = self.test_config.cluster.query_awr_scope
            collection = self.test_config.cluster.query_awr_collection
            self.rest.create_scope(master, bucket, scope)
            self.rest.create_collection(master, bucket, scope, collection)
            logger.info(f"Creating Query AWR scope and collection: {bucket}.{scope}.{collection}")

    def wait_until_warmed_up(self):
        if self.test_config.bucket.bucket_type in ("ephemeral", "memcached"):
            return

        for master in self.cluster_spec.masters:
            for bucket in self.test_config.buckets:
                self.monitor.monitor_warmup(self.memcached, master, bucket)

    def wait_until_healthy(self, polling_interval_secs: int = 0, max_retries: int = 0):
        """Wait for all nodes to be healthy and for the analytics service to be active."""
        for master in self.cluster_spec.masters:
            self.monitor.monitor_node_health(master, polling_interval_secs, max_retries)

            for analytics_node in self.rest.get_active_nodes_by_role(master, "cbas"):
                self.monitor.monitor_analytics_node_active(
                    analytics_node, polling_interval_secs, max_retries
                )

    def _gen_disabled_audit_events(self, master: str) -> list[str]:
        curr_settings = self.rest.get_audit_settings(master)
        curr_disabled = {str(event) for event in curr_settings["disabled"]}
        disabled = curr_disabled - self.test_config.audit_settings.extra_events
        return list(disabled)

    def enable_audit(self):
        if self.is_community:
            return

        if not self.test_config.audit_settings.enabled:
            return

        for master in self.cluster_spec.masters:
            disabled = []
            if self.test_config.audit_settings.extra_events:
                disabled = self._gen_disabled_audit_events(master)
            self.rest.enable_audit(master, disabled)

    def enable_developer_preview(self):
        if (
            self.build_tuple > (7, 0, 0, 4698)
            or self.build_tuple < (1, 0, 0, 0)
            or self.is_columnar
        ):
            self.remote.enable_developer_preview()

    def set_magma_min_quota(self):
        if self.test_config.magma_settings.magma_min_memory_quota:
            magma_min_quota = self.test_config.magma_settings.magma_min_memory_quota
            self.remote.set_magma_min_memory_quota(magma_min_quota)


class DefaultClusterManager(ClusterManagerBase):
    """Cluster Manager for all non-Kubernetes self-managed clusters."""

    # The first totoro build with every CRL endpoint that the CRL setup calls. Earlier builds
    # answer them with a 404, which the REST helpers retry for minutes before failing.
    CRL_MIN_BUILD = (8, 1, 0, 2499)

    # The first totoro build that accepts JWTs without developer preview mode.
    JWT_MIN_BUILD = (8, 1, 0, 1040)
    JWT_CHECK_TOKEN_LIFETIME = 600  # seconds

    def set_data_path(self):
        for server in self.cluster_spec.servers:
            self.remote.change_owner(server, self.cluster_spec.data_path)
            self.rest.set_data_path(server, self.cluster_spec.data_path)

    def set_index_path(self):
        for server in self.cluster_spec.servers:
            self.remote.change_owner(server, self.cluster_spec.index_path)
            self.rest.set_index_path(server, self.cluster_spec.index_path)

    def set_analytics_path(self):
        paths = []
        for path in self.cluster_spec.analytics_paths:
            for i in range(self.test_config.analytics_settings.num_io_devices):
                io_device = f"{path}/dev{i}"
                paths.append(io_device)
        for server in self.cluster_spec.servers_by_role('cbas'):
            for path in self.cluster_spec.analytics_paths:
                self.remote.change_owner(server, path)
            self.rest.set_analytics_paths(server, paths)

    def rename(self):
        if self.cluster_spec.using_private_cluster_ips:
            for public_ip, private_ip in self.cluster_spec.servers_public_to_private_ip.items():
                if private_ip:
                    self.rest.rename(public_ip, private_ip)
                    self.rest.set_alternate_address(public_ip, public_ip)
        else:
            for server in self.cluster_spec.servers:
                self.rest.rename(server)

        for cluster_spec_name, servers in self.cluster_spec.clusters:
            renamed_cluster = self.cluster_spec.cbmonitor_snapshot_cluster_name(cluster_spec_name)
            self.rest.set_cluster_name(servers[0], renamed_cluster)

    def set_auth(self):
        legacy_password_policy = self.test_config.cluster.legacy_password_policy
        for server in self.cluster_spec.servers:
            # Must precede settings/web, which validates the password against the active policy
            if legacy_password_policy:
                self.rest.set_legacy_password_policy(server)
            self.rest.set_auth(server)

    def set_mem_quotas(self):
        for master in self.cluster_spec.masters:
            self.rest.set_kv_mem_quota(master, self.test_config.cluster.mem_quota)
            if self.test_config.cluster.analytics_mem_quota:
                self.rest.set_analytics_mem_quota(
                    master, self.test_config.cluster.analytics_mem_quota
                )

            if ServerInfoManager().get_server_info_by_master_node(master).is_columnar:
                continue

            self.rest.set_index_mem_quota(master, self.test_config.cluster.index_mem_quota)
            if self.test_config.cluster.fts_index_mem_quota:
                self.rest.set_fts_index_mem_quota(
                    master, self.test_config.cluster.fts_index_mem_quota
                )
            if self.test_config.cluster.eventing_mem_quota:
                self.rest.set_eventing_mem_quota(
                    master, self.test_config.cluster.eventing_mem_quota
                )
            if self.test_config.cluster.query_mem_quota:
                self.rest.set_query_mem_quota(master, self.test_config.cluster.query_mem_quota)

    def set_query_settings(self):
        logger.info("Setting query settings")
        query_nodes = self.cluster_spec.servers_by_role('n1ql')
        if query_nodes:
            settings = self.test_config.n1ql_settings.cbq_settings
            if settings:
                self.rest.set_query_settings(query_nodes[0], settings)
            settings = self.rest.get_query_settings(query_nodes[0])
            settings = pretty_dict(settings)
            logger.info(f"Query settings: {settings}")

    def set_services(self):
        for master in self.cluster_spec.masters:
            roles = self.cluster_spec.roles[master]
            self.rest.set_services(master, roles)

    def add_nodes(self):
        for (cluster, servers), initial_nodes in zip(
            self.cluster_spec.clusters, self.initial_nodes
        ):
            if initial_nodes < 2:  # Single-node cluster
                continue
            if using_private_ips := self.cluster_spec.using_private_cluster_ips:
                private_ips = dict(self.cluster_spec.clusters_private)[cluster]
            master = servers[0]
            for i, node in enumerate(servers[1:initial_nodes]):
                roles = self.cluster_spec.roles[node]
                new_host = private_ips[1:initial_nodes][i] if using_private_ips else node
                self.rest.add_node(master, new_host, roles)

    def rebalance(self):
        for (_, servers), initial_nodes in zip(self.cluster_spec.clusters, self.initial_nodes):
            master = servers[0]
            known_nodes = servers[:initial_nodes]
            ejected_nodes = []
            self.rest.rebalance(master, known_nodes, ejected_nodes)
            self.monitor.monitor_rebalance(master)
        self.wait_until_healthy()

    def increase_bucket_limit(self, num_buckets: int):
        for master in self.cluster_spec.masters:
            self.rest.increase_bucket_limit(master, num_buckets)

    ENCRYPTION_KEY_NAME = "CBSM Secret"

    def create_encryption_key(self, host: str) -> str:
        # Encryption keys are cluster-level objects that persist across bucket
        # deletes. Tests like CreateBackupandRestoreIndexTest recreate the bucket
        # mid-run, which would otherwise trip the server's name-uniqueness
        # constraint on the second call. Reuse the existing key if present.
        existing = self.rest.find_encryption_key_id_by_name(host, self.ENCRYPTION_KEY_NAME)
        if existing is not None:
            logger.info(
                f"Reusing existing encryption key '{self.ENCRYPTION_KEY_NAME}' (id={existing})"
            )
            return existing

        usage = ["bucket-encryption", "config-encryption"]
        if self.test_config.bucket.other_encryption_at_rest:
            usage.append("other-encryption")

        rot_interval = 60
        data = {
            "autoRotation": True,
            "rotationIntervalInDays": rot_interval,
            "nextRotationTime": (
                datetime.now(timezone.utc).astimezone() + timedelta(days=rot_interval)
            ).isoformat(),
        }
        return self.rest.create_encryption_key(
            host, self.ENCRYPTION_KEY_NAME, "cb-server-managed-aes-key-256", data,
            usage=usage,
        )

    def create_buckets(self):
        mem_quota = self.test_config.cluster.mem_quota

        if self.test_config.cluster.num_buckets > 7:
            self.increase_bucket_limit(self.test_config.cluster.num_buckets + 3)

        mem_quota -= (
            self.test_config.cluster.eventing_metadata_bucket_mem_quota
            + self.test_config.cluster.eventing_bucket_mem_quota
            + self.test_config.cluster.conflict_bucket_mem_quota
        )

        per_bucket_quota = mem_quota // self.test_config.cluster.num_buckets

        for master in self.cluster_spec.masters:
            secret_id = (
                self.create_encryption_key(master)
                if (self.test_config.bucket.encryption_at_rest
                    or self.test_config.bucket.other_encryption_at_rest)
                else None
            )

            for bucket_name in self.test_config.buckets:
                self.rest.create_bucket(
                    host=master,
                    name=bucket_name,
                    ram_quota=per_bucket_quota,
                    replica_number=self.test_config.bucket.replica_number,
                    replica_index=self.test_config.bucket.replica_index,
                    eviction_policy=self.test_config.bucket.eviction_policy,
                    bucket_type=self.test_config.bucket.bucket_type,
                    magma_seq_tree_data_block_size=self.test_config.bucket.magma_seq_tree_data_block_size,
                    backend_storage=self.test_config.bucket.backend_storage,
                    conflict_resolution_type=self.test_config.bucket.conflict_resolution_type,
                    compression_mode=self.test_config.bucket.compression_mode,
                    history_seconds=self.test_config.bucket.history_seconds,
                    history_bytes=self.test_config.bucket.history_bytes,
                    max_ttl=self.test_config.bucket.max_ttl,
                )

                if self.test_config.bucket.encryption_at_rest and secret_id is not None:
                    self.rest.rest_encrypt_bucket(master, bucket_name, secret_id)
                    self.rest.configure_dek(
                        master,
                        bucket_name,
                        self.test_config.bucket.dek_interval_secs,
                        self.test_config.bucket.dek_lifetime_secs,
                    )
                    self.rest.set_max_deks(master, bucket_name, self.test_config.bucket.max_deks)

            if self.test_config.bucket.other_encryption_at_rest:
                self.rest.enable_other_encryption(master, key_id=int(secret_id))
                self.rest.force_other_encryption(master)
                self.monitor.wait_for_other_encryption_ready(master)

    def create_eventing_buckets(self):
        if not self.test_config.cluster.eventing_bucket_mem_quota:
            return

        per_bucket_quota = \
            self.test_config.cluster.eventing_bucket_mem_quota \
            // self.test_config.cluster.eventing_buckets

        for master in self.cluster_spec.masters:
            for bucket_name in self.test_config.eventing_buckets:
                self.rest.create_bucket(
                    host=master,
                    name=bucket_name,
                    ram_quota=per_bucket_quota,
                    replica_number=self.test_config.bucket.replica_number,
                    replica_index=self.test_config.bucket.replica_index,
                    eviction_policy=self.test_config.bucket.eviction_policy,
                    bucket_type=self.test_config.bucket.bucket_type,
                    backend_storage=self.test_config.bucket.backend_storage,
                    conflict_resolution_type=self.test_config.bucket.conflict_resolution_type,
                    compression_mode=self.test_config.bucket.compression_mode,
                )

    def create_conflict_logging_buckets(self):
        logger.info("Creating conflict logging bucket")
        if self.test_config.cluster.conflict_buckets == 0:
            return
        per_bucket_quota = (
            self.test_config.cluster.conflict_bucket_mem_quota
            // self.test_config.cluster.conflict_buckets
        )
        for master in self.cluster_spec.masters:
            for bucket_name in self.test_config.conflict_buckets:
                self.rest.create_bucket(
                    host=master,
                    name=bucket_name,
                    ram_quota=per_bucket_quota,
                    replica_number=self.test_config.bucket.replica_number,
                    replica_index=self.test_config.bucket.replica_index,
                    eviction_policy=self.test_config.bucket.eviction_policy,
                    bucket_type=self.test_config.bucket.bucket_type,
                    backend_storage=self.test_config.bucket.backend_storage,
                    conflict_resolution_type=self.test_config.bucket.conflict_resolution_type,
                    compression_mode=self.test_config.bucket.compression_mode
                )

    def create_eventing_metadata_bucket(self):
        if not self.test_config.cluster.eventing_metadata_bucket_mem_quota:
            return

        for master in self.cluster_spec.masters:
            self.rest.create_bucket(
                host=master,
                name=self.test_config.cluster.eventing_metadata_bucket_name,
                ram_quota=self.test_config.cluster.eventing_metadata_bucket_mem_quota,
                replica_number=self.test_config.bucket.replica_number,
                replica_index=self.test_config.bucket.replica_index,
                eviction_policy=self.test_config.bucket.eviction_policy,
                bucket_type=self.test_config.bucket.bucket_type,
                backend_storage=self.test_config.bucket.backend_storage,
                conflict_resolution_type=self.test_config.bucket.conflict_resolution_type,
                compression_mode=self.test_config.bucket.compression_mode,
            )

    def configure_auto_compaction(self):
        compaction_settings = self.test_config.compaction

        for master in self.cluster_spec.masters:
            self.rest.configure_auto_compaction(master, compaction_settings)
            settings = self.rest.get_auto_compaction_settings(master)
            logger.info(f"Auto-compaction settings: {pretty_dict(settings)}")

    def configure_xdcr_settings(self):
        xdcr_cluster_settings = self.test_config.xdcr_cluster_settings
        for master in self.cluster_spec.masters:
            for parameter, value in xdcr_cluster_settings.items():
                self.rest.set_xdcr_cluster_settings(
                    master,
                    {parameter: maybe_atoi(value)})

    def tweak_memory(self):
        self.remote.reset_swap()
        self.remote.drop_caches()
        self.remote.set_swappiness()
        self.remote.disable_thp()

    def enable_n2n_encryption(self):
        if self.test_config.cluster.enable_n2n_encryption:
            for master in self.cluster_spec.masters:
                self.remote.enable_n2n_encryption(
                    master,
                    self.test_config.cluster.enable_n2n_encryption)

    def disable_ui_http(self):
        if self.test_config.cluster.ui_http == 'disabled':
            self.remote.ui_http_off(self.cluster_spec.servers[0])

    def inject_env_vars_and_restart(self):
        if not (env_vars := self.test_config.systemd_env_vars):
            return

        self.remote.set_systemd_environment(env_vars)
        self.remote.restart()

    def restart_with_alternative_bucket_options(self):
        """Apply custom buckets settings.

        Tune bucket settings (e.g., max_num_shards or max_num_auxio) using
        "/diag/eval" and restart the entire cluster.
        """
        if self.test_config.bucket_extras:
            self.remote.enable_nonlocal_diag_eval()

        cmd = 'ns_bucket:update_bucket_props("{}", ' \
              '[{{extra_config_string, "{}"}}]).'

        params = "".join(
            f"{option}={value};" for option, value in self.test_config.bucket_extras.items()
        )

        if params:
            for master in self.cluster_spec.masters:
                for bucket in (self.test_config.buckets + self.test_config.eventing_buckets +
                               self.test_config.eventing_metadata_bucket):
                    logger.info(f"Changing {bucket} to {params}")
                    diag_eval = cmd.format(bucket, params[:len(params) - 1])
                    self.rest.run_diag_eval(master, diag_eval)

        if self.test_config.bucket_extras:
            self._restart_clusters()

        if self.test_config.magma_settings.storage_quota_percentage:
            magma_quota = self.test_config.magma_settings.storage_quota_percentage
            for bucket in self.test_config.buckets:
                self.remote.set_magma_quota(bucket, magma_quota)

    def _restart_clusters(self):
        self.disable_auto_failover()
        self.remote.restart()
        self.wait_until_healthy()
        self.enable_auto_failover()

    def restart_buckets(self):
        self._restart_clusters()

    def configure_ns_server(self):
        """Configure ns_server using diag/eval.

        Tune ns_server settings with specified Erlang code using `diag/eval`
        and restart the cluster after a specified delay. If no `diag/eval` to do, just
        run `enable_auto_failover()`.
        """
        diag_eval_settings = self.test_config.diag_eval

        if not diag_eval_settings.payloads:
            # Nothing to configure, just enable autofailover and return
            self.enable_auto_failover()
            return

        self.remote.enable_nonlocal_diag_eval()

        for master in self.cluster_spec.masters:
            for payload in diag_eval_settings.payloads:
                payload = payload.strip('\'')
                logger.info(f"Running diag/eval: '{payload}' on {master}")
                result = self.rest.run_diag_eval(master, f"{payload}")
                logger.info(f"diag/eval returned: {result}")

        # Some config may be replicated to other nodes asynchronously.
        # Allow configurable delay before restart
        time.sleep(diag_eval_settings.restart_delay)
        self._restart_clusters()  # Restart and enable auto-failover after

    def tune_logging(self):
        self.remote.tune_log_rotation()
        self.remote.restart()

    def enable_auto_failover(self):
        enabled = self.test_config.bucket.autofailover_enabled
        failover_timeouts = self.test_config.bucket.failover_timeouts
        disk_failover_timeout = self.test_config.bucket.disk_failover_timeout

        for master in self.cluster_spec.masters:
            self.rest.set_auto_failover(master, enabled, failover_timeouts,
                                        disk_failover_timeout)

    def disable_auto_failover(self):
        enabled = 'false'
        failover_timeouts = self.test_config.bucket.failover_timeouts
        disk_failover_timeout = self.test_config.bucket.disk_failover_timeout

        for master in self.cluster_spec.masters:
            self.rest.set_auto_failover(master, enabled, failover_timeouts,
                                        disk_failover_timeout)

    def add_server_groups(self):
        logger.info(f"Server group map: {self.cluster_spec.server_group_map}")
        if self.cluster_spec.server_group_map:
            server_group_info = self.rest.get_server_group_info(self.master_node)["groups"]
            existing_server_groups = [group_info["name"] for group_info in server_group_info]
            groups = set(self.cluster_spec.server_group_map.values())
            for group in groups:
                if group not in existing_server_groups:
                    self.rest.create_server_group(self.master_node, group)

    def bypass_encryption_config(self):
        if self.test_config.bucket.encryption_at_rest:
            self.remote.enable_nonlocal_diag_eval()
            self.rest.bypass_encryption_config(self.master_node)

    def change_group_membership(self):
        if self.cluster_spec.server_group_map:
            server_group_info = self.rest.get_server_group_info(self.master_node)
            server_groups = set(self.cluster_spec.server_group_map.values())

            node_group_json = {
                "groups": []
            }

            for i, group_info in enumerate(server_group_info["groups"]):
                node_group_json["groups"].append({k: group_info[k] for k in ["name", "uri"]})
                node_group_json["groups"][i]["nodes"] = []
            nodes_initialised = 1
            for server, group in self.cluster_spec.server_group_map.items():
                for server_info in node_group_json["groups"]:
                    if server_info["name"] == group and nodes_initialised <= self.initial_nodes[0]:
                        server_info["nodes"].append({"otpNode": f"ns_1@{server}"})
                        nodes_initialised += 1
                        break

            logger.info(f"node json {node_group_json}")
            self.rest.change_group_membership(self.master_node,
                                              server_group_info["uri"],
                                              node_group_json)
            logger.info("group membership updated")
            for server_grp in server_group_info["groups"]:
                if server_grp["name"] not in server_groups:
                    self.delete_server_group(server_grp["name"])

    def delete_server_group(self, server_group):
        logger.info(f"Deleting Server Group {server_group}")
        server_group_info = self.rest.get_server_group_info(self.master_node)["groups"]
        for server_grp in server_group_info:
            if server_grp["name"] == server_group:
                uri = server_grp["uri"]
                break
        self.rest.delete_server_group(self.master_node, uri)

    def generate_ce_roles(self) -> list[str]:
        return ['admin']

    def generate_ee_roles(self) -> list[str]:
        existing_roles = {r['role']
                          for r in self.rest.get_rbac_roles(self.master_node)}

        roles = []
        for role in (
                'bucket_admin',
                'data_dcp_reader',
                'data_monitoring',
                'data_reader_writer',
                'data_reader',
                'data_writer',
                'fts_admin',
                'fts_searcher',
                'query_delete',
                'query_insert',
                'query_select',
                'query_update',
                'views_admin',
        ):
            if role in existing_roles:
                roles.append(role + '[{bucket}]')

        return roles

    def delete_rbac_users(self):
        for master in self.cluster_spec.masters:
            for bucket in self.test_config.buckets:
                self.rest.delete_rbac_user(
                    host=master,
                    bucket=bucket
                )

    def add_rbac_users(self):
        if not self.rest.supports_rbac(self.master_node):
            logger.info('RBAC not supported - skipping adding RBAC users')
            return

        if self.is_community:
            roles = self.generate_ce_roles()
        else:
            roles = self.generate_ee_roles()

        for master in self.cluster_spec.masters:
            admin_user, admin_password = self.cluster_spec.rest_credentials
            self.rest.add_rbac_user(
                host=master,
                user=admin_user,
                password=admin_password,
                roles=['admin'],
            )

            buckets = self.test_config.buckets + self.test_config.eventing_buckets \
                + self.test_config.conflict_buckets

            for bucket in buckets:
                bucket_roles = [role.format(bucket=bucket) for role in roles]
                bucket_roles.append("admin")
                self.rest.add_rbac_user(
                    host=master,
                    user=bucket,  # Backward compatibility
                    password=self.test_config.bucket.password,
                    roles=bucket_roles,
                )

    def add_extra_rbac_users(self, num_users):
        if not self.rest.supports_rbac(self.master_node):
            logger.info('RBAC not supported - skipping adding RBAC users')
            return

        if self.is_community:
            roles = self.generate_ce_roles()
        else:
            roles = self.generate_ee_roles()

        for master in self.cluster_spec.masters:
            admin_user, admin_password = self.cluster_spec.rest_credentials
            self.rest.add_rbac_user(
                host=master,
                user=admin_user,
                password=admin_password,
                roles=['admin'],
            )

            for bucket in self.test_config.buckets:
                bucket_roles = [role.format(bucket=bucket) for role in roles]
                bucket_roles.append("admin")
                for i in range(1, num_users+1):
                    user = f"user{i!s}"
                    self.rest.add_rbac_user(
                        host=master,
                        user=user,
                        password=self.test_config.bucket.password,
                        roles=bucket_roles,
                    )

    def throttle_cpu(self):
        if self.remote.PLATFORM == 'cygwin':
            return

        if self.test_config.cluster.enable_cpu_cores:
            self.remote.enable_cpu()

        if self.test_config.cluster.online_cores:
            self.remote.disable_cpu(self.test_config.cluster.online_cores)

        if self.test_config.cluster.sgw_online_cores:
            self.remote.disable_cpu_sgw(self.test_config.cluster.sgw_online_cores)

    def tune_memory_settings(self):
        kernel_memory = self.test_config.cluster.kernel_mem_limit
        kv_kernel_memory = self.test_config.cluster.kv_kernel_mem_limit
        if kernel_memory or kv_kernel_memory:
            for service in self.test_config.cluster.kernel_mem_limit_services:
                for server in self.cluster_spec.servers_by_role(service):
                    if service == 'kv' and kv_kernel_memory:
                        self.remote.tune_memory_settings(host_string=server,
                                                            size=kv_kernel_memory)
                    else:
                        self.remote.tune_memory_settings(host_string=server,
                                                            size=kernel_memory)
            self.monitor.wait_for_servers()

    def reset_memory_settings(self):
        for service in self.test_config.cluster.kernel_mem_limit_services:
            for server in self.cluster_spec.servers_by_role(service):
                self.remote.reset_memory_settings(host_string=server)
        self.monitor.wait_for_servers()

    def flush_iptables(self):
        self.remote.flush_iptables()

    def clear_login_history(self):
        self.remote.clear_wtmp()

    def disable_wan(self):
        self.remote.disable_wan()

    def enable_ipv6(self):
        if self.test_config.cluster.ipv6:
            if self.build_tuple < (6, 5, 0, 0) and not self.is_columnar:
                self.remote.update_ip_family_rest()
            else:
                self.remote.update_ip_family_cli()
            self.remote.enable_ipv6()

    def crl_settings(self) -> dict:
        """Return the body of POST /settings/crl for the test's `crl_*` options, if any are set."""
        cluster_settings = self.test_config.cluster
        return remove_nulls(
            {
                "policyPerScope": {
                    "clientAuth": getattr(cluster_settings.crl_client_auth_mode, "value", None),
                    "nodeToNode": getattr(cluster_settings.crl_node_to_node_mode, "value", None),
                },
                "checkIntermediateCerts": cluster_settings.crl_check_intermediate_certs,
            }
        )

    def set_x509_certificates(self):
        phases = (self.test_config.load_settings, self.test_config.access_settings)
        use_x509 = any(phase.ssl_mode == "auth" for phase in phases) or bool(
            self.cluster_spec.stellar_gateways
        )
        client_cert_auth_state = self.test_config.cluster.client_cert_auth_state

        # Fail rather than skip: a run that silently skipped CRL setup would measure a cluster
        # that checks no revocation lists.
        crl_settings = self.crl_settings()
        if crl_settings and not use_x509:
            logger.interrupt(
                "The crl_* cluster options need x.509 certificates, which are only set up when "
                "a phase has ssl_mode = auth"
            )
        # clientCertAuth is cluster-wide, and memcached only enforces it on TLS ports, so a
        # password-authenticated TLS phase cannot connect once it is mandatory.
        if client_cert_auth_state is ClientCertAuthState.MANDATORY and any(
            phase.ssl_mode in ("data", "n2n") for phase in phases
        ):
            logger.interrupt(
                "client_cert_auth_state = mandatory rejects the password-authenticated TLS of a "
                "phase with ssl_mode = data or n2n"
            )
        if crl_settings and self.build_tuple < self.CRL_MIN_BUILD:
            logger.interrupt(
                f"The crl_* cluster options need build {self.CRL_MIN_BUILD} or later, which has "
                f"the CRL REST endpoints (cluster build {self.build_tuple})"
            )

        if use_x509:
            server_list = list(self.cluster_spec.servers)
            if self.cluster_spec.stellar_gateways:
                # The gateways present this certificate themselves, and goxdcr may reach
                # them through HAProxy, so every such host needs a SAN entry too.
                extra_hosts = list(self.cluster_spec.stellar_gateways)
                if self.test_config.xdcr_settings.cng_haproxy:
                    extra_hosts += self.cluster_spec.stellar_gateway_haproxy_hosts
                server_list += [host for host in extra_hosts if host not in server_list]
            logger.info(f"X509 certificate setup for: {server_list}")
            local.generate_server_x509_cert(server_list)

            client_cn = self.cluster_spec.rest_credentials[0]
            local.generate_client_x509_cert(
                client_cn, self.test_config.access_settings.ssl_keystore_password
            )
            # Only these leave the client: the local inbox also holds the CA key and the client
            # certificate and key.
            node_files = {
                SSLCertificate.SERVER_CERT_PATH: SSLCertificate.SERVER_CERT_FILENAME,
                SSLCertificate.SERVER_KEY_PATH: SSLCertificate.SERVER_KEY_FILENAME,
            }
            if crl_settings:
                # Empty, so that every test starts from a CRL that revokes nothing and the
                # policies are the only difference between runs. Each node scans `inbox/crls`,
                # so one copy per node covers spares too.
                local.generate_x509_crl()
                node_files[SSLCertificate.CRL_PATH] = f"crls/{SSLCertificate.CRL_FILENAME}"
            self.remote.allow_non_local_ca_upload()
            self.remote.put_inbox_files(node_files)

            # Cert setup goes over plain HTTP (8091) regardless of self.rest.use_tls: reloading a
            # node's own TLS listener over an HTTPS connection to that same listener can hang, and
            # n2n is not enabled until later in the deploy sequence anyway.
            cert_rest = RestHelper(self.cluster_spec, use_tls=False)

            # Every cluster keeps its own certificate, so each one is set up separately, and
            # within a cluster the steps have different scopes.
            for (_, cluster_nodes), num_nodes in zip(
                self.cluster_spec.clusters, self.initial_nodes
            ):
                nodes, spares = cluster_nodes[:num_nodes], cluster_nodes[num_nodes:]

                # Uploading the CA is cluster-wide, so one call on the master covers every
                # joined node, and repeating it on a node that already trusts the CA fails. A
                # spare is a standalone cluster until a rebalance joins it, so it needs its own
                # upload to trust this CA when it does.
                cert_rest.upload_cluster_certificate(nodes[0])
                for spare in spares:
                    cert_rest.upload_cluster_certificate(spare)

                # Reloading is node-local: every node has to activate its own certificate,
                # spares included, or a swapped-in node presents nothing.
                for node in cluster_nodes:
                    cert_rest.reload_cluster_certificate(node)

                if crl_settings:
                    self.configure_crl(cert_rest, nodes[0], cluster_nodes, crl_settings)

                # Client certificate auth is cluster-wide, and a spare inherits it when it joins.
                # Enabling `mandatory` on a standalone spare would make it demand a client
                # certificate during its own join handshake, which the master cannot satisfy.
                cert_rest.enable_certificate_auth(
                    nodes[0], state=client_cert_auth_state.value
                )

            if client_cert_auth_state is ClientCertAuthState.MANDATORY:
                # self.rest drives the rest of the deploy sequence, and once clientCertAuth is
                # mandatory its HTTPS calls need the client certificate attached.
                self.rest.client_cert = SSLCertificate.client_cert_pair()

    def set_jwt_auth(self):
        """Register this run's JWT issuer and user on every cluster when a phase uses JWT."""
        if not self.test_config.uses_jwt:
            return

        if self.is_community:
            logger.interrupt("ssl_mode = jwt needs Enterprise Edition, which has /settings/jwt")
        if self.build_tuple < self.JWT_MIN_BUILD:
            logger.interrupt(
                f"ssl_mode = jwt needs build {self.JWT_MIN_BUILD} or later, which accepts JWTs "
                f"without developer preview mode (cluster build {self.build_tuple})"
            )
        if self.test_config.cluster.client_cert_auth_state is ClientCertAuthState.MANDATORY:
            logger.interrupt(
                "client_cert_auth_state = mandatory rejects the certificate-less TLS of a phase "
                "with ssl_mode = jwt"
            )

        key_source = self.test_config.cluster.jwt_key_source
        issuer = JWTIssuer()
        issuer.generate_key()
        if key_source is JWTKeySource.JWKS_URI:
            # Has to be up before the issuer is registered: the nodes fetch the keys right away.
            self.remote.start_jwks_server(issuer.generate_jwks())
        settings = issuer.settings(key_source.value)
        for master in self.cluster_spec.masters:
            self.rest.set_jwt_settings(master, settings)
            # Same role as the administrator the password baseline runs as.
            self.rest.add_external_rbac_user(master, JWTIssuer.USERNAME, ["admin"])
            # Fail here rather than after the load, if the cluster does not accept the tokens.
            self.rest.verify_jwt(
                master, issuer.sign(int(time.time()) + self.JWT_CHECK_TOKEN_LIFETIME)
            )

    def configure_crl(
        self, rest: RestHelper, master: str, cluster_nodes: list[str], crl_settings: dict
    ):
        """Apply `crl_settings` to a cluster whose nodes already hold the CRL in their inbox.

        A node only accepts a CRL once the CRL's issuer is a trusted CA, and its first scan of the
        inbox can run before the CA is uploaded, so every node is told to rescan. The settings are
        cluster-wide, so the master alone receives them.
        """
        for node in cluster_nodes:
            status = rest.reload_crl(node)
            logger.info(f"CRL status on {node}: {pretty_dict(status)}")

        rest.set_crl_settings(master, crl_settings)

        # The validation endpoint ignores the cluster's policy and rejects `Disabled`, so only
        # an enforcing client policy can be checked, and it is checked under that policy.
        policy = crl_settings.get("policyPerScope", {}).get("clientAuth")
        if policy in (None, CRLMode.DISABLED.value):
            return
        with open(SSLCertificate.CLIENT_CERT_PATH) as fh:
            validation = rest.validate_crl(master, policy=policy, certs=[fh.read()])
        logger.info(
            f"CRL validation of the generated client certificate under {policy}: "
            f"{pretty_dict(validation)}"
        )

    def set_cipher_suite(self):
        if self.test_config.access_settings.cipher_list:
            check_cipher_suit = self.rest.get_cipher_suite(self.master_node)
            logger.info(f"current cipher suit: {check_cipher_suit}")
            self.rest.set_cipher_suite(
                self.master_node, self.test_config.access_settings.cipher_list)
            check_cipher_suit = self.rest.get_cipher_suite(self.master_node)
            logger.info(f"new cipher suit: {check_cipher_suit}")

    def set_min_tls_version(self):
        if self.test_config.access_settings.min_tls_version or \
           self.test_config.backup_settings.min_tls_version or \
           self.test_config.restore_settings.min_tls_version:
            check_tls_version = self.rest.get_minimum_tls_version(self.master_node)
            logger.info(f"current tls version: {check_tls_version}")
            self.rest.set_minimum_tls_version(
                self.master_node,
                self.test_config.access_settings.min_tls_version
            )
            check_tls_version = self.rest.get_minimum_tls_version(self.master_node)
            logger.info(f"new tls version: {check_tls_version}")

    def set_systemd_resource_limits(self):
        if not (limits_settings := self.test_config.systemd_limits).has_any_limits:
            return

        for service, limits in limits_settings.limits.items():
            self.remote.set_systemd_resource_limits(service, limits)
        self.remote.restart()

    def set_indexer_systemd_mem_limits(self):
        if self.test_config.cluster.enable_indexer_systemd_mem_limits:
            self.remote.set_indexer_systemd_mem_limits()
            self._restart_clusters()

    def set_columnar_blob_storage(self):
        endpoint = self.test_config.columnar_settings.blob_storage_endpoint
        scheme = self.test_config.columnar_settings.blob_storage_scheme
        bucket_name = self.test_config.columnar_settings.blob_storage_bucket
        region = self.test_config.columnar_settings.blob_storage_region
        storage_partitions = self.test_config.columnar_settings.storage_partitions

        if self.cluster_spec.cloud_provider:
            if backend := self.cluster_spec.columnar_storage_backend:
                protocol, _bucket_name = backend.split("://")
                _scheme = protocol if protocol != "az" else "azblob"

            scheme = (scheme or _scheme).lower()
            bucket_name = bucket_name or _bucket_name

            if scheme == "s3":
                region = self.cluster_spec.cloud_region or region
            else:
                region = None

            if scheme == "azblob":
                endpoint = (
                    endpoint
                    or f"https://{self.cluster_spec.azure_storage_account}.blob.core.windows.net"
                )

        self.remote.configure_columnar_blob_storage(
            bucket_name, scheme, region, endpoint, storage_partitions
        )

    def add_columnar_blob_storage_creds(self):
        csp = self.cluster_spec.cloud_provider
        scheme = self.test_config.columnar_settings.blob_storage_scheme

        if csp == "aws" or scheme == "s3":
            access_key_id, secret_access_key = local.get_aws_credential(
                self.test_config.analytics_settings.aws_credential_path,
                False,
            )
            self.remote.store_analytics_blob_storage_creds(access_key_id, secret_access_key)
        elif csp == "gcp" or scheme == "gcs":
            run_local_shell_command(
                "gcloud storage buckets add-iam-policy-binding "
                f"{self.cluster_spec.columnar_storage_backend} "
                "--member=allUsers --role=roles/storage.objectAdmin"
            )
        elif csp == "azure" or scheme == "azblob":
            storage_acc_name = self.cluster_spec.azure_storage_account
            storage_acc_key = get_azure_storage_account_key(storage_acc_name)
            self.remote.store_analytics_blob_storage_creds(storage_acc_name, storage_acc_key)

    def configure_kafka(self):
        self.remote.configure_kafka_brokers(
            self.test_config.columnar_kafka_links_settings.partitions_per_topic
        )

    def start_kafka(self):
        self.remote.start_kafka_zookeepers()
        self.remote.start_kafka_brokers()

    def get_msk_connect_custom_plugin_arn(self, name: str) -> Optional[str]:
        command_template = (
            "kafkaconnect list-custom-plugins --region $AWS_REGION "
            "--query 'customPlugins[?name==`{}`].customPluginArn' "
            "--output text"
        )

        if arn := run_aws_cli_command(command_template, name):
            logger.info(f'Found ARN for MSK Connect custom plugin "{name}": {arn}')

        return arn

    def get_msk_connect_worker_configuration_arn(self, name: str) -> Optional[str]:
        command_template = (
            "kafkaconnect list-worker-configurations --region $AWS_REGION "
            "--query 'workerConfigurations[?name==`{}`].workerConfigurationArn' "
            "--output text"
        )

        if arn := run_aws_cli_command(command_template, name):
            logger.info(f'Found ARN for MSK Connect worker configuration "{name}": {arn}')

        return arn

    def get_msk_connect_service_execution_role_arn(self, name: str) -> Optional[str]:
        command_template = (
            "iam list-roles --region $AWS_REGION "
            "--query 'Roles[?RoleName==`{}`].Arn' "
            "--output text"
        )

        if arn := run_aws_cli_command(command_template, name):
            logger.info(f'Found ARN for MSK Connect service execution role "{name}": {arn}')

        return arn

    def get_msk_connect_connector_arns(self) -> list[str]:
        command_template = (
            "kafkaconnect list-connectors --region $AWS_REGION "
            "--query "
            "'connectors[?kafkaCluster.apacheKafkaCluster.bootstrapServers==`{}`].connectorArn' "
            "--output text"
        )
        bootstrap_servers = ",".join([f"{k}:9092" for k in self.cluster_spec.kafka_brokers])

        if arns := run_aws_cli_command(command_template, bootstrap_servers):
            logger.info(f"Found ARNs for MSK Connect connectors: {arns}")

        return arns

    def set_kafka_links_settings(self):
        kafka_links_settings = self.test_config.columnar_kafka_links_settings
        settings = {
            # Generic settings
            "kafkaConnectVersion": "2.7.1",
            "vendor": "AWS_KAFKA",
            # Settings that MSK Connect needs for creating connectors
            "brokersUrl": ",".join([f"{k}:9092" for k in self.cluster_spec.kafka_brokers]),
            "subnets": ",".join(self.cluster_spec.kafka_broker_subnet_ids),
            "region": self.cluster_spec.cloud_region,
            # Settings for CBAS sink connector
            "couchbaseSeedNodes": ",".join(self.cluster_spec.servers_by_role("cbas")),
            "couchbaseUsername": self.cluster_spec.rest_credentials[0],
            "couchbasePassword": self.cluster_spec.rest_credentials[1],
            "batchSize": kafka_links_settings.batch_size_bytes,
            "maxTasksPerWorker": kafka_links_settings.max_tasks_per_worker,
            "logBucket": kafka_links_settings.connector_log_bucket,
            # General connector settings
            "minimumWorkerCount": kafka_links_settings.min_worker_count,
            "maximumWorkerCount": kafka_links_settings.max_worker_count,
            "minCpuPerWorker": kafka_links_settings.min_cpu_per_worker,
        }

        worker_config_arn = self.get_msk_connect_worker_configuration_arn(
            self.test_config.columnar_kafka_links_settings.msk_connect_worker_config
        )
        if not worker_config_arn:
            raise Exception("Could not find specified MSK Connect worker configuration")

        service_exec_role_arn = self.get_msk_connect_service_execution_role_arn(
            self.test_config.columnar_kafka_links_settings.msk_connect_service_exec_role
        )
        if not service_exec_role_arn:
            raise Exception("Could not find specified MSK Connect service execution role")

        mongodb_plugin_arn = self.get_msk_connect_custom_plugin_arn(
            self.test_config.columnar_kafka_links_settings.mongodb_connector_custom_plugin
        )
        if not mongodb_plugin_arn:
            raise Exception("Could not find specified MongoDB connector custom plugin")

        cbas_plugin_arn = self.get_msk_connect_custom_plugin_arn(
            self.test_config.columnar_kafka_links_settings.cbas_connector_custom_plugin
        )
        if not cbas_plugin_arn:
            raise Exception("Could not find specified CBAS connector custom plugin")

        settings.update(
            {
                "workerConfigurationArn": worker_config_arn,
                "serviceExecutionRoleArn": service_exec_role_arn,
                "MONGODB": mongodb_plugin_arn,
                "COUCHBASE_ANALYTICS": cbas_plugin_arn,
            }
        )

        logger.info(f"Setting Kafka Links settings: {pretty_dict(settings)}")
        if (8, 0, 0, 0) < self.build_tuple < (8, 0, 0, 1428):
            # Set settings using environment variables
            self.remote.set_kafka_links_env_vars(settings)
            self.remote.restart()
        else:
            # Set settings within metakv
            self.remote.set_kafka_links_metakv_settings(settings)

    def enable_app_telemetry(self):
        app_telemetry_settings = self.test_config.app_telemetry_settings
        if not app_telemetry_settings.enabled:
            return

        settings = {
            "enabled": True,
            "scrapeIntervalSeconds": app_telemetry_settings.scrape_interval,
            "maxScrapeClientsPerNode": app_telemetry_settings.max_clients_per_node,
        }
        logger.info(f"Enabling app telemetry with settings: {pretty_dict(settings)}")
        for master in self.cluster_spec.masters:
            self.rest.enable_app_telemetry(master, settings)

    def start_mcp_server(self):
        if not self.cluster_spec.mcp_servers:
            return

        mcp_settings = self.test_config.mcp_server_settings
        if mcp_settings.transport != "http":
            # STDIO's driver spawns its own co-located MCP-server subprocess.
            return
        bucket = mcp_settings.bucket or (
            self.test_config.buckets[0] if self.test_config.buckets else ""
        )
        username, password = self.cluster_spec.rest_credentials

        logger.info(
            f"Starting MCP server(s) on {self.cluster_spec.mcp_servers}, "
            f"tier={mcp_settings.tier}, transport={mcp_settings.transport}, "
            f"bucket={bucket}, workers={mcp_settings.workers}, "
            f"disable_structured_output={mcp_settings.disable_structured_output}"
        )
        self.remote.start_mcp_server(
            connection_string=f"couchbase://{self.master_node}",
            username=username,
            password=password,
            bucket=bucket,
            tier=mcp_settings.tier,
            oauth_enabled=mcp_settings.oauth_enabled,
            worker_home="/tmp/perfrunner",
            workers=mcp_settings.workers,
            thread_pool_size=mcp_settings.thread_pool_size,
            stateless_http=mcp_settings.stateless_http,
            disable_structured_output=mcp_settings.disable_structured_output,
            # Server role seeds; it must know the mix (index creation) and the doc count.
            mix=self.test_config.mcp_workload_settings.mix,
            n_seed_docs=self.test_config.mcp_workload_settings.n_seed_docs,
            log_level=mcp_settings.log_level,
        )


class CapellaClusterManager(ClusterManagerBase):
    def __init__(self, cluster_spec: ClusterSpec, test_config: TestConfig, verbose: bool = False):
        super().__init__(cluster_spec, test_config, verbose)
        self.supports_vbuckets_update = self.server_info.build_tuple > (8, 0, 0, 0)

    def create_buckets(self):
        if not self.test_config.cluster.num_buckets:
            # e.g. Agent Memory tests, whose deployer creates the bucket it needs
            logger.info("No buckets requested by the test config, skipping bucket creation")
            return

        mem_quota = self.test_config.cluster.mem_quota

        if not mem_quota:
            logger.info("Getting free memory available for buckets on Capella clusters.")
            # Use the smallest value so the same bucket size fits on every cluster
            mem_quota = min(
                self.rest.get_bucket_mem_available(master)["free"]
                for master in self.cluster_spec.masters
            )
            logger.info(f"Free memory for buckets (per node): {mem_quota}MB")

        mem_quota -= (
            self.test_config.cluster.eventing_metadata_bucket_mem_quota
            + self.test_config.cluster.eventing_bucket_mem_quota
        )

        per_bucket_quota = mem_quota // self.test_config.cluster.num_buckets

        for master in self.cluster_spec.masters:
            for bucket_name in self.test_config.buckets:
                self.rest.create_bucket(
                    host=master,
                    name=bucket_name,
                    ram_quota=per_bucket_quota,
                    replica_number=self.test_config.bucket.replica_number,
                    eviction_policy=self.test_config.bucket.eviction_policy,
                    bucket_type=self.test_config.bucket.bucket_type,
                    backend_storage=self.test_config.bucket.backend_storage,
                    conflict_resolution_type=self.test_config.bucket.conflict_resolution_type,
                    flush=self.test_config.bucket.flush,
                    durability=self.test_config.bucket.min_durability,
                    ttl_value=self.test_config.bucket.doc_ttl_value,
                    ttl_unit=self.test_config.bucket.doc_ttl_unit,
                    num_vbuckets=self.test_config.cluster.num_vbuckets,
                    supports_vbuckets_update=self.supports_vbuckets_update,
                )

    def create_eventing_buckets(self):
        if not self.test_config.cluster.eventing_bucket_mem_quota:
            return

        per_bucket_quota = (
            self.test_config.cluster.eventing_bucket_mem_quota
            // self.test_config.cluster.eventing_buckets
        )

        for master in self.cluster_spec.masters:
            for bucket_name in self.test_config.eventing_buckets:
                self.rest.create_bucket(
                    host=master,
                    name=bucket_name,
                    ram_quota=per_bucket_quota,
                    replica_number=self.test_config.bucket.replica_number,
                    eviction_policy=self.test_config.bucket.eviction_policy,
                    backend_storage=self.test_config.bucket.backend_storage,
                    bucket_type=self.test_config.bucket.bucket_type,
                    conflict_resolution_type=self.test_config.bucket.conflict_resolution_type,
                    flush=self.test_config.bucket.flush,
                    durability=self.test_config.bucket.min_durability,
                    supports_vbuckets_update=self.supports_vbuckets_update,
                )

    def create_eventing_metadata_bucket(self):
        if not self.test_config.cluster.eventing_metadata_bucket_mem_quota:
            return

        # For UDS, we want to reserve the memory required for the eventing metadata bucket
        # but not create it. This is because the name for the metadata bucket could change and
        # result in workflows failing.
        if self.test_config.cluster.skip_metadata_bucket_creation:
            logger.info("Skipping creation of eventing metadata bucket")
            return

        for master in self.cluster_spec.masters:
            self.rest.create_bucket(
                host=master,
                name=self.test_config.cluster.eventing_metadata_bucket_name,
                ram_quota=self.test_config.cluster.eventing_metadata_bucket_mem_quota,
                replica_number=self.test_config.bucket.replica_number,
                eviction_policy=self.test_config.bucket.eviction_policy,
                backend_storage=self.test_config.bucket.backend_storage,
                bucket_type=self.test_config.bucket.bucket_type,
                conflict_resolution_type=self.test_config.bucket.conflict_resolution_type,
                flush=self.test_config.bucket.flush,
                durability=self.test_config.bucket.min_durability,
                supports_vbuckets_update=self.supports_vbuckets_update,
            )

    def capella_allow_client_ips(self):
        if self.cluster_spec.infrastructure_settings.get("peering_connection", None) is None:
            # A spec without [clients] (e.g. a --capella-only local run) has nothing to allow
            if client_ips := self.cluster_spec.client_ips:
                self.rest.add_allowed_ips_all_clusters(client_ips)

    def open_capella_cluster_ports(self, port_ranges: Iterable[SGPortRange]):
        if self.cluster_spec.capella_infrastructure:
            logger.info(
                "Opening port ranges for Capella cluster:\n{}".format(
                    "\n".join(str(pr) for pr in port_ranges)
                )
            )

            if self.cluster_spec.capella_backend == "aws":
                self._open_capella_aws_cluster_ports(port_ranges)
            elif self.cluster_spec.capella_backend == "azure":
                self._open_capella_azure_cluster_ports(port_ranges)

    def _open_capella_aws_cluster_ports(self, port_ranges: Iterable[SGPortRange]):
        command_template = (
            "env/bin/aws ec2 authorize-security-group-ingress --region $AWS_REGION "
            "--group-id {} "
            "--ip-permissions {}"
        )

        for cluster_id, hostname in zip(self.rest.cluster_ids, self.cluster_spec.masters):
            if not (vpc_id := self.get_capella_aws_cluster_vpc_id(hostname)):
                logger.error(
                    "Failed to get Capella cluster VPC ID in order to get Security Group ID. "
                    f"Cannot open desired ports for cluster {cluster_id}."
                )
                continue

            if not (sg_id := self.get_capella_aws_cluster_security_group_id(vpc_id)):
                logger.error(
                    "Failed to get Security Group ID for Capella cluster VPC. "
                    f"Cannot open desired ports for cluster {cluster_id}."
                )
                continue

            ip_perms_template = (
                "IpProtocol={},FromPort={},ToPort={},IpRanges=[{{CidrIp=0.0.0.0/0}}]"
            )
            ip_perms_list = [
                ip_perms_template.format(pr.protocol, pr.min_port, pr.max_port)
                for pr in port_ranges
            ]

            command = command_template.format(sg_id, " ".join(ip_perms_list))

            run_local_shell_command(
                command=command,
                success_msg=f"Successfully opened ports for Capella cluster {cluster_id}.",
                err_msg=f"Failed to open ports for Capella cluster {cluster_id}.",
            )

    def _open_capella_azure_cluster_ports(self, port_ranges: Iterable[SGPortRange]):
        command_template = (
            "az network nsg rule create "
            "--resource-group rg-{0} "
            "--nsg-name cc-{0} "
            "--name {1} "
            "--priority {2} "
            "--destination-address-prefixes 'VirtualNetwork' "
            "--destination-port-ranges {3} "
            "--access Allow "
            "--direction Inbound"
        )

        # NSG rule priorities need to be unique within an NSG, so choose one at random from a
        # large enough range to minimize collisions
        rule_priority = random.randint(1000, 2000)
        rule_name = f"AllowPerfrunnerInbound-{uuid4().hex[:6]}"

        err = set_azure_capella_subscription(
            self.cluster_spec.controlplane_settings.get("env", "sandbox")
        )
        if not err:
            for cluster_id in self.rest.cluster_ids:
                command = command_template.format(
                    cluster_id,
                    rule_name,
                    rule_priority,
                    " ".join(pr.port_range_str() for pr in port_ranges),
                )

                run_local_shell_command(
                    command=command,
                    success_msg=f"Successfully opened ports for Capella cluster {cluster_id}.",
                    err_msg=f"Failed to create NSG rule for cluster {cluster_id}",
                )

            set_azure_perf_subscription()

    def get_capella_aws_cluster_vpc_id(self, cluster_node_hostname):
        command_template = (
            "ec2 describe-instances --region $AWS_REGION "
            "--filter Name=ip-address,Values=$(dig +short {}) "
            '--query "Reservations[].Instances[].VpcId" '
            "--output text"
        )

        vpc_id = run_aws_cli_command(command_template, cluster_node_hostname)

        if vpc_id:
            logger.info(f"Found VPC ID: {vpc_id}")

        return vpc_id

    def get_capella_aws_cluster_security_group_id(self, vpc_id):
        command_template = (
            "ec2 describe-security-groups --region $AWS_REGION "
            "--filters Name=vpc-id,Values={} Name=group-name,Values=default "
            '--query "SecurityGroups[*].GroupId" '
            "--output text"
        )

        sg_id = run_aws_cli_command(command_template, vpc_id)

        if sg_id:
            logger.info(f"Found Security Group ID: {sg_id}")

        return sg_id

    def set_fusion_state(
        self,
        enable_fusion: Optional[bool] = None,
        timeout_secs: Optional[int] = None,
        polling_interval_secs: Optional[int] = None,
    ):
        """Set Fusion state, falling back to test config setting if state not provided."""
        enable_fusion = (
            enable_fusion if enable_fusion is not None else self.test_config.cluster.enable_fusion
        )

        if self.build_tuple < (8, 1, 0, 0):
            return

        target_state = {True: "enabled", False: "disabled"}[enable_fusion]
        logger.info(f"Setting Fusion state to '{target_state}' on Capella clusters")

        pending = []
        for master in self.cluster_spec.masters:
            # Check current Fusion status to avoid unnecessary rebalances
            current_state = self.rest.get_fusion_status(master).get("state")
            logger.info(f"Current Fusion state for {master}: {current_state}")
            if current_state == target_state:
                logger.info(f"Fusion is already {target_state}, skipping operation")
                continue

            logger.info(f"Setting Fusion state to '{target_state}' for {master}")
            if enable_fusion:
                self.rest.enable_fusion(master)
            else:
                self.rest.disable_fusion(master)

            pending.append(master)

        for master in pending:
            self.monitor.wait_for_fusion_state(
                master, target_state, timeout_secs, polling_interval_secs
            )
            self.monitor.wait_for_capella_cluster_state(
                master, "healthy", timeout_secs, polling_interval_secs
            )

    def configure_ns_server(self):
        """Run the [diag_eval] payloads on Capella clusters using the CP script API."""
        diag_eval_settings = self.test_config.diag_eval

        if not diag_eval_settings.payloads:
            return

        payloads = [payload.strip("'") for payload in diag_eval_settings.payloads]
        self._run_diag_eval_script(
            payloads, diag_eval_settings.restart_services, diag_eval_settings.restart_delay
        )

    def _run_diag_eval_script(
        self, payloads: list[str], restart_services: list[str], restart_delay: int = 5
    ):
        """Run the payloads on every cluster, then restart the named ns_server ports.

        Auto-failover is off while the ports restart.
        """
        for master in self.cluster_spec.masters:
            autofailover_settings = self.rest.get_auto_failover_settings(master)
            enabled = str(autofailover_settings["enabled"]).lower()
            failover_timeouts = [autofailover_settings["timeout"]]
            disk_failover_timeout = autofailover_settings["failoverOnDataDiskIssues"]["timePeriod"]
            self.rest.set_auto_failover(master, "false", failover_timeouts, disk_failover_timeout)

            logger.info(f"Running diag/eval payloads on Capella cluster ({master})")
            _, execution_id, timeout_secs = self.rest.submit_diag_eval_script(
                master, payloads, restart_services, restart_delay
            )
            self.monitor.wait_for_script_execution(
                master, execution_id, timeout_secs=timeout_secs + 60
            )
            # Restarted ports report "warmup" until their buckets are ready again
            self.monitor.monitor_node_health(master)

            self.rest.set_auto_failover(master, enabled, failover_timeouts, disk_failover_timeout)

    def restart_buckets(self):
        """Restart kv on every node.

        Each bucket is recreated from its config and its DCP connections reopen.
        """
        self._run_diag_eval_script([], ["kv"])


class KubernetesClusterManager:
    def __init__(
        self, cluster_spec: ClusterSpec, test_config: TestConfig, cluster_name: Optional[str] = None
    ):
        self.cluster_spec = cluster_spec
        self.test_config = test_config
        self.cluster_name = cluster_name or cluster_spec.clusters_modified_names[0]
        self.cao_version = ''
        # When managing a kubernetes cluster, always use the RemoteKubernetes class
        # even when running in mixed mode
        self.remote = RemoteKubernetes(cluster_spec)
        try:
            # The K8S manager can exist before any of the server nodes are created. In such cases,
            # getting the server info will fail.
            ServerInfoManager(
                self.cluster_spec,
                RestHelper(cluster_spec, bool(test_config.cluster.enable_n2n_encryption)),
            ).get_server_info()
        except Exception:
            logger.warning("Failed to get server info. The cluster is not ready yet.")

    def configure_cluster(self):
        logger.info('Preparing cluster configuration file')
        with CAOCouchbaseClusterFile(
            self.cao_version, self.cluster_spec, self.cluster_name, self.test_config
        ) as cm:
            cm.reload_from_dest()  # Installer will have set image tags in the dest file
            cm.set_server_count()
            cm.set_memory_quota()
            cm.set_services()
            cm.set_memory_settings()
            cm.set_cpu_settings()
            cm.set_index_settings()
            cm.set_auto_failover()
            cm.configure_auto_compaction()
            cm.configure_upgrade()
            cm.configure_networking()
            cm.configure_migration()
            self.cluster_file = cm.dest_file
            logger.info(f"Cluster config stored at {self.cluster_file}")

    def configure_autoscaling(self):
        autoscaling_settings = self.test_config.autoscaling_setting
        if not autoscaling_settings.enabled:
            return
        logger.info("Configuring auto-scaling")
        with CAOCouchbaseClusterFile(
            self.cao_version, self.cluster_spec, self.cluster_name, self.test_config
        ) as cm:
            cm.reload_from_dest()  # Full cluster config already exists
            cm.configure_autoscaling(autoscaling_settings.server_group)
            self.remote.create_horizontal_pod_autoscaler(
                self.cluster_name,
                autoscaling_settings.server_group,
                int(autoscaling_settings.min_nodes),
                int(autoscaling_settings.max_nodes),
                autoscaling_settings.target_metric,
                autoscaling_settings.target_type,
                autoscaling_settings.target_value,
            )

    def deploy_couchbase_cluster(self, timeout: int = 1200):
        # Check if LBC and external DNS are needed
        load_balancer_settings = self.test_config.load_balancer_settings
        if load_balancer_settings.lb_type:
            lbc_version = self.test_config.load_balancer_settings.lbc_config.get("lbc")
            cert_manager_version = load_balancer_settings.lbc_config.get("cert-manager")
            self._deploy_load_balancer_controller(lbc_version, cert_manager_version)

        if self.cluster_spec.external_client:
            self._deploy_external_dns(load_balancer_settings.lb_scheme)

        if load_balancer_settings.create_ingress:
            self._deploy_an_ingress(load_balancer_settings.lb_scheme)

        logger.info(f"Creating couchbase cluster {self.cluster_name}")
        self.remote.create_from_file(self.cluster_file)
        logger.info(f"Waiting for cluster {self.cluster_name} to become healthy")
        with record_time("k8s_cluster_deployment", self.cluster_name):
            self.remote.wait_for_cluster_ready(timeout=timeout)

    def create_buckets(self):
        if self.test_config.migration_settings.enabled:
            return  # Buckets are migrated from the source cluster as part of the migration

        bucket_quota = self.test_config.cluster.mem_quota // self.test_config.cluster.num_buckets
        self.remote.delete_all_buckets()
        for bucket_name in self.test_config.buckets:
            dest_file = None
            with CAOCouchbaseBucketFile(bucket_name) as bucket:
                bucket.set_bucket_settings(bucket_quota, self.test_config.bucket)
                dest_file = bucket.dest_file

            self.remote.create_from_file(dest_file)

        self.remote.wait_for_cluster_ready(timeout=60)

    def add_rbac_users(self):
        self.remote.create_from_file('cloud/operator/user-password-secret.yaml')
        self.remote.create_from_file('cloud/operator/bucket-user.yaml')
        self.remote.create_from_file('cloud/operator/rbac-admin-group.yaml')
        self.remote.create_from_file('cloud/operator/rbac-admin-role-binding.yaml')

    def install_syncgateway(self):
        if not self.cluster_spec.infrastructure_syncgateways:
            return

        logger.info("Deploying syncgateway")
        sgw_deployment = ""
        desired_size = len(self.cluster_spec.sgw_servers)
        # Currently we dont have a convenient way to pass sgw version as we dont run `sgw_install`.
        # As a workaround for these tests, we pass the sgw image as its own override section.
        # Example: sgw.image."ghcr.io/cb-vanilla/sync-gateway:3.2.0-319-enterprise"
        sgw_image = self.cluster_spec.infrastructure_section("sgw").get(
            "image", "couchbase/sync-gateway:latest"
        )
        with CAOSyncgatewayDeploymentFile(sgw_image, desired_size, self.cluster_name) as sgw_config:
            sgw_config.configure_sgw()
            sgw_deployment = sgw_config.dest_file

        self.remote.create_from_file(sgw_deployment)
        logger.info("Waiting for syncgateway and its service...")
        self.remote.wait_for_pods_ready("sync-gateway", desired_size)
        self.remote.wait_for_svc_deployment("syncgateway-service")

    def _deploy_load_balancer_controller(self, lbc_version: str, cert_manager_version: str):
        # Download the LBC spec
        url = (
            "https://github.com/kubernetes-sigs/aws-load-balancer-controller/releases/"
            f"download/v{lbc_version}/v{lbc_version.replace('.', '_')}"
        )
        run_local_shell_command(
            f"wget -nc '{url}_full.yaml' -O cloud/operator/templates/lbc_template.yaml",
            err_msg="Failed to download load balancer controller configuration",
        )

        lbc_ingclass_file = "cloud/operator/lbc_ingclass.yaml"
        run_local_shell_command(
            f"wget -nc '{url}_ingclass.yaml' -O {lbc_ingclass_file}",
            err_msg="Failed to download the default ingressclass template",
        )
        # Configure the LBC spec
        with LoadBalancerControllerFile() as lbc:
            lbc.configure_lbc(self.remote.k8s_cluster_name)
            lbc_file = lbc.dest_file

        logger.info("Setting up load balancer controller")
        self.remote.setup_lb_controller(cert_manager_version, lbc_file, lbc_ingclass_file)

    def _deploy_external_dns(self, lb_scheme: str):
        # Deploy ExternalDNS
        logger.info("Deploying ExternalDNS")
        try:
            self.remote.create_from_file("cloud/operator/external-dns.yaml")
        except Exception as e:
            logger.error(f"Failed to deploy ExternalDNS: {e}")

    def _deploy_an_ingress(self, lb_scheme: str):
        cng_enabled = self.test_config.cluster.cng_enabled
        logger.info(
            f"Creating an ingress for {'Cloud Native Gateway' if cng_enabled else 'the cluster'}"
        )
        try:
            self.remote.create_ingresses(lb_scheme, cng_enabled)
        except Exception as e:
            logger.error(f"Failed to create ingress: {e}")


ClusterManagerType = Union[
    DefaultClusterManager,
    CapellaClusterManager,
    KubernetesClusterManager,
]
