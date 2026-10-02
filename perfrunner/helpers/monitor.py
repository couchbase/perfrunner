import time
from typing import Callable, Literal, Optional

from logger import logger
from perfrunner.helpers import misc
from perfrunner.helpers.memcached import MemcachedHelper
from perfrunner.helpers.rest import RestType
from perfrunner.helpers.server import ServerInfoManager
from perfrunner.remote import Remote
from perfrunner.settings import ClusterSpec


class Monitor:

    MAX_RETRY = 150
    MAX_RETRY_HEALTHY = 300
    MAX_RETRY_RECOVERY = 1200
    MAX_RETRY_TIMER_EVENT = 18000
    MAX_RETRY_BOOTSTRAP = 1200
    MAX_RETRY_FOR_FTS_MERGES = 90

    MONITORING_DELAY = 5

    POLLING_INTERVAL = 1
    POLLING_INTERVAL_INDEXING = 1
    POLLING_INTERVAL_MACHINE_UP = 20
    POLLING_INTERVAL_ANALYTICS = 15
    POLLING_INTERVAL_EVENTING = 1
    POLLING_INTERVAL_FRAGMENTATION = 10
    POLLING_INTERVAL_MAGMA_COMPACTION = 30
    POLLING_INTERVAL_SGW = 1
    POLLING_INTERVAL_SGW_MIGRATION = 15
    POLLING_INTERVAL_SGW_LOGSTREAMING = 5

    DEFAULT_REBALANCE_TIMEOUT = 600
    DEFAULT_REBALANCE_JOB_TIMEOUT = 3600
    TIMEOUT = 3600 * 12

    MAGMA_COMPACTION_QUIET_SECS = 300
    MAGMA_COMPACTION_TIMEOUT_SECS = 3600 * 6

    DISK_QUEUES = (
        'ep_queue_size',
        'ep_flusher_todo',
        'ep_diskqueue_items',
        'vb_active_queue_size',
        'vb_replica_queue_size',
    )

    DCP_QUEUES = (
        'ep_dcp_replica_items_remaining',
        'ep_dcp_other_items_remaining',
    )

    XDCR_QUEUES = (
        'replication_changes_left',
    )

    def __init__(
        self,
        cluster_spec: ClusterSpec,
        rest: RestType,
        remote: Remote,
        awr_bucket: str,
        awr_scope: str,
        rebalance_timeout: int = 0
    ):
        self.cluster_spec = cluster_spec
        self.remote = remote
        self.rest = rest
        self.server_info = ServerInfoManager().get_server_info()
        self.master_node = self.server_info.master_node
        self.build_version_number = self.server_info.build_tuple
        self.is_columnar = self.server_info.is_columnar

        self.awr_bucket = awr_bucket
        self.awr_scope = awr_scope
        self.rebalance_timeout = rebalance_timeout or self.DEFAULT_REBALANCE_TIMEOUT
        if cluster_spec.capella_infrastructure:
            self.rebalance_timeout = rebalance_timeout or self.DEFAULT_REBALANCE_JOB_TIMEOUT

    def wait_for_rebalance_to_begin(self, host):
        logger.info('Waiting for rebalance to start')

        is_running = False
        start_time = time.time()
        while not is_running:
            is_running, progress = self.rest.get_task_status(host, task_type='rebalance')
            logger.info(f"Rebalance running: {is_running}")
            if time.time() - start_time > self.TIMEOUT:
                raise Exception('Monitoring got stuck')
            time.sleep(self.POLLING_INTERVAL)

        logger.info(f"Rebalance started. Rebalance progress: {progress} %")

    def wait_for_rebalance_task(self, host: str):
        """Wait for rebalance task to complete (successfully or not) on the given host."""
        is_running = True
        last_progress = 0
        last_progress_time = time.time()

        while is_running:
            time.sleep(self.POLLING_INTERVAL)

            is_running, progress = self.rest.get_task_status(host, task_type="rebalance")
            if progress == last_progress:
                if time.time() - last_progress_time > self.rebalance_timeout:
                    logger.interrupt("Rebalance hung")
            else:
                last_progress = progress
                last_progress_time = time.time()

            if progress is not None:
                logger.info(f"Rebalance progress: {progress} %")

        logger.info("Rebalance task stopped running")

    def wait_for_cluster_balanced(self, host: str, timeout_secs: int = 20) -> bool:
        """Wait for the cluster to become balanced."""
        is_balanced = False
        deadline = time.time() + timeout_secs
        while time.time() < deadline and not (is_balanced := self.rest.is_balanced(host)):
            time.sleep(self.POLLING_INTERVAL)

        if is_balanced:
            logger.info("Cluster is balanced")
        else:
            logger.error(f"Cluster did not become balanced within {timeout_secs}s")

        return is_balanced

    def monitor_rebalance(self, host: str):
        """Monitor a rebalance operation until the cluster is balanced."""
        logger.info("Monitoring rebalance status")

        self.wait_for_rebalance_task(host)

        logger.info("Waiting for cluster to become balanced")
        if not self.wait_for_cluster_balanced(self.master_node):
            rebalance_report = self.rest.get_rebalance_report(self.master_node)
            completion_message = rebalance_report["completionMessage"]
            logger.interrupt(f"Rebalance failed with message {completion_message}")

    def _wait_for_empty_queues(self, host, bucket, queues, stats_function):
        metrics = list(queues)

        start_time = time.time()
        while metrics:
            bucket_stats = stats_function(host, bucket)
            # As we are changing metrics in the loop; take a copy of it to
            # iterate over.
            for metric in list(metrics):
                stats = bucket_stats['op']['samples'].get(metric)
                if stats:
                    last_value = stats[-1]
                    if last_value:
                        logger.info(f"{metric} = {last_value:,}")
                        continue
                    else:
                        logger.info(f"{metric} reached 0")
                    metrics.remove(metric)
                else:
                    logger.info(f"{metric} reached 0")
                    metrics.remove(metric)
            if metrics:
                time.sleep(self.POLLING_INTERVAL)
            if time.time() - start_time > self.TIMEOUT:
                raise Exception('Monitoring got stuck')

    def _wait_for_empty_dcp_queues(self, host, bucket, stats_function):
        start_time = time.time()
        while True:
            kv_dcp_stats = stats_function(host, bucket)
            try:
                if stats := int(kv_dcp_stats['data'][0]['values'][-1][1]):
                    logger.info('{} = {}'.format('ep_dcp_replica_items_remaining', stats))
                else:
                    logger.info('{} reached 0'.format('ep_dcp_replica_items_remaining'))
                    break
            except Exception:
                pass

            if time.time() - start_time > self.TIMEOUT:
                raise Exception('DCP queue Monitoring got stuck')
            time.sleep(self.POLLING_INTERVAL)

    def _wait_for_replica_count_match(self, host, bucket):
        start_time = time.time()
        bucket_info = self.rest.get_bucket_info(host, bucket)
        replica_number = int(bucket_info['replicaNumber'])
        while replica_number:
            bucket_stats = self.rest.get_bucket_stats(host, bucket)
            curr_items = bucket_stats['op']['samples'].get("curr_items")[-1]
            replica_curr_items = bucket_stats['op']['samples'].get("vb_replica_curr_items")[-1]
            logger.info(f"curr_items: {curr_items}, replica_curr_items: {replica_curr_items}")
            if (curr_items * replica_number) == replica_curr_items:
                break
            time.sleep(self.POLLING_INTERVAL)
            if time.time() - start_time > self.TIMEOUT:
                raise Exception('Replica items monitoring got stuck')

    def _wait_for_replication_completion(self, host: str, bucket: str, link1: str, link2: str):

        completion_count = 0
        link1_time = 0
        link2_items = 0

        start_time = time.time()

        # No need to check for every bucket if we have multiple buckets
        if bucket == "bucket-1":
            logger.info("Sleep until get_xdcr_changes_left_link1 starts to be updated")
            while self.rest.get_xdcr_changes_left_link(host, bucket, link1) <= 0:
                time.sleep(self.POLLING_INTERVAL)
                if time.time() - start_time > self.TIMEOUT:
                    raise Exception('xdcr_changes_left was not updated')
        logger.info("Monitoring queues")
        while True:
            xdcr_changes_left_link1 = self.rest.get_xdcr_changes_left_link(host, bucket, link1)
            logger.info(f'xdcr_changes_left_link1 = {xdcr_changes_left_link1:,}')
            link1_completeness = self.rest.get_xdcr_completeness(host, bucket, link1)
            logger.info(f'link1_completeness = {link1_completeness:,}')
            link2_completeness = self.rest.get_xdcr_completeness(host, bucket, link2)
            logger.info(f'link2_completeness = {link2_completeness:,}')
            if (link1_completeness == 100 or link2_completeness == 100) and completion_count == 0:
                link1_time = time.time()
                link2_items = self.rest.get_xdcr_items(host, bucket, link2)
                completion_count += 1
            if xdcr_changes_left_link1 == 0:
                logger.info('xdcr_changes_left_link1 reached 0')
                break
            time.sleep(self.POLLING_INTERVAL)
            if time.time() - start_time > self.TIMEOUT:
                raise Exception('Monitoring got stuck')

        return link1_time, link2_items

    def _wait_for_completeness(self, host, bucket, xdcr_link, stats_function):
        metrics = []
        metrics.append(xdcr_link)

        start_time = time.time()

        while metrics:
            bucket_stats = stats_function(host, bucket)

            for metric in metrics:
                stats = bucket_stats['op']['samples'].get(metric)
                if stats:
                    last_value = stats[0]
                    if last_value != 100:
                        logger.info(f"{metric} : {last_value}")
                    elif last_value == 100:
                        logger.info(f"{metric} Completed 100 %")
                        metrics.remove(metric)
            if metrics:
                time.sleep(self.POLLING_INTERVAL)
            if time.time() - start_time > self.TIMEOUT:
                raise Exception('Monitoring got stuck')

    def monitor_disk_queues(self, host, bucket):
        logger.info(f"Monitoring disk queues: {bucket}")
        self._wait_for_empty_queues(host, bucket, self.DISK_QUEUES,
                                    self.rest.get_bucket_stats)

    def monitor_dcp_queues(self, host: str, bucket: str, bucket_replica: int):
        logger.info(f"Monitoring DCP queues: {bucket}")
        if self.build_version_number < (1, 0, 0, 0):
            if bucket_replica != 0:
                if self.build_version_number < (0, 0, 0, 2106):
                    self._wait_for_empty_dcp_queues(host, bucket,
                                                    self.rest.get_dcp_replication_items)
                else:
                    self._wait_for_empty_dcp_queues(host, bucket,
                                                    self.rest.get_dcp_replication_items_v2)
            self.DCP_QUEUES = (
                'ep_dcp_other_items_remaining',
            )
            self._wait_for_empty_queues(host, bucket, self.DCP_QUEUES,
                                        self.rest.get_bucket_stats)
        elif self.build_version_number < (7, 0, 0, 3937):
            self._wait_for_empty_queues(host, bucket, self.DCP_QUEUES,
                                        self.rest.get_bucket_stats)
        else:
            if bucket_replica != 0:
                if self.build_version_number < (7, 0, 0, 4990):
                    self._wait_for_empty_dcp_queues(host, bucket,
                                                    self.rest.get_dcp_replication_items)
                else:
                    self._wait_for_empty_dcp_queues(host, bucket,
                                                    self.rest.get_dcp_replication_items_v2)
            self.DCP_QUEUES = (
                'ep_dcp_other_items_remaining',
            )
            self._wait_for_empty_queues(host, bucket, self.DCP_QUEUES,
                                        self.rest.get_bucket_stats)

    def monitor_replica_count(self, host, bucket):
        logger.info(f"Monitoring replica count match: {bucket}")
        self._wait_for_replica_count_match(host, bucket)

    def _wait_for_xdcr_to_start(self, host: str):
        is_running = False
        logger.info("Waiting for XDCR to start")
        while not is_running:
            time.sleep(self.POLLING_INTERVAL)
            is_running, _ = self.rest.get_task_status(host, task_type='xdcr')

    def xdcr_link_starttime(self, host: str, uuid: str):
        is_running = False
        while not is_running:
            time.sleep(self.POLLING_INTERVAL)
            is_running, _ = self.rest.get_xdcrlink_status(host, task_type='xdcr', uuid=uuid)
        return time.time()

    def monitor_xdcr_queues(
        self,
        host: str,
        bucket: str,
        total_docs: int,
        num_replication: int,
        num_nodes: int,
        mobile: Optional[str] = None
    ):
        logger.info(f"Monitoring XDCR queues: {bucket}")
        self._wait_for_xdcr_to_start(host)
        # adding temporary delay to make sure replication_changes_left stats arrives
        time.sleep(20)
        if self.build_version_number < (7, 6, 0, 0):
            self._wait_for_empty_queues(host, bucket, self.XDCR_QUEUES,
                                        self.rest.get_xdcr_stats)
        else:
            self._wait_for_empty_xdcr_queues(host, bucket, total_docs,
                                             num_replication, num_nodes, mobile)

    def _wait_for_empty_xdcr_queues(
        self,
        host: str,
        bucket: str,
        total_docs: int,
        num_replication: int,
        num_nodes: int,
        mobile: Optional[str] = None
    ):
        start_time = time.time()
        # For mobile replication (XDCR with SGW), xdcr_changes_left_total will never reach 0
        # because of sgw heartbeat docs being constantly rewritten. These docs are filtered and
        # are not replicated, but they still count towards xdcr_changes_left_total.
        # So we will consider replication complete if the following happens:
        # - xdcr_docs_written_total >= total number of docs (it can be greater due to import)
        # - xdcr_mobile_docs_filtered_total keeps increasing
        # - xdcr_changes_left_total = 1
        if mobile:
            previous_xdcr_mobile_docs_filtered_total = \
                self.rest.xdcr_mobile_docs_filtered_total(host, bucket)
            logger.info(
                "Initial xdcr_mobile_docs_filtered_total = "
                f"{previous_xdcr_mobile_docs_filtered_total:,}"
            )
        # No need to check for every bucket if we have multiple buckets
        if bucket == "bucket-1" and num_replication == 0:
            logger.info("Sleep until xdcr_changes_left_total starts to be updated")
            while self.rest.get_xdcr_changes_left_total(host, bucket) <= 0:
                time.sleep(self.POLLING_INTERVAL)
                if time.time() - start_time > self.TIMEOUT:
                    raise Exception('xdcr_changes_left was not updated')
        while True:
            xdcr_changes_left_total = self.rest.get_xdcr_changes_left_total(host, bucket)
            if xdcr_changes_left_total:
                logger.info(f"xdcr_changes_left_total = {xdcr_changes_left_total:,}")
                if xdcr_changes_left_total == 1:
                    xdcr_docs_written_total = self.rest.get_xdcr_docs_written_total(host, bucket)
                    logger.info(f"xdcr_docs_written_total = {xdcr_docs_written_total:,}")

                    if xdcr_docs_written_total >= total_docs / num_nodes:
                        xdcr_mobile_docs_filtered_total = \
                            self.rest.xdcr_mobile_docs_filtered_total(host, bucket)
                        logger.info(
                            f"xdcr_mobile_docs_filtered_total = {xdcr_mobile_docs_filtered_total:,}"
                        )
                        if xdcr_mobile_docs_filtered_total > \
                           previous_xdcr_mobile_docs_filtered_total:
                            logger.info('Reached the end of the replication')
                            break
                else:
                    previous_xdcr_mobile_docs_filtered_total = \
                        self.rest.xdcr_mobile_docs_filtered_total(host, bucket)
            elif xdcr_changes_left_total == 0:
                logger.info('xdcr_changes_left_total reached 0')
                break
            time.sleep(self.POLLING_INTERVAL)
            if time.time() - start_time > self.TIMEOUT:
                raise Exception('Monitoring got stuck')

    def monitor_xdcr_changes_left(self, host: str, bucket: str, xdcrlink1: str, xdcrlink2: str):
        logger.info(f"Monitoring XDCR queues: {bucket}")
        self._wait_for_xdcr_to_start(host)
        start_time = time.time()
        link1_time, link2_items = self._wait_for_replication_completion(host, bucket,
                                                                        xdcrlink1,
                                                                        xdcrlink2)
        return start_time, link1_time, link2_items

    def monitor_xdcr_completeness(self, host: str, bucket: str, xdcr_link: str):
        logger.info(f"Monitoring XDCR Link Completeness: {bucket}")
        self._wait_for_completeness(host=host, bucket=bucket, xdcr_link=xdcr_link,
                                    stats_function=self.rest.get_xdcr_stats)
        return time.time()

    def get_num_items(self, host: str, bucket: str, include_replicas: bool = True) -> int:
        samples = self.rest.get_bucket_stats(host=host, bucket=bucket)["op"]["samples"]
        curr_items = samples.get("curr_items_tot" if include_replicas else "curr_items")
        if curr_items:
            return curr_items[-1] - self._get_num_ignored_items(host, bucket, include_replicas)
        return 0

    def _get_num_items_scope_and_collection(self, host: str, bucket: str, scope: str,
                                            coll: str = None) -> int:
        stats = self.rest.get_scope_and_collection_items(host, bucket, scope, coll)
        if stats:
            return sum(int(d['values'][-1][1]) for d in stats['data'])
        return 0

    def _get_num_ignored_items(self, host: str, bucket: str, include_replicas: bool) -> int:
        """Count the items in collections that tests don't load: `_system`, and query AWR's."""
        sys_items = self._get_num_items_scope_and_collection(host, bucket, "_system")
        awr_items = 0
        if bucket == self.awr_bucket:
            awr_items = self._get_num_items_scope_and_collection(host, bucket, self.awr_scope)

        ignored_items = sys_items + awr_items
        if ignored_items:
            logger.info(
                f"Ignoring active items in {bucket}: {sys_items} in _system, "
                f"{awr_items} in {self.awr_scope}"
            )
            if include_replicas:
                # Collection item counts only cover active vbuckets
                replica_number = int(self.rest.get_bucket_info(host, bucket)["replicaNumber"])
                ignored_items *= 1 + replica_number

        return ignored_items

    def monitor_num_items(
        self,
        host: str,
        bucket: str,
        num_items: int,
        tolerance_percent: float = 0.0,
        max_retry: Optional[int] = None,
    ):
        logger.info(
            f"Checking the number of items in {bucket} (tolerance = {tolerance_percent:.1f}%)"
        )

        if not max_retry:
            max_retry = self.MAX_RETRY

        retries = 0
        while retries < max_retry:
            curr_items = self.get_num_items(host, bucket)
            if abs(num_items - curr_items) <= (num_items * tolerance_percent / 100):
                if curr_items != num_items:
                    logger.warning(
                        "Mismatch in the number of items, "
                        f"but within {tolerance_percent:.1f}% tolerance: {curr_items}"
                    )
                break

            logger.info(f"{curr_items}(curr_items) != {num_items}(num_items)")
            time.sleep(self.POLLING_INTERVAL)
            retries += 1
        else:
            raise Exception(f"Mismatch in the number of items: {curr_items}")

    def monitor_num_backfill_items(self, host: str, bucket: str, num_items: int):
        logger.info(f"Checking the number of items in {bucket}")

        t0 = time.time()
        while True:
            curr_items = self.get_num_items(host, bucket)

            if curr_items == num_items:
                t1 = time.time()
                break
            else:
                logger.info(f"{curr_items}(curr_items) != {num_items}(num_items)")

            time.sleep(self.POLLING_INTERVAL)
        return t1-t0

    def monitor_task(self, host, task_type):
        logger.info(f"Monitoring task: {task_type}")
        time.sleep(self.MONITORING_DELAY * 2)

        while True:
            time.sleep(self.POLLING_INTERVAL)

            tasks = [task for task in self.rest.get_tasks(host)
                     if task.get('type') == task_type]
            if tasks:
                for task in tasks:
                    logger.info('{}: {}%, bucket: {}, ddoc: {}'.format(
                        task_type, task.get('progress'),
                        task.get('bucket'), task.get('designDocument')
                    ))
            else:
                break
        logger.info(f"Task {task_type} successfully completed")

    def _monitor_warmup(
        self,
        memcached: MemcachedHelper,
        host: str,
        bucket: str,
        warmup_type: Literal["primary", "secondary"],
        warmup_state_stat: str,
        warmup_time_stat: str,
    ) -> float:
        logger.info(f"Monitoring warmup ({warmup_type}) status: {bucket}@{host}")

        memcached_port = self.rest.get_memcached_port(host)

        timeout_secs = 3600
        polling_interval_secs = 15
        t0 = time.time()
        while (time_elapsed := time.time() - t0) < timeout_secs:
            stats = memcached.get_stats(host, memcached_port, bucket, "warmup")

            if (state := stats.get(warmup_state_stat)) is not None:
                logger.info(f"Warmup ({warmup_type}) state: {state}")
                if state == "done":
                    return float(stats.get(warmup_time_stat, 0))
            else:
                logger.info(f"Warmup stat '{warmup_state_stat}' is unavailable, continue polling")

            time.sleep(polling_interval_secs)

        if time_elapsed >= timeout_secs:
            logger.interrupt(f"Warmup ({warmup_type}) timed out after {timeout_secs} seconds")

    def monitor_warmup(
        self,
        memcached: MemcachedHelper,
        host: str,
        bucket: str,
        warmup_type: Literal["all", "primary", "secondary"] = "all",
    ) -> float:
        """Monitor bucket warmup and return the warmup time in microseconds (us)."""
        primary_warmup_time_us = 0
        secondary_warmup_time_us = 0

        if warmup_type in ("all", "primary"):
            primary_warmup_time_us = self._monitor_warmup(
                memcached, host, bucket, "primary", "ep_warmup_state", "ep_warmup_time"
            )
            logger.info(
                f"Time to warm data during primary warmup (s): {primary_warmup_time_us / 1e6:.2f}"
            )

        if self.build_version_number >= (8, 0, 0) and warmup_type in ("all", "secondary"):
            secondary_warmup_time_us = self._monitor_warmup(
                memcached,
                host,
                bucket,
                "secondary",
                "ep_secondary_warmup_state",
                "ep_secondary_warmup_time",
            )
            logger.info(
                "Time to warm data during secondary warmup (s): "
                f"{secondary_warmup_time_us / 1e6:.2f}"
            )

        return primary_warmup_time_us + secondary_warmup_time_us

    def monitor_compression(self, memcached, host, bucket):
        logger.info('Monitoring active compression status')

        memcached_port = self.rest.get_memcached_port(host)

        json_docs = -1
        while json_docs:
            stats = memcached.get_stats(host, memcached_port, bucket)
            json_docs = int(stats['ep_active_datatype_json'])
            if json_docs:
                logger.info(f"Still uncompressed: {json_docs:,} items")
                time.sleep(self.POLLING_INTERVAL)
        logger.info('All items are compressed')

    def monitor_node_health(
        self,
        host: str,
        polling_interval_secs: Optional[int] = None,
        max_retries: Optional[int] = None,
    ):
        max_retries = max_retries or self.MAX_RETRY_HEALTHY
        polling_interval_secs = polling_interval_secs or self.POLLING_INTERVAL
        logger.info('Monitoring node health')

        for _ in range(max_retries):
            unhealthy_nodes = {
                n for n, status in self.rest.node_statuses(host).items()
                if status != 'healthy'
            } | {
                n for n, status in self.rest.node_statuses_v2(host).items()
                if status != 'healthy'
            }
            if not unhealthy_nodes:
                break

            time.sleep(polling_interval_secs)
        else:
            logger.interrupt(f"Some nodes are not healthy: {unhealthy_nodes}")

    def monitor_analytics_node_active(
        self,
        host: str,
        polling_interval_secs: int = 0,
        max_retries: int = 0,
    ):
        max_retries = max_retries or self.MAX_RETRY
        polling_interval_secs = polling_interval_secs or self.POLLING_INTERVAL
        logger.info("Monitoring analytics node health")

        for _ in range(max_retries):
            if self.rest.analytics_node_active(host):
                break
            time.sleep(polling_interval_secs)
        else:
            logger.interrupt(f"Analytics node still not healthy: {host}")

    def is_index_ready(self, host: str) -> bool:
        for status in self.rest.get_index_status(host)['status']:
            if status['status'] != 'Ready':
                return False
        return True

    def estimate_pending_docs(self, hosts: list[str]) -> int:
        # Sum per host rather than merging into one dict: partitioned/replicated
        # indexes report the same stat key (e.g. bucket:index:num_docs_pending) on
        # every node that hosts a partition, each with that node's own local count.
        # Merging via dict.update() would let the last-polled node's value silently
        # overwrite every earlier node's count instead of adding to it.
        pending_docs = 0
        for host in hosts:
            stats = self.rest.get_gsi_stats(host)
            for metric, value in stats.items():
                if 'num_docs_queued' in metric or 'num_docs_pending' in metric:
                    pending_docs += value
        return pending_docs

    def monitor_indexing(self, host):
        logger.info('Monitoring indexing progress')

        while not self.is_index_ready(host):
            time.sleep(self.POLLING_INTERVAL_INDEXING * 5)
            pending_docs = self.estimate_pending_docs([host])
            logger.info(f"Pending docs: {pending_docs:,}")

        logger.info('Indexing completed')

    # num_keys value each index converges to after a DEK drop completes.
    # The 2 -> 1 transition on this gauge is what we time.
    NUM_KEYS_AFTER_DROP = 1

    @staticmethod
    def _extract_num_keys(index_stats: dict):
        """Best-effort extraction of num_keys gauge from a single index entry.

        Plasma reports num_keys at the index Stats level. Fall back to nested
        MainStore/BackStore in case the schema differs across server builds.
        Last resort: recursively search any nested dict for a num_keys key.
        """
        stats = index_stats.get("Stats", {}) or {}
        if "num_keys" in stats:
            return stats["num_keys"]
        for store_key in ("MainStore", "BackStore"):
            store = stats.get(store_key, {}) or {}
            if "num_keys" in store:
                return store["num_keys"]
        if "num_keys" in index_stats:
            return index_stats["num_keys"]

        def _recurse(d):
            if not isinstance(d, dict):
                return None
            if "num_keys" in d:
                return d["num_keys"]
            for v in d.values():
                if isinstance(v, dict):
                    found = _recurse(v)
                    if found is not None:
                        return found
            return None

        return _recurse(index_stats)

    def monitor_dropkey_completion(
        self,
        host: str,
        rotation_start_ts: float,
        duration_secs: float,
        polling_interval: float,
    ) -> dict:
        """Poll storage stats and capture per-index DEK drop completion.

        Tracks both the rotation-start event (num_keys: 1 -> 2) and the
        drop-complete event (num_keys: 2 -> 1) per index. Duration is
        measured from the observed rotation-start, falling back to
        ``rotation_start_ts`` if the 1->2 edge was missed (e.g. drop
        completed faster than one poll interval). Logs raw num_keys
        values every poll so we can diagnose "didn't fire" vs "fired
        but invisible" failures.

        Returns a dict of ``{index_name: duration_seconds}`` for every
        index whose 2 -> 1 transition was observed within
        ``duration_secs``. Raises if no transitions were observed at all.
        """
        deadline = rotation_start_ts + duration_secs
        durations = {}
        prev_num_keys = {}
        rotation_started_ts = {}
        poll_count = 0
        first_poll_dump = True

        while time.time() < deadline:
            try:
                storage_stats = self.rest.get_index_storage_stats(host).json()
            except Exception as e:
                logger.warning(f"DropKey monitor: failed to fetch storage stats: {e}")
                time.sleep(polling_interval)
                continue

            now = time.time()
            poll_count += 1
            seen_this_poll = {}

            for entry in storage_stats:
                index_name = entry.get("Index", "")
                if not index_name or "_system:_query" in index_name:
                    continue
                num_keys = self._extract_num_keys(entry)
                if num_keys is None:
                    if first_poll_dump:
                        logger.warning(
                            f"DropKey monitor: could not locate num_keys for {index_name}; "
                            f"entry keys = {list(entry.keys())}; "
                            f"Stats keys = {list(entry.get('Stats', {}).keys())}"
                        )
                    continue
                seen_this_poll[index_name] = num_keys
                prev = prev_num_keys.get(index_name)

                # 1 -> 2: rotation started (capture exact timestamp)
                if (
                    prev is not None
                    and prev < num_keys
                    and index_name not in rotation_started_ts
                ):
                    rotation_started_ts[index_name] = now
                    logger.info(
                        f"DropKey rotation observed for {index_name}: "
                        f"num_keys {prev} -> {num_keys}"
                    )

                # 2 -> 1 (or higher -> lower): drop complete
                if (
                    prev is not None
                    and prev > num_keys
                    and num_keys == self.NUM_KEYS_AFTER_DROP
                    and index_name not in durations
                ):
                    start_ts = rotation_started_ts.get(index_name, rotation_start_ts)
                    durations[index_name] = now - start_ts
                    logger.info(
                        f"DropKey complete for {index_name}: {durations[index_name]:.1f}s "
                        f"({len(durations)} indexes done)"
                    )

                prev_num_keys[index_name] = num_keys

            # Periodic diagnostic dump: first poll always, then every 5 polls.
            if first_poll_dump or poll_count % 5 == 0:
                sample = dict(list(seen_this_poll.items())[:5])
                logger.info(
                    f"DropKey poll #{poll_count}: {len(seen_this_poll)} indexes seen, "
                    f"sample num_keys = {sample}, "
                    f"rotations observed = {len(rotation_started_ts)}, "
                    f"drops complete = {len(durations)}"
                )
                first_poll_dump = False

            monitored = [n for n in prev_num_keys if "_system:_query" not in n]
            if monitored and len(durations) >= len(monitored):
                logger.info("DropKey completed for all monitored indexes")
                break

            time.sleep(polling_interval)

        if not durations:
            raise Exception(
                f"No DropKey 2->1 transitions observed within {duration_secs}s "
                f"across {poll_count} polls (interval={polling_interval}s, "
                f"rotations observed={len(rotation_started_ts)}). "
                "If rotations observed=0, the trigger didn't fire (check REST 200). "
                "If rotations observed>0 but no drops, increase duration. "
                "If neither, num_keys may live at a non-default JSON path; check the "
                "'could not locate num_keys' warnings above and update _extract_num_keys."
            )

        values = list(durations.values())
        avg = sum(values) / len(values)
        logger.info(
            f"DropKey durations -- count: {len(values)}, avg: {avg:.1f}s, "
            f"min: {min(values):.1f}s, max: {max(values):.1f}s"
        )
        logger.info(f"Per-index durations: {misc.pretty_dict(durations)}")
        return durations

    def wait_for_other_encryption_ready(self, host: str, timeout_s: int = 600,
                                        poll_interval_s: int = 10):
        """Poll Other Encryption at Rest config until dataStatus=encrypted."""
        deadline = time.time() + timeout_s
        cfg = {}
        first = True
        while time.time() < deadline:
            cfg = self.rest.get_encryption_at_rest_config(host)
            if first:
                logger.info(f'encryptionAtRest/config response shape: {cfg}')
                first = False
            # The endpoint returns dataStatus nested under "info" (observed in
            # Totoro: cfg['info']['dataStatus']). Fall back to a few other
            # plausible paths in case the response shape varies by build.
            info = cfg.get('info') if isinstance(cfg, dict) else None
            status = (
                info.get('dataStatus') if isinstance(info, dict) else None
            ) or cfg.get('dataStatus') if isinstance(cfg, dict) else None
            logger.info(f'Other Encryption dataStatus: {status}')
            if status == 'encrypted':
                logger.info('Other Encryption is fully active')
                return
            time.sleep(poll_interval_s)
        raise Exception(
            f'Other Encryption did not reach dataStatus=encrypted within '
            f'{timeout_s}s. Last config: {cfg}'
        )

    def wait_for_mutation_drain(self, index_nodes: list[str],
                                max_wait_s: int = 600, settle_s: int = 120):
        """Poll num_docs_pending+queued until 0; fall back to a fixed settle wait on timeout."""
        deadline = time.time() + max_wait_s
        while time.time() < deadline:
            pending = self.estimate_pending_docs(index_nodes)
            logger.info(f'mutation drain: {pending} docs pending+queued')
            if pending == 0:
                logger.info('mutation drain: indexer caught up — starting scans')
                return
            time.sleep(10)
        logger.warning(
            f'mutation drain: backlog not clear after {max_wait_s}s; falling back to a '
            f'{settle_s}s settle wait before scans'
        )
        time.sleep(settle_s)

    def wait_for_all_indexes_dropped(self, index_nodes):
        logger.info('Waiting for all indexes to be dropped')
        indexes_remaining = [1 for _ in index_nodes]

        def update_indexes_remaining():
            for i, node in enumerate(index_nodes):
                indexes_remaining[i] = self.rest.indexes_per_node(node)

        while (sum(indexes_remaining) != 0):
            time.sleep(self.POLLING_INTERVAL_INDEXING)
            update_indexes_remaining()

    def wait_for_secindex_init_build(self, host, indexes):
        # POLL until initial index build is complete
        logger.info(f"Waiting for the following indexes to be ready: {indexes}")

        indexes_ready = [0 for _ in indexes]

        def get_index_status(json2i, index):
            """Return the index status."""
            for d in json2i["status"]:
                if d["name"] == index:
                    return d["status"]
            return None

        @misc.retry(catch=(KeyError,), iterations=10, wait=30)
        def update_indexes_ready():
            json2i = self.rest.get_index_status(host)
            for i, index in enumerate(indexes):
                status = get_index_status(json2i, index)
                if status == 'Ready':
                    indexes_ready[i] = 1

        init_ts = time.time()
        while sum(indexes_ready) != len(indexes):
            time.sleep(self.POLLING_INTERVAL_INDEXING)
            update_indexes_ready()
        finish_ts = time.time()
        logger.info(f"secondary index build time: {finish_ts - init_ts}")
        time_elapsed = round(finish_ts - init_ts)
        return time_elapsed

    def wait_for_secindex_init_build_collections(self, host,
                                                 indexes, recovery=False, created=False):
        # POLL until initial index build is complete
        if created:
            check_for_status = 'Created'
        else:
            check_for_status = 'Ready'

        index_list = []
        for scope_map in indexes.values():
            for collection_map in scope_map.values():
                for index_map in collection_map.values():
                    for index, index_config in index_map.items():
                        if isinstance(index_config, dict):
                            num_replica = index_config["num_replica"]
                            index_list.append(index)
                            for i in range(1, num_replica+1):
                                index_list.append(f"{index} (replica {i})")
                        else:
                            for index_name in index_map:
                                index_list.append(index_name)

        indexes = index_list
        logger.info(f"Waiting for the following indexes to be ready: {indexes}")

        indexes_ready = [0 for _ in indexes]

        def get_index_status(json2i, index):
            """Return the index status."""
            for d in json2i.get("status", {}):
                if d.get("name") == index:
                    return d.get("status")
            return None

        @misc.retry(catch=(KeyError,), iterations=10, wait=30)
        def update_indexes_ready():
            json2i = self.rest.get_index_status(host)
            for i, index in enumerate(indexes):
                status = get_index_status(json2i, index)
                if status == check_for_status:
                    indexes_ready[i] = 1

        if recovery:
            polling_interval = self.POLLING_INTERVAL
        else:
            polling_interval = self.POLLING_INTERVAL_INDEXING*10

        while sum(indexes_ready) != len(indexes):
            time.sleep(polling_interval)
            update_indexes_ready()
        logger.info(f"secondary index build complete: {indexes}")

    def wait_for_secindex_incr_build(self, index_nodes, bucket, indexes, numitems):
        # POLL until incremental index build is complete
        logger.info(f"expecting {numitems} num_docs_indexed for indexes {indexes}")

        # collect num_docs_indexed information globally from all index nodes
        def get_num_docs_indexed():
            data = self.rest.get_index_stats(index_nodes)
            num_indexed = []
            for index in indexes:
                key = "" + bucket + ":" + index + ":num_docs_indexed"
                val = data[key]
                num_indexed.append(val)
            return num_indexed

        def get_num_docs_index_pending():
            data = self.rest.get_index_stats(index_nodes)
            num_pending = []
            for index in indexes:
                key = "" + bucket + ":" + index + ":num_docs_pending"
                val1 = data[key]
                key = "" + bucket + ":" + index + ":num_docs_queued"
                val2 = data[key]
                val = int(val1) + int(val2)
                num_pending.append(val)
            return num_pending

        expected_num_pending = [0] * len(indexes)
        while True:
            time.sleep(self.POLLING_INTERVAL_INDEXING)
            curr_num_pending = get_num_docs_index_pending()
            if curr_num_pending == expected_num_pending:
                break
        curr_num_indexed = get_num_docs_indexed()
        logger.info(f"Number of Items indexed {curr_num_indexed}")

    def wait_for_secindex_incr_build_collections(self, index_nodes, index_map, expected_num_docs):
        indexes = []
        for bucket_name, scope_map in index_map.items():
            for scope_name, collection_map in scope_map.items():
                for collection_name, coll_index_map in collection_map.items():
                    for index_name, index_def in coll_index_map.items():
                        if scope_name == '_default' \
                                and collection_name == '_default':
                            target_index = f"{bucket_name}:{index_name}"
                        else:
                            target_index = (
                                f"{bucket_name}:{scope_name}:{collection_name}:{index_name}"
                            )
                        indexes.append(target_index)
        logger.info(f"expecting {expected_num_docs} num_docs_indexed for indexes {indexes}")

        # collect num_docs_indexed information globally from all index nodes
        def get_num_docs_indexed():
            data = self.rest.get_index_stats(index_nodes)
            num_indexed = []
            for index in indexes:
                key = index + ":num_docs_indexed"
                val = data[key]
                num_indexed.append(val)
            return num_indexed

        def get_num_docs_index_pending():
            data = self.rest.get_index_stats(index_nodes)
            num_pending = []
            for index in indexes:
                key = index + ":num_docs_pending"
                val1 = data[key]
                key = index + ":num_docs_queued"
                val2 = data[key]
                val = int(val1) + int(val2)
                num_pending.append(val)
            return num_pending

        expected_num_pending = [0] * len(indexes)
        while True:
            time.sleep(self.POLLING_INTERVAL_INDEXING * 10)
            curr_num_pending = get_num_docs_index_pending()
            if curr_num_pending == expected_num_pending:
                break

        curr_num_indexed = get_num_docs_indexed()
        logger.info(f"Number of Items indexed {curr_num_indexed}")

    def wait_for_num_connections(self, index_node, expected_connections):
        curr_connections = self.rest.get_index_num_connections(index_node)
        retry = 1
        while curr_connections < expected_connections and retry < self.MAX_RETRY:
            time.sleep(self.POLLING_INTERVAL_INDEXING)
            curr_connections = self.rest.get_index_num_connections(index_node)
            logger.info(f"Got current connections {curr_connections}")
            retry += 1
        if retry == self.MAX_RETRY:
            return False
        return True

    def wait_for_recovery(self, index_nodes, bucket, index):
        time.sleep(self.MONITORING_DELAY)
        for retry in range(self.MAX_RETRY_RECOVERY):
            response = self.rest.get_index_stats(index_nodes)
            item = f"{bucket}:{index}:disk_load_duration"
            if item in response:
                return response[item]
            else:
                time.sleep(self.POLLING_INTERVAL)
        return -1

    def wait_for_servers(self):
        for retry in range(self.MAX_RETRY):
            logger.info('Waiting for all servers to be available')
            time.sleep(self.POLLING_INTERVAL_MACHINE_UP)

            for server in self.cluster_spec.servers:
                if not self.remote.is_up(server):
                    break
            else:
                logger.info('All nodes are up')
                return

        logger.interrupt('Some nodes are still down')

    def monitor_fts_indexing_queue(self, host: str, index: str, items: int, bucket="bucket-1"):
        logger.info(f"{index} : Waiting for indexing to finish")
        count = 0
        while count < items:
            count = self.rest.get_fts_doc_count(host, index, bucket)
            logger.info(f"FTS indexed documents for {index}: {count:,}")
            time.sleep(self.POLLING_INTERVAL)

    def monitor_fts_index_persistence(self, hosts: list[str], index: str, bucket: str):
        logger.info(f"{index}: Waiting for index to be persisted")
        tries = 0
        pending_items = 1
        while pending_items:
            try:
                persist = 0
                compact = 0
                for host in hosts:
                    stats = self.rest.get_fts_stats(host)
                    persist += stats[f"{bucket}:{index}:num_recs_to_persist"]
                    compact += stats[f"{bucket}:{index}:total_compactions"]
                pending_items = persist or compact
                logger.info(f"Records to persist: {persist:,}")
                logger.info(f"Ongoing compactions: {compact:,}")
            except KeyError:
                tries += 1
            if tries >= 10:
                raise Exception("cannot get fts stats")
            time.sleep(self.POLLING_INTERVAL)

    def monitor_fts_index_persistence_and_merges(self, hosts: list, index: str, bucket: str):
        logger.info(f"{index}: Waiting for index to be persisted")

        tries = 0
        retries = 0
        pending_items = 1
        previous_file_merge_total = -1
        previous_mem_merge_total = -1
        file_merge_ops = f"{bucket}:{index}:num_file_merge_ops"
        mem_merge_ops = f"{bucket}:{index}:num_mem_merge_ops"
        metric = f"{bucket}:{index}:num_recs_to_persist"
        while pending_items:
            try:
                persist = 0
                current_file_merge_total = 0
                current_mem_merge_total = 0
                for host in hosts:
                    stats = self.rest.get_fts_stats(host)
                    persist += stats[metric]
                    current_file_merge_total += stats[file_merge_ops]
                    current_mem_merge_total += stats[mem_merge_ops]
                logger.info(f"Records to persist: {persist:,}")
                logger.info(f"Current file merge total: {current_file_merge_total}")
                logger.info(f"Current mem merge total: {current_mem_merge_total}")
                if (current_file_merge_total == previous_file_merge_total and
                    current_mem_merge_total == previous_mem_merge_total):
                    retries+=1
                else:
                    retries=0

                pending_items = persist or max(0, self.MAX_RETRY_FOR_FTS_MERGES-retries)
                previous_file_merge_total = current_file_merge_total
                previous_mem_merge_total = current_mem_merge_total
            except KeyError:
                tries += 1
            if tries >= 10:
                raise Exception("cannot get fts stats")
            time.sleep(self.POLLING_INTERVAL)

    def monitor_elastic_indexing_queue(self, host: str, index: str, total_docs: int):
        logger.info(" Waiting for indexing to finish")
        count = 0
        while count < total_docs:
            count = self.rest.get_elastic_doc_count(host, index)
            logger.info(f"Elasticsearch indexed documents: {count:,}")
            time.sleep(self.POLLING_INTERVAL)

    def monitor_elastic_index_persistence(self, host: str, index: str):
        logger.info('Waiting for index to be persisted')

        pending_items = -1
        while pending_items:
            stats = self.rest.get_elastic_stats(host)
            pending_items = stats['indices'][index]['total']['translog']['operations']
            logger.info(f"Records to persist: {pending_items:,}")
            time.sleep(self.POLLING_INTERVAL)

    def wait_for_bootstrap(self, nodes: list, function: str):
        logger.info(f"Waiting for bootstrap of eventing function: {function} ")
        for node in nodes:
            retry = 1
            while retry < self.MAX_RETRY_BOOTSTRAP:
                if function in self.rest.get_apps_with_status(node, "deployed"):
                    break
                time.sleep(self.POLLING_INTERVAL)
                retry += 1
            if retry == self.MAX_RETRY_BOOTSTRAP:
                logger.info(f"Failed to bootstrap function: {function}, node: {node}")

    def wait_for_bootstrap_bulk(self, nodes: list, functions: list[str], num_functions: int):
        logger.info('Waiting for bootstrap of eventing functions')
        for node in nodes:
            retry = 1
            while retry < self.MAX_RETRY_BOOTSTRAP:
                apps = self.rest.get_apps_with_status(node, "deployed")
                num_deployed = 0
                for func in functions:
                    if func in apps:
                        num_deployed += 1
                logger.info(f"Number of deployed functions: {num_deployed}")
                if num_deployed == num_functions:
                    break
                time.sleep(self.POLLING_INTERVAL)
                retry += 1
            if retry == self.MAX_RETRY_BOOTSTRAP:
                logger.info(f'Failed to bootstrap functions on node: {node}')

    def get_num_analytics_items(self, analytics_node: str, bucket: str) -> int:
        stats_key = f"{bucket}:all:incoming_records_count_total"
        num_items = 0
        for node in self.rest.get_active_nodes_by_role(analytics_node, 'cbas'):
            stats = self.rest.get_analytics_stats(node)
            num_items += stats.get(stats_key, 0)
        return num_items

    def query_num_analytics_items(self, analytics_node: str, dataset: str) -> int:
        """Get the number of items in an analytics dataset using an analytics query."""
        statement = f"SELECT COUNT(*) from `{dataset}`;"
        result = self.rest.exec_analytics_statement(analytics_node, statement)
        num_analytics_items = result.json()['results'][0]['$1']
        logger.info(f"Number of items in dataset `{dataset}`: {num_analytics_items}")
        return num_analytics_items

    def get_ingestion_progress(self, analytics_node: str) -> int:
        stats = self.rest.get_ingestion_v2(analytics_node)
        progress = 0
        number_dataset = 0
        for scope_state in stats["links"][0]["state"]:
            progress += scope_state["progress"] * len(scope_state["scopes"][0]['collections'])
            number_dataset += len(scope_state["scopes"][0]['collections'])
        avg_progress = progress/number_dataset*100
        return avg_progress

    def get_num_remaining_mutations(self, analytics_node: str) -> int:
        while True:
            num_items = 0
            try:
                if self.build_version_number < (7, 0, 0, 4622) and not self.is_columnar:
                    stats = self.rest.get_pending_mutations(analytics_node)
                    for dataset in stats['Default']:
                        if self.build_version_number < (7, 0, 0, 4310):
                            num_items += int(stats['Default'][dataset])
                        else:
                            num_items += int(stats['Default'][dataset]['seqnoLag'])
                else:
                    stats = self.rest.get_pending_mutations_v2(analytics_node)
                    for scope in stats['scopes']:
                        for collection in scope['collections']:
                            num_items += int(collection['seqnoLag'])
                break
            except Exception:
                time.sleep(self.POLLING_INTERVAL_ANALYTICS)
        return num_items

    @staticmethod
    def _sum_seqno_lag(payload) -> Optional[int]:
        found = []

        def walk(node):
            if isinstance(node, dict):
                for k, v in node.items():
                    if k == "seqnoLag":
                        try:
                            found.append(int(v))
                        except (TypeError, ValueError):
                            pass
                    else:
                        walk(v)
            elif isinstance(node, list):
                for v in node:
                    walk(v)

        walk(payload)
        return sum(found) if found else None

    def get_seqno_lag(self, analytics_node: str) -> Optional[int]:
        try:
            return self._sum_seqno_lag(self.rest.get_ingestion_v2(analytics_node))
        except Exception as e:
            logger.warning(f"analytics/status/ingestion/v2 unavailable: {e!r}")
            return None

    BACKLOG_APPEAR_S = 60
    DRAIN_SETTLE_POLLS = 2
    DRAIN_POLL_S = 1

    # monitor_data_synced tracks item count, which updates never change; seqnoLag counts unapplied
    # mutations.
    def monitor_mutations_drained(
        self, analytics_node: str, expected_mutations: int, timeout_s: int
    ) -> tuple[int, int, bool, float]:
        probe = self.get_seqno_lag(analytics_node)
        if probe is None:
            logger.interrupt(
                f"cannot read a mutation backlog from {analytics_node}: "
                f"analytics/status/ingestion/v2 reports no seqnoLag, so the drain cannot be timed."
            )

        logger.info(
            f"Waiting for {expected_mutations:,} mutations to drain (seqnoLag -> 0, "
            f"backlog now {probe:,})"
        )
        t0 = last_log = time.time()
        peak = probe
        zeros = 0
        seen_backlog = probe > 0
        completed = False
        lag = probe
        drained_at = None

        while True:
            time.sleep(self.DRAIN_POLL_S)
            reading = self.get_seqno_lag(analytics_node)
            now = time.time()
            if reading is None:
                logger.warning(
                    f"seqnoLag became unavailable mid-drain; counting only the "
                    f"{peak - lag:,} drained by the last reading"
                )
                break
            lag = reading
            peak = max(peak, lag)

            if lag > 0:
                seen_backlog = True
                zeros = 0
                drained_at = None
                if now - last_log >= self.POLLING_INTERVAL_ANALYTICS:
                    last_log = now
                    pct = 100 * (1 - lag / peak) if peak else 0
                    logger.info(
                        f"remaining mutations: {lag:,} (peak {peak:,}, ~{pct:.1f}% drained, "
                        f"{now - t0:.0f}s elapsed)"
                    )
            else:
                zeros += 1
                if seen_backlog:
                    drained_at = drained_at or now
                    if zeros >= self.DRAIN_SETTLE_POLLS:
                        completed = True
                        break
                elif now - t0 >= self.BACKLOG_APPEAR_S:
                    logger.warning(
                        f"seqnoLag stayed 0 for {self.BACKLOG_APPEAR_S}s while expecting "
                        f"{expected_mutations:,} mutations to drain; check that the link was "
                        f"disconnected during the mutation phase."
                    )
                    break

            if now - t0 > timeout_s:
                logger.warning(
                    f"mutation drain hit the {timeout_s}s timeout with {lag:,} still "
                    f"pending (peak {peak:,}); the rate will be reported over the "
                    f"{peak - lag:,} that actually drained, not the {expected_mutations:,} "
                    f"issued"
                )
                break

        drain_s = (drained_at if completed else time.time()) - t0
        final = lag
        logger.info(
            f"mutation drain {'finished' if completed else 'TIMED OUT'} in "
            f"{drain_s:.1f}s; peak backlog {peak:,}, final {final:,}"
        )
        return peak, final, completed, drain_s

    def monitor_data_synced(
        self,
        data_node: str,
        bucket: str,
        analytics_node: str,
        scope: Optional[str] = None,
        coll: Optional[str] = None,
    ) -> int:
        logger.info(f"Waiting for data to be synced from {data_node}")
        time.sleep(self.MONITORING_DELAY * 3)

        # We get analytics node version and columnar status from the last cluster in the spec
        server_info = ServerInfoManager().get_server_info(-1)
        analytics_node_version = server_info.build_tuple
        is_columnar = server_info.is_columnar

        if scope:
            source_items = self._get_num_items_scope_and_collection(data_node, bucket, scope, coll)
            source = f"{bucket}.{scope}" + (f".{coll}" if coll else "")
        else:
            source_items = self.get_num_items(data_node, bucket, include_replicas=False)
            source = bucket

        if (analytics_node_version > (8, 0, 0, 0)) or (
            is_columnar and analytics_node_version >= (1, 0, 1, 0)
        ):
            metric = "cbas_incoming_records_total"
        else:
            metric = "cbas_incoming_records_count"

        while True:
            ingestion_progress = self.get_ingestion_progress(analytics_node)
            incoming_records = self.rest.get_cbas_incoming_records_count(
                analytics_node, bucket, metric
            )

            try:
                num_analytics_items = int(incoming_records["data"][0]["values"][-1][1])
            except (IndexError, KeyError):
                num_analytics_items = 0
                logger.error(
                    "Failed to get incoming records count. "
                    f"REST API response: {incoming_records}"
                )

            logger.info(
                f"Analytics has ingested {num_analytics_items:,} docs "
                f"(KV source {source} has {source_items:,})"
            )
            logger.info(f"Ingestion progress: {ingestion_progress:.2f}%")

            if int(ingestion_progress) == 100:
                break

            time.sleep(self.POLLING_INTERVAL_ANALYTICS)

        return source_items

    def monitor_cbas_pending_ops(
        self, analytics_nodes: list[str], timeout: Optional[float] = None
    ) -> bool:
        logger.info("Wait until cbas_pending_ops reaches 0")
        cbas_pending_ops_list = [
            "cbas_pending_flush_ops",
            "cbas_pending_merge_ops",
            "cbas_pending_replicate_ops",
        ]

        t0 = time.time()
        while True:
            pending_ops = 0
            for analytics_node in analytics_nodes:
                stats = self.rest.get_analytics_prometheus_stats(analytics_node)
                for metric in cbas_pending_ops_list:
                    pending_ops += int(stats.get(metric, 0))

            logger.info(f"cbas pending ops = {pending_ops}")
            if pending_ops == 0:
                return True
            if timeout is not None and time.time() - t0 > timeout:
                logger.warning(f"cbas pending ops still {pending_ops} after {timeout:.0f}s")
                return False

            time.sleep(self.POLLING_INTERVAL_ANALYTICS)

    def monitor_cbas_pause_status(self, analytics_node: str) -> str:
        logger.info("Wait until analytics pause operation is completed.")

        start_time = time.time()

        while True:
            resp = self.rest.get_analytics_pause_status(analytics_node)
            pause_status, failure = resp["status"], resp["failure"]
            logger.info(f"Pause status: {pause_status}")

            if pause_status == "running":
                time.sleep(self.POLLING_INTERVAL)
            elif pause_status == "complete":
                break
            elif pause_status == "notRunning":
                logger.warning("No pause attempts were made.")
                break
            elif pause_status == "failed":
                logger.error(f"Pause operation failed: {failure}")
                break

            if time.time() - start_time > 1800:
                logger.interrupt("Monitoring analytics pause status timed out after 30 mins.")
                break

        return pause_status

    def monitor_cbas_kafka_link_connect_status(self, analytics_node: str, link_name: str,
                                               link_scope: str = 'Default') -> str:
        logger.info('Wait until Kafka Link is connected.')

        start_time = time.time()

        while True:
            resp = self.rest.get_analytics_link_info(analytics_node, link_name, link_scope)
            link_state = resp.get('linkState', None)
            logger.info(f"Link state: {link_state}")

            if link_state == 'CONNECTED':
                break
            elif link_state == 'DISCONNECTING':
                logger.interrupt('Link is disconnecting. '
                                 'Is there a problem with one of the connectors?')
                break
            elif link_state == 'DISCONNECTED':
                logger.interrupt('Link is disconnected. Was link connection ever initiated?')
                break
            elif link_state == 'RETRY_FAILED':
                logger.interrupt('Link connection failed after retry.')
                break

            if time.time() - start_time > 1800:
                logger.interrupt('Monitoring Kafka Link connect state timed out after 30 mins.')
                break

            time.sleep(self.POLLING_INTERVAL_ANALYTICS)

        return link_state

    def monitor_cbas_kafka_link_data_ingestion_status(
        self, analytics_node: str, final_dataset_counts: dict[str, int], timeout_mins: int
    ):
        logger.info('Wait until Kafka Link data ingestion is completed.')
        datasets_still_ingesting = set(final_dataset_counts.keys())

        t0 = time.time()
        while datasets_still_ingesting:
            if time.time() - t0 > (timeout_mins * 60):
                logger.interrupt(
                    f"Monitoring Kafka Link data ingestion timed out after {timeout_mins} mins."
                )
                break

            for dataset in list(datasets_still_ingesting):
                target_items = final_dataset_counts[dataset]
                num_items = self.query_num_analytics_items(analytics_node, dataset)
                if num_items == target_items:
                    logger.info(
                        f"Dataset `{dataset}` has reached target count {num_items} "
                        f"after ~{time.time() - t0}s"
                    )
                    datasets_still_ingesting.remove(dataset)

            time.sleep(self.POLLING_INTERVAL_ANALYTICS)

    def monitor_dataset_drop(self, analytics_node: str, dataset: str):
        while True:
            num_analytics_items = self.query_num_analytics_items(analytics_node, dataset)
            if num_analytics_items == 0:
                break

            time.sleep(self.POLLING_INTERVAL)

    def wait_for_timer_event(self, node: str, function: str, event="timer_events"):
        logger.info(f"Waiting for timer events to start processing: {function} ")
        retry = 1
        while retry < self.MAX_RETRY_TIMER_EVENT:
            if 0 < self.rest.get_num_events_processed(
                    event=event, node=node, name=function):
                break
            time.sleep(self.POLLING_INTERVAL_EVENTING)
            retry += 1
        if retry == self.MAX_RETRY_TIMER_EVENT:
            logger.info(f"Failed to get timer event for function: {function}")

    def wait_for_all_mutations_processed(self, host: str, bucket1: str, bucket2: str):
        logger.info('Waiting for mutations to be processed of eventing function')
        retry = 1
        while retry < self.MAX_RETRY_BOOTSTRAP:
            bucket1_items = self.get_num_items(host, bucket1, include_replicas=False)
            bucket2_items = self.get_num_items(host, bucket2, include_replicas=False)
            if bucket1_items == bucket2_items:
                break
            retry += 1
            time.sleep(self.POLLING_INTERVAL_EVENTING)
        if retry == self.MAX_RETRY_BOOTSTRAP:
            logger.info('Failed to process all mutations... TIMEOUT')

    def wait_for_all_timer_creation(self, node: str, function: str):
        logger.info(f"Waiting for all timers to be created by : {function} ")
        retry = 1
        events_processed = {}
        while retry < self.MAX_RETRY_TIMER_EVENT:
            events_processed = self.rest.get_num_events_processed(event="ALL",
                                                                  node=node, name=function)
            if events_processed["dcp_mutation"] == events_processed["timer_responses_received"]:
                break
            time.sleep(self.POLLING_INTERVAL_EVENTING)
            retry += 1
        if retry == self.MAX_RETRY_TIMER_EVENT:
            logger.info('Got only {} timers created for function: {}'.format(
                events_processed["timer_responses_received"], function))

    def wait_for_function_status(self, node: str, function: str, status: str):
        logger.info(f"Waiting for {function} function to {status}")
        retry = 1
        while retry < self.MAX_RETRY_TIMER_EVENT:
            op = self.rest.get_apps_with_status(node, status)
            if function in op:
                break
            time.sleep(self.POLLING_INTERVAL_EVENTING)
            retry += 1
        if retry == self.MAX_RETRY_TIMER_EVENT:
            logger.info(f"Function {function} failed to {status}...!!!")

    def wait_for_fragmentation_stable(self, host: str, bucket: str,
                                      target_fragmentation: int = 50):
        while True:
            stats = self.rest.get_bucket_stats(host=host, bucket=bucket)
            fragmentation = int(stats['op']['samples'].get("couch_docs_fragmentation")[-1])
            logger.info(f"couch_docs_fragmentation: {fragmentation}")
            if fragmentation <= target_fragmentation:
                break
            time.sleep(self.POLLING_INTERVAL)

    def get_kv_stat_per_node(self, host: str, bucket: str, metric: str) -> dict[str, float]:
        """Return the latest value of a per-bucket KV stat on each node."""
        stats = self.rest.get_kv_range_stat(host, metric, bucket)
        return {
            series["metric"]["nodes"][0].split(":")[0]: float(series["values"][-1][-1])
            for series in stats["data"]
        }

    def wait_for_magma_data_compactions(self, host: str, bucket: str):
        """Wait until every node has run magma seq-index data compactions and they have stopped.

        A data compaction is magma's seq-index garbage collection, which a vbucket triggers when
        its fragmentation passes the threshold. A node with none has no vbucket past it. The
        count goes up when a compaction finishes, so the last one may still be running.
        """
        logger.info(f"Waiting for magma seq-index data compactions to finish for {bucket}")
        metric = "kv_ep_magma_seqindex_data_compactions"

        t0 = last_change = time.time()
        counts = {}
        while time.time() - t0 < self.MAGMA_COMPACTION_TIMEOUT_SECS:
            try:
                new_counts = self.get_kv_stat_per_node(host, bucket, metric)
                if new_counts != counts:
                    counts, last_change = new_counts, time.time()
                    logger.info(f"Magma seq-index data compactions for {bucket}: {counts}")
                elif (
                    counts
                    and all(counts.values())
                    and time.time() - last_change >= self.MAGMA_COMPACTION_QUIET_SECS
                ):
                    fragmentation = self.get_kv_stat_per_node(
                        host, bucket, "kv_ep_magma_fragmentation_ratio"
                    )
                    logger.info(
                        f"Magma data compactions finished for {bucket}, "
                        f"fragmentation ratio: {fragmentation}"
                    )
                    return
            except Exception as ex:
                logger.warning(f"Failed to get magma compaction stats: {ex}")

            time.sleep(self.POLLING_INTERVAL_MAGMA_COMPACTION)

        idle_nodes = sorted(node for node, count in counts.items() if not count) or "none"
        logger.interrupt(
            f"Magma data compactions for {bucket} did not finish within "
            f"{self.MAGMA_COMPACTION_TIMEOUT_SECS} seconds. Nodes with none: {idle_nodes}"
        )

    def monitor_sgimport_queues(self, host: str, expected_docs: int):
        logger.info('Monitoring SGImport items:')
        initial_items, start_time = self._wait_for_sg_import_start(host)
        items_in_range = expected_docs - initial_items
        time_taken = self._wait_for_sg_import_complete(host, expected_docs, start_time)
        return time_taken, items_in_range

    def get_import_count(self, host: str) -> int:
        stats = self.rest.get_sg_stats(host=host)
        return int(misc.parse_prometheus_stat(stats, "sgw_shared_bucket_import_import_count"))

    def _wait_for_sg_import_start(self, host: str):
        logger.info('Checking if import process started')

        start_time = time.time()
        import_docs = 0
        while True:
            time.sleep(self.POLLING_INTERVAL)
            import_docs = self.get_import_count(host)
            if import_docs >= 1:
                logger.info('importing docs has started')
                return import_docs, time.time()
            if time.time() - start_time > 300:
                raise Exception("timeout of 300 seconds exceeded")

    def _wait_for_sg_import_complete(self, host: str, expected_docs: int, start_time):
        expected_docs = expected_docs
        start_time = start_time
        logger.info('Monitoring syncgateway import status :')

        imports = 0

        while True:
            time.sleep(self.POLLING_INTERVAL * 4)
            imports = self.get_import_count(host)
            logger.info(f"Docs imported: {imports}")
            if imports >= expected_docs:
                end_time = time.time()
                time_taken = end_time - start_time
                return time_taken
            if time.time() - start_time > 2400:
                raise Exception("timeout of 2400 seconds exceeded")

    def monitor_sgreplicate(
        self, host: str, expected_docs: int, replicate_id: str, version: int
    ):
        logger.info('Monitoring SGReplicate items:')
        initial_items, start_time = self._wait_for_sg_replicate_start(host, replicate_id, version)
        logger.info(f"initial items: {initial_items} start time: {start_time}")
        items_in_range = expected_docs - initial_items
        logger.info(f"items in range: {items_in_range}")
        time_taken, final_items = self._wait_for_sg_replicate_complete(
            host, expected_docs, start_time, replicate_id, version
        )

        if replicate_id == 'sgr2_conflict_resolution':
            items_in_range = final_items - initial_items
        return time_taken, items_in_range

    def _wait_for_sg_replicate_start(self, host, replicate_id, version):
        logger.info('Checking if replicate process started')
        logger.info(f"host: {host}")
        replicate_docs = 0
        while True:
            if isinstance(host, list):
                for sg in range(len(host)):
                    stats = self.rest.get_sgreplicate_stats(host=host[sg],
                                                            version=version)
                    for stat in stats:
                        if stat.get('replication_id', '') == replicate_id[sg]:
                            if 'pull' in replicate_id[sg]:
                                replicate_docs += int(stat.get('docs_read', 0))
                            elif 'push' in replicate_id[sg]:
                                replicate_docs += int(stat.get('docs_written', 0))
            else:
                stats = self.rest.get_sgreplicate_stats(host=host,
                                                        version=version)
                for stat in stats:
                    if stat.get('replication_id', '') == replicate_id:
                        if replicate_id == 'sgr1_pull' or replicate_id == 'sgr2_pull':
                            replicate_docs = int(stat.get('docs_read', 0))
                        elif replicate_id == 'sgr2_pushAndPull' \
                                or replicate_id == 'sgr2_conflict_resolution':
                            if 'docs_read' in stat:
                                replicate_docs += int(stat.get('docs_read', 0))
                            if 'docs_written' in stat:
                                replicate_docs += int(stat.get('docs_written', 0))
                        elif replicate_id == 'sgr1_push' or replicate_id == 'sgr2_push':
                            replicate_docs = int(stat.get('docs_written', 0))
                        break

                    if replicate_id == 'sgr1_pushAndPull':
                        if stat.get('replication_id', '') == 'sgr1_push':
                            replicate_docs += int(stat.get('docs_written', 0))
                        elif stat.get('replication_id', '') == 'sgr1_pull':
                            replicate_docs += int(stat.get('docs_read', 0))

            if replicate_docs >= 1:
                logger.info('replicating docs has started')
                return replicate_docs, time.time()

            time.sleep(self.POLLING_INTERVAL)

    def _wait_for_sg_replicate_complete(
        self,
        host: str,
        expected_docs: int,
        start_time: float,
        replicate_id: str,
        version: int,
    ):
        logger.info('Monitoring syncgateway replicate status :')
        while True:
            replicate_docs = 0
            if isinstance(host, list):
                for sg in range(len(host)):
                    stats = self.rest.get_sgreplicate_stats(host=host[sg],
                                                            version=version)
                    for stat in stats:
                        if stat.get('replication_id', '') == replicate_id[sg]:
                            if 'pull' in replicate_id[sg]:
                                replicate_docs += int(stat.get('docs_read', 0))
                            elif 'push' in replicate_id[sg]:
                                replicate_docs += int(stat.get('docs_written', 0))
            else:
                stats = self.rest.get_sgreplicate_stats(host=host, version=version)
                for stat in stats:
                    if stat.get('replication_id', '') == replicate_id:
                        if replicate_id == 'sgr1_pull' or replicate_id == 'sgr2_pull':
                            replicate_docs = int(stat.get('docs_read', 0))
                        elif replicate_id == 'sgr2_pushAndPull' \
                                or replicate_id == 'sgr2_conflict_resolution':
                            if 'docs_read' in stat:
                                replicate_docs += int(stat.get('docs_read', 0))
                            if 'docs_written' in stat:
                                replicate_docs += int(stat.get('docs_written', 0))
                        elif replicate_id == 'sgr1_push' or replicate_id == 'sgr2_push':
                            replicate_docs = int(stat.get('docs_written', 0))
                        break

                    if replicate_id == 'sgr1_pushAndPull':
                        if stat.get('replication_id', '') == 'sgr1_push':
                            replicate_docs += int(stat.get('docs_written', 0))
                        elif stat['replication_id'] == 'sgr1_pull':
                            replicate_docs += int(stat.get('docs_read', 0))

            logger.info(f"Docs replicated: {replicate_docs}")
            if replicate_id == 'sgr2_conflict_resolution':
                sg_stats = self.rest.get_sg_stats(host=host)

                def sgr_stat(name: str) -> int:
                    return int(misc.parse_prometheus_stat(
                        sg_stats, f"sgw_replication_{name}", replication=replicate_id
                    ))

                local_count = sgr_stat("sgr_conflict_resolved_local_count")
                remote_count = sgr_stat("sgr_conflict_resolved_remote_count")
                merge_count = sgr_stat("sgr_conflict_resolved_merge_count")
                num_docs_pushed = sgr_stat("sgr_num_docs_pushed")
                if ((local_count + remote_count + merge_count) == int(expected_docs/2)) \
                        and (local_count == num_docs_pushed):
                    end_time = time.time()
                    time_taken = end_time - start_time
                    return time_taken, replicate_docs
            else:
                if replicate_docs >= expected_docs:
                    end_time = time.time()
                    time_taken = end_time - start_time
                    return time_taken, replicate_docs

            time.sleep(self.POLLING_INTERVAL)
            if time.time() - start_time > 1800:
                raise Exception("timeout of 1800 seconds exceeded")

    def deltasync_stats(self, host: str, db: str) -> dict[str, float]:
        """Return every stat of database ``db``, summed over its collections."""
        db_stats = {}
        for name, labels, value in misc.iter_prometheus_samples(self.rest.get_sg_stats(host)):
            if labels.get("database") == db:
                db_stats[name] = db_stats.get(name, 0) + value
        if not any(name.startswith("sgw_delta_sync_") for name in db_stats):
            logger.info('Delta Sync Disabled')
        return db_stats

    def deltasync_bytes_transfer(self, host: str, replication_mode: str) -> float:
        if replication_mode == "PUSH":
            stat_name = "sgw_database_doc_writes_bytes_blip"
        else:
            stat_name = "sgw_database_doc_reads_bytes_blip"
        return misc.parse_prometheus_stat(self.rest.get_sg_stats(host), stat_name)

    def get_sgw_push_count(self, host: str) -> int:
        sgw_stats = self.rest.get_sg_stats(host)
        return int(misc.parse_prometheus_stat(sgw_stats, "sgw_replication_push_doc_push_count"))

    def get_sgw_pull_count(self, host: str) -> int:
        sgw_stats = self.rest.get_sg_stats(host)
        return int(misc.parse_prometheus_stat(sgw_stats, "sgw_replication_pull_rev_send_count"))

    def wait_for_sgw_pulls_caught_up(self, hosts: list[str], expected: int, timeout: int = 300):
        logger.info(f"Waiting for {expected} pull replications to catch up on {hosts}")
        start_time = time.time()
        while True:
            caught_up = sum(
                int(
                    misc.parse_prometheus_stat(
                        self.rest.get_sg_stats(host), "sgw_replication_pull_num_pull_repl_caught_up"
                    )
                )
                for host in hosts
            )
            elapsed = time.time() - start_time
            if caught_up >= expected:
                logger.info(f"{caught_up} pull replications caught up after {elapsed:.1f}s")
                return
            if elapsed > timeout:
                raise Exception(
                    f"Only {caught_up} of {expected} pull replications caught up within "
                    f"{timeout}s, see sg_stderr_blackholepuller_*.log on the workers"
                )
            time.sleep(self.POLLING_INTERVAL_SGW)

    def wait_sgw_push_start(self, hosts: list[str], initial_docs: int):
        retries = 0
        max_retries = 900
        while True:
            push_count = 0
            start_time = time.time()
            for host in hosts:
                push_count += self.get_sgw_push_count(host)
                if self.cluster_spec.capella_infrastructure:
                    break

            if push_count > initial_docs:
                return start_time, push_count
            retries += 1
            if retries >= max_retries:
                raise Exception(
                    f"Push failed to start within {max_retries * self.POLLING_INTERVAL_SGW} seconds"
                )
            time.sleep(self.POLLING_INTERVAL_SGW)

    def wait_sgw_pull_start(self, hosts: list[str], initial_docs: int):
        retries = 0
        max_retries = 900
        while True:
            pull_count = 0
            start_time = time.time()
            for host in hosts:
                pull_count += self.get_sgw_pull_count(host)
                if self.cluster_spec.capella_infrastructure:
                    break

            if pull_count > initial_docs:
                return start_time, pull_count
            retries += 1
            if retries >= max_retries:
                raise Exception(
                    f"Pull failed to start within {max_retries * self.POLLING_INTERVAL_SGW} seconds"
                )
            time.sleep(self.POLLING_INTERVAL_SGW)

    def wait_sgw_push_docs(self, hosts: list[str], target_docs: int):
        retries = 0
        max_retries = 360
        last_push_count = 0
        while True:
            push_count = 0
            finished_time = time.time()
            for host in hosts:
                push_count += self.get_sgw_push_count(host)
                if self.cluster_spec.capella_infrastructure:
                    break

            if push_count >= target_docs:
                return finished_time, push_count
            logger.info(f"push count: {push_count}")
            if push_count == last_push_count:
                retries += 1
                if retries >= max_retries:
                    raise Exception(
                        "Push failed to complete..."
                    )
            last_push_count = push_count
            time.sleep(self.POLLING_INTERVAL_SGW)

    def wait_sgw_pull_docs(self, hosts: list[str], target_docs: int):
        retries = 0
        max_retries = 360
        last_pull_count = 0
        while True:
            pull_count = 0
            finished_time = time.time()
            for host in hosts:
                pull_count += self.get_sgw_pull_count(host)
                if self.cluster_spec.capella_infrastructure:
                    break

            if pull_count >= target_docs:
                return finished_time, pull_count
            logger.info(f"pull count: {pull_count}")
            if pull_count == last_pull_count:
                retries += 1
                if retries >= max_retries:
                    raise Exception(
                        "Pull failed to complete..."
                    )
            last_pull_count = pull_count
            time.sleep(self.POLLING_INTERVAL_SGW)

    def wait_sgw_log_streaming_status(self, desired_status: str):
        retries = 0
        max_retries = 180
        logger.info(f"Waiting for '{desired_status}' log-streaming status")
        while True:
            current_status = self.rest.get_log_streaming_config().get('data', {}).get('status')
            if current_status == desired_status:
                return
            retries += 1
            if retries >= max_retries:
                raise Exception(
                    f"Desired ({desired_status}) log-streaming status not reached "
                    f"after {max_retries * self.POLLING_INTERVAL_SGW_LOGSTREAMING}s. "
                    f"Status: {current_status}"
                )
            time.sleep(self.POLLING_INTERVAL_SGW_LOGSTREAMING)

    def monitor_sgw_resync_status(self, host: str, db: str) -> int:
        """Monitor the status of resync and return when it is completed."""
        logger.info(f"Waiting for resync to complete for {db}")
        failed_retries = 0
        max_retries = 1800
        while True:
            resync_status = self.rest.sgw_get_resync_status(host, db)
            status = resync_status.get("status")
            docs_processed = resync_status.get("docs_processed")
            docs_changed = resync_status.get("docs_changed")
            logger.info(
                f"Resync status: {status}, docs processed: {docs_processed}, "
                f"docs changed: {docs_changed}"
            )
            if status == "completed":
                return docs_changed
            elif status != "running":
                failed_retries += 1

            if failed_retries >= max_retries:
                raise Exception(f"Resync failed with status: {status}")

            time.sleep(self.POLLING_INTERVAL_SGW)

    def monitor_sg_metadata_migration(self, host: str, db: str,) -> tuple[float, int]:
        logger.info(f"Monitoring metadata migration for {db}")
        start_time = 0
        retries = 0
        max_retries = 1200
        migration_started = False
        while True:
            retries += 1
            if retries >= max_retries:
                timeout = max_retries * self.POLLING_INTERVAL_SGW_MIGRATION
                raise Exception(
                    f"Metadata migration did not complete within {timeout}s"
                )
            status_body = self.rest.sgw_get_metadata_migration_status(host, db)
            if status_body is None:
                time.sleep(self.POLLING_INTERVAL_SGW_MIGRATION)
                continue
            status = status_body.get("status")
            docs_processed = status_body.get("docs_processed", 0)
            docs_failed = status_body.get("docs_failed", 0)
            passes = status_body.get("passes", 0)
            logger.info(
                f"Metadata migration status: {status}, docs_processed: "
                f"{docs_processed}, docs_failed: {docs_failed}, passes: {passes}"
            )
            if migration_started is False and (
                docs_processed > 0 or docs_failed > 0 or status == "running"
            ):
                logger.info("Metadata migration has started.")
                start_time = time.time()
                migration_started = True
            if migration_started:
                if status == "completed":
                    elapsed = time.time() - start_time
                    return elapsed, int(docs_processed)
                if status in ("stopped", "error"):
                    elapsed = time.time() - start_time
                    logger.error(
                        f"Metadata migration failed with status '{status}' after {elapsed:.2f}s "
                        f"with {int(docs_processed)} docs processed: "
                        f"{status_body.get('last_error')}"
                    )
                    raise Exception(
                        f"Metadata migration ended with status '{status}': "
                        f"{status_body.get('last_error')}"
                    )
            time.sleep(self.POLLING_INTERVAL_SGW_MIGRATION)

    def wait_for_snapshot_persistence(self, index_nodes: list[str]):
        """Execute additional steps for shard based rebalance."""
        logger.info("Checking and sleeping until all snapshots are ready")
        is_snapshot_ready = False
        retries = 0
        while not is_snapshot_ready:
            time.sleep(self.MONITORING_DELAY)
            is_snapshot_ready = all(self.rest.is_persistence_active(host=host) == "done" for host
                                    in index_nodes)
            retries += 1
            if retries >= self.MAX_RETRY_RECOVERY:
                raise Exception("Snapshot persistence failed. Not all nodes are done")

    def _wait_for_columnar_instance_state(
        self,
        instance_id: str,
        end_state: str,
        temp_states: list[str],
        state_func: Optional[Callable[[dict], Optional[str]]] = None,
        state_object: Optional[str] = None,
        poll_interval_secs: Optional[int] = None,
        timeout_secs: Optional[int] = None,
    ):
        state_func = state_func or (lambda info: info.get("data", {}).get("state"))
        state_object = state_object or f"columnar instance {instance_id}"
        poll_interval_secs = poll_interval_secs or self.POLLING_INTERVAL_ANALYTICS
        timeout_secs = timeout_secs or self.TIMEOUT

        logger.info(f'Waiting for {state_object} to be in state "{end_state}"...')
        t0 = time.time()
        while time.time() - t0 < timeout_secs:
            time.sleep(poll_interval_secs)

            instance_info = self.rest.get_instance_info(instance_id)
            state = state_func(instance_info)
            logger.info(f"State of {state_object}: {state}")

            if state == end_state:
                logger.info(f'{state_object} has reached state "{end_state}"')
                return
            elif state not in temp_states:
                logger.interrupt(f"Unexpected state for {state_object}: {state}")
                return

        logger.interrupt(
            f"Timed out after {timeout_secs} seconds waiting for {state_object} "
            f'to reach state "{end_state}".'
        )

    def wait_for_columnar_instance_turn_off(
        self,
        instance_id: str,
        poll_interval_secs: Optional[int] = None,
        timeout_secs: Optional[int] = None,
    ):
        self._wait_for_columnar_instance_state(
            instance_id,
            "turned_off",
            ["turning_off"],
            poll_interval_secs=poll_interval_secs,
            timeout_secs=timeout_secs,
        )

    def wait_for_columnar_instance_turn_on(
        self,
        instance_id: str,
        poll_interval_secs: Optional[int] = None,
        timeout_secs: Optional[int] = None,
    ):
        self._wait_for_columnar_instance_state(
            instance_id,
            "healthy",
            ["turned_off", "turning_on"],
            poll_interval_secs=poll_interval_secs,
            timeout_secs=timeout_secs,
        )

    def wait_for_columnar_instance_scale(
        self,
        instance_id: str,
        num_nodes: int,
        poll_interval_secs: Optional[int] = None,
        timeout_secs: Optional[int] = None,
    ):
        # The node count reaches the target as soon as the request is accepted, so also wait for
        # "healthy".
        poll_interval_secs = poll_interval_secs or self.POLLING_INTERVAL_ANALYTICS
        timeout_secs = timeout_secs or self.TIMEOUT

        logger.info(f"Waiting for columnar instance {instance_id} to scale to {num_nodes} nodes...")
        t0 = time.time()
        while time.time() - t0 < timeout_secs:
            time.sleep(poll_interval_secs)

            state = self.rest.get_instance_info(instance_id).get("data", {}).get("state")
            num_current_nodes = len(self.rest.get_instance_nodes(instance_id))
            logger.info(
                f"Columnar instance {instance_id}: state={state}, nodes={num_current_nodes}"
            )

            if state == "healthy" and num_current_nodes == num_nodes:
                logger.info(f"Columnar instance {instance_id} scaled to {num_nodes} nodes")
                return

        logger.interrupt(
            f"Timed out after {timeout_secs} seconds waiting for columnar instance "
            f"{instance_id} to scale to {num_nodes} nodes."
        )

    def wait_for_columnar_remote_link_ready(
        self,
        instance_id: str,
        link_name: str,
        poll_interval_secs: Optional[int] = None,
        timeout_secs: Optional[int] = None,
    ):
        def get_link_state(info: dict) -> Optional[str]:
            links = info.get("data", {}).get("config", {}).get("links", [])
            link = next((link for link in links if link.get("name") == link_name), None)
            if not link:
                logger.interrupt(
                    f'Link "{link_name}" not found for columnar instance {instance_id}.'
                )
            return link.get("status")

        self._wait_for_columnar_instance_state(
            instance_id,
            "ready",
            ["pending"],
            state_func=get_link_state,
            state_object=f'link "{link_name}" on columnar instance {instance_id}',
            poll_interval_secs=poll_interval_secs,
            timeout_secs=timeout_secs,
        )

    def monitor_server_upgrade(self):
        """Monitor CAO deployed server upgrade."""
        self.remote.wait_for_cluster_upgrade()
        logger.info(f"Final version: {self.remote.get_current_server_version()}")

    def wait_for_cluster_backup_complete(self, host: str, backup_id: str) -> int:
        """Wait until a specified backup complete or timeout and return its size."""
        retries = 0
        while True:
            is_complete, backup_data = self._get_cluster_backup(host, backup_id)
            if is_complete:
                return backup_data.get("databaseSize", 0)
            retries += 1
            if retries >= self.MAX_RETRY_RECOVERY:
                # If backup timeout, log all backups for debugging
                backups = self.rest.list_cluster_backups(host)
                logger.warning(f"All backups: {misc.pretty_dict(backups)}")
                raise Exception("Backup timeout")

            time.sleep(self.MONITORING_DELAY)

    def _get_cluster_backup(self, host: str, backup_id: str) -> tuple[bool, dict]:
        backups = self.rest.list_cluster_backups(host)
        if not backups:
            return False, {}

        for backup in backups:
            backup_data = backup.get("data", {})
            if backup_data.get("id") != backup_id:
                continue
            status = backup_data.get("progress", {}).get("status")
            complete = status == "complete"
            if complete:
                logger.info(f"Backup completed: {misc.pretty_dict(backup_data)}")
            else:
                logger.info(f"Backup in progress, status {status}")

            return complete, backup_data
        return False, {}

    def monitor_cluster_snapshot_restore(self, host):
        logger.info("Waiting for snapshot restore to start")

        is_running = True
        is_started = False
        last_progress = 0
        last_progress_time = time.time()
        while is_running or not is_started:
            time.sleep(self.MONITORING_DELAY * 3)  # 15sec delays

            is_running, progress = self.rest.get_job_status(host, job_type="snapshot_restore")
            if not progress:
                # Keep waiting until there is some progress
                continue

            is_started = True
            logger.info(f"Snapshot restore progress: {progress} %")

            if progress == last_progress:
                if time.time() - last_progress_time > self.rebalance_timeout:
                    logger.interrupt("Snapshot restore hung")
            else:
                last_progress = progress
                last_progress_time = time.time()

        logger.info("Snapshot restore completed")

    def wait_for_rebalance_to_complete(self, host: str):
        """Monitor a cluster rebalance operation from start to completion."""
        is_running = True
        is_started = False
        last_progress = 0
        last_progress_time = time.time()

        while is_running or not is_started:
            time.sleep(self.MONITORING_DELAY)

            is_running, progress = self.rest.get_job_status(host, job_type="scale")

            if progress is None:
                continue

            is_started = True
            logger.info(f"Rebalance progress: {progress} %")

            if progress == last_progress:
                if time.time() - last_progress_time > self.rebalance_timeout:
                    logger.interrupt("Rebalance hung")
            else:
                last_progress = progress
                last_progress_time = time.time()

        self.wait_for_cluster_balanced(host, timeout_secs=self.rebalance_timeout)

        logger.info("Rebalance completed")

    def wait_for_capella_cluster_state(
        self,
        host: str,
        target_state: str,
        timeout_secs: Optional[int] = None,
        poll_interval_secs: Optional[int] = None,
    ):
        """Wait until a Capella cluster reaches the specified state.

        This method requires a Capella rest helper (provisioned). It will poll
        the control plane for the cluster state and return when the desired
        state is reached, or interrupt on timeout/failure states.
        """
        timeout_secs = timeout_secs or self.DEFAULT_REBALANCE_JOB_TIMEOUT
        poll_interval_secs = poll_interval_secs or self.MONITORING_DELAY

        cluster_id = self.rest.hostname_to_cluster_id(host)
        logger.info(f"Waiting for cluster {cluster_id} to reach state '{target_state}'")

        t0 = time.time()
        while time.time() - t0 < timeout_secs:
            state = (
                self.rest.dedicated_client.get_cluster_internal(
                    self.rest.tenant_id, self.rest.project_id, cluster_id
                )
                .json()
                .get("data", {})
                .get("status", {})
                .get("state")
            )

            logger.info(f"Cluster state for {cluster_id}: {state}")

            if state == target_state:
                return

            # Known failure states
            if state in ["deployment_failed", "failed", "destroyFailed", "deployFailed"]:
                logger.interrupt(f"Cluster entered failure state: {state}")
                return

            time.sleep(poll_interval_secs)

        logger.interrupt(
            f"Timed out after {timeout_secs} seconds waiting for cluster {cluster_id} to reach "
            f"state '{target_state}'"
        )

    def wait_for_script_execution(
        self,
        host: str,
        execution_id: str,
        timeout_secs: Optional[int] = None,
        poll_interval_secs: Optional[int] = None,
    ) -> dict:
        """Wait for a Capella CP script execution to complete.

        Requires a Capella (provisioned) rest helper.
        """
        timeout_secs = timeout_secs or self.DEFAULT_REBALANCE_JOB_TIMEOUT
        poll_interval_secs = poll_interval_secs or self.MONITORING_DELAY

        cluster_id = self.rest.hostname_to_cluster_id(host)
        logger.info(f"Waiting for script execution {execution_id} on cluster {cluster_id}")

        t0 = time.time()
        retries = 0
        while time.time() - t0 < timeout_secs:
            result = self.rest.get_script_execution(cluster_id, execution_id)
            status = result.get("execution", {}).get("status", "").lower()
            nodes = result.get("nodes", [])

            if retries % 6 == 0:
                logger.info(f"Script execution {execution_id} status: {status}")
            retries += 1

            if status == "success":
                failed_nodes = []
                for node in nodes:
                    exit_code = node.get("exitCode", 0)
                    node_result_summary = (
                        f"Script result on node {node.get('nodeHostname')}: "
                        f"exitCode={exit_code}, stdout={node.get('stdout')}, "
                        f"stderr={node.get('stderr')}, error={node.get('executionError')}"
                    )

                    if exit_code != 0:
                        failed_nodes.append(node)
                        logger.error(node_result_summary)
                    else:
                        logger.info(node_result_summary)

                if failed_nodes:
                    logger.interrupt(
                        f"Script execution {execution_id} reported success but "
                        f"{len(failed_nodes)} node(s) had a non-zero exit code"
                    )

                logger.info(f"Script execution {execution_id} completed successfully")
                return result

            if status in ["failed", "failure", "error", "timeout"]:
                for node in nodes:
                    logger.error(
                        f"Script result on node {node.get('nodeHostname')}: "
                        f"exitCode={node.get('exitCode')}, stdout={node.get('stdout')}, "
                        f"stderr={node.get('stderr')}, error={node.get('executionError')}"
                    )
                logger.interrupt(f"Script execution {execution_id} entered failure state: {status}")
                return result

            time.sleep(poll_interval_secs)

        logger.interrupt(
            f"Timed out after {timeout_secs} seconds waiting for script execution {execution_id}"
        )

    def monitor_backup_and_rebalance(self, host: str, timeout: int):
        # Monitor backup and rebalance when they run at the same time
        backup_complete = False
        rebalance_complete = False
        rebalance_started = False
        last_rebalance_progress = 0
        start_time = time.time()
        rebalance_start_time = time.time()
        logger.info("Monitoring backup and rebalance progress...")
        while not backup_complete or not rebalance_complete:
            time.sleep(self.MONITORING_DELAY)
            if time.time() - start_time > timeout:
                logger.interrupt("Backup and rebalance monitoring timeout reached")
                return

            if not backup_complete:
                status, elapsed_time = self.rest.get_backup_progress(host)
                if status and status != "pending":
                    backup_complete = True
                    logger.info(f"Backup completed in {elapsed_time} seconds")

            if not rebalance_complete:
                is_running, rebalance_progress = self.rest.get_job_status(host, job_type="scale")
                logger.info(f"Rebalance status: {'running' if is_running else 'not running'}")
                if is_running:
                    if rebalance_progress:
                        rebalance_started = True
                        logger.info(f"Rebalance progress: {rebalance_progress} %")
                        if rebalance_progress == last_rebalance_progress:
                            if time.time() - rebalance_start_time > self.rebalance_timeout:
                                logger.interrupt("Rebalance hung, aborting monitoring")
                                return
                        else:
                            last_rebalance_progress = rebalance_progress
                            rebalance_start_time = time.time()
                    else:
                        last_rebalance_progress = rebalance_progress
                        rebalance_start_time = time.time()
                else:
                    is_balanced = self.rest.is_balanced(host)
                    if is_balanced and rebalance_started:
                        rebalance_complete = True
                        logger.info("Rebalance completed and cluster is balanced")

    def wait_for_workflow_status(
        self,
        host: str,
        workflow_id: str,
        status: str = "running",
        max_retries: int = 0,
        poll_interval: float = 0,
    ) -> Optional[dict]:
        logger.info(f"Waiting for workflow {workflow_id} to reach status {status}")
        retries = 0
        max_retries = max_retries or self.MAX_RETRY
        poll_interval = poll_interval or self.MONITORING_DELAY
        # Progress states: deploying, running, pending, destroying
        # Final states: deployFailed, completed, partiallyCompleted, failed, destroyFailed
        acceptable_statuses = {status.lower()}
        if status.lower() == "running":
            # A small workflow can go straight to completed between two polls
            acceptable_statuses.add("completed")
        while True:
            workflow_details = self.rest.get_workflow_details(host, workflow_id)
            workflow_status = (
                workflow_details.get("workflowRuns", [{}])[0].get("status", "").lower()
            )
            if workflow_status in acceptable_statuses:
                return workflow_details

            if workflow_status in ["deployfailed", "failed", "destroyfailed", "partiallycompleted"]:
                raise Exception(
                    f"Workflow {workflow_id} is stuck in {workflow_status}. {workflow_details}"
                )
            retries += 1
            if retries % 60 == 0:
                logger.info(f"Workflow status: {workflow_status}")

            if retries >= max_retries:
                raise Exception(
                    f"Workflow {workflow_id} failed to reach the desired status. {workflow_details}"
                )

            time.sleep(poll_interval)

    def monitor_eventing_dcp_mutation(self, eventing_node: str, items: int):
        logger.info("Monitoring eventing backlog")
        dcp_mutation = 0
        while dcp_mutation != items:
            stats = self.rest.get_eventing_stats(eventing_node)
            for stat in stats:
                backlog = stat.get("events_remaining", {}).get("dcp_backlog", 0)
                dcp_mutation = stat.get("event_processing_stats", {}).get("dcp_mutation", 0)
                logger.info(f"{dcp_mutation=}, {backlog=}")
            time.sleep(self.MONITORING_DELAY * 12)

    def wait_for_ai_gateway_models_health(self, model_status_func: Callable[[], dict]):
        logger.info("Waiting for AI Gateway models to be healthy")
        retries = 0
        models_status = []
        while True:
            models_status = model_status_func()
            if all(model_status.get("status") == "healthy" for model_status in models_status):
                break
            retries += 1
            if retries >= self.MAX_RETRY:
                raise Exception(
                    f"AI Gateway models are not healthy after {retries} retries: {models_status}"
                )
            time.sleep(self.POLLING_INTERVAL)

        logger.info(f"AI Gateway models are healthy: {misc.pretty_dict(models_status)}")

    def wait_for_ai_functions_healthy(self, host: str, deployed_functions: list[str]):
        logger.info(f"Waiting for AI functions to be healthy: {deployed_functions}")
        retries = 0
        while deployed_functions:
            try:
                functions = self.rest.list_ai_functions(host)
                healthy_functions = [
                    f.get("data", {}).get("name")
                    for f in functions
                    if f.get("data", {}).get("functionStatus") == "healthy"
                ]
                if len(healthy_functions) == len(deployed_functions):
                    logger.info(f"All AI functions are healthy: {healthy_functions}")
                    return

                pending_functions = list(set(deployed_functions) - set(healthy_functions))
                if retries % 60 == 0:
                    logger.info(f"AI functions not healthy yet: {pending_functions}")
            except Exception as e:
                logger.error(f"Error while checking AI functions health status: {e}")
            retries += 1
            if retries >= self.MAX_RETRY:
                raise Exception(f"AI functions are not healthy after {retries} retries.")
            time.sleep(self.MONITORING_DELAY)

    def wait_for_fusion_state(
        self,
        host: str,
        target_state: str,
        timeout_secs: Optional[int] = None,
        poll_interval_secs: Optional[int] = None,
    ):
        timeout_secs = timeout_secs or self.DEFAULT_REBALANCE_JOB_TIMEOUT
        poll_interval_secs = poll_interval_secs or self.MONITORING_DELAY

        logger.info(f"Waiting for Fusion state for {host} to be: {target_state}")

        t0 = time.time()
        while time.time() - t0 < timeout_secs:
            try:
                current_state = self.rest.get_fusion_status(host)["state"]
                logger.info(f"Fusion state: {current_state}")
                if current_state == target_state:
                    return
            except Exception as e:
                logger.error(f"Failed to get Fusion state for {host}: {e}")

            time.sleep(poll_interval_secs)

        logger.interrupt(
            f"Timed out after {timeout_secs} seconds waiting for Fusion state for {host} to reach "
            f"'{target_state}'"
        )

    def wait_for_fusion_sync_complete(self, host: str, timeout_secs: int):
        logger.info(f"Waiting for Fusion sync completion for {host}")
        stat_name = "snapshotPendingBytes"

        t0 = time.time()
        while time.time() - t0 < timeout_secs:
            try:
                status = self.rest.get_fusion_status(host)
                nodes = status.get("nodes", {})

                node_summaries = []
                pending_total = 0
                for node, node_data in nodes.items():
                    node_summaries.append(f"{node}:")
                    buckets = node_data.get("buckets", {})
                    for bucket, bucket_data in buckets.items():
                        pending = int(bucket_data.get(stat_name, 0))
                        pending_total += pending
                        node_summaries.append(f"\t{stat_name} ({bucket}): {pending}")

                logger.info(
                    f"Fusion {stat_name} total: {pending_total}\n" + "\n".join(node_summaries)
                )

                if pending_total == 0:
                    logger.info(f"Fusion sync completed for {host}")
                    return
            except Exception as ex:
                logger.warning(f"Fusion status check failed: {ex}")

            time.sleep(self.MONITORING_DELAY * 6)

        logger.interrupt(f"Fusion sync wait timed out after {timeout_secs} seconds")

    @staticmethod
    def _migration_percentage(migrated: int, mounted: int) -> str:
        """Format a migrated/mounted ratio, tolerating a zero denominator."""
        if not mounted:
            return "n/a"
        return f"{(migrated / mounted) * 100:.2f}%"

    def wait_for_fusion_background_migration(self, host: str, timeout_secs: int):
        logger.info(f"Waiting for Fusion background migration to complete for {host}")

        t0 = time.time()
        while time.time() - t0 < timeout_secs:
            try:
                logs_mounted_stats = self.rest.get_fusion_num_logs_mounted(host)
                logs_migrated_stats = self.rest.get_fusion_num_logs_migrated(host)
                stats_per_node = {}

                for raw_stats, stat_name in [
                    (logs_mounted_stats, "mounted"),
                    (logs_migrated_stats, "migrated"),
                ]:
                    for metric in raw_stats["data"]:
                        node = metric["metric"]["nodes"][0].split(":")[0]
                        value = int(metric["values"][-1][-1])
                        node_stats = stats_per_node.setdefault(node, {"mounted": 0, "migrated": 0})
                        node_stats[stat_name] += value

                node_summaries = []
                mounted_total, migrated_total = 0, 0
                for node, node_stats in stats_per_node.items():
                    mounted, migrated = node_stats["mounted"], node_stats["migrated"]
                    mounted_total += mounted
                    migrated_total += migrated
                    node_summaries.append(
                        f"logs migrated ({node}): {migrated} / {mounted} "
                        f"({self._migration_percentage(migrated, mounted)})"
                    )

                logger.info(
                    f"Fusion logs migrated total: {migrated_total} / {mounted_total} "
                    f"({self._migration_percentage(migrated_total, mounted_total)})\n"
                    + "\n".join(node_summaries)
                )

                if (mounted_total - migrated_total) == 0:
                    logger.info(f"Fusion background migration completed for {host}")
                    return
            except Exception as ex:
                logger.warning(f"Failed to get Fusion migration stats: {ex}")

            time.sleep(self.MONITORING_DELAY * 6)

        logger.interrupt(f"Fusion background migration wait timed out after {timeout_secs} seconds")
