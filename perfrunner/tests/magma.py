import copy
import json
import os
import re
import time
from typing import Callable, Optional

from decorator import decorator

from logger import logger
from perfrunner.helpers import local
from perfrunner.helpers.cbmonitor import stats_phase, timeit, with_stats
from perfrunner.helpers.config_files import TimeTrackingFile
from perfrunner.helpers.metrics import Metric
from perfrunner.helpers.misc import pretty_dict, read_json
from perfrunner.helpers.profiler import with_profiles
from perfrunner.helpers.worker import (
    pillowfight_data_load_task,
    pillowfight_task,
    ycsb_data_load_task,
    ycsb_task,
)
from perfrunner.settings import AccessSettings
from perfrunner.tests import PerfTest, TargetIterator
from perfrunner.tests.n1ql import N1QLThroughputTest
from perfrunner.tests.rebalance import RebalanceKVTest
from perfrunner.tests.secondary import (
    InitialandIncrementalSecondaryIndexTest,
    SecondaryIndexingScanTest,
)
from perfrunner.tests.tools import BackupTest, continuous_backup_retention_minutes
from perfrunner.tests.xdcr import UniDirXdcrInitTest
from perfrunner.tests.ycsb import YCSBThroughputTest


@decorator
def with_console_stats(method: Callable, *args, **kwargs):
    """Execute the decorated function to print disk amplification stats and kvstore stats."""
    helper = args[0]
    helper.reset_kv_stats()
    helper.save_stats()
    method(*args, **kwargs)
    helper.print_amplifications(doc_size=helper.test_config.access_settings.size)
    helper.print_kvstore_stats()


class MagmaBenchmarkTest(PerfTest):

    def __init__(self, *args):
        super().__init__(*args)
        self.stats_file = "stats.json"

    def create_command(self, settings):

        cmd = (
            f"/opt/couchbase/bin/priv/magma_bench {settings.data_dir}/{settings.engine} "
            f"--kvstore {settings.num_kvstores} --ndocs {settings.num_docs} "
            f"--batch-size {settings.write_batchsize} --keylen {settings.key_len} "
            f"--vallen {settings.doc_size} "
            f"--nwrites {settings.num_writes} --nreads {settings.num_reads} "
            f"--nreaders {settings.num_readers} --nwriters {settings.num_writers} "
            f"--memquota {settings.memquota} --fs-cache-size {settings.fs_cache_size} "
            "--active-stats "
            f"--engine {settings.engine} --engine-config {settings.engine_config} "
            f"--stats {self.stats_file}"
        )
        return cmd

    def run_and_get_stats(self, cmd: str) -> dict:
        self.remote.run_magma_benchmark(cmd, self.stats_file)
        data = read_json(self.stats_file)
        logger.info(f"\nStats: {pretty_dict(data)}")
        return data

    def load_docs(self):
        settings = self.test_config.magma_benchmark_settings
        settings.num_reads = 0
        settings.num_readers = 0
        cmd = self.create_command(settings=settings)
        cmd += " --benchmark writeSequential --clear-existing"
        stats = self.run_and_get_stats(cmd)
        return \
            stats["writer"]["Throughput"], \
            stats["WriteAmp"], stats["SpaceAmp"]

    def read(self, mem_multiplier, reader_multiplier):
        settings = self.test_config.magma_benchmark_settings
        settings.num_writes = 0
        settings.num_writers = 1
        settings.memquota = int(settings.memquota * mem_multiplier)
        settings.num_readers = int(settings.num_readers * reader_multiplier)
        settings.num_reads = int((settings.num_docs / settings.num_readers)/2)
        settings.write_batchsize = 1
        cmd = self.create_command(settings=settings)
        cmd += " --benchmark readRandom"
        stats = self.run_and_get_stats(cmd)
        return \
            stats["reader"]["Throughput"], \
            stats["ReadIOAmp"], \
            stats["reader"]["Latency"]["p50"], \
            stats["reader"]["Latency"]["p90"], \
            stats["reader"]["Latency"]["p99"], \
            stats["reader"]["Latency"]["p99.9"],

    def update(self):
        settings = self.test_config.magma_benchmark_settings
        settings.num_reads = 0
        settings.num_readers = 0
        settings.num_writes = int(settings.num_docs / settings.num_writers)
        cmd = self.create_command(settings=settings)
        cmd += " --benchmark writeRandom"
        stats = self.run_and_get_stats(cmd)
        return \
            stats["writer"]["Throughput"], \
            stats["WriteAmp"], stats["SpaceAmp"]

    def update_latency(self, num_writes, batch_size, mem_multiplier, num_writers):
        settings = self.test_config.magma_benchmark_settings
        settings.num_reads = 0
        settings.num_readers = 0
        settings.num_writes = num_writes
        settings.num_writers = num_writers
        settings.write_batchsize = batch_size
        settings.memquota = int(settings.memquota * mem_multiplier)
        cmd = self.create_command(settings=settings)
        cmd += " --benchmark writeRandom"
        stats = self.run_and_get_stats(cmd)
        return \
            stats["writer"]["Throughput"], \
            stats["writer"]["Latency"]["p50"], \
            stats["writer"]["Latency"]["p90"], \
            stats["writer"]["Latency"]["p99"], \
            stats["writer"]["Latency"]["p99.9"]

    def delete(self):
        settings = self.test_config.magma_benchmark_settings
        cmd = self.create_command(settings=settings)
        cmd += " --benchmark deleteRandom"
        stats = self.run_and_get_stats(cmd)
        return \
            stats["writer"]["Throughput"], \
            stats["DiskUsed"], \
            stats["writer"]["Latency"]["p99.99"]

    def scan(self):
        settings = self.test_config.magma_benchmark_settings
        settings.num_writes = 0
        settings.num_writers = 1
        settings.num_readers = 1
        settings.write_batchsize = 1
        cmd = self.create_command(settings=settings)
        cmd += " --benchmark scanSequence"
        stats = self.run_and_get_stats(cmd)
        return \
            stats["reader"]["Throughput"]

    def _report_kpi(self, load_metrics, read_metrics_1, read_metrics_2, write_metrics,
                    write_latency_metrics, scan_metrics):
        self.reporter.post(
            *self.metrics.magma_benchmark_metrics(throughput=load_metrics[0],
                                                  precision=0,
                                                  benchmark="Throughput, Load, "
                                                            "1% memory, 128 writers")
        )
        self.reporter.post(
            *self.metrics.magma_benchmark_metrics(throughput=load_metrics[1],
                                                  precision=2,
                                                  benchmark="Writeamp, Load, "
                                                            "1% memory, 128 writers")
        )
        self.reporter.post(
            *self.metrics.magma_benchmark_metrics(throughput=load_metrics[2],
                                                  precision=2,
                                                  benchmark="Spaceamp, Load, "
                                                            "1% memory, 128 writers")
        )
        self.reporter.post(
            *self.metrics.magma_benchmark_metrics(throughput=read_metrics_1[0],
                                                  precision=0,
                                                  benchmark="Throughput, Read random, "
                                                            "1% memory, 8 readers")
        )
        self.reporter.post(
            *self.metrics.magma_benchmark_metrics(throughput=read_metrics_1[1],
                                                  precision=2,
                                                  benchmark="Read IO amp, Read random, "
                                                            "1% memory, 8 readers")
        )
        self.reporter.post(
            *self.metrics.magma_benchmark_metrics(throughput=read_metrics_1[2],
                                                  precision=1,
                                                  benchmark="P50, Read random, "
                                                            "1% memory, 8 readers")
        )
        self.reporter.post(
            *self.metrics.magma_benchmark_metrics(throughput=read_metrics_1[3],
                                                  precision=0,
                                                  benchmark="P90, Read random, "
                                                            "1% memory, 8 readers")
        )
        self.reporter.post(
            *self.metrics.magma_benchmark_metrics(throughput=read_metrics_1[4],
                                                  precision=1,
                                                  benchmark="P99, Read random, "
                                                            "1% memory, 8 readers")
        )
        self.reporter.post(
            *self.metrics.magma_benchmark_metrics(throughput=read_metrics_1[5],
                                                  precision=0,
                                                  benchmark="P999, Read random, "
                                                            "1% memory, 8 readers")
        )
        self.reporter.post(
            *self.metrics.magma_benchmark_metrics(throughput=read_metrics_2[0],
                                                  precision=0,
                                                  benchmark="Throughput, Read random, "
                                                            "4% memory, 256 readers")
        )
        self.reporter.post(
            *self.metrics.magma_benchmark_metrics(throughput=read_metrics_2[1],
                                                  precision=2,
                                                  benchmark="Read IO amp, Read random, "
                                                            "4% memory, 256 readers")
        )
        self.reporter.post(
            *self.metrics.magma_benchmark_metrics(throughput=read_metrics_2[2],
                                                  precision=1,
                                                  benchmark="P50, Read random, "
                                                            "4% memory, 256 readers")
        )
        self.reporter.post(
            *self.metrics.magma_benchmark_metrics(throughput=read_metrics_2[3],
                                                  precision=0,
                                                  benchmark="P90, Read random, "
                                                            "4% memory, 256 readers")
        )
        self.reporter.post(
            *self.metrics.magma_benchmark_metrics(throughput=read_metrics_2[4],
                                                  precision=1,
                                                  benchmark="P99, Read random, "
                                                            "4% memory, 256 readers")
        )
        self.reporter.post(
            *self.metrics.magma_benchmark_metrics(throughput=read_metrics_2[5],
                                                  precision=0,
                                                  benchmark="P999, Read random, "
                                                            "4% memory, 256 readers")
        )
        self.reporter.post(
            *self.metrics.magma_benchmark_metrics(throughput=write_metrics[0],
                                                  precision=0,
                                                  benchmark="Throughput, Write random, "
                                                            "1% memory, 128 writers")
        )
        self.reporter.post(
            *self.metrics.magma_benchmark_metrics(throughput=write_metrics[1],
                                                  precision=2,
                                                  benchmark="Write amp, Write random, "
                                                            "1% memory, 128 writers")
        )
        self.reporter.post(
            *self.metrics.magma_benchmark_metrics(throughput=write_metrics[2],
                                                  precision=2,
                                                  benchmark="Space amp, Write random, "
                                                            "1% memory, 128 writers")
        )
        self.reporter.post(
            *self.metrics.magma_benchmark_metrics(throughput=write_latency_metrics[0],
                                                  precision=0,
                                                  benchmark="Throughput, Write random, "
                                                            "4% memory, 8 writers")
        )
        self.reporter.post(
            *self.metrics.magma_benchmark_metrics(throughput=write_latency_metrics[1],
                                                  precision=1,
                                                  benchmark="P50, Write random, "
                                                            "4% memory, 8 writers")
        )
        self.reporter.post(
            *self.metrics.magma_benchmark_metrics(throughput=write_latency_metrics[2],
                                                  precision=0,
                                                  benchmark="P90, Write random, "
                                                            "4% memory, 8 writers")
        )
        self.reporter.post(
            *self.metrics.magma_benchmark_metrics(throughput=write_latency_metrics[3],
                                                  precision=1,
                                                  benchmark="P99, Write random, "
                                                            "4% memory, 8 writers")
        )
        self.reporter.post(
            *self.metrics.magma_benchmark_metrics(throughput=write_latency_metrics[4],
                                                  precision=0,
                                                  benchmark="P999, Write random, "
                                                            "4% memory, 8 writers")
        )
        self.reporter.post(
            *self.metrics.magma_benchmark_metrics(throughput=scan_metrics,
                                                  precision=0,
                                                  benchmark="Throughput, Scan, "
                                                            "1% memory, 1 reader")
        )

    def run(self):
        self.remote.stop_server()

        load_metrics = self.load_docs()
        read_metrics_1 = self.read(1, 1)
        read_metrics_2 = self.read(4, 32)

        logger.info("start overwrite")
        self.update()

        write_metrics = self.update()
        write_latency_metrics = self.update_latency(1000000, 1, 4, 8)
        scan_metrics = self.scan()

        self.report_kpi(load_metrics, read_metrics_1, read_metrics_2, write_metrics,
                        write_latency_metrics, scan_metrics)


class KVTest(PerfTest):
    COLLECTORS = {'disk': True, 'latency': True, 'net': True, 'kvstore': True,
                  'vmstat': True, 'cbstats_memory': True, 'cbstats_all': True}
    CB_STATS_PORT = 11209

    def __init__(self, *args):
        super().__init__(*args)
        self.disk_stats = {}
        self.memcached_stats = {}
        self.disk_ops = {}
        self.iterator = TargetIterator(self.cluster_spec, self.test_config,
                                       self.test_config.load_settings.key_prefix)

    def print_kvstore_stats(self):
        try:
            uname, pwd = self.cluster_spec.rest_credentials
            stdout, returncode = local.run_cbstats("kvstore", self.master_node, self.CB_STATS_PORT,
                                                   uname, pwd, self.test_config.buckets[0])
            if returncode != 0:
                logger.warning(
                    f"KVTest failed to get kvstore stats from server: {self.master_node}"
                )
                return

            data = json.loads(stdout)
            stats = {}
            for key, value in data.items():
                if key.startswith(("rw_0:", "rw_1:", "rw_2:", "rw_3:")):
                    if key.endswith(":magma"):
                        # The :magma stats are an escaped JSON string, so we need to parse it again
                        value = json.loads(value)
                    stats[key] = value

            logger.info(f"kvstore stats for first 4 shards: {pretty_dict(stats)}")
        except Exception:
            pass

    def get_disk_stats(self):
        stats = {}
        for server in self.cluster_spec.servers_by_role("kv"):
            result = self.remote.get_disk_stats(server=server)
            device = self.remote.get_device(server=server)
            sector_size = int(self.remote.get_device_sector_size(server=server, device=device))
            logger.info(result)
            logger.info("Device:" + device)
            device = device.split("/")[-1]

            for device_data in result.split("\n"):
                if device == device_data.split()[2]:
                    values = device_data.split()
                    stats[server] = {}
                    stats[server]["nr"] = int(values[3])
                    stats[server]["nrb"] = int(values[5]) * sector_size
                    stats[server]["nw"] = int(values[7])
                    stats[server]["nwb"] = int(values[9]) * sector_size
                    break
            else:
                logger.info(f"Failed to get disk stats for {server}")
        return stats

    def get_memcached_stats(self):
        stats = {}
        for server in self.rest.get_active_nodes_by_role(self.master_node, "kv"):
            stats[server] = {}
            temp_stats = {}
            cmd_op = self.remote.get_memcached_io_stats(server=server)
            for line in cmd_op.split("\n"):
                values = line.split(":")
                temp_stats[values[0]] = int(values[1].strip())
            stats[server]["nw"] = temp_stats["syscw"]
            stats[server]["nwb"] = temp_stats["wchar"]
            stats[server]["nr"] = temp_stats["syscr"]
            stats[server]["nrb"] = temp_stats["rchar"]

        return stats

    def save_stats(self):
        self.disk_stats = self.get_disk_stats()
        self.disk_ops = self._measure_disk_ops()
        self.memcached_stats = self.get_memcached_stats()

    def _print_amplifications(self, old_stats, now_stats, now_ops, doc_size, stat_type):
        ampl_stats = {}
        for server in self.rest.get_active_nodes_by_role(self.master_node, "kv"):
            if (server not in now_stats.keys()) or (server not in old_stats.keys()):
                logger.info(f"{stat_type} stats for {server} not found!")
                continue
            get_ops = now_ops[server]["get_ops"] - self.disk_ops[server]["get_ops"]
            set_ops = now_ops[server]["set_ops"] - self.disk_ops[server]["set_ops"]
            if set_ops:
                ampl_stats["write_amp"] = \
                    (now_stats[server]["nwb"] - old_stats[server]["nwb"]) / \
                    (set_ops * doc_size)
                ampl_stats["write_io_per_set"] = \
                    (now_stats[server]["nw"] - old_stats[server]["nw"]) / set_ops
                ampl_stats["read_bytes_per_set"] = \
                    (now_stats[server]["nrb"] - old_stats[server]["nrb"]) / set_ops
                ampl_stats["read_io_per_set"] = \
                    (now_stats[server]["nr"] - old_stats[server]["nr"]) / set_ops
            if get_ops:
                ampl_stats["read_amp"] = \
                    (now_stats[server]["nr"] - old_stats[server]["nr"]) / get_ops
                ampl_stats["read_bytes_per_get"] = \
                    (now_stats[server]["nrb"] - old_stats[server]["nrb"]) / get_ops

            logger.info(f"{stat_type} Amplification stats for {server}: {pretty_dict(ampl_stats)}")
            logger.info("Note: read_bytes_per_set and read_io_per_set are "
                        "valid for set only workload.")

    def print_amplifications(self, doc_size: int):
        now_ops = self._measure_disk_ops()
        logger.info(f"Saved ops: {pretty_dict(self.disk_ops)}\nCurrent ops: {pretty_dict(now_ops)}")

        now_disk_stats = self.get_disk_stats()
        logger.info(
            f"Saved disk stats: {pretty_dict(self.disk_stats)}\n"
            f"Current disk stats: {pretty_dict(now_disk_stats)}"
        )

        self._print_amplifications(old_stats=self.disk_stats, now_stats=now_disk_stats,
                                   now_ops=now_ops, doc_size=doc_size, stat_type="Actual")

        now_memcached_ops = self.get_memcached_stats()
        logger.info(
            f"Saved memcached stats: {pretty_dict(self.memcached_stats)}\n"
            f"Current memcached stats: {pretty_dict(now_memcached_ops)}"
        )

        self._print_amplifications(old_stats=self.memcached_stats, now_stats=now_memcached_ops,
                                   now_ops=now_ops, doc_size=doc_size, stat_type="Virtual")

    def wait_for_fragmentation(self):
        for master in self.cluster_spec.masters:
            for bucket in self.test_config.buckets:
                self.monitor.wait_for_fragmentation_stable(master, bucket)
        logger.info("sleep for 300 seconds")
        time.sleep(300)

    def warmup_after_copy(self):
        for master in self.cluster_spec.masters:
            for bucket in self.test_config.buckets:
                self.monitor.monitor_warmup(self.memcached, master, bucket)

    def rebalance_after_copy(self):
        for (_, servers), initial_nodes \
                in zip(self.cluster_spec.clusters, self.test_config.cluster.initial_nodes):
            master = servers[0]
            known_nodes = servers[:initial_nodes]
            ejected_nodes = []
            self.rest.rebalance(master, known_nodes, ejected_nodes)
            self.monitor.monitor_rebalance(master)

        for master in self.cluster_spec.masters:
            self.monitor.monitor_node_health(master)

    def copy_data_from_backup(self):
        self.remote.stop_server()
        time.sleep(30)
        self.remote.remove_data()
        self.remote.copy_backup(self.test_config.backup_settings.backup_directory)
        self.remote.start_server()
        time.sleep(30)
        self.warmup_after_copy()
        self.rebalance_after_copy()

    @with_console_stats
    @with_stats
    def access(self, *args):
        super().access(*args)

    @with_stats
    def extra_access(self, access_settings):
        logger.info("Starting first access phase")
        PerfTest.access(self, settings=access_settings)

    def run_extra_access(self):
        pass

    @with_stats
    def custom_load(self, *args):
        super().load(*args)

    @with_console_stats
    def load(self, *args):
        self.COLLECTORS["latency"] = False
        self.custom_load()
        self.wait_for_persistence()
        self.COLLECTORS["latency"] = True

    def access_background_key_prefix(self, target_iterator):
        PerfTest.access_bg(self, target_iterator=target_iterator)

    def hot_load_key_prefix(self, target_iterator):
        PerfTest.hot_load(self, target_iterator=target_iterator)

    @with_console_stats
    @with_stats
    def access_key_prefix(self, target_iterator):
        PerfTest.access(self, target_iterator=target_iterator)

    def warmup_access_phase(self):
        access_settings = self.test_config.access_settings
        access_settings.time = 300
        access_settings.creates = 0
        self.COLLECTORS["latency"] = False
        logger.info("Starting warmup access phase")
        if self.test_config.load_settings.use_backup:
            PerfTest.access(self, settings=access_settings, target_iterator=self.iterator)
        else:
            PerfTest.access(self, settings=access_settings)
        self.wait_for_persistence()
        self.COLLECTORS["latency"] = True
        self.reset_kv_stats()

    def run(self):
        if self.test_config.load_settings.use_backup:
            self.copy_data_from_backup()
            self.hot_load_key_prefix(target_iterator=self.iterator)
            self.reset_kv_stats()
            self.warmup_access_phase()
            self.access_key_prefix(target_iterator=self.iterator)
        else:
            self.load()
            if self.test_config.extra_access_settings.run_extra_access:
                self.run_extra_access()
                self.wait_for_persistence()
                self.wait_for_fragmentation()
            self.hot_load()
            self.reset_kv_stats()
            self.warmup_access_phase()
            self.access()

        self.report_kpi()


class StabilityBootstrap(KVTest):
    @with_console_stats
    def run_extra_access(self):
        self.COLLECTORS["latency"] = False
        self.extra_access(access_settings=self.test_config.extra_access_settings)
        self.COLLECTORS["latency"] = True


class CDCTest(StabilityBootstrap):

    def __init__(self, *args):
        super().__init__(*args)
        self.COLLECTORS.update({'kv_dedup': True, 'iostat': True})

    def set_latency_metric_order_by(self, metric_info: dict[str, str]) -> dict[str, str]:
        percentile = metric_info.get('percentile')
        operation = metric_info.get('operation')
        if percentile is not None and operation is not None:
            metric_info['orderBy'] = 'p{}_{}_{}_{}'.format(
                str(percentile).replace('.', '').ljust(3, '0'),
                operation,
                metric_info['statGroup'],
                metric_info['orderBy']
            )

        return metric_info

    @with_console_stats
    def load(self):
        self.custom_load()
        self.wait_for_persistence()

    def warmup_access_phase(self):
        # This warmup phase is specifically to fill up the disk history
        warmup_access_settings = self.test_config.access_settings
        mixed_warmup_access_settings = self.test_config.mixed_access_settings

        if (time := self.test_config.bucket.history_seconds) > 0:
            warmup_access_settings.time = time
            warmup_access_settings.creates = 0

            for settings in mixed_warmup_access_settings:
                settings.time = time
                settings.creates = 0

            logger.info('Starting warmup access phase')
            if self.test_config.load_settings.use_backup:
                PerfTest.access(self, settings=warmup_access_settings,
                                mixed_settings=mixed_warmup_access_settings,
                                target_iterator=self.iterator)
            else:
                PerfTest.access(self, settings=warmup_access_settings,
                                mixed_settings=mixed_warmup_access_settings)
            self.reset_kv_stats()
        else:
            logger.info('Skipping warmup access phase as history retention time is not set')


class ThroughputDGMMagmaTest(StabilityBootstrap):
    def _apply_pitr_phase(self):
        """Enable continuous backup for the `backup` phase.

        Change history, which the `cdc` phase measures, comes with the bucket's
        [bucket] history_seconds, so there is nothing more to switch on for it.
        """
        guardrail = self.test_config.pitr_guardrail_settings
        if guardrail.phase != "backup":
            return

        backup = self.test_config.backup_settings
        bucket = self.test_config.buckets[0]

        local.cleanup(backup.continuous_backup_location)
        for server in self.cluster_spec.servers:
            self.remote.change_owner(server, backup.continuous_backup_location)

        logger.info(f"Enabling continuous backup of {bucket}: {backup.continuous_backup_location}")
        self.rest.configure_continuous_backup(
            host=self.master_node,
            bucket=bucket,
            enable="true",
            backup_location=backup.continuous_backup_location,
            backup_interval=backup.continuous_backup_interval,
            retention_minutes=continuous_backup_retention_minutes(
                self.test_config.bucket.history_seconds
            ),
        )
        time.sleep(guardrail.backup_stabilization_secs)

    def _report_kpi(self):
        for metric in self.metrics.avg_ops():
            self.reporter.post(*metric)

    def warmup_access_phase(self):
        super().warmup_access_phase()
        self._apply_pitr_phase()

    def run(self):
        location = self.test_config.backup_settings.continuous_backup_location
        if self.test_config.pitr_guardrail_settings.phase == "backup" and not os.path.ismount(
            location
        ):
            raise RuntimeError(f"{location} is not a mount of the shared backup location")
        super().run()


class ThroughputCDCTest(CDCTest, ThroughputDGMMagmaTest):

    pass


class LoadThroughputDGMMagmaTest(ThroughputDGMMagmaTest):

    def run(self):
        self.load()
        self.report_kpi()


class ReadLatencyDGMTest(StabilityBootstrap):

    def _report_kpi(self):
        percentiles = self.test_config.access_settings.latency_percentiles
        for metric in self.metrics.percentile_kv_latency(operation="get", percentiles=percentiles):
            self.reporter.post(*metric)


class MixedLatencyDGMTest(StabilityBootstrap):

    def _report_kpi(self):
        percentiles = self.test_config.access_settings.latency_percentiles
        for operation in ("get", "set", "durable_set"):
            for metric in self.metrics.percentile_kv_latency(
                operation=operation, percentiles=percentiles
            ):
                self.reporter.post(*metric)


class WriteLatencyDGMTest(StabilityBootstrap):

    def _report_kpi(self):
        percentiles = self.test_config.access_settings.latency_percentiles
        for operation in ("set", "durable_set"):
            for metric in self.metrics.percentile_kv_latency(
                operation=operation, percentiles=percentiles
            ):
                self.reporter.post(*metric)


class MixedLatencyCDCTest(CDCTest):

    def _report_kpi(self):
        percentiles = self.test_config.access_settings.latency_percentiles
        for operation in ("get", "set", "durable_set"):
            for metric in self.metrics.percentile_kv_latency(
                operation=operation, percentiles=percentiles
            ):
                _, _, metric_info = metric
                metric_info = self.set_latency_metric_order_by(metric_info)
                self.reporter.post(*metric)


class WriteLatencyCDCTest(CDCTest):

    def _report_kpi(self):
        percentiles = self.test_config.access_settings.latency_percentiles
        for operation in ("set", "durable_set"):
            for metric in self.metrics.percentile_kv_latency(
                operation=operation, percentiles=percentiles
            ):
                _, _, metric_info = metric
                metric_info = self.set_latency_metric_order_by(metric_info)
                self.reporter.post(*metric)


class CompactionMagmaTest(StabilityBootstrap):

    @with_stats
    @timeit
    def compact(self):
        self.compact_bucket()

    def _report_kpi(self, time_elapsed):
        self.reporter.post(
            *self.metrics.elapsed_time(time_elapsed)
        )

    def run(self):
        if self.test_config.load_settings.use_backup:
            self.copy_data_from_backup()
            self.hot_load_key_prefix(target_iterator=self.iterator)
            self.reset_kv_stats()
            self.access_background_key_prefix(target_iterator=self.iterator)
        else:
            self.load()
            if self.test_config.extra_access_settings.run_extra_access:
                self.run_extra_access()
                self.wait_for_persistence()
                self.wait_for_fragmentation()
            self.hot_load()
            self.reset_kv_stats()
            self.access_bg()

        time_elapsed = self.compact()

        self.report_kpi(time_elapsed)


class CompressionMagmaTest(CompactionMagmaTest):

    def _report_kpi(self):
        total_size = 0
        for bucket in self.test_config.buckets:
            bucket_stats = self.rest.get_bucket_stats(self.master_node, bucket)
            disk_size = bucket_stats['op']['samples'].get("couch_docs_actual_disk_size")[-1]
            total_size += disk_size

        self.reporter.post(
            *self.metrics.disk_size(total_size)
        )

    def run(self):
        self.load()

        self.reset_kv_stats()

        self.compact()

        self.report_kpi()


class DiskSizeReductionMagmaTest(CompressionMagmaTest):

    def _report_kpi(self):
        total_disk_size = 0
        for bucket in self.test_config.buckets:
            bucket_stats = self.rest.get_bucket_stats(self.master_node, bucket)
            disk_size = bucket_stats['op']['samples'].get("couch_docs_actual_disk_size")[-1]
            total_disk_size += disk_size

        number_items = self.test_config.load_settings.items
        doc_size = self.test_config.load_settings.size
        number_copies = self.test_config.bucket.replica_number + 1
        raw_data_size = number_items * doc_size * number_copies

        self.reporter.post(
            *self.metrics.disk_size_reduction(total_disk_size, raw_data_size)
        )


class SingleNodeThroughputDGMMagmaTest(ThroughputDGMMagmaTest):

    def restart(self):
        self.remote.stop_server()
        self.remote.drop_caches()
        self.remote.start_server()
        for master in self.cluster_spec.masters:
            for bucket in self.test_config.buckets:
                self.monitor.monitor_warmup(self.memcached, master, bucket)

    def run(self):
        if self.test_config.load_settings.use_backup:
            self.copy_data_from_backup()
        else:
            self.load()
            if self.test_config.extra_access_settings.run_extra_access:
                self.run_extra_access()
                self.wait_for_persistence()
                logger.info("sleep for 300 seconds")
                time.sleep(300)

        self.COLLECTORS["kvstore"] = False
        self.COLLECTORS["disk"] = False
        self.COLLECTORS["latency"] = False
        self.COLLECTORS["vmstat"] = False
        self.restart()
        self.COLLECTORS["kvstore"] = True
        self.COLLECTORS["disk"] = True
        self.COLLECTORS["latency"] = True
        self.COLLECTORS["vmstat"] = True

        local.cbepctl(
            master_node=self.master_node,
            cluster_spec=self.cluster_spec,
            bucket=self.test_config.buckets[0],
            option="mem_low_wat",
            value=self.test_config.load_settings.mem_low_wat
        )

        local.cbepctl(
            master_node=self.master_node,
            cluster_spec=self.cluster_spec,
            bucket=self.test_config.buckets[0],
            option="mem_high_wat",
            value=self.test_config.load_settings.mem_high_wat
        )

        if self.test_config.load_settings.use_backup:
            self.hot_load_key_prefix(target_iterator=self.iterator)
            self.reset_kv_stats()
            self.access_key_prefix(target_iterator=self.iterator)
        else:
            self.hot_load()
            self.reset_kv_stats()
            self.access()

        self.report_kpi()


class SingleNodeMixedLatencyDGMTest(SingleNodeThroughputDGMMagmaTest):

    def _report_kpi(self):
        for operation in ('get', 'set', 'durable_set'):
            for metric in self.metrics.percentile_kv_latency(operation=operation):
                self.reporter.post(*metric)

    def run(self):
        if self.test_config.load_settings.use_backup:
            self.copy_data_from_backup()
        else:
            self.load()
            if self.test_config.extra_access_settings.run_extra_access:
                self.run_extra_access()
                self.wait_for_persistence()
                logger.info("sleep for 300 seconds")
                time.sleep(300)

        self.COLLECTORS["kvstore"] = False
        self.COLLECTORS["disk"] = False
        self.COLLECTORS["latency"] = False
        self.COLLECTORS["vmstat"] = False
        self.restart()
        self.COLLECTORS["kvstore"] = True
        self.COLLECTORS["disk"] = True
        self.COLLECTORS["latency"] = True
        self.COLLECTORS["vmstat"] = True

        if self.test_config.load_settings.use_backup:
            self.hot_load_key_prefix(target_iterator=self.iterator)
            self.reset_kv_stats()
            self.access_key_prefix(target_iterator=self.iterator)
        else:
            self.hot_load()
            self.reset_kv_stats()
            self.access()

        self.report_kpi()


class EnhancedDurabilityLatencyDGMTest(StabilityBootstrap):

    def _report_kpi(self):
        for operation in ("set", "durable_set"):
            for metric in self.metrics.percentile_kv_latency(
                operation=operation, percentiles=[50.0, 99.9]
            ):
                self.reporter.post(*metric)


class PillowFightDGMTest(StabilityBootstrap):

    """Use cbc-pillowfight from libcouchbase to drive cluster."""

    ALL_BUCKETS = True

    def load(self, *args):
        PerfTest.load(self, task=pillowfight_data_load_task)

    @with_stats
    def access(self, *args):
        self.download_certificate()

        PerfTest.access(self, task=pillowfight_task)

    @with_stats
    def run_extra_access(self):
        logger.info("Starting first access phase")
        PerfTest.access(self, settings=self.test_config.extra_access_settings,
                        task=pillowfight_task)

    def _report_kpi(self, *args):
        for metric in self.metrics.max_ops():
            self.reporter.post(*metric)

    def run(self):
        self.load()
        self.wait_for_persistence()

        if self.test_config.users.num_users_per_bucket > 0:
            self.cluster.add_extra_rbac_users(self.test_config.users.num_users_per_bucket)

        if self.test_config.extra_access_settings.run_extra_access:
            self.run_extra_access()
            self.wait_for_persistence()
            self.wait_for_fragmentation()

        self.reset_kv_stats()

        if self.test_config.access_settings.user_mod_workers:
            access_settings = copy.deepcopy(self.test_config.access_settings)
            access_settings.workers = 0
            access_settings.n1ql_workers = 0
            access_settings.query_workers = 0
            self.access_bg(settings=access_settings)

        self.access()

        self.report_kpi()


class PillowFightSweepTest(PillowFightDGMTest):
    """Load once, then run a warmup and a measured access phase per value of one access setting.

    Setup loads, rewrites the data `[load] overwrite_passes` times and waits for fragmentation.
    KPIs (and mctimings latencies, if collected) are tagged with the sweep value:
    """

    SWEEP_PARAMETERS = {
        "working_set": (float, "{}% working set"),
        "workers": (int, "{} threads"),
        "throughput": (float, "{} ops/sec target"),
    }

    def __init__(self, *args):
        super().__init__(*args)
        self.sweep_settings = self.test_config.sweep_settings
        if self.sweep_settings.parameter not in self.SWEEP_PARAMETERS:
            raise ValueError(
                f"[sweep] parameter must be one of {sorted(self.SWEEP_PARAMETERS)}, "
                f"got {self.sweep_settings.parameter!r}"
            )
        if not self.sweep_settings.values:
            raise ValueError("[sweep] values must list at least one value")
        self.sweep_value: Optional[str] = None
        self.sweep_index = 0
        # (value, {"mean" | percentile: ops/sec}, {op: {percentile: ms}}) per iteration
        self.sweep_results: list[tuple[str, dict, dict]] = []

    def sweep_access_settings(self, value: str) -> AccessSettings:
        settings = self.test_config.access_settings
        parse, _ = self.SWEEP_PARAMETERS[self.sweep_settings.parameter]
        setattr(settings, self.sweep_settings.parameter, parse(value))
        return settings

    def run_access(self, settings: AccessSettings):
        PerfTest.access(self, task=pillowfight_task, settings=settings)

    def warmup(self, value: str):
        settings = self.sweep_access_settings(value)
        settings.time = self.sweep_settings.warmup_time
        logger.info(f"Warming up for {settings.time}s")
        self.run_access(settings)

    @with_profiles
    def access(self, settings: AccessSettings):
        # Prometheus KPIs are read by phase name, so give each iteration its own
        with stats_phase(self, f"access_{self.sweep_label}"):
            self.run_access(settings)

    @property
    def sweep_label(self) -> str:
        """Tag for the current iteration's metric ids and files, e.g. working_set_25."""
        return re.sub(r"\W", "", f"{self.sweep_settings.parameter}_{self.sweep_value}")

    def tag_metric(self, metric: Metric) -> Metric:
        value, snapshots, metric_info = metric
        _, description = self.SWEEP_PARAMETERS[self.sweep_settings.parameter]
        metric_info = dict(
            metric_info,
            id=f"{metric_info['id']}_{self.sweep_label}",
            title=f"{metric_info['title']} ({description.format(self.sweep_value)})",
            orderBy=f"{metric_info.get('orderBy') or ''}{self.sweep_index:02d}",
        )
        return value, snapshots, metric_info

    def report_throughput(self) -> dict:
        if not self.test_config.stats_settings.enabled:
            return {}

        throughput = {}
        mean, snapshots, metric_info = self.metrics.avg_ops()[0]
        if not metric_info['title'].startswith("Average"):
            metric_info = dict(metric_info, title=f"Average {metric_info['title']}")
        self.reporter.post(*self.tag_metric((mean, snapshots, metric_info)))
        throughput["mean"] = mean

        percentiles = self.test_config.access_settings.throughput_percentiles
        for metric in self.metrics.max_ops(percentiles=percentiles):
            self.reporter.post(*self.tag_metric(metric))
            _, _, metric_info = metric
            if not metric_info['statGroup']:
                throughput[metric_info['percentile']] = metric[0]
        return throughput

    def post_mctimings_latencies(self, metric_fn, operations: Optional[list[str]] = None):
        pass

    def report_latencies(self) -> dict[str, dict[float, float]]:
        if not self.test_config.stats_settings.collect_mctimings:
            return {}
        if not local.cb_tools_available():
            logger.warning("Couchbase tools are unavailable; skipping mctimings latencies")
            return {}

        mctimings_data = self.collect_and_log_mctimings(
            output_file=f"mctimings_histogram_{self.sweep_label}.log"
        )
        percentiles = self.test_config.access_settings.latency_percentiles
        latencies = {}
        rows = self.metrics.get_mctimings_latency_histogram(
            mctimings_data, latency_percentiles=percentiles
        )
        for op, label, latency_ms in rows:
            if label == "avg":
                continue
            latencies.setdefault(op, []).append(latency_ms)
            metric = self.metrics.mctimings_latency(f"mctimings {label} {op}", latency_ms)
            self.reporter.post(*self.tag_metric(metric))
        return {op: dict(zip(percentiles, values)) for op, values in latencies.items()}

    def log_sweep_summary(self):
        parameter = self.sweep_settings.parameter
        throughput_percentiles = self.test_config.access_settings.throughput_percentiles
        latency_percentiles = self.test_config.access_settings.latency_percentiles

        throughput_columns = ["mean"] + throughput_percentiles
        header = [parameter, "mean ops/sec"] + \
            [f"P{p:g} ops/sec" for p in throughput_percentiles] + ["op"] + \
            [f"P{p:g} (ms)" for p in latency_percentiles]
        table = [header]
        for value, throughput, latencies in self.sweep_results:
            ops = [str(throughput.get(column, "n/a")) for column in throughput_columns]
            for op, by_percentile in sorted(latencies.items()) or [("n/a", {})]:
                table.append([value] + ops + [op] + [
                    f"{by_percentile[p]:.3f}" if p in by_percentile else "n/a"
                    for p in latency_percentiles
                ])

        widths = [max(len(row[i]) for row in table) for i in range(len(header))]
        lines = ["  ".join(cell.rjust(width) for cell, width in zip(row, widths))
                 for row in table]
        lines.insert(1, "  ".join("-" * width for width in widths))
        logger.info(
            "Sweep summary (latencies are server-side KV times from mctimings):\n"
            + "\n".join(lines)
        )

    def log_num_items(self):
        bucket_replica = self.test_config.bucket.replica_number
        expected = self.test_config.load_settings.items * (1 + bucket_replica)
        for target in self.target_iterator:
            num_items = self.monitor.get_num_items(target.node, target.bucket, bucket_replica)
            if num_items == expected:
                logger.info(f"{target.bucket} holds all {expected:,} items (including replicas)")
            else:
                logger.warning(
                    f"{target.bucket} holds {num_items:,} of {expected:,} items (including "
                    f"replicas), {expected - num_items:,} short"
                )

    def setup(self):
        self.download_certificate()

        self.load()
        self.wait_for_persistence()

        # Each pass rewrites every key, filling in any an earlier pass dropped
        overwrite_passes = self.test_config.load_settings.overwrite_passes
        for overwrite_pass in range(overwrite_passes):
            logger.info(f"Overwrite pass {overwrite_pass + 1}/{overwrite_passes}")
            self.load()
            self.wait_for_persistence()

        if overwrite_passes:
            self.wait_for_fragmentation()

        self.log_num_items()

    def run_sweep(self):
        values = self.sweep_settings.values
        for index, value in enumerate(values):
            if index:
                logger.info(f"Sleeping {self.sweep_settings.cooldown}s before the next iteration")
                time.sleep(self.sweep_settings.cooldown)

            logger.info(
                f"Sweep iteration {index + 1}/{len(values)}: "
                f"{self.sweep_settings.parameter} = {value}"
            )
            if self.sweep_settings.warmup_time:
                self.warmup(value)

            self.sweep_value, self.sweep_index = value, index
            try:
                self.access(self.sweep_access_settings(value))
                throughput = self.report_throughput()
                # Append first, so the summary keeps the throughput if latencies fail
                latencies = {}
                self.sweep_results.append((value, throughput, latencies))
                latencies.update(self.report_latencies())
            finally:
                self.sweep_value = None

    def run(self):
        self.setup()
        try:
            self.run_sweep()
        finally:
            self.log_sweep_summary()


class PillowFightCDCTest(CDCTest, PillowFightDGMTest):

    @with_stats
    def warmup_access_phase(self):
        # This warmup phase is specifically to fill up the disk history
        warmup_access_settings = self.test_config.access_settings
        if (time := self.test_config.bucket.history_seconds) > 0:
            warmup_access_settings.time = time
            warmup_access_settings.creates = 0
            logger.info('Starting warmup access phase')
            PerfTest.access(self, settings=warmup_access_settings, task=pillowfight_task)
            self.wait_for_persistence()
            self.reset_kv_stats()
        else:
            logger.info('Skipping warmup access phase as history retention time not set')

    @with_stats
    def load(self):
        PerfTest.load(self, task=pillowfight_data_load_task)

    def run(self):
        self.load()
        if self.test_config.extra_access_settings.run_extra_access:
            self.run_extra_access()
            self.wait_for_persistence()
            self.wait_for_fragmentation()

        self.reset_kv_stats()
        self.warmup_access_phase()
        self.access()

        self.report_kpi()


class WarmupDGMTest(StabilityBootstrap):

    @with_stats
    def warmup(self):
        self.remote.stop_server()
        self.remote.drop_caches()

        return self._warmup()

    @timeit
    def _warmup(self):
        self.remote.start_server()
        for master in self.cluster_spec.masters:
            for bucket in self.test_config.buckets:
                self.monitor.monitor_warmup(self.memcached, master, bucket)

    def _report_kpi(self, time_elapsed):
        self.reporter.post(
            *self.metrics.elapsed_time(time_elapsed)
        )

    def run(self):
        if self.test_config.load_settings.use_backup:
            self.copy_data_from_backup()
            self.hot_load_key_prefix(target_iterator=self.iterator)
            self.reset_kv_stats()
            self.access_key_prefix(target_iterator=self.iterator)
        else:
            self.load()
            if self.test_config.extra_access_settings.run_extra_access:
                self.run_extra_access()
                self.wait_for_persistence()
                self.wait_for_fragmentation()
            self.reset_kv_stats()
            self.access()
            self.wait_for_persistence()

        self.COLLECTORS["kvstore"] = False
        self.COLLECTORS["disk"] = False
        self.COLLECTORS["latency"] = False
        self.COLLECTORS["vmstat"] = False
        time_elapsed = self.warmup()

        self.report_kpi(time_elapsed)


class YCSBThroughputHIDDTest(YCSBThroughputTest, KVTest):

    COLLECTORS = {'disk': True, 'net': True, 'kvstore': True, 'vmstat': True,
                  'cbstats_memory': True, 'cbstats_all': True}

    def __init__(self, *args):
        KVTest.__init__(self, *args)

    @with_stats
    def custom_load(self):
        if not self.cluster_spec.capella_infrastructure:
            KVTest.save_stats(self)
        YCSBThroughputTest.load(self)
        self.wait_for_persistence()
        self.check_num_items()
        if not self.cluster_spec.capella_infrastructure:
            self.print_amplifications(doc_size=self.test_config.access_settings.size)
            KVTest.print_kvstore_stats(self)

    @with_stats
    def run_extra_access(self):
        self.reset_kv_stats()
        KVTest.save_stats(self)
        self.build_ycsb(self.test_config.extra_access_settings.ycsb_client)
        logger.info("Starting first access phase")
        PerfTest.access(self, task=ycsb_task, settings=self.test_config.extra_access_settings)
        self.print_amplifications(doc_size=self.test_config.extra_access_settings.size)
        KVTest.print_kvstore_stats(self)

    def run(self):
        self.download_ycsb()

        if self.test_config.load_settings.use_backup:
            self.copy_data_from_backup()
        else:
            self.custom_load()
            if self.test_config.extra_access_settings.run_extra_access:
                self.run_extra_access()
                self.wait_for_persistence()
                self.wait_for_fragmentation()

        self.reset_kv_stats()
        access_settings = self.test_config.access_settings
        access_settings.time = 300
        access_settings.target = 0
        logger.info("Starting warmup access phase")
        self.build_ycsb(access_settings.ycsb_client)
        PerfTest.access(self, task=ycsb_task, settings=access_settings)
        self.wait_for_persistence()

        self.reset_kv_stats()
        KVTest.save_stats(self)
        if self.test_config.access_settings.cbcollect:
            YCSBThroughputTest.access_bg(self)
            self.collect_cb()
        else:
            YCSBThroughputTest.access(self)

        self.print_amplifications(doc_size=self.test_config.access_settings.size)
        KVTest.print_kvstore_stats(self)

        self.report_kpi()


class YCSBLoadThroughputHIDDTest(YCSBThroughputHIDDTest):

    def _report_kpi(self):
        self.collect_export_files()

        if self.cluster_spec.capella_infrastructure and \
           self.test_config.deployment.monitor_deployment_time:
            with TimeTrackingFile() as t:
                deployment_time = t.get("capella_provisioned_cluster")
                creation_time = t.get("bucket")
            logger.info(f"deployment_time is: {deployment_time}s")
            logger.info(f"creation_time is: {creation_time}s")
            self.reporter.post(
                *self.metrics.cluster_deployment_time(deployment_time, "cluster_deployment_time",
                                                      "Cluster Deployment Time (sec)")
            )

            self.reporter.post(
                *self.metrics.cluster_deployment_time(creation_time, "bucket_creation_time",
                                                      "Bucket Creation Time (sec)")
            )

        self.reporter.post(
            *self.metrics.ycsb_throughput(operation="load")
        )

    def run(self):
        self.download_ycsb()

        self.custom_load()

        self.report_kpi()


class YCSBThroughputLatencyHIDDPhaseTest(YCSBThroughputHIDDTest):

    def _report_kpi(self, phase: int, workload: str, operation: str = "access"):
        self.collect_export_files()
        self.reporter.post(
            *self.metrics.ycsb_throughput_phase(phase, workload, operation)
        )
        self.aggregate_ycsb_histogram()
        self.post_ycsb_latencies(
            lambda label, latency: self.metrics.ycsb_latency_phase(label, latency, phase, workload),
            operation=operation
        )

    @with_stats
    def custom_load(self, phase):
        KVTest.save_stats(self)
        loading_settings = self.test_config.load_settings
        loading_settings.insertstart = loading_settings.items * phase
        self.build_ycsb(loading_settings.ycsb_client)
        PerfTest.load(self, task=ycsb_data_load_task, settings=loading_settings)
        self.wait_for_persistence()
        self.print_amplifications(doc_size=self.test_config.access_settings.size)
        KVTest.print_kvstore_stats(self)

    @with_stats
    @with_profiles
    def access(self, settings):
        self.reset_kv_stats()
        KVTest.save_stats(self)
        self.build_ycsb(settings.ycsb_client)
        PerfTest.access(self, task=ycsb_task, settings=settings)
        self.print_amplifications(doc_size=self.test_config.access_settings.size)
        KVTest.print_kvstore_stats(self)

    def run(self):
        self.download_ycsb()

        access_settings = self.test_config.access_settings

        for phase in range(self.test_config.load_settings.phase):

            self.custom_load(phase=phase)
            self.report_kpi(phase=(phase+1), workload="Load", operation="load")

            access_settings.workload_path = "workloads/workloadc"
            access_settings.items = self.test_config.load_settings.items * (phase + 1)
            logger.info(f"Starting Phase {phase + 1} Workload C")
            self.access(settings=access_settings)
            self.report_kpi(phase=(phase+1), workload="Workload C")

            access_settings.workload_path = "workloads/workloada"
            logger.info(f"Starting Phase {phase + 1} Workload A")
            self.access(settings=access_settings)
            self.report_kpi(phase=(phase+1), workload="Workload A")


class YCSBLatencyHiDDTest(YCSBThroughputHIDDTest):

    def _report_kpi(self):
        self.collect_export_files()
        self.aggregate_ycsb_histogram()
        self.post_ycsb_latencies(self.metrics.ycsb_latency)


class YCSBDurabilityThroughputHiDDTest(YCSBThroughputHIDDTest):

    def _report_kpi(self):
        self.collect_export_files()
        self.aggregate_ycsb_histogram()
        self.log_percentiles()

        self.reporter.post(
            *self.metrics.ycsb_durability_throughput()
        )

        self.post_ycsb_latencies(self.metrics.ycsb_slo_latency)

        for key, value in self.metrics.ycsb_get_max_latency().items():
            self.reporter.post(
                *self.metrics.ycsb_slo_max_latency(key, value)
            )

        for key, value in self.metrics.ycsb_get_failed_ops().items():
            self.reporter.post(
                *self.metrics.ycsb_failed_ops(key, value)
            )

        self.reporter.post(
            *self.metrics.ycsb_gcs()
        )


class JavaDCPThroughputDGMTest(KVTest):

    def _report_kpi(self, time_elapsed: float, clients: int, stream: str):
        self.reporter.post(
            *self.metrics.dcp_throughput(time_elapsed, clients, stream)
        )

    def init_java_dcp_client(self):
        local.clone_git_repo(repo=self.test_config.java_dcp_settings.repo,
                             branch=self.test_config.java_dcp_settings.branch)
        local.build_java_dcp_client()

    def load(self):
        PerfTest.load(self)

    @with_stats
    @timeit
    def access(self, *args):
        for target in self.target_iterator:
            local.run_java_dcp_client(
                connection_string=target.connection_string,
                messages=self.test_config.load_settings.items,
                config_file=self.test_config.java_dcp_settings.config,
            )

    def run(self):
        self.init_java_dcp_client()

        self.load()
        self.wait_for_persistence()

        time_elapsed = self.access()

        self.report_kpi(time_elapsed,
                        int(self.test_config.java_dcp_settings.clients),
                        self.test_config.java_dcp_settings.stream)


class RebalanceKVDGMTest(RebalanceKVTest, StabilityBootstrap):

    COLLECTORS = {'disk': True, 'latency': True, 'net': True, 'kvstore': True,
                  'vmstat': True, 'cbstats_memory': True, 'cbstats_all': True}

    def __init__(self, *args):
        RebalanceKVTest.__init__(self, *args)

    def run(self):
        self.iterator = TargetIterator(self.cluster_spec, self.test_config,
                                       self.test_config.load_settings.key_prefix)
        if self.test_config.load_settings.use_backup:
            self.copy_data_from_backup()
            self.hot_load_key_prefix(target_iterator=self.iterator)
            self.reset_kv_stats()
            self.access_background_key_prefix(target_iterator=self.iterator)
        else:
            StabilityBootstrap.load(self)
            if self.test_config.extra_access_settings.run_extra_access:
                StabilityBootstrap.run_extra_access(self)
                self.wait_for_persistence()
                StabilityBootstrap.wait_for_fragmentation(self)
            StabilityBootstrap.hot_load(self)
            StabilityBootstrap.reset_kv_stats(self)
            self.access_bg()
        self.rebalance()

        if self.is_balanced():
            self.report_kpi()


class RebalanceCDCTest(CDCTest, RebalanceKVDGMTest):

    def __init__(self, *args):
        CDCTest.__init__(self, *args)
        RebalanceKVDGMTest.__init__(self, *args)
        self.access_bg_settings = self.test_config.access_settings
        self.access_bg_settings.time = 24 * 60 * 60

    def access_background_key_prefix(self, target_iterator):
        PerfTest.access_bg(self, settings=self.access_bg_settings, target_iterator=target_iterator)

    def access_bg(self):
        PerfTest.access_bg(self, settings=self.access_bg_settings)

    def run(self):
        self.iterator = TargetIterator(self.cluster_spec, self.test_config,
                                       self.test_config.load_settings.key_prefix)
        if self.test_config.load_settings.use_backup:
            self.copy_data_from_backup()
            self.hot_load_key_prefix(target_iterator=self.iterator)
            self.reset_kv_stats()
            self.warmup_access_phase()
            self.access_background_key_prefix(target_iterator=self.iterator)
        else:
            self.load()
            if self.test_config.extra_access_settings.run_extra_access:
                self.run_extra_access()
                self.wait_for_persistence()
                self.wait_for_fragmentation()
            self.hot_load()
            self.reset_kv_stats()
            self.warmup_access_phase()
            self.access_bg()

        self.rebalance()

        if self.is_balanced():
            self.report_kpi()


class CombinedLatencyAndRebalanceCDCTest(RebalanceCDCTest):

    def set_latency_metric_title(self, metric_info: dict[str, str]) -> dict[str, str]:
        percentile = metric_info.get('percentile')
        operation = metric_info.get('operation')
        if percentile is not None and operation is not None:
            metric_info["title"] = "{:.1f}th percentile {}{} latency (ms), {}".format(
                percentile,
                operation.upper(),
                f" ({stat_group})" if (stat_group := metric_info.get("statGroup")) else "",
                self.test_config.showfast.title,
            )

        return metric_info

    def set_rebalance_metric_title(self, metric_info: dict[str, str]) -> dict[str, str]:
        metric_info['title'] = 'Rebalance time (mins), {}'.format(metric_info['title'])
        return metric_info

    def report_latency_kpi(self):
        if self.test_config.stats_settings.enabled:
            percentiles = self.test_config.access_settings.latency_percentiles
            for operation in ("get", "set", "durable_set"):
                for metric in self.metrics.percentile_kv_latency(
                    operation=operation, percentiles=percentiles
                ):
                    _, _, metric_info = metric
                    metric_info = self.set_latency_metric_order_by(metric_info)
                    metric_info = self.set_latency_metric_title(metric_info)
                    metric_info['subCategory'] = 'Latency'
                    self.reporter.post(*metric)

    def _report_kpi(self, *args):
        metric = self.metrics.rebalance_time(self.rebalance_time)
        _, _, metric_info = metric
        metric_info = self.set_rebalance_metric_title(metric_info)
        self.reporter.post(*metric)

    def run(self):
        self.iterator = TargetIterator(self.cluster_spec, self.test_config,
                                       self.test_config.load_settings.key_prefix)
        if self.test_config.load_settings.use_backup:
            self.copy_data_from_backup()
            self.hot_load_key_prefix(target_iterator=self.iterator)
            self.reset_kv_stats()
            self.warmup_access_phase()

            # Latency test access phase
            self.access_key_prefix(target_iterator=self.iterator)
            self.report_latency_kpi()

            self.access_background_key_prefix(target_iterator=self.iterator)
        else:
            self.load()
            if self.test_config.extra_access_settings.run_extra_access:
                self.run_extra_access()
                self.wait_for_persistence()
                self.wait_for_fragmentation()
            self.hot_load()
            self.reset_kv_stats()
            self.warmup_access_phase()

            # Latency test access phase
            self.access()
            self.report_latency_kpi()

            self.access_bg()

        self.rebalance()

        if self.is_balanced():
            self.report_kpi()


class BackupTestDGM(BackupTest, StabilityBootstrap):

    def run(self):
        self.require_cb_tools()

        if self.test_config.load_settings.use_backup:
            self.copy_data_from_backup()
        else:
            self.load()
            self.wait_for_persistence()
            if self.test_config.extra_access_settings.run_extra_access:
                self.run_extra_access()
                self.wait_for_persistence()
                self.wait_for_fragmentation()

        try:
            time_elapsed = self.backup()
        finally:
            self.collectlogs()

        self.report_kpi(time_elapsed)


class LoadBackupDGMTest(StabilityBootstrap):

    COLLECTORS = {'disk': True, 'latency': False, 'net': True, 'kvstore': True, 'vmstat': True}

    @with_stats
    def load(self):
        if self.test_config.load_settings.key_prefix:
            PerfTest.load(self, target_iterator=self.iterator)
        else:
            PerfTest.load(self)

    @with_stats
    def extra_access(self):
        if self.test_config.load_settings.key_prefix:
            PerfTest.access(self, settings=self.test_config.extra_access_settings,
                            target_iterator=self.iterator)
        else:
            PerfTest.access(self, settings=self.test_config.extra_access_settings)

    def run(self):
        self.load()
        self.wait_for_persistence()

        if self.test_config.extra_access_settings.run_extra_access:
            self.extra_access()
            self.wait_for_persistence()
            self.wait_for_fragmentation()

        time.sleep(1200)
        self.remote.stop_server()
        time.sleep(30)

        self.remote.create_data_backup(self.test_config.backup_settings.backup_directory)

        self.remote.start_server()
        time.sleep(30)


class YCSBLoadBackupHIDDTest(YCSBThroughputHIDDTest):

    def run(self):
        self.download_ycsb()

        self.custom_load()

        if self.test_config.extra_access_settings.run_extra_access:
            self.run_extra_access()
            self.wait_for_persistence()
            self.wait_for_fragmentation()

        time.sleep(1200)
        self.remote.stop_server()
        time.sleep(30)

        self.remote.create_data_backup(self.test_config.backup_settings.backup_directory)

        self.remote.start_server()
        time.sleep(30)


class UniDirXdcrInitHiDDTest(UniDirXdcrInitTest):

    COLLECTORS = {'disk': True, 'kvstore': True, 'vmstat': True, 'xdcr_stats': True}
    CB_STATS_PORT = 11209

    def run(self):
        self.load()
        self.wait_for_persistence()

        self.configure_wan()

        time_elapsed = self.init_xdcr()
        self.report_kpi(time_elapsed)


class InitialandIncrementalSecondaryIndexHiDDTest(InitialandIncrementalSecondaryIndexTest):

    COLLECTORS = {'secondary_stats': True, 'secondary_debugstats': True,
                  'secondary_debugstats_bucket': True, 'secondary_debugstats_index': True,
                  'disk': True, 'kvstore': True, 'vmstat': True}
    CB_STATS_PORT = 11209

    def __init__(self, *args):
        super().__init__(*args)

    def _report_kpi(self, time_elapsed, index_type, unit="min"):
        self.reporter.post(
            *self.metrics.get_indexing_meta(value=time_elapsed,
                                            index_type=index_type,
                                            unit=unit,
                                            update_category=False)
        )

    def warmup_after_copy(self):
        for master in self.cluster_spec.masters:
            for bucket in self.test_config.buckets:
                self.monitor.monitor_warmup(self.memcached, master, bucket)

    def rebalance_after_copy(self):
        for (_, servers), initial_nodes \
                in zip(self.cluster_spec.clusters, self.test_config.cluster.initial_nodes):
            master = servers[0]
            known_nodes = servers[:initial_nodes]
            ejected_nodes = []
            self.rest.rebalance(master, known_nodes, ejected_nodes)
            self.monitor.monitor_rebalance(master)

        for master in self.cluster_spec.masters:
            self.monitor.monitor_node_health(master)

    def copy_data_from_backup(self):
        self.remote.stop_server()
        time.sleep(30)
        self.remote.remove_data()
        self.remote.copy_backup(self.test_config.backup_settings.backup_directory)
        self.remote.start_server()
        time.sleep(30)
        self.warmup_after_copy()
        self.rebalance_after_copy()

    def run(self):
        if self.test_config.load_settings.use_backup:
            self.copy_data_from_backup()
            time_elapsed = self.build_secondaryindex()
            self.print_index_disk_usage()
            if not self.incremental_only:
                self.report_kpi(time_elapsed, 'Initial')
        else:
            self.load_and_build_initial_index()

        self.hot_load()
        time_elapsed = self.build_incrindex()
        self.print_index_disk_usage()
        self.report_kpi(time_elapsed, 'Incremental')

        self.run_recovery_scenario()


class SecondaryIndexingScanHiDDTest(SecondaryIndexingScanTest):

    COLLECTORS = {'secondary_stats': True, 'secondary_debugstats': True,
                  'secondary_debugstats_bucket': True, 'secondary_debugstats_index': True,
                  'disk': True, 'kvstore': True, 'vmstat': True}
    CB_STATS_PORT = 11209

    def __init__(self, *args):
        super().__init__(*args)

    def _report_kpi(self,
                    percentile_latencies,
                    scan_thr: float = 0,
                    time_elapsed: float = 0):

        title = f"Secondary Scan Throughput (scanps) {str(self.test_config.showfast.title).strip()}"
        self.reporter.post(
            *self.metrics.scan_throughput(scan_thr,
                                          metric_id_append_str="thr",
                                          title=title,
                                          update_category=False)
        )
        title = str(self.test_config.showfast.title).strip()
        self.reporter.post(
            *self.metrics.secondary_scan_latency_value(percentile_latencies[90],
                                                       percentile=90,
                                                       title=title,
                                                       update_category=False))
        self.reporter.post(
            *self.metrics.secondary_scan_latency_value(percentile_latencies[95],
                                                       percentile=95,
                                                       title=title,
                                                       update_category=False))

    def warmup_after_copy(self):
        for master in self.cluster_spec.masters:
            for bucket in self.test_config.buckets:
                self.monitor.monitor_warmup(self.memcached, master, bucket)

    def rebalance_after_copy(self):
        for (_, servers), initial_nodes \
                in zip(self.cluster_spec.clusters, self.test_config.cluster.initial_nodes):
            master = servers[0]
            known_nodes = servers[:initial_nodes]
            ejected_nodes = []
            self.rest.rebalance(master, known_nodes, ejected_nodes)
            self.monitor.monitor_rebalance(master)

        for master in self.cluster_spec.masters:
            self.monitor.monitor_node_health(master)

    def copy_data_from_backup(self):
        self.remote.stop_server()
        time.sleep(30)
        self.remote.remove_data()
        self.remote.copy_backup(self.test_config.backup_settings.backup_directory)
        self.remote.start_server()
        time.sleep(30)
        self.warmup_after_copy()
        self.rebalance_after_copy()

    def run(self):
        self.remove_statsfile()
        if self.test_config.load_settings.use_backup:
            self.copy_data_from_backup()
        else:
            self.load()
            self.wait_for_persistence()

        self.build_secondaryindex()
        self.hot_load()
        self.access_bg()
        self.apply_scanworkload(path_to_tool="./opt/couchbase/bin/cbindexperf")
        scan_thr, row_thr = self.read_scanresults()
        percentile_latencies = self.calculate_scan_latencies()
        logger.info(f"Scan throughput: {scan_thr}")
        logger.info(f"Rows throughput: {row_thr}")
        self.print_index_disk_usage()
        self.report_kpi(percentile_latencies=percentile_latencies, scan_thr=scan_thr)
        self.validate_num_connections()


class GSILoadBackupTest(InitialandIncrementalSecondaryIndexHiDDTest):
    def run(self):
        self.load()
        self.wait_for_persistence()
        time.sleep(1200)
        self.remote.stop_server()
        time.sleep(30)
        self.remote.create_data_backup(self.test_config.backup_settings.backup_directory)
        self.remote.start_server()
        time.sleep(30)


class N1QLThroughputHiDDTest(N1QLThroughputTest):
    COLLECTORS = {
        'iostat': True,
        'memory': True,
        'n1ql_latency': False,
        'n1ql_stats': True,
        'ns_server_system': True,
        'disk': True,
        'kvstore': True,
        'vmstat': True,
        'secondary_stats': True,
        'secondary_debugstats': True,
        'secondary_debugstats_bucket': True,
        'secondary_debugstats_index': True,
        'secondary_storage_stats': True,
        'secondary_storage_stats_mm': True
    }
    CB_STATS_PORT = 11209

    def __init__(self, *args):
        super().__init__(*args)

        self.kv_iterator = TargetIterator(
            self.cluster_spec, self.test_config, self.test_config.load_settings.key_prefix
        )

    def load(self, *args):
        load_settings = self.test_config.load_settings
        load_settings.items //= 2
        iterator = TargetIterator(self.cluster_spec, self.test_config, 'n1ql')
        PerfTest.load(self, settings=load_settings, target_iterator=iterator)
        if self.test_config.load_settings.key_prefix:
            PerfTest.load(self, settings=load_settings, target_iterator=self.kv_iterator)
        else:
            PerfTest.load(self, settings=load_settings)

    def access_bg(self, *args):
        access_settings = self.test_config.access_settings
        access_settings.items //= 2
        access_settings.n1ql_workers = 0
        if self.test_config.load_settings.key_prefix:
            PerfTest.access_bg(self, settings=access_settings, target_iterator=self.kv_iterator)
        else:
            PerfTest.access_bg(self, settings=access_settings)

    def warmup_after_copy(self):
        for master in self.cluster_spec.masters:
            for bucket in self.test_config.buckets:
                self.monitor.monitor_warmup(self.memcached, master, bucket)

    def rebalance_after_copy(self):
        for (_, servers), initial_nodes \
                in zip(self.cluster_spec.clusters, self.test_config.cluster.initial_nodes):
            master = servers[0]
            known_nodes = servers[:initial_nodes]
            ejected_nodes = []
            self.rest.rebalance(master, known_nodes, ejected_nodes)
            self.monitor.monitor_rebalance(master)

        for master in self.cluster_spec.masters:
            self.monitor.monitor_node_health(master)

    def copy_data_from_backup(self):
        self.remote.stop_server()
        time.sleep(30)
        self.remote.remove_data()
        self.remote.copy_backup(self.test_config.backup_settings.backup_directory)
        self.remote.start_server()
        time.sleep(30)
        self.warmup_after_copy()
        self.rebalance_after_copy()

    def run(self):
        if self.test_config.load_settings.use_backup:
            self.copy_data_from_backup()
        else:
            self.load()
            self.wait_for_persistence()
            self.check_num_items()

        self.create_indexes()
        self.wait_for_indexing()

        self.store_plans()

        if self.test_config.users.num_users_per_bucket > 0:
            self.cluster.add_extra_rbac_users(self.test_config.users.num_users_per_bucket)

        self.access_bg()
        self.access()

        self.report_kpi()


class N1QLLatencyHiDDTest(N1QLThroughputHiDDTest):
    COLLECTORS = {
        'iostat': True,
        'memory': True,
        'n1ql_latency': True,
        'n1ql_stats': True,
        'ns_server_system': True,
        'disk': True,
        'kvstore': True,
        'vmstat': True,
        'secondary_stats': True,
        'secondary_debugstats': True,
        'secondary_debugstats_bucket': True,
        'secondary_debugstats_index': True,
        'secondary_storage_stats': True,
        'secondary_storage_stats_mm': True
    }

    def _report_kpi(self):
        self.reporter.post(
            *self.metrics.query_latency(percentile=90)
        )


class N1QLLoadBackupTest(N1QLThroughputHiDDTest):
    def run(self):
        self.load()
        self.wait_for_persistence()
        self.check_num_items()
        time.sleep(1200)
        self.remote.stop_server()
        time.sleep(30)
        self.remote.create_data_backup(self.test_config.backup_settings.backup_directory)
        self.remote.start_server()
        time.sleep(30)
