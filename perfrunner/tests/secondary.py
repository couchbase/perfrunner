import copy
import csv
import json
import math
import re
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from typing import Optional

import numpy

from logger import logger
from perfrunner.helpers.cbmonitor import timeit, with_stats
from perfrunner.helpers.local import (
    get_indexer_heap_profile,
    kill_process,
    read_aws_credential,
    run_cbindex,
    run_cbindexperf,
)
from perfrunner.helpers.misc import (
    SGPortRange,
    create_build_tuple,
    parse_duration_to_secs,
    pretty_dict,
)
from perfrunner.helpers.profiler import with_profiles
from perfrunner.tests import PerfTest, TargetIterator
from perfrunner.tests.n1ql import N1qlVectorSearchTest
from perfrunner.tests.rebalance import (
    AutoFailoverAndFailureDetectionTest,
    CapellaRebalanceTest,
    DynamicServiceRebalanceTest,
    RebalanceTest,
)
from spring.docgen import decimal_fmtr


class SecondaryIndexTest(PerfTest):

    """Measure time it takes to build secondary index.

    This is just a base class, actual measurements happen in initial and
    incremental secondary indexing tests. It benchmarks dumb/bulk indexing.
    """

    COLLECTORS = {'secondary_stats': True, 'secondary_debugstats': True,
                  'secondary_debugstats_bucket': True, 'secondary_debugstats_index': True}

    SECONDARY_STATS_FILE = '/root/statsfile'

    def __init__(self, *args):
        super().__init__(*args)

        self.configfile = self.test_config.gsi_settings.cbindexperf_configfile
        self.configfiles = self.test_config.gsi_settings.cbindexperf_configfiles.split(",")
        self.run_recovery_test = self.test_config.gsi_settings.run_recovery_test
        self.incremental_only = self.test_config.gsi_settings.incremental_only
        self.incremental_load_iterations = self.test_config.gsi_settings.incremental_load_iterations
        self.scan_time = self.test_config.gsi_settings.scan_time
        self.report_initial_build_time = self.test_config.gsi_settings.report_initial_build_time

        self.storage = self.test_config.gsi_settings.storage
        self.indexes = self.test_config.gsi_settings.indexes

        self.bucket = self.test_config.buckets[0]
        self.target_iterator = TargetIterator(self.cluster_spec, self.test_config, "gsi")

        self.cbindexperf_concurrency = self.test_config.gsi_settings.cbindexperf_concurrency
        self.cbindexperf_gcpercent = self.test_config.gsi_settings.cbindexperf_gcpercent
        self.cbindexperf_repeat = self.test_config.gsi_settings.cbindexperf_repeat
        self.cbindexperf_clients = self.test_config.gsi_settings.cbindexperf_clients
        self.cbindexperf_limit = self.test_config.gsi_settings.cbindexperf_limit
        self.vector_filter_percentage  = int(self.test_config.gsi_settings.vector_filter_percentage)
        self.vector_scan_probes = int(self.test_config.gsi_settings.vector_scan_probes)
        self.local_path_to_cbindex = './opt/couchbase/bin/cbindex'
        self.is_ssl = False
        if self.test_config.cluster.enable_n2n_encryption:
            self.is_ssl = True
            self.download_certificate()

        if self.configfile:
            with open(self.configfile, 'r') as f:
                cbindexperf_contents = json.load(f)
                if self.cbindexperf_concurrency:
                    cbindexperf_contents["Concurrency"] = self.cbindexperf_concurrency
                if self.cbindexperf_repeat:
                    for scan_spec in cbindexperf_contents["ScanSpecs"]:
                        scan_spec["Repeat"] = self.cbindexperf_repeat
                if self.cbindexperf_limit:
                    for scan_spec in cbindexperf_contents["ScanSpecs"]:
                        scan_spec["Limit"] = self.cbindexperf_limit
                if self.cbindexperf_clients:
                    cbindexperf_contents["Clients"] = self.cbindexperf_clients
                if self.vector_filter_percentage:
                    filter_data = [{"Low": "eligible" , "High": "eligible", "Inclusion":3}]
                    for scan_spec in cbindexperf_contents["ScanSpecs"]:
                        scan_spec["Scans"][0]["Filter"] = filter_data + \
                                                          scan_spec["Scans"][0]["Filter"]
                if self.vector_scan_probes:
                    for scan_spec in cbindexperf_contents["ScanSpecs"]:
                        scan_spec["IndexVector"]["Probes"] =  self.vector_scan_probes

            with open(self.configfile, 'w') as f:
                json.dump(cbindexperf_contents, f, indent=4)

        if self.storage == "plasma":
            self.COLLECTORS["secondary_storage_stats"] = True
            self.COLLECTORS["secondary_storage_stats_mm"] = True

        if self.test_config.gsi_settings.disable_perindex_stats:
            self.COLLECTORS["secondary_debugstats_index"] = False
            self.COLLECTORS["secondary_storage_stats"] = False

        if self.test_config.gsi_settings.aws_credential_path:
            credential = read_aws_credential(self.test_config.gsi_settings.aws_credential_path)
            self.remote.create_aws_config_gsi(credential)
            self.remote.client_drop_caches()

        self.is_cloud = False
        if self.cluster_spec.cloud_infrastructure and self.is_ssl:
            self.is_cloud = True
            self.download_certificate()
            self.remote.cloud_put_certificate(self.ROOT_CERTIFICATE,
                                              self.worker_manager.WORKER_HOME)
            self.remote.extract_cb(worker_home=self.worker_manager.WORKER_HOME)
            self.admin_auth = self.admin_creds(self.master_node)
        else:
            self.admin_auth = 'Administrator', 'password'
        self.shard_affinity = self.test_config.gsi_settings.settings.get(
                              "indexer.settings.enable_shard_affinity", False)
        self.refresh_settings = False
        if self.server_info.build_tuple >= (7, 6, 0, 1874):
            self.refresh_settings = True

    def admin_creds(self, host: str):
        admin_credentials = self.cluster_spec.capella_admin_credentials
        username, password = 'Administrator',  'password'
        if len(admin_credentials) > 0:
            for i, (_, hostnames) in enumerate(self.cluster_spec.clusters):
                if host in hostnames:
                    username, password = admin_credentials[i]
        return username, password

    def remove_statsfile(self):
        rmfile = f"rm -f {self.SECONDARY_STATS_FILE}"
        status = subprocess.call(rmfile, shell=True)
        if status != 0:
            raise Exception('existing 2i latency stats file could not be removed')
        else:
            logger.info('Existing 2i latency stats file removed')

    def cloud_restore(self):
        self.remote.extract_cb(worker_home=self.worker_manager.WORKER_HOME)
        self.remote.cbbackupmgr_version(worker_home=self.worker_manager.WORKER_HOME)

        credential = read_aws_credential(
            self.test_config.backup_settings.aws_credential_path, self.cloud_infra)
        self.remote.create_aws_credential(credential)
        self.remote.client_drop_caches()
        self.remote.delete_existing_staging_dir(self.test_config.backup_settings.obj_staging_dir)
        collection_map = self.test_config.collection.collection_map
        restore_mapping = self.test_config.restore_settings.map_data
        if restore_mapping is None and collection_map:
            for target in self.target_iterator:
                if not collection_map.get(
                        target.bucket, {}).get("_default", {}).get("_default", {}).get('load', 0):
                    restore_mapping = (
                        f"{target.bucket}._default._default={target.bucket}.scope-1.collection-1"
                    )

        archive = self.test_config.restore_settings.backup_storage
        if self.test_config.restore_settings.use_csp_specific_archive:
            archive += f"/{self.cluster_spec.csp.lower()}"

        self.remote.restore(
            cluster_spec=self.cluster_spec,
            master_node=self.master_node,
            threads=self.test_config.restore_settings.threads,
            worker_home=self.worker_manager.WORKER_HOME,
            archive=archive,
            repo=self.test_config.restore_settings.backup_repo,
            obj_staging_dir=self.test_config.backup_settings.obj_staging_dir,
            obj_region=self.test_config.backup_settings.obj_region,
            obj_access_key_id=self.test_config.backup_settings.obj_access_key_id,
            use_tls=self.test_config.restore_settings.use_tls,
            map_data=restore_mapping,
            encrypted=self.test_config.restore_settings.encrypted,
            passphrase=self.test_config.restore_settings.passphrase,
            filter_keys=self.test_config.restore_settings.filter_keys,
            env_vars=self.test_config.restore_settings.env_vars,
            watchdog_timeout=self.test_config.restore_settings.watchdog_timeout,
        )
        self.wait_for_persistence()

    def batch_create_index_collection_options(self, indexes, storage):
        indexes_copy = copy.deepcopy(indexes)
        all_options = ""
        for bucket_name, scope_map in indexes_copy.items():
            for scope_name, collection_map in scope_map.items():
                for collection_name, index_map in collection_map.items():
                    for index, index_config in index_map.items():
                        configs = ''
                        partition_keys = ''
                        if isinstance(index_config, dict):
                            index_def = index_config.pop("field")
                            for config, value in index_config.items():
                                configs = configs + f'"{config}":{value},'

                            if index_config.get("num_partition", 0) > 1:
                                if "meta()" in index_def:
                                    partition_keys = f" --scheme KEY --partitionKeys {index_def} "
                                else:
                                    partition_keys = f" --scheme KEY --partitionKeys `{index_def}` "
                        else:
                            index_def = index_config

                        where = None
                        if ':' in index_def:
                            fields, where = index_def.split(":")
                        else:
                            fields = index_def
                        fields_list = fields.split(",")

                        options = (
                            "-type create "
                            f"-bucket {bucket_name} "
                            f"-scope {scope_name} "
                            f"-collection {collection_name} "
                        )

                        options += "-fields "
                        for field in fields_list:
                            if "meta()" in field:
                                options += f"{field},"
                            else:
                                options += f"`{field}`,"

                        options = options.rstrip(",")
                        options = options + " "

                        if where is not None:
                            options = f'{options} -where "{where}"'

                        if storage == 'memdb' or storage == 'plasma':
                            options = f"{options} -using {storage}"

                        if partition_keys:
                            options = f"{options} {partition_keys}"

                        options = f"{options} -index {index} "
                        options = options + f'-with {{{configs}"defer_build":true}} \n'
                        options = options.rstrip(',')
                        all_options = all_options + options

        return all_options

    def batch_build_index_collection_options(self, indexes):
        all_options = ""
        for bucket_name, scope_map in indexes.items():
            for scope_name, collection_map in scope_map.items():
                for collection_name, index_map in collection_map.items():
                    build_indexes = ",".join(
                        [
                            f"{bucket_name}:{scope_name}:{collection_name}:{index_name}"
                            for index_name in index_map.keys()
                        ]
                    )
                    options = f"-type build -indexes {build_indexes} \n"
                    all_options = all_options + options
        return all_options

    @with_stats
    @with_profiles
    def build_secondaryindex(self):
        return self._build_secondaryindex()

    def _build_secondaryindex(self):
        """Call cbindex create command."""
        logger.info('building secondary index..')
        if self.test_config.collection.collection_map:
            create_options = self.batch_create_index_collection_options(self.indexes, self.storage)
            if not self.is_cloud:
                self.remote.create_secondary_index_collections(
                    self.index_nodes, create_options, self.is_ssl, self.admin_auth,
                    self.refresh_settings)
            else:
                self.remote.create_secondary_index_collections_cloud(
                    self.index_nodes, create_options, self.is_ssl, self.admin_auth,
                    self.refresh_settings)

            build_options = self.batch_build_index_collection_options(self.indexes)

            build_start = time.time()
            self.build_start_time = build_start  # Read by BhiveBuildPhasesTest
            if not self.is_cloud:
                self.remote.build_secondary_index_collections(
                    self.index_nodes, build_options, self.is_ssl, self.admin_auth,
                    self.refresh_settings)
            else:
                self.remote.build_secondary_index_collections_cloud(
                    self.index_nodes, build_options, self.is_ssl, self.admin_auth,
                    self.refresh_settings)
            self.monitor.wait_for_secindex_init_build_collections(
                self.index_nodes[0],
                self.indexes)

            time_elapsed = time.time() - build_start
        else:
            num_replica = int(self.test_config.gsi_settings.num_index_replica or 0)
            num_partition = int(self.test_config.gsi_settings.num_partition or 0)
            self.remote.build_secondary_index(
                self.index_nodes,
                self.bucket,
                self.indexes,
                self.storage,
                self.is_ssl,
                self.admin_auth,
                num_replica=num_replica,
                num_partition=num_partition)

            time_elapsed = self.monitor.wait_for_secindex_init_build(
                self.index_nodes[0],
                list(self.indexes.keys()))
        return time_elapsed

    @staticmethod
    def get_data_from_config_json(config_file_name):
        with open(config_file_name) as fh:
            return json.load(fh)

    def validate_num_connections(self):
        config_data = self.get_data_from_config_json(self.configfile)
        # Expecting connections = Number of GSi clients * concurrency in config file
        error = 0
        # Added error to forestdb as buffer for corner cases
        if self.storage == 'forestdb':
            error = 20
        ret = self.metrics.verify_series_in_limits(config_data["Concurrency"] *
                                                   config_data["Clients"] + error)
        if not ret:
            raise Exception('Validation for num_connections failed')

    @with_stats
    @with_profiles
    def apply_scanworkload(self, path_to_tool="./opt/couchbase/bin/cbindexperf",
                           run_in_background=False, is_ssl=False):
        rest_username, rest_password = self.cluster_spec.rest_credentials
        with open(self.configfile, 'r') as fp:
            config_file_content = fp.read()

        if not self.test_config.gsi_settings.disable_perindex_stats:
            logger.info("cbindexperf config file: \n" + config_file_content)

        status = run_cbindexperf(path_to_tool, self.index_nodes[0],
                                 rest_username, rest_password, self.configfile,
                                 run_in_background, is_ssl=is_ssl,
                                 gcpercent=self.cbindexperf_gcpercent)
        if status != 0:
            raise Exception('Scan workload could not be applied')
        else:
            logger.info('Scan workload applied')

    @with_stats
    @with_profiles
    def cloud_apply_scanworkload(self, path_to_tool="./opt/couchbase/bin/cbindexperf",
                                 run_in_background=False, is_ssl=False):
        rest_username, rest_password = self.cluster_spec.rest_credentials
        if self.cluster_spec.capella_infrastructure:
            rest_username, rest_password = self.admin_auth[0], self.admin_auth[1]
        with open(self.configfile, 'r') as fp:
            config_file_content = fp.read()

        if not self.test_config.gsi_settings.disable_perindex_stats:
            logger.info("cbindexperf config file: \n" + config_file_content)
        self.remote.cloud_put_scanfile(self.configfile, self.worker_manager.WORKER_HOME)
        status = self.remote.run_cbindexperf_cloud(path_to_tool, self.index_nodes[0],
                                                   rest_username, rest_password,
                                                   self.configfile,
                                                   self.worker_manager.WORKER_HOME,
                                                   run_in_background, is_ssl=is_ssl)

        logger.info(f"scan status {status}")
        if status != 0:
            raise Exception('Scan workload could not be applied: ' + str(status))
        else:
            logger.info('Scan workload applied')

    def calc_avg_rr(self, storage_stats):
        total_num_rec_allocs, total_num_rec_frees, total_num_rec_swapout, total_num_rec_swapin =\
            0, 0, 0, 0

        for index in storage_stats:
            total_num_rec_allocs += index["Stats"]["MainStore"]["num_rec_allocs"] + \
                index["Stats"]["BackStore"]["num_rec_allocs"]
            total_num_rec_frees += index["Stats"]["MainStore"]["num_rec_frees"] + \
                index["Stats"]["BackStore"]["num_rec_frees"]
            total_num_rec_swapout += index["Stats"]["MainStore"]["num_rec_swapout"] + \
                index["Stats"]["BackStore"]["num_rec_swapout"]
            total_num_rec_swapin += index["Stats"]["MainStore"]["num_rec_swapin"] + \
                index["Stats"]["BackStore"]["num_rec_swapin"]

        total_recs_in_mem = total_num_rec_allocs - total_num_rec_frees
        total_recs_on_disk = total_num_rec_swapout - total_num_rec_swapin
        logger.info(f"Total Recs in Mem {total_recs_in_mem}")
        logger.info(f"Total Recs in Disk {total_recs_on_disk}")
        avg_rr = total_recs_in_mem / (total_recs_on_disk + total_recs_in_mem)
        return avg_rr

    def calc_avg_rr_compression(self, storage_stats):
        total_num_rec_allocs, total_num_rec_frees, total_num_rec_swapout, total_num_rec_swapin, \
            total_num_rec_compressed = 0, 0, 0, 0, 0

        for index in storage_stats:
            if "_system:_query:#primary" not in index["Index"] \
            and "_system:_query:ix_system_query" not in index["Index"]:
                total_num_rec_compressed += index["Stats"]["MainStore"]["num_rec_compressed"] + \
                                            index["Stats"]["BackStore"]["num_rec_compressed"]
                total_num_rec_allocs += index["Stats"]["MainStore"]["num_rec_allocs"] + \
                    index["Stats"]["BackStore"]["num_rec_allocs"]
                total_num_rec_frees += index["Stats"]["MainStore"]["num_rec_frees"] + \
                    index["Stats"]["BackStore"]["num_rec_frees"]
                total_num_rec_swapout += index["Stats"]["MainStore"]["num_rec_swapout"] + \
                    index["Stats"]["BackStore"]["num_rec_swapout"]
                total_num_rec_swapin += index["Stats"]["MainStore"]["num_rec_swapin"] + \
                    index["Stats"]["BackStore"]["num_rec_swapin"]

        total_recs_in_mem = total_num_rec_allocs - total_num_rec_frees + total_num_rec_compressed
        total_recs_on_disk = total_num_rec_swapout - total_num_rec_swapin
        logger.info(f"Total Recs in Mem {total_recs_in_mem}")
        logger.info(f"Total Recs in Disk {total_recs_on_disk}")
        avg_rr = total_recs_in_mem / (total_recs_on_disk + total_recs_in_mem)
        return avg_rr

    def print_average_rr(self):
        if self.storage == 'plasma':
            build = create_build_tuple(self.build)
            # MB - 43098 Caused missing stats from indexer - Hence this fails
            # before build 7.0.0-3951
            if (7, 0, 0, 3951) < build < (7, 1, 0, 1887):
                storage_stats = self.rest.get_index_storage_stats(self.index_nodes[0])
                avg_rr = self.calc_avg_rr(storage_stats.json())
                logger.info(f'Average RR over all Indexes : {avg_rr}')

            if build >= (7, 1, 0, 1887):
                storage_stats = self.rest.get_index_storage_stats(self.index_nodes[0])
                avg_rr = self.calc_avg_rr_compression(storage_stats.json())
                logger.info(f'Average RR over all Indexes with compression : {avg_rr}')

    def print_index_disk_usage(self, text="", heap_profile=True):
        if str(self.test_config.gsi_settings.vector_index_type).lower() == "bhive":
            return
        self.print_average_rr()
        if self.test_config.gsi_settings.disable_perindex_stats:
            return

        if text:
            logger.info(f"{text}")

        disk_usage = self.remote.get_disk_usage(self.index_nodes[0],
                                                self.cluster_spec.index_path)
        logger.info(f"Disk usage:\n{disk_usage}")

        storage_stats = self.rest.get_index_storage_stats(self.index_nodes[0])
        logger.info(f"Index storage stats:\n{storage_stats.text}")
        if heap_profile:
            heap_profile = get_indexer_heap_profile(self.index_nodes[0],
                                                    self.rest.rest_username,
                                                    self.rest.rest_password)
            logger.info(f"Indexer heap profile:\n{heap_profile}")

        if self.storage == 'plasma':
            stats = self.rest.get_index_storage_stats_mm(self.index_nodes[0])
            logger.info(f"Index storage stats mm:\n{stats}")

        return self.remote.get_disk_usage(self.index_nodes[0],
                                          self.cluster_spec.index_path,
                                          human_readable=False)

    def change_scan_range(self, iteration):
        working_set = self.test_config.access_settings.working_set / 100
        num_hot_items = int(self.test_config.access_settings.items * working_set)

        with open(self.configfile, "r") as json_file:
            data = json.load(json_file)

        if iteration == 0:
            old_start = num_hot_items
        else:
            old_start = data["ScanSpecs"][0]["Low"][0].split("-")
            old_start = old_start[0] if len(old_start) == 1 else old_start[1]

        # predict next hot_load_start
        start = (int(old_start) + self.test_config.access_settings.working_set_moving_docs) % \
                (self.test_config.access_settings.items - num_hot_items)
        end = start + num_hot_items

        logger.info(f"new start {start} new end {end}")
        data["ScanSpecs"][0]["Low"][0] = decimal_fmtr(start, prefix='')
        data["ScanSpecs"][0]["High"][0] = decimal_fmtr(end, prefix='')

        with open(self.configfile, "w") as json_file:
            json_file.write(json.dumps(data))

    def read_scanresults(self):
        with open(f"{self.configfile}") as config_file:
            configdata = json.load(config_file)
        numscans = 0
        for scanspec in configdata['ScanSpecs']:
            numscans += scanspec['Repeat'] + 1

        with open('result.json') as result_file:
            resdata = json.load(result_file)
        duration_s = (resdata['Duration'])
        num_rows = resdata['Rows']
        """scans and rows per sec"""
        scansps = numscans / duration_s
        rowps = num_rows / duration_s
        return scansps, rowps

    def create_indexes_with_statement_only(self):
        logger.info('Creating and building indexes uing N1ql statements only')

        create_statements = []
        build_statements = []
        for statement in self.test_config.index_settings.statements:
            if statement.split()[0].upper() == 'CREATE':
                create_statements.append(statement)
            elif statement.split()[0].upper() == 'BUILD':
                build_statements.append(statement)
            else:
                logger.info(f"Something is wrong with {statement}")

        for statement in create_statements:
            logger.info('Creating index: ' + statement)
            self.rest.exec_n1ql_statement(self.query_nodes[0], statement)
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
            self.rest.exec_n1ql_statement(self.query_nodes[0], statement)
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


class InitialandIncrementalSecondaryIndexTest(SecondaryIndexTest):

    """Measures time it takes to build index (both initial and incremental).

    There is no disabling of index updates in incremental building, index
    updating is conurrent to KV incremental load.
    """

    def _report_kpi(self, time_elapsed, index_type, unit="min"):
        self.reporter.post(
            *self.metrics.get_indexing_meta(value=time_elapsed,
                                            index_type=index_type,
                                            unit=unit)
        )

    def load_and_build_initial_index(self):
        self.load()
        self.wait_for_persistence()
        time_elapsed = self.build_secondaryindex()
        if not self.incremental_only:
            self.report_kpi(time_elapsed, 'Initial')
        self.print_index_disk_usage(heap_profile=False)

    @with_stats
    @timeit
    @with_profiles
    def build_incrindex(self):
        if self.test_config.collection.collection_map is not None:
            coll_map = self.test_config.collection.collection_map
            num_access_collections = 0
            for bucket in coll_map.keys():
                for scope in coll_map[bucket].keys():
                    for collection in coll_map[bucket][scope].keys():
                        if coll_map[bucket][scope][collection]['load'] == 1 \
                                and coll_map[bucket][scope][collection]['access'] == 1:
                            num_access_collections += 1

            expected_docs = \
                (self.test_config.load_settings.items + self.test_config.access_settings.items) \
                * self.test_config.cluster.num_buckets // num_access_collections

            self.access()
            self.monitor.wait_for_secindex_incr_build_collections(
                self.index_nodes,
                self.indexes,
                expected_docs)
        else:
            self.access()
            numitems = self.test_config.load_settings.items + self.test_config.access_settings.items
            self.monitor.wait_for_secindex_incr_build(
                self.index_nodes,
                self.bucket,
                list(self.indexes.keys()),
                numitems)

    def run_recovery_scenario(self):
        if self.run_recovery_test:
            # Measure recovery time for index
            self.remote.kill_process_on_index_node("indexer")
            recovery_time = self.monitor.wait_for_recovery(self.index_nodes,
                                                           self.bucket,
                                                           list(self.indexes.keys())[0])
            if recovery_time == -1:
                raise Exception('Indexer failed to recover...!!!')
            # Convert recovery time to second
            recovery_time /= 1000
            self.report_kpi(recovery_time, 'Recovery')

    def run(self):
        self.load_and_build_initial_index()
        time_elapsed = self.build_incrindex()
        self.report_kpi(time_elapsed, 'Incremental')
        self.print_index_disk_usage(heap_profile=False)

        self.run_recovery_scenario()


class CloudInitialandIncrementalSecondaryIndexTest(InitialandIncrementalSecondaryIndexTest):

    """CLOUD - Measures time it takes to build index (both initial and incremental).

    There is no disabling of index updates in incremental building, index
    updating is conurrent to KV incremental load.
    """

    def __init__(self, *args):
        super().__init__(*args)
        self.remote.extract_cb(worker_home=self.worker_manager.WORKER_HOME)

    def print_index_disk_usage(self, text=""):
        self.print_average_rr()
        if self.test_config.gsi_settings.disable_perindex_stats:
            return

        if text:
            logger.info(f"{text}")

        disk_usage = self.remote.get_disk_usage(self.index_nodes[0],
                                                self.cluster_spec.index_path)
        logger.info(f"Disk usage:\n{disk_usage}")

        storage_stats = self.rest.get_index_storage_stats(self.index_nodes[0])
        logger.info(f"Index storage stats:\n{storage_stats.text}")

        heap_profile = self.remote.get_indexer_heap_profile(self.index_nodes[0])
        logger.info(f"Indexer heap profile:\n{heap_profile}")

        if self.storage == 'plasma':
            stats = self.rest.get_index_storage_stats_mm(self.index_nodes[0])
            logger.info(f"Index storage stats mm:\n{stats}")

        return self.remote.get_disk_usage(self.index_nodes[0],
                                          self.cluster_spec.index_path,
                                          human_readable=False)

    def _report_kpi(self, time_elapsed, index_type, unit="min"):
        self.reporter.post(
            *self.metrics.get_indexing_meta(value=time_elapsed,
                                            index_type=index_type,
                                            unit=unit,
                                            update_category=False)
        )

    def load_and_build_initial_index(self):
        self.load()
        self.wait_for_persistence()
        time_elapsed = self.build_secondaryindex()
        if not self.incremental_only:
            self.report_kpi(time_elapsed, 'Initial')
        self.print_average_rr()

    def run(self):
        self.download_certificate()
        self.remote.cloud_put_certificate(self.ROOT_CERTIFICATE, self.worker_manager.WORKER_HOME)
        self.load_and_build_initial_index()
        time_elapsed = self.build_incrindex()
        self.report_kpi(time_elapsed, 'Incremental')


class InitialandIncrementalandRecoverySecondaryIndexTest(InitialandIncrementalSecondaryIndexTest):

    def run_recovery_scenario(self):
        if self.run_recovery_test:
            # Measure recovery time for index
            self.remote.kill_process_on_index_node("indexer")
            start_time = time.time()
            self.monitor.wait_for_secindex_init_build_collections(
                self.index_nodes[0], self.indexes, recovery=True)
            recovery_time = time.time() - start_time
            self.report_kpi(recovery_time, 'Recovery')


class InitialandIncrementalDGMSecondaryIndexTest(InitialandIncrementalSecondaryIndexTest):

    """Run InitialandIncrementalSecondaryIndexTest in DGM mode."""

    def run(self):
        self.load_and_build_initial_index()

        self.build_incrindex()
        self.print_index_disk_usage()

        time_elapsed = self.build_incrindex()
        self.print_index_disk_usage()

        self.report_kpi(time_elapsed, 'Incremental')
        self.run_recovery_scenario()


class InitialandSingleIncrementalDGMSecondaryIndexTest(InitialandIncrementalSecondaryIndexTest):

    """Run InitialandIncrementalSecondaryIndexTest in DGM mode."""

    @with_stats
    def after_test(self):
        time.sleep(900)

    def run(self):
        self.load_and_build_initial_index()

        time_elapsed = self.build_incrindex()
        self.print_index_disk_usage()

        self.after_test()
        self.print_index_disk_usage()

        self.report_kpi(time_elapsed, 'Incremental')
        self.run_recovery_scenario()


class MultipleIncrementalSecondaryIndexTest(InitialandIncrementalSecondaryIndexTest):

    def __init__(self, *args):
        super().__init__(*args)
        self.memory_usage = {}
        self.disk_usage = {}

    def _report_kpi(self, usage_diff, memory_type, unit="GB"):
        usage_diff = float(usage_diff) / 2 ** 30
        usage_diff = round(usage_diff, 2)

        self.reporter.post(
            *self.metrics.get_memory_meta(value=usage_diff,
                                          memory_type=memory_type)
        )

    @with_stats
    def build_incrindex_multiple_times(self, num_times):
        numitems = self.test_config.load_settings.items + \
            self.test_config.access_settings.items

        for i in range(1, num_times + 1):
            self.access()

            self.monitor.wait_for_secindex_incr_build(self.index_nodes,
                                                      self.bucket,
                                                      list(self.indexes.keys()),
                                                      numitems)
            self.disk_usage[i] = self.print_index_disk_usage(
                text=f"After running incremental load for {i} iteration/s =>\n"
            )
            self.memory_usage[i] = self.remote.get_indexer_rss(self.index_nodes[0])
            time.sleep(30)

    def run(self):
        self.load()
        self.wait_for_persistence()

        self._build_secondaryindex()

        self.build_incrindex_multiple_times(self.incremental_load_iterations)

        # report memory usage diff
        self.report_kpi(self.memory_usage[6] - self.memory_usage[4], 'Memory usage difference')

        # report disk usage diff
        self.report_kpi(self.disk_usage[6] - self.disk_usage[4], 'Disk usage difference')

        self.run_recovery_scenario()


class InitialandIncrementalSecondaryIndexRebalanceTest(InitialandIncrementalSecondaryIndexTest):

    def rebalance(self, initial_nodes, nodes_after):
        for _, servers in self.cluster_spec.clusters:
            master = servers[0]
            ejected_nodes = []
            new_nodes = enumerate(
                servers[initial_nodes:nodes_after],
                start=initial_nodes
            )
            known_nodes = servers[:nodes_after]
            for i, node in new_nodes:
                self.rest.add_node(master, node)

            self.rest.rebalance(master, known_nodes, ejected_nodes)

    def run(self):
        self.load()
        self.wait_for_persistence()

        nodes_after = [0]
        initial_nodes = self.test_config.cluster.initial_nodes
        nodes_after[0] = initial_nodes[0] + 1
        self.rebalance(initial_nodes[0], nodes_after[0])
        time_elapsed = self.build_secondaryindex()
        self.print_index_disk_usage()
        self.report_kpi(time_elapsed, 'Initial')

        for master in self.cluster_spec.masters:
            self.monitor.monitor_rebalance(master)
        initial_nodes[0] += 1
        nodes_after[0] += 1
        self.rebalance(initial_nodes[0], nodes_after[0])
        time_elapsed = self.build_incrindex()
        self.print_index_disk_usage()
        self.report_kpi(time_elapsed, 'Incremental')


class InitialSecondaryIndexTest(InitialandIncrementalSecondaryIndexTest):

    """Measures time it takes to build index for the first time."""

    def run(self):
        self.load_and_build_initial_index()
        self.print_index_disk_usage()

        # Adding sleep to get log cleaner catch up
        if self.run_recovery_test:
            time.sleep(600)
        self.run_recovery_scenario()


class SecondaryIndexingScanTest(SecondaryIndexTest):

    """Apply moving scan workload and measure scan latency and average scan throughput."""

    COLLECTORS = {'secondary_stats': True,
                  'secondary_debugstats': True, 'secondary_debugstats_bucket': True,
                  'secondary_debugstats_index': True}

    def __init__(self, *args):
        super().__init__(*args)
        self.scan_thr = []

    def _report_kpi(self,
                    percentile_latencies,
                    scan_thr: float = 0,
                    time_elapsed: float = 0,
                    update_category = True):

        if time_elapsed != 0:
            if self.report_initial_build_time:
                title = str(self.test_config.showfast.title).split(",", 1)[1].strip()
                self.reporter.post(
                    *self.metrics.get_indexing_meta(value=time_elapsed,
                                                    index_type="Initial",
                                                    unit="min",
                                                    name=title)
                )
        else:
            title = (
                f"Secondary Scan Throughput (scanps) {str(self.test_config.showfast.title).strip()}"
            )
            self.reporter.post(
                *self.metrics.scan_throughput(scan_thr,
                                              metric_id_append_str="thr",
                                              title=title,
                                              update_category=update_category
                                              )
            )
            title = str(self.test_config.showfast.title).strip()
            self.reporter.post(
                *self.metrics.secondary_scan_latency_value(percentile_latencies[90],
                                                           percentile=90,
                                                           title=title,
                                                           update_category=update_category
                                                           ))
            self.reporter.post(
                *self.metrics.secondary_scan_latency_value(percentile_latencies[95],
                                                           percentile=95,
                                                           title=title,
                                                           update_category=update_category
                                                           ))

    def calculate_scan_latencies(self):

        scan_latencies = []
        percentile_latencies = []

        with open(self.SECONDARY_STATS_FILE, 'r') as f:
            reader = csv.reader(f)
            for row in reader:
                nth_lat_str = row[-1]
                nth_lat_val = nth_lat_str.split(":")[-1]
                val = nth_lat_val.strip()
                scan_latencies.append(float(val))

        for percentile in range(100):
            percentile_latencies.append(numpy.percentile(scan_latencies, percentile))

        return percentile_latencies

    def run(self):
        self.remove_statsfile()
        self.load()
        self.wait_for_persistence()

        initial_index_time = self.build_secondaryindex()
        self.report_kpi(0, 0, initial_index_time)
        self.access_bg()
        self.apply_scanworkload(path_to_tool="./opt/couchbase/bin/cbindexperf", is_ssl=self.is_ssl)
        scan_thr, row_thr = self.read_scanresults()
        percentile_latencies = self.calculate_scan_latencies()
        logger.info(f"Scan throughput: {scan_thr}")
        logger.info(f"Rows throughput: {row_thr}")
        self.print_index_disk_usage()
        self.report_kpi(percentile_latencies, scan_thr, 0)
        self.validate_num_connections()


class CloudSecondaryIndexingScanTest(SecondaryIndexingScanTest):

    """CLOUD - Apply moving scan workload and measure scan latency and average scan throughput."""

    def __init__(self, *args):
        super().__init__(*args)
        self.remote.extract_cb(worker_home=self.worker_manager.WORKER_HOME)

    def _report_kpi(self, percentile_latencies, scan_thr: float = 0, time_elapsed: float = 0):

        if time_elapsed != 0:
            if self.report_initial_build_time:
                title = str(self.test_config.showfast.title).split(",", 1)[1].strip()
                self.reporter.post(
                    *self.metrics.get_indexing_meta(value=time_elapsed,
                                                    index_type="Initial",
                                                    unit="min",
                                                    name=title)
                )
        else:
            title = (
                f"Secondary Scan Throughput (scanps) {str(self.test_config.showfast.title).strip()}"
            )
            self.reporter.post(
                *self.metrics.scan_throughput(scan_thr,
                                              metric_id_append_str="thr",
                                              title=title)
            )
            title = str(self.test_config.showfast.title).strip()
            self.reporter.post(
                *self.metrics.secondary_scan_latency_value(percentile_latencies[90],
                                                           percentile=90,
                                                           title=title))
            self.reporter.post(
                *self.metrics.secondary_scan_latency_value(percentile_latencies[95],
                                                           percentile=95,
                                                           title=title))

    def print_index_disk_usage(self):
        self.print_average_rr()
        if self.test_config.gsi_settings.disable_perindex_stats:
            return

        disk_usage = self.remote.get_disk_usage(self.index_nodes[0],
                                                self.cluster_spec.index_path)
        logger.info(f"Disk usage:\n{disk_usage}")

        storage_stats = self.rest.get_index_storage_stats(self.index_nodes[0])
        logger.info(f"Index storage stats:\n{storage_stats.text}")

        heap_profile = self.remote.get_indexer_heap_profile(self.index_nodes[0])
        logger.info(f"Indexer heap profile:\n{heap_profile}")

        if self.storage == 'plasma':
            stats = self.rest.get_index_storage_stats_mm(self.index_nodes[0])
            logger.info(f"Index storage stats mm:\n{stats}")

        return self.remote.get_disk_usage(self.index_nodes[0],
                                          self.cluster_spec.index_path,
                                          human_readable=False)

    def set_index_settings(self):
        logger.info('Setting index settings')
        index_nodes = self.cluster_spec.servers_by_role('index')
        if index_nodes:
            settings = self.test_config.gsi_settings.settings
            if settings:
                if self.dynamic_infra:
                    cluster = self.remote.get_cluster_config()
                    cluster['spec']['cluster']['indexStorageSetting'] = \
                        settings['indexer.settings.storage_mode']
                    self.remote.update_cluster_config(cluster)
                else:
                    for cluster_index_servers in \
                            self.cluster_spec.servers_by_cluster_and_role('index'):
                        index_node = cluster_index_servers[0]
                        self.rest.set_index_settings(index_node,
                                                     self.test_config.gsi_settings.settings)
                        cluster_settings = self.rest.get_index_settings(index_node)
                        cluster_settings = pretty_dict(self.rest.get_index_settings(index_node))
                        logger.info(f"Index settings: {cluster_settings}")

    def run(self):
        self.download_certificate()
        self.remote.cloud_put_certificate(self.ROOT_CERTIFICATE, self.worker_manager.WORKER_HOME)
        self.remove_statsfile()
        self.load()
        self.wait_for_persistence()
        self.set_index_settings()
        initial_index_time = self.build_secondaryindex()
        self.report_kpi(0, 0, initial_index_time)
        self.access_bg()
        if self.cluster_spec.capella_infrastructure:
            # Open ports for cbindex and cbindexperf
            self.cluster.open_capella_cluster_ports([SGPortRange(9100, 9105), SGPortRange(9999)])
        self.cloud_apply_scanworkload(path_to_tool="./opt/couchbase/bin/cbindexperf",
                                      is_ssl=self.is_ssl)
        self.remote.get_gsi_measurements(self.worker_manager.WORKER_HOME)
        scan_thr, row_thr = self.read_scanresults()
        percentile_latencies = self.calculate_scan_latencies()
        logger.info(f"Scan throughput: {scan_thr}")
        logger.info(f"Rows throughput: {row_thr}")
        self.report_kpi(percentile_latencies, scan_thr, 0)
        self.validate_num_connections()


class SecondaryIndexingThroughputTest(SecondaryIndexTest):

    """Apply scan workload and measure the average scan throughput."""

    def _report_kpi(self, scan_thr):
        self.reporter.post(
            *self.metrics.scan_throughput(scan_thr)
        )

    def run(self):
        self.load()
        self.wait_for_persistence()

        self.build_secondaryindex()
        self.access_bg()
        self.apply_scanworkload(path_to_tool="./opt/couchbase/bin/cbindexperf")
        scan_thr, row_thr = self.read_scanresults()
        logger.info(f"Scan throughput: {scan_thr}")
        logger.info(f"Rows throughput: {row_thr}")
        self.print_index_disk_usage()
        self.report_kpi(scan_thr)
        self.validate_num_connections()


class SecondaryIndexingThroughputRebalanceTest(SecondaryIndexingThroughputTest):

    """Measure the average scan throughput during rebalance."""

    def rebalance(self, initial_nodes, nodes_after):
        for _, servers in self.cluster_spec.clusters:
            master = servers[0]
            ejected_nodes = []
            new_nodes = enumerate(
                servers[initial_nodes:nodes_after],
                start=initial_nodes
            )
            known_nodes = servers[:nodes_after]
            for i, node in new_nodes:
                self.rest.add_node(master, node)

            self.rest.rebalance(master, known_nodes, ejected_nodes)

    def run(self):
        self.load()
        self.wait_for_persistence()

        self.build_secondaryindex()
        self.access_bg()
        nodes_after = [0]
        initial_nodes = self.test_config.cluster.initial_nodes
        nodes_after[0] = initial_nodes[0] + 1
        self.rebalance(initial_nodes[0], nodes_after[0])
        self.apply_scanworkload(path_to_tool="./opt/couchbase/bin/cbindexperf")
        scan_thr, row_thr = self.read_scanresults()
        logger.info(f"Scan throughput: {scan_thr}")
        logger.info(f"Rows throughput: {row_thr}")
        self.print_index_disk_usage()
        self.report_kpi(scan_thr)
        self.validate_num_connections()


class InitialIncrementalScanThroughputTest(InitialandIncrementalDGMSecondaryIndexTest):

    def __init__(self, *args):
        super().__init__(*args)
        self.run_recovery_test_local = self.run_recovery_test
        self.run_recovery_test = 0

    def _report_kpi(self, *args):
        if len(args) == 1:
            self.report_throughput_kpi(*args)

    def report_throughput_kpi(self, scan_thr):
        self.reporter.post(
            *self.metrics.scan_throughput(scan_thr)
        )

    def run(self):
        self.remove_statsfile()
        super().run()
        self.access_bg()
        self.apply_scanworkload(path_to_tool="./opt/couchbase/bin/cbindexperf")
        scan_thr, row_thr = self.read_scanresults()
        logger.info(f"Scan throughput: {scan_thr}")
        logger.info(f"Rows throughput: {row_thr}")
        self.print_index_disk_usage()
        self.report_kpi(scan_thr)
        self.validate_num_connections()

        self.run_recovery_test = self.run_recovery_test_local
        self.run_recovery_scenario()


class InitialIncrementalMovingScanThroughputTest(InitialIncrementalScanThroughputTest):

    """Apply moving scan workload and measure the scan throughput."""

    def __init__(self, *args):
        super().__init__(*args)
        self.scan_thr = []

    def get_config(self):
        with open(f"{self.configfile}") as config_file:
            config_data = json.load(config_file)
        return config_data['ScanSpecs'][0]['NInterval'], config_data['Concurrency']

    def get_throughput(self) -> float:
        """Parse statsfile created by cbindexperf and calculate the throughput.

        interval - number of scans after which entry made in statsfile
        concurrency - number of concurrent routines making scans

        Format for statsfile is-
        id:1, rows:0, duration:8632734534, Nth-latency:16686556
        id:1, rows:0, duration:3403693509, Nth-latency:6859285
        """
        duration = 0
        lines = 0
        with open(self.SECONDARY_STATS_FILE, 'r') as csvfile:
            csv_reader = csv.reader(csvfile, delimiter=',')
            for row in csv_reader:
                duration += int(row[2].split(":")[1])
                lines += 1
        interval, concurrency = self.get_config()
        return lines * interval / (duration / 1000000000 / concurrency)

    def calc_throughput(self) -> float:
        """Calculate average throughput from list of throughput's."""
        logger.info(f"Throughputs collected over hot workloads: {self.scan_thr}")
        return sum(self.scan_thr) / len(self.scan_thr)

    @with_stats
    def apply_scanworkload(self, path_to_tool="./opt/couchbase/bin/cbindexperf"):
        """Apply moving scan workload and collect throughput for each load."""
        rest_username, rest_password = self.cluster_spec.rest_credentials

        t = 0
        while t < self.scan_time:
            self.change_scan_range(t)
            run_cbindexperf(path_to_tool, self.index_nodes[0], rest_username,
                            rest_password, self.configfile, run_in_background=True,
                            collect_profile=False)
            time.sleep(self.test_config.access_settings.working_set_move_time)
            kill_process("cbindexperf")
            self.scan_thr.append(self.get_throughput())
            t += self.test_config.access_settings.working_set_move_time

    def run(self):
        self.remove_statsfile()
        InitialandIncrementalDGMSecondaryIndexTest.run(self)
        self.access_bg()
        self.apply_scanworkload(path_to_tool="./opt/couchbase/bin/cbindexperf")
        scan_throughput = self.calc_throughput()
        self.print_index_disk_usage()
        self.report_kpi(scan_throughput)
        self.validate_num_connections()

        self.run_recovery_test = self.run_recovery_test_local
        self.run_recovery_scenario()


class SecondaryIndexingScanLatencyTest(SecondaryIndexTest):

    """Apply scan workload and measure the scan latency."""

    COLLECTORS = {'secondary_stats': True, 'secondary_latency': True,
                  'secondary_debugstats': True, 'secondary_debugstats_bucket': True,
                  'secondary_debugstats_index': True}

    def _report_kpi(self, *args):
        self.reporter.post(
            *self.metrics.secondary_scan_latency(percentile=90)
        )
        self.reporter.post(
            *self.metrics.secondary_scan_latency(percentile=95)
        )

    def run(self):
        self.remove_statsfile()
        self.load()
        self.wait_for_persistence()

        self.build_secondaryindex()
        self.access_bg()
        self.apply_scanworkload(path_to_tool="./opt/couchbase/bin/cbindexperf")
        self.print_index_disk_usage()
        self.report_kpi()
        self.validate_num_connections()


class ScanOverlapWorkloadTest(SecondaryIndexingScanTest):

    def run(self):
        self.remove_statsfile()
        self.load()
        self.wait_for_persistence()
        self.build_secondaryindex()
        self.print_index_disk_usage()

        access_settings = copy.deepcopy(self.test_config.access_settings)
        access_settings.collections = access_settings.split_workload
        access_settings.throughput = int(access_settings.split_workload_throughput)
        access_settings.workers = int(access_settings.split_workload_workers)

        self.access_bg(settings=access_settings)
        self.access_bg()
        self.apply_scanworkload(path_to_tool="./opt/couchbase/bin/cbindexperf")
        scan_thr, row_thr = self.read_scanresults()
        percentile_latencies = self.calculate_scan_latencies()
        logger.info(f"Scan throughput: {scan_thr}")
        logger.info(f"Rows throughput: {row_thr}")
        self.print_index_disk_usage()
        self.report_kpi(percentile_latencies, scan_thr, 0)
        self.validate_num_connections()


class SecondaryIndexingScanLatencyLongevityTest(SecondaryIndexingScanLatencyTest):

    @with_stats
    def apply_scanworkload(self, path_to_tool="./opt/couchbase/bin/cbindexperf"):
        rest_username, rest_password = self.cluster_spec.rest_credentials

        t = 0
        while t < self.scan_time:
            run_cbindexperf(path_to_tool, self.index_nodes[0], rest_username,
                            rest_password, self.configfile, run_in_background=True,
                            collect_profile=False)
            time.sleep(3600)
            kill_process("cbindexperf")
            t += 3600

    def run(self):
        self.remove_statsfile()
        self.load()
        self.wait_for_persistence()

        self.build_secondaryindex()
        self.access_bg()
        self.apply_scanworkload(path_to_tool="./opt/couchbase/bin/cbindexperf")
        self.print_index_disk_usage()


class SecondaryIndexingScanLatencyRebalanceTest(SecondaryIndexingScanLatencyTest):

    """Apply scan workload and measure the scan latency during rebalance."""

    def rebalance(self, initial_nodes, nodes_after):
        for _, servers in self.cluster_spec.clusters:
            master = servers[0]
            ejected_nodes = []
            new_nodes = enumerate(
                servers[initial_nodes:nodes_after],
                start=initial_nodes
            )
            known_nodes = servers[:nodes_after]
            for i, node in new_nodes:
                self.rest.add_node(master, node)

            self.rest.rebalance(master, known_nodes, ejected_nodes)

    def run(self):
        self.remove_statsfile()
        self.load()
        self.wait_for_persistence()

        nodes_after = [0]
        initial_nodes = self.test_config.cluster.initial_nodes
        nodes_after[0] = initial_nodes[0] + 1
        self.build_secondaryindex()
        self.access_bg()
        self.rebalance(initial_nodes[0], nodes_after[0])
        self.apply_scanworkload(path_to_tool="./opt/couchbase/bin/cbindexperf")
        self.print_index_disk_usage()
        self.report_kpi()
        self.validate_num_connections()


class InitialIncrementalScanLatencyTest(InitialandIncrementalDGMSecondaryIndexTest):

    """Apply scan workload and measure the scan latency.

    The test perform initial index build, then incremental index build and then
    applies scan workload against the 2i server and measures scan latency for
    moving workload.
    """

    COLLECTORS = {'secondary_stats': True, 'secondary_latency': True,
                  'secondary_debugstats': True, 'secondary_debugstats_bucket': True,
                  'secondary_debugstats_index': True}

    def __init__(self, *args):
        super().__init__(*args)
        self.run_recovery_test_local = self.run_recovery_test
        self.run_recovery_test = 0

    def _report_kpi(self, *args):
        if len(args):
            super()._report_kpi(*args)
        else:
            self.report_latency_kpi()

    def report_latency_kpi(self):
        self.reporter.post(
            *self.metrics.secondary_scan_latency(percentile=90)
        )
        self.reporter.post(
            *self.metrics.secondary_scan_latency(percentile=95)
        )

    def run(self):
        self.remove_statsfile()
        super().run()
        self.access_bg()
        self.apply_scanworkload(path_to_tool="./opt/couchbase/bin/cbindexperf")
        self.print_index_disk_usage()
        self.report_kpi()
        self.validate_num_connections()

        self.run_recovery_test = self.run_recovery_test_local
        self.run_recovery_scenario()


class InitialIncrementalScanTest(InitialandIncrementalDGMSecondaryIndexTest):

    """Apply scan workload and measure the scan latency.

    The test perform initial index build, then incremental index build and then
    applies scan workload against the 2i server and measures scan latency for
    moving workload.
    """

    COLLECTORS = {'secondary_stats': True, 'secondary_latency': True,
                  'secondary_debugstats': True, 'secondary_debugstats_bucket': True,
                  'secondary_debugstats_index': True}

    def __init__(self, *args):
        super().__init__(*args)
        self.run_recovery_test_local = self.run_recovery_test
        self.run_recovery_test = 0

    def _report_kpi(self, *args):
        if len(args) == 1:
            self.report_scan_kpi(*args)
        else:
            super()._report_kpi(*args)

    def report_throughput_kpi(self, scan_thr):
        self.reporter.post(
            *self.metrics.scan_throughput(scan_thr)
        )

    def report_scan_kpi(self, scan_thr):
        self.reporter.post(
            *self.metrics.secondary_scan_latency(percentile=90)
        )
        self.reporter.post(
            *self.metrics.secondary_scan_latency(percentile=95)
        )
        self.reporter.post(
            *self.metrics.scan_throughput(scan_thr)
        )

    def run(self):
        self.remove_statsfile()
        self.load_and_build_initial_index()

        time_elapsed = self.build_incrindex()
        self.print_index_disk_usage()

        self.report_kpi(time_elapsed, 'Incremental')
        self.access_bg()
        self.apply_scanworkload(path_to_tool="./opt/couchbase/bin/cbindexperf")
        scan_thr, row_thr = self.read_scanresults()
        logger.info(f"Scan throughput: {scan_thr}")
        logger.info(f"Rows throughput: {row_thr}")
        self.report_kpi(scan_thr)
        self.validate_num_connections()

        self.run_recovery_test = self.run_recovery_test_local
        self.run_recovery_scenario()


class InitialIncrementalMovingScanLatencyTest(InitialIncrementalScanLatencyTest):

    @with_stats
    def apply_scanworkload(self, path_to_tool="./opt/couchbase/bin/cbindexperf"):
        rest_username, rest_password = self.cluster_spec.rest_credentials

        t = 0
        while t < self.scan_time:
            self.change_scan_range(t)
            run_cbindexperf(path_to_tool, self.index_nodes[0], rest_username,
                            rest_password, self.configfile, run_in_background=True,
                            collect_profile=False)
            time.sleep(self.test_config.access_settings.working_set_move_time)
            kill_process("cbindexperf")
            t += self.test_config.access_settings.working_set_move_time


class SecondaryIndexingDocIndexingLatencyTest(SecondaryIndexingScanLatencyTest):

    COLLECTORS = {'secondary_stats': True, 'secondary_latency': True,
                  'secondary_debugstats': True, 'secondary_debugstats_bucket': True,
                  'secondary_debugstats_index': True, "secondary_index_latency": True}

    def _report_kpi(self):
        self.reporter.post(
            *self.metrics.secondary_scan_latency(percentile=90)
        )

    def run(self):
        self.remove_statsfile()
        self.load()
        self.wait_for_persistence()

        self._build_secondaryindex()
        self.access_bg()
        self.apply_scanworkload()
        self.report_kpi()


class SecondaryIndexingMultiScanTest(SecondaryIndexingScanLatencyTest):

    COLLECTORS = {'secondary_stats': True,
                  'secondary_debugstats': True, 'secondary_debugstats_bucket': True,
                  'secondary_debugstats_index': True}

    def _report_kpi(self, multifilter_time, independent_time):
        time_diff = independent_time - multifilter_time
        self.reporter.post(
            *self.metrics.multi_scan_diff(time_diff)
        )

    @staticmethod
    def read_duration_from_results():
        with open('result.json') as result_file:
            resdata = json.load(result_file)
        return resdata['Duration']

    def apply_scanworkload_configfile(self, configfile):
        self.configfile = configfile
        return self.apply_scanworkload(path_to_tool="./opt/couchbase/bin/cbindexperf")

    def apply_scanworkloads(self):
        total_time = 0
        for configfile in self.configfiles:
            self.apply_scanworkload_configfile(configfile)
            diff = self.read_duration_from_results()
            logger.info(f"Config File: {configfile} - Time taken: {diff}")
            total_time += diff
        return total_time

    def apply_scan_multifilter_workload(self):
        self.apply_scanworkload_configfile(self.configfile)
        return self.read_duration_from_results()

    def run(self):
        self.remove_statsfile()
        self.load()
        self.wait_for_persistence()

        self.build_secondaryindex()

        self.access_bg()

        multifilter_time = self.apply_scan_multifilter_workload()
        logger.info(f"Multifilter time taken: {multifilter_time}")

        independent_time = self.apply_scanworkloads()
        logger.info(f"Independent filters time taken: {independent_time}")

        self.report_kpi(multifilter_time, independent_time)


class CreateBackupandRestoreIndexTest(SecondaryIndexTest):

    """Measure time to create indexes, to backup and to restore indexes."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.index_defns = {}

    def _report_kpi(self, time_elapsed, index_type, unit="min"):
        self.reporter.post(
            *self.metrics.get_ddl_time(value=time_elapsed,
                                       index_type=index_type,
                                       unit=unit)
        )

    @with_stats
    @timeit
    def run_create_index(self, create_options):
        status, error = run_cbindex(self.local_path_to_cbindex, create_options, self.index_nodes)
        if status != 0:
            raise Exception(f"Cbindex command failed with {error}")
        self.monitor.wait_for_secindex_init_build_collections(self.index_nodes[0],
                                                              self.indexes,
                                                              recovery=False,
                                                              created=True)

    @with_stats
    @timeit
    def backup(self):
        self.index_defns = self.rest.backup_index(self.index_nodes[0], self.bucket)

    @with_stats
    @timeit
    def restore(self):
        self.rest.restore_index(self.index_nodes[0], self.bucket, self.index_defns,
                                self.bucket, self.bucket)
        self.monitor.wait_for_secindex_init_build_collections(self.index_nodes[0],
                                                              self.indexes,
                                                              recovery=False,
                                                              created=True)

    def drop_all_indexes(self):
        logger.info('Dropping all indexes')
        self.rest.delete_bucket(self.master_node, self.bucket)
        self.monitor.wait_for_all_indexes_dropped(self.index_nodes)
        logger.info('Recreate buckets and collections')
        self.cluster.create_buckets()
        self.cluster.create_collections()

    def run(self):
        logger.info('Creating Secondary Indexes')
        if self.test_config.collection.collection_map:
            create_options = self.batch_create_index_collection_options(self.indexes, self.storage)
            time_elapsed = self.run_create_index(create_options)

        self.report_kpi(time_elapsed, "Create")

        for server in self.rest.get_active_nodes_by_role(self.master_node, 'index'):
            logger.info(f"{server} : {self.rest.indexes_instances_per_node(server)} Indexes")

        time_to_backup = self.backup()
        self.drop_all_indexes()
        time_to_restore = self.restore()

        self.report_kpi(time_to_backup, "Backup", "seconds")
        self.report_kpi(time_to_restore, "Restore", "seconds")


class CreateBackupandRestoreIndexTestWithRebalance(CreateBackupandRestoreIndexTest):

    """Measure time to create indexes, to backup and to restore indexes with rebalance."""

    @with_stats
    @with_profiles
    def rebalance_indexer(self):
        self.rebalance(services="index")

    def run(self):
        create_options = self.batch_create_index_collection_options(self.indexes, self.storage)
        self.run_create_index(create_options)

        time_to_backup = self.backup()
        self.drop_all_indexes()
        self.rebalance_indexer()
        time_to_restore = self.restore()

        self.report_kpi(time_to_backup, "Backup", "seconds")
        self.report_kpi(time_to_restore, "Restore", "seconds")


class SecondaryRebalanceTest(SecondaryIndexingScanTest, RebalanceTest):

    ALL_HOSTNAMES = True

    """Measure rebalance time for indexer with scan and access workload."""

    COLLECTORS = {'secondary_stats': True, 'secondary_latency': True,
                  'secondary_debugstats': True, 'secondary_debugstats_bucket': True}

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.rebalance_settings = self.test_config.rebalance_settings
        self.update_category = True

    def get_config(self):
        with open(f"{self.configfile}") as config_file:
            config_data = json.load(config_file)
        return config_data['ScanSpecs'][0]['NInterval'], config_data['Concurrency']

    def get_throughput(self) -> float:
        duration = 0
        lines = 0
        with open(self.SECONDARY_STATS_FILE, 'r') as csvfile:
            csv_reader = csv.reader(csvfile, delimiter=',')
            for row in csv_reader:
                duration += int(row[2].split(":")[1])
                lines += 1
        interval, concurrency = self.get_config()
        logger.info(f"interval: {interval}, concurrency: {concurrency}, duration: {duration}")
        return lines * interval / (duration / 1000000000 / concurrency)

    def pre_rebalance(self):
        super().pre_rebalance()
        if self.shard_affinity:
            if create_build_tuple(self.build) > (7, 6, 0, 2037):
                self.monitor.wait_for_snapshot_persistence(self.index_nodes)

    def exclude_nodes_from_planner(self):
        """Keep the configured nodes out of the indexer's rebalance plan."""
        if not self.test_config.gsi_settings.excludeNode:
            return

        planner_settings = {"excludeNode": self.test_config.gsi_settings.excludeNode}
        for node in self.rest.get_active_nodes_by_role(self.master_node, "index"):
            logger.info(f"setting planner settings {planner_settings}")
            self.rest.set_planner_settings(node, planner_settings)
            meta = self.rest.get_index_metadata(node)
            logger.info(f"Index Metadata: {pretty_dict(meta['localSettings'])}")

    def log_index_instances(self, tolerate_missing: bool = False):
        """Log the index instance count per node.

        After a rebalance the service may be gone from a node, so `tolerate_missing` skips
        the retries and keeps the failure out of the test.
        """
        for server in self.index_nodes:
            try:
                instances = self.rest.indexes_instances_per_node(
                    server, with_retry=not tolerate_missing
                )
                logger.info(f"{server} : {instances} Indexes")
            except Exception:
                if not tolerate_missing:
                    raise

    def run(self):
        self.remove_statsfile()
        self.load()
        self.wait_for_persistence()

        build_time = self.build_secondaryindex()
        logger.info(f"indexer build completed in {build_time}")
        self.log_index_instances()
        self.print_index_disk_usage()
        self.access_bg()
        self.apply_scanworkload(path_to_tool="./opt/couchbase/bin/cbindexperf",
                                run_in_background=True)
        self.exclude_nodes_from_planner()

        self.rebalance_indexer()
        logger.info("Indexes after rebalance")
        self.log_index_instances(tolerate_missing=True)

        self.report_kpi(rebalance_time=True)
        kill_process("cbindexperf")
        scan_thr = self.get_throughput()
        percentile_latencies = self.calculate_scan_latencies()
        logger.info(f"Scan throughput: {scan_thr}")
        self.print_index_disk_usage()
        self.report_kpi(percentile_latencies, scan_thr)
        self.validate_num_connections()

    @with_stats
    @with_profiles
    def rebalance_indexer(self, services="index"):
        self.rebalance(services)

    def _report_kpi(self,
                    percentile_latencies=0,
                    scan_thr: float = 0,
                    rebalance_time: bool = False):

        if rebalance_time:
            self.reporter.post(*self.metrics.rebalance_time(self.rebalance_time))
        else:
            title = (
                f"Secondary Scan Throughput (scanps) {str(self.test_config.showfast.title).strip()}"
            )
            self.reporter.post(
                *self.metrics.scan_throughput(
                    scan_thr,
                    metric_id_append_str="thr",
                    title=title,
                    update_category=self.update_category,
                )
            )
            title = str(self.test_config.showfast.title).strip()
            self.reporter.post(
                *self.metrics.secondary_scan_latency_value(
                    percentile_latencies[90],
                    percentile=90,
                    title=title,
                    update_category=self.update_category,
                )
            )
            self.reporter.post(
                *self.metrics.secondary_scan_latency_value(
                    percentile_latencies[95],
                    percentile=95,
                    title=title,
                    update_category=self.update_category,
                )
            )


class CapellaSecondaryRebalanceTest(SecondaryRebalanceTest, CapellaRebalanceTest):

    """Measure indexer rebalance time on Capella, with scan and access workload.

    The rebalance goes through the Capella control plane rather than ns_server, so
    `CapellaRebalanceTest` has to win the MRO for `_rebalance` and `post_rebalance`.
    """

    COLLECTORS = {'secondary_stats': True, 'secondary_latency': True,
                  'secondary_debugstats': True, 'secondary_debugstats_bucket': True}

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.remote.extract_cb(worker_home=self.worker_manager.WORKER_HOME)

    @with_stats
    def rebalance_indexer(self, services="index"):
        # `self.rebalance` already carries @with_stats and @with_profiles.
        self.rebalance(services)

    def run(self):
        self.download_certificate()
        self.remote.cloud_put_certificate(self.ROOT_CERTIFICATE, self.worker_manager.WORKER_HOME)
        self.remove_statsfile()
        self.load()
        self.wait_for_persistence()

        self.build_secondaryindex()
        self.log_index_instances()
        self.print_average_rr()
        self.access_bg()
        self.cloud_apply_scanworkload(path_to_tool="./opt/couchbase/bin/cbindexperf",
                                      run_in_background=True, is_ssl=self.is_ssl)
        self.exclude_nodes_from_planner()

        self.rebalance_indexer()
        logger.info("Indexes after rebalance")
        self.log_index_instances(tolerate_missing=True)

        self.report_kpi(rebalance_time=True)
        self.remote.kill_client_process("cbindexperf")
        self.remote.get_gsi_measurements(self.worker_manager.WORKER_HOME)
        scan_thr = self.get_throughput()
        percentile_latencies = self.calculate_scan_latencies()
        logger.info(f"Scan throughput: {scan_thr}")
        self.print_average_rr()
        self.report_kpi(percentile_latencies, scan_thr)


class CapellaSecondaryRebalanceTestWithoutScan(CapellaSecondaryRebalanceTest):

    """Measure indexer rebalance time on Capella, with access workload only."""

    def run(self):
        self.download_certificate()
        self.remote.cloud_put_certificate(self.ROOT_CERTIFICATE, self.worker_manager.WORKER_HOME)
        self.remove_statsfile()
        self.load()
        self.wait_for_persistence()

        self.build_secondaryindex()
        self.log_index_instances()
        self.print_average_rr()
        self.access_bg()
        self.exclude_nodes_from_planner()

        self.rebalance_indexer()
        logger.info("Indexes after rebalance")
        self.log_index_instances(tolerate_missing=True)

        self.print_average_rr()
        self.report_kpi(rebalance_time=True)


class DynamicServiceSecondaryRebalanceTest(SecondaryRebalanceTest, DynamicServiceRebalanceTest):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.update_category = False


class SecondaryIndexingThroughputCompactAllTest(SecondaryIndexTest):

    """Apply scan workload and measure the average scan throughput."""

    def _report_kpi(self, scan_thr):
        self.reporter.post(
            *self.metrics.scan_throughput(scan_thr)
        )

    def set_plasma_diag(self):
        ids = self.rest.get_plasma_dbs(self.index_nodes[0])
        for id in ids:
            self.rest.set_plasma_diag(self.index_nodes[0], "compactAll", id)

    def run(self):
        self.load()
        self.wait_for_persistence()

        self.build_secondaryindex()
        self.set_plasma_diag()
        self.apply_scanworkload(path_to_tool="./opt/couchbase/bin/cbindexperf")
        scan_thr, row_thr = self.read_scanresults()
        logger.info(f"Scan throughput: {scan_thr}")
        logger.info(f"Rows throughput: {row_thr}")
        self.print_index_disk_usage()
        self.report_kpi(scan_thr)
        self.validate_num_connections()


class SecondaryIndexingThroughputCompressAllTest(SecondaryIndexTest):

    """Apply scan workload and measure the average scan throughput."""

    def _report_kpi(self, scan_thr):
        self.reporter.post(
            *self.metrics.scan_throughput(scan_thr)
        )

    def set_plasma_diag(self):
        ids = self.rest.get_plasma_dbs(self.index_nodes[0])
        for id in ids:
            self.rest.set_plasma_diag(self.index_nodes[0], "compactAll", id)
        for id in ids:
            self.rest.set_plasma_diag(self.index_nodes[0], "persistAll", id)
        for id in ids:
            self.rest.set_plasma_diag(self.index_nodes[0], "compressAll", id)

    def run(self):
        self.load()
        self.wait_for_persistence()

        self.build_secondaryindex()
        self.set_plasma_diag()
        self.apply_scanworkload(path_to_tool="./opt/couchbase/bin/cbindexperf")
        scan_thr, row_thr = self.read_scanresults()
        logger.info(f"Scan throughput: {scan_thr}")
        logger.info(f"Rows throughput: {row_thr}")
        self.print_index_disk_usage()
        self.report_kpi(scan_thr)
        self.validate_num_connections()


class SecondaryIndexingThroughputEvictAllTest(SecondaryIndexTest):

    """Apply scan workload and measure the average scan throughput."""

    def _report_kpi(self, scan_thr):
        self.reporter.post(
            *self.metrics.scan_throughput(scan_thr)
        )

    def set_plasma_diag(self):
        ids = self.rest.get_plasma_dbs(self.index_nodes[0])
        for id in ids:
            self.rest.set_plasma_diag(self.index_nodes[0], "compactAll", id)
        for id in ids:
            self.rest.set_plasma_diag(self.index_nodes[0], "persistAll", id)
        for id in ids:
            self.rest.set_plasma_diag(self.index_nodes[0], "evictAll", id)

    def run(self):
        self.load()
        self.wait_for_persistence()

        self.build_secondaryindex()
        self.set_plasma_diag()
        self.apply_scanworkload(path_to_tool="./opt/couchbase/bin/cbindexperf")
        scan_thr, row_thr = self.read_scanresults()
        logger.info(f"Scan throughput: {scan_thr}")
        logger.info(f"Rows throughput: {row_thr}")
        self.print_index_disk_usage()
        self.report_kpi(scan_thr)
        self.validate_num_connections()


class InitialIncrementalMovingScanLatencyTestColdScans(InitialIncrementalMovingScanLatencyTest):

    def change_scan_range(self, iteration):
        working_set = self.test_config.access_settings.working_set / 100
        num_hot_items = int(self.test_config.access_settings.items * working_set)

        with open(self.configfile, "r") as json_file:
            data = json.load(json_file)

        if iteration == 0:
            old_start = num_hot_items * 2
        else:
            old_start = data["ScanSpecs"][0]["Low"][0].split("-")
            old_start = old_start[0] if len(old_start) == 1 else old_start[1]

        # predict next hot_load_start
        start = (int(old_start) + self.test_config.access_settings.working_set_moving_docs) % \
                (self.test_config.access_settings.items - num_hot_items)
        end = (start + num_hot_items)

        logger.info(f"new start {start} new end {end}")
        data["ScanSpecs"][0]["Low"][0] = decimal_fmtr(start, prefix='')
        data["ScanSpecs"][0]["High"][0] = decimal_fmtr(end, prefix='')

        with open(self.configfile, "w") as json_file:
            json_file.write(json.dumps(data))

    def run(self):
        self.load_and_build_initial_index()
        time_elapsed = self.build_incrindex()
        self.print_index_disk_usage()
        self.report_kpi(time_elapsed, 'Incremental')

        self.remove_statsfile()
        self.access_bg()
        self.apply_scanworkload(path_to_tool="./opt/couchbase/bin/cbindexperf")
        self.print_index_disk_usage()
        self.report_kpi()
        self.validate_num_connections()


class InitialIncrementalMovingScanLatencyTestMixedScans \
        (InitialIncrementalMovingScanLatencyTestColdScans):

    def change_scan_range(self, iteration):
        working_set = self.test_config.access_settings.working_set / 100
        num_hot_items = int(self.test_config.access_settings.items * working_set)
        iteration = iteration / self.test_config.access_settings.working_set_move_time
        moving_docs = self.test_config.access_settings.working_set_moving_docs * iteration
        offset = num_hot_items + moving_docs

        with open(self.configfile, "r") as json_file:
            data = json.load(json_file)

        if iteration == 0:
            old_start = num_hot_items
        elif iteration % 2 == 0:
            # Cold Scans
            old_start = offset
        else:
            # Hot Scans
            old_start = offset + num_hot_items

            # predict next hot_load_start
        start = (int(old_start) + self.test_config.access_settings.working_set_moving_docs) % \
                (self.test_config.access_settings.items - num_hot_items)
        end = (start + num_hot_items)

        logger.info(f"new start {start} new end {end}")
        data["ScanSpecs"][0]["Low"][0] = decimal_fmtr(start, prefix='')
        data["ScanSpecs"][0]["High"][0] = decimal_fmtr(end, prefix='')

        with open(self.configfile, "w") as json_file:
            json_file.write(json.dumps(data))


class MovingScanThroughputTestColdScan(InitialIncrementalMovingScanThroughputTest):

    def change_scan_range(self, iteration):
        working_set = self.test_config.access_settings.working_set / 100
        num_hot_items = int(self.test_config.access_settings.items * working_set)

        with open(self.configfile, "r") as json_file:
            data = json.load(json_file)

        if iteration == 0:
            old_start = num_hot_items * 2
        else:
            old_start = data["ScanSpecs"][0]["Low"][0].split("-")
            old_start = old_start[0] if len(old_start) == 1 else old_start[1]

        # predict next hot_load_start
        start = (int(old_start) + self.test_config.access_settings.working_set_moving_docs) % \
                (self.test_config.access_settings.items - num_hot_items)
        end = (start + num_hot_items)

        logger.info(f"new start {start} new end {end}")
        data["ScanSpecs"][0]["Low"][0] = decimal_fmtr(start, prefix='')
        data["ScanSpecs"][0]["High"][0] = decimal_fmtr(end, prefix='')

        with open(self.configfile, "w") as json_file:
            json_file.write(json.dumps(data))

    def run(self):
        self.remove_statsfile()
        self.load_and_build_initial_index()

        self.access_bg()
        self.apply_scanworkload(path_to_tool="./opt/couchbase/bin/cbindexperf")
        scan_throughput = self.calc_throughput()
        self.print_index_disk_usage()
        self.report_kpi(scan_throughput)
        self.validate_num_connections()


class MovingScanThroughputTestMixScan(MovingScanThroughputTestColdScan):
    def change_scan_range(self, iteration):
        working_set = self.test_config.access_settings.working_set / 100
        num_hot_items = int(self.test_config.access_settings.items * working_set)
        iteration = iteration / self.test_config.access_settings.working_set_move_time
        moving_docs = self.test_config.access_settings.working_set_moving_docs * iteration
        offset = num_hot_items + moving_docs

        with open(self.configfile, "r") as json_file:
            data = json.load(json_file)

        if iteration == 0:
            old_start = num_hot_items
        elif iteration % 2 == 0:
            # Cold Scans
            old_start = offset
        else:
            # Hot Scans
            old_start = offset + num_hot_items

            # predict next hot_load_start
        start = (int(old_start) + self.test_config.access_settings.working_set_moving_docs) % \
                (self.test_config.access_settings.items - num_hot_items)
        end = (start + num_hot_items)

        logger.info(f"new start {start} new end {end}")
        data["ScanSpecs"][0]["Low"][0] = decimal_fmtr(start, prefix='')
        data["ScanSpecs"][0]["High"][0] = decimal_fmtr(end, prefix='')

        with open(self.configfile, "w") as json_file:
            json_file.write(json.dumps(data))


class SecondaryIndexingThroughputNoAccessTest(SecondaryIndexingThroughputTest):
    COLLECTORS = {'secondary_stats': True, 'secondary_debugstats': True,  'secondary_latency': True,
                  'secondary_debugstats_bucket': True, 'secondary_debugstats_index': True}

    def remove_resultfile(self):
        rmfile = "rm -f {}".format("result.json")
        status = subprocess.call(rmfile, shell=True)
        if status != 0:
            raise Exception('existing scan result file could not be removed')
        else:
            logger.info('Existing scan result file removed')

    def calculate_scan_latencies(self):

        scan_latencies = []
        percentile_latencies = []

        with open(self.SECONDARY_STATS_FILE, 'r') as f:
            reader = csv.reader(f)
            for row in reader:
                nth_lat_str = row[-1]
                nth_lat_val = nth_lat_str.split(":")[-1]
                val = nth_lat_val.strip()
                scan_latencies.append(float(val))

        for percentile in range(100):
            percentile_latencies.append(numpy.percentile(scan_latencies, percentile))

        return percentile_latencies

    def _report_kpi(self,
                    percentile_latencies,
                    scan_thr: float = 0,
                    time_elapsed: float = 0):

        if time_elapsed != 0:
            if self.report_initial_build_time:
                title = str(self.test_config.showfast.title).split(",", 1)[1].strip()
                self.reporter.post(
                    *self.metrics.get_indexing_meta(value=time_elapsed,
                                                    index_type="Initial",
                                                    unit="min",
                                                    name=title)
                )
        else:
            title = (
                f"Secondary Scan Throughput (scanps) {str(self.test_config.showfast.title).strip()}"
            )
            self.reporter.post(
                *self.metrics.scan_throughput(scan_thr,
                                              metric_id_append_str="thr",
                                              title=title)
            )
            title = str(self.test_config.showfast.title).strip()
            self.reporter.post(
                *self.metrics.secondary_scan_latency_value(percentile_latencies[90],
                                                           percentile=90,
                                                           title=title))
            self.reporter.post(
                *self.metrics.secondary_scan_latency_value(percentile_latencies[95],
                                                           percentile=95,
                                                           title=title))

    def run(self):
        self.load()
        self.wait_for_persistence()

        time_elapsed = self.build_secondaryindex()
        self.report_kpi(0, 0, time_elapsed)
        time.sleep(900)

        self.apply_scanworkload(path_to_tool="./opt/couchbase/bin/cbindexperf")
        self.remove_resultfile()
        with open(self.configfile, "r") as json_file:
            data = json.load(json_file)
        for spec in data["ScanSpecs"]:
            spec["Repeat"] = spec["Repeat"] * 5
        with open(self.configfile, "w") as json_file:
            json_file.write(json.dumps(data))
        logger.info(f"updated cbindexperf config file: \n {data}")
        self.apply_scanworkload(path_to_tool="./opt/couchbase/bin/cbindexperf")
        scan_thr, row_thr = self.read_scanresults()
        logger.info(f"Scan throughput: {scan_thr}")
        logger.info(f"Rows throughput: {row_thr}")
        percentile_latencies = self.calculate_scan_latencies()
        self.print_index_disk_usage()
        self.report_kpi(percentile_latencies, scan_thr, 0)
        self.validate_num_connections()


class MovingScanThroughputTestHotScan(InitialIncrementalMovingScanThroughputTest):

    def run(self):
        self.remove_statsfile()
        self.load_and_build_initial_index()

        self.access_bg()
        self.apply_scanworkload(path_to_tool="./opt/couchbase/bin/cbindexperf")
        scan_throughput = self.calc_throughput()
        self.print_index_disk_usage()
        self.report_kpi(scan_throughput)
        self.validate_num_connections()


class InMemoryCompressionTest(SecondaryIndexingThroughputTest):
    COLLECTORS = {'secondary_stats': True, 'secondary_debugstats': True, 'secondary_latency': True,
                  'secondary_debugstats_bucket': True, 'secondary_debugstats_index': True}

    def remove_resultfile(self):
        rmfile = "rm -f {}".format("result.json")
        status = subprocess.call(rmfile, shell=True)
        if status != 0:
            raise Exception('existing scan result file could not be removed')
        else:
            logger.info('Existing scan result file removed')

    def calculate_scan_latencies(self):

        scan_latencies = []
        percentile_latencies = []

        with open(self.SECONDARY_STATS_FILE, 'r') as f:
            reader = csv.reader(f)
            for row in reader:
                nth_lat_str = row[-1]
                nth_lat_val = nth_lat_str.split(":")[-1]
                val = nth_lat_val.strip()
                scan_latencies.append(float(val))

        for percentile in range(100):
            percentile_latencies.append(numpy.percentile(scan_latencies, percentile))

        return percentile_latencies

    def _report_kpi(self, percentile_latencies, scan_thr: float = 0):
        title = f"Secondary Scan Throughput (scanps) {str(self.test_config.showfast.title).strip()}"
        self.reporter.post(
            *self.metrics.scan_throughput(scan_thr,
                                          metric_id_append_str="thr",
                                          title=title)
        )
        title = str(self.test_config.showfast.title).strip()
        self.reporter.post(
            *self.metrics.secondary_scan_latency_value(percentile_latencies[90],
                                                       percentile=90,
                                                       title=title))
        self.reporter.post(
            *self.metrics.secondary_scan_latency_value(percentile_latencies[95],
                                                       percentile=95,
                                                       title=title))

    def run(self):
        self.load()
        self.wait_for_persistence()

        self.build_secondaryindex()
        time.sleep(900)

        self.access_bg()
        self.apply_scanworkload(path_to_tool="./opt/couchbase/bin/cbindexperf")
        self.remove_resultfile()
        with open(self.configfile, "r") as json_file:
            data = json.load(json_file)
        for spec in data["ScanSpecs"]:
            spec["Repeat"] = spec["Repeat"]*5
        with open(self.configfile, "w") as json_file:
            json_file.write(json.dumps(data))
        logger.info(f"updated cbindexperf config file: \n {data}")
        self.scan_time = self.scan_time*5
        self.apply_scanworkload(path_to_tool="./opt/couchbase/bin/cbindexperf")
        scan_thr, row_thr = self.read_scanresults()
        logger.info(f"Scan throughput: {scan_thr}")
        logger.info(f"Rows throughput: {row_thr}")
        percentile_latencies = self.calculate_scan_latencies()
        self.print_index_disk_usage()
        self.report_kpi(percentile_latencies, scan_thr)
        self.validate_num_connections()


class InitialOSOIndexTest(InitialandIncrementalSecondaryIndexTest):

    """Measures time it takes to build index for the first time."""

    def run(self):
        self.load()
        self.wait_for_persistence()
        self.access_bg()
        time_elapsed = self.build_secondaryindex()
        self.print_index_disk_usage()
        self.report_kpi(time_elapsed, 'Initial')
        self.print_index_disk_usage()


class InitialScanThroughputLatencyCloudTest(SecondaryIndexingThroughputTest):
    def __init__(self, *args):
        super().__init__(*args)
        self.remote.extract_cb(worker_home=self.worker_manager.WORKER_HOME)

    def remove_resultfile(self):
        rmfile = "rm -f {}".format("result.json")
        status = subprocess.call(rmfile, shell=True)
        if status != 0:
            raise Exception('existing scan result file could not be removed')
        else:
            logger.info('Existing scan result file removed')

    def calculate_scan_latencies(self):

        scan_latencies = []
        percentile_latencies = []

        with open(self.SECONDARY_STATS_FILE, 'r') as f:
            reader = csv.reader(f)
            for row in reader:
                nth_lat_str = row[-1]
                nth_lat_val = nth_lat_str.split(":")[-1]
                val = nth_lat_val.strip()
                scan_latencies.append(float(val))

        for percentile in range(100):
            percentile_latencies.append(numpy.percentile(scan_latencies, percentile))

        return percentile_latencies

    def _report_kpi(self,
                    percentile_latencies,
                    scan_thr: float = 0,
                    time_elapsed: float = 0):

        if time_elapsed != 0:
            if self.report_initial_build_time:
                title = str(self.test_config.showfast.title).split(",", 1)[1].strip()
                self.reporter.post(
                    *self.metrics.get_indexing_meta(value=time_elapsed,
                                                    index_type="Initial",
                                                    unit="min",
                                                    name=title)
                )
        else:
            title = (
                f"Secondary Scan Throughput (scanps) {str(self.test_config.showfast.title).strip()}"
            )
            self.reporter.post(
                *self.metrics.scan_throughput(scan_thr,
                                              metric_id_append_str="thr",
                                              title=title)
            )
            title = str(self.test_config.showfast.title).strip()
            self.reporter.post(
                *self.metrics.secondary_scan_latency_value(percentile_latencies[90],
                                                           percentile=90,
                                                           title=title))
            self.reporter.post(
                *self.metrics.secondary_scan_latency_value(percentile_latencies[95],
                                                           percentile=95,
                                                           title=title))

    def run(self):
        self.load()
        self.wait_for_persistence()

        time_elapsed = self.build_secondaryindex()
        self.print_index_disk_usage(heap_profile=False)
        self.report_kpi(0, 0, time_elapsed)
        self.cloud_apply_scanworkload(path_to_tool="./opt/couchbase/bin/cbindexperf")
        self.remote.get_gsi_measurements(self.worker_manager.WORKER_HOME)
        scan_thr, row_thr = self.read_scanresults()
        logger.info(f"Scan throughput: {scan_thr}")
        logger.info(f"Rows throughput: {row_thr}")
        percentile_latencies = self.calculate_scan_latencies()
        self.print_index_disk_usage(heap_profile=False)
        self.report_kpi(percentile_latencies, scan_thr)


class ThroughputLatencyMutationScanCloudTest(SecondaryIndexingThroughputTest):
    def __init__(self, *args):
        super().__init__(*args)
        self.remote.extract_cb(worker_home=self.worker_manager.WORKER_HOME)

    def remove_resultfile(self):
        rmfile = "rm -f {}".format("result.json")
        status = subprocess.call(rmfile, shell=True)
        if status != 0:
            raise Exception('existing scan result file could not be removed')
        else:
            logger.info('Existing scan result file removed')

    def calculate_scan_latencies(self):

        scan_latencies = []
        percentile_latencies = []

        with open(self.SECONDARY_STATS_FILE, 'r') as f:
            reader = csv.reader(f)
            for row in reader:
                nth_lat_str = row[-1]
                nth_lat_val = nth_lat_str.split(":")[-1]
                val = nth_lat_val.strip()
                scan_latencies.append(float(val))

        for percentile in range(100):
            percentile_latencies.append(numpy.percentile(scan_latencies, percentile))

        return percentile_latencies

    def _report_kpi(self,
                    percentile_latencies,
                    scan_thr: float = 0,
                    time_elapsed: float = 0):

        if time_elapsed != 0:
            title = str(self.test_config.showfast.title).split(",", 1)[1].strip()
            self.reporter.post(
                *self.metrics.get_indexing_meta(value=time_elapsed,
                                                index_type="Initial",
                                                unit="min",
                                                name=title)
            )
        else:
            title = (
                f"Secondary Scan Throughput (scanps) {str(self.test_config.showfast.title).strip()}"
            )
            self.reporter.post(
                *self.metrics.scan_throughput(scan_thr,
                                              metric_id_append_str="thr",
                                              title=title)
            )
            title = str(self.test_config.showfast.title).strip()
            self.reporter.post(
                *self.metrics.secondary_scan_latency_value(percentile_latencies[90],
                                                           percentile=90,
                                                           title=title))
            self.reporter.post(
                *self.metrics.secondary_scan_latency_value(percentile_latencies[95],
                                                           percentile=95,
                                                           title=title))

    def run(self):
        self.load()
        self.wait_for_persistence()

        time_elapsed = self.build_secondaryindex()
        self.print_index_disk_usage(heap_profile=False)
        self.report_kpi(0, 0, time_elapsed)
        self.access_bg()
        self.cloud_apply_scanworkload(path_to_tool="./opt/couchbase/bin/cbindexperf")
        self.remote.get_gsi_measurements(self.worker_manager.WORKER_HOME)
        scan_thr, row_thr = self.read_scanresults()
        logger.info(f"Scan throughput: {scan_thr}")
        logger.info(f"Rows throughput: {row_thr}")
        percentile_latencies = self.calculate_scan_latencies()
        self.print_index_disk_usage(heap_profile=False)
        self.report_kpi(percentile_latencies, scan_thr)


class SecondaryRebalanceOnlyTest(SecondaryRebalanceTest):

    COLLECTORS = {'secondary_stats': True,
                  'secondary_debugstats': True, 'secondary_debugstats_bucket': True}

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.rebalance_settings = self.test_config.rebalance_settings

    def run(self):
        self.load()
        self.wait_for_persistence()

        self.build_secondaryindex()
        for server in self.index_nodes:
            logger.info(f"{server} : {self.rest.indexes_instances_per_node(server)} Indexes")

        self.rebalance_indexer()
        logger.info("Indexes after rebalance")
        logger.info(f"Rebalance time: {self.rebalance_time}")
        for server in self.index_nodes:
            logger.info(f"{server} : {self.rest.indexes_instances_per_node(server)} Indexes")
        self.print_index_disk_usage(heap_profile=False)
        self.report_kpi(rebalance_time=True)


class CloudSecondaryInitialBuildTest(CloudSecondaryIndexingScanTest):

    """CLOUD - Measure initial build time for multiple tanents."""

    def __init__(self, *args):
        super().__init__(*args)
        self.remote.extract_cb(worker_home=self.worker_manager.WORKER_HOME)

    def run(self):
        self.download_certificate()
        self.remote.cloud_put_certificate(self.ROOT_CERTIFICATE, self.worker_manager.WORKER_HOME)
        self.remove_statsfile()
        self.load()
        self.wait_for_persistence()
        if self.cluster_spec.capella_infrastructure:
            # Open ports for cbindex and cbindexperf
            self.cluster.open_capella_cluster_ports([SGPortRange(9100, 9105), SGPortRange(9999)])
        initial_index_time = self.build_secondaryindex()
        self.report_kpi(0, 0, initial_index_time)


class SecondaryHoleCleanerTest(SecondaryIndexingScanTest):

    def run(self):
        self.remove_statsfile()
        self.load()
        self.wait_for_persistence()

        self.build_secondaryindex()
        self.access_bg()
        self.apply_scanworkload(path_to_tool="./opt/couchbase/bin/cbindexperf")
        scan_thr, row_thr = self.read_scanresults()
        percentile_latencies = self.calculate_scan_latencies()
        logger.info(f"Scan throughput: {scan_thr}")
        logger.info(f"Rows throughput: {row_thr}")
        self.print_index_disk_usage()
        self.report_kpi(percentile_latencies, scan_thr, 0)
        self.validate_num_connections()


class InitialSecondaryIndexExpiryTest(InitialSecondaryIndexTest):

    """Measures time it takes to build index for the first time."""

    @with_stats
    def measure_resource_during_expiry(self):
        target_iterator = self.target_iterator
        for target in target_iterator:
            self.monitor.monitor_num_items(target.node, target.bucket, num_items=0, max_retry=3600)

    @with_stats
    @timeit
    def wait_for_indexing(self):
        numitems = self.test_config.load_settings.items
        self.monitor.wait_for_secindex_incr_build_collections(
            self.index_nodes,
            self.indexes,
            numitems)

    def run(self):
        self.load()
        self.wait_for_persistence()
        time_elapsed = self.build_secondaryindex()
        self.report_kpi(time_elapsed, 'Initial')
        self.print_index_disk_usage()
        self.measure_resource_during_expiry()
        incremental_time = self.wait_for_indexing()
        self.report_kpi(incremental_time, 'Incremental')


class RebalanceThroughputLatencyMutationScanCloudTest(SecondaryRebalanceTest):
    def __init__(self, *args):
        super().__init__(*args)
        self.remote.extract_cb(worker_home=self.worker_manager.WORKER_HOME)

    def run(self):
        self.load()
        self.wait_for_persistence()

        self.build_secondaryindex()
        self.print_index_disk_usage(heap_profile=False)
        for server in self.index_nodes:
            logger.info(f"{server} : {self.rest.indexes_instances_per_node(server)} Indexes")
        self.access_bg()
        self.cloud_apply_scanworkload(path_to_tool="./opt/couchbase/bin/cbindexperf",
                                      run_in_background=True)
        self.rebalance_indexer()
        logger.info("Indexes after rebalance")
        logger.info(f"Rebalance time: {self.rebalance_time}")
        self.remote.get_gsi_measurements(self.worker_manager.WORKER_HOME)
        scan_thr, row_thr = self.read_scanresults()
        logger.info(f"Scan throughput: {scan_thr}")
        logger.info(f"Rows throughput: {row_thr}")
        percentile_latencies = self.calculate_scan_latencies()
        self.print_index_disk_usage(heap_profile=False)
        self.report_kpi(percentile_latencies, scan_thr)


class SecondaryIndexRebalanceOnlyTest(SecondaryRebalanceTest):

    def run(self):
        self.load()
        self.wait_for_persistence()

        self.create_indexes_with_statement_only()
        self.wait_for_indexing()
        self.print_index_disk_usage()
        for server in self.index_nodes:
            logger.info(f"{server} : {self.rest.indexes_instances_per_node(server)} Indexes")
        self.rebalance_indexer()
        logger.info("Indexes after rebalance")
        for server in self.index_nodes:
            logger.info(f"{server} : {self.rest.indexes_instances_per_node(server)} Indexes")
        self.rebalance_timings = self.get_rebalance_timings()
        logger.info('Rebalance completed in {} secs'.format(self.rebalance_timings['total_time']))
        self.report_kpi(rebalance_time=True)
        self.print_index_disk_usage()


class SecondaryStatementBuildTest(PerfTest):

    """Build indexes from N1QL statements and report the build time."""

    COLLECTORS = {'secondary_stats': True,
                  'secondary_debugstats': True, 'secondary_debugstats_bucket': True}

    def create_indexes(self):
        """Issue the CREATE statements concurrently, then the BUILD statements."""
        create_statements = []
        build_statements = []
        for statement in self.test_config.index_settings.statements:
            check_stmt = statement.replace(" ", "").upper()
            if 'CREATEINDEX' in check_stmt or 'CREATEPRIMARYINDEX' in check_stmt:
                create_statements.append(statement)
            elif 'BUILDINDEX' in check_stmt:
                build_statements.append(statement)

        for statements in (create_statements, build_statements):
            queries = []
            for statement in statements:
                logger.info(f"Executing index statement: {statement}")
                queries.append(threading.Thread(target=self.execute_index, args=(statement,)))

            for query in queries:
                query.start()

            for query in queries:
                query.join()

        logger.info('Index Create and Build Complete')

    def execute_index(self, statement):
        self.rest.exec_n1ql_statement(self.query_nodes[0], statement)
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

    @timeit
    @with_stats
    @with_profiles
    def build_index(self):
        self.create_indexes()
        self.wait_for_indexing()

    def _report_kpi(self, time_elapsed, index_type, unit="min"):
        self.reporter.post(
            *self.metrics.get_indexing_meta(value=time_elapsed,
                                            index_type=index_type,
                                            unit=unit,
                                            update_category=False)
        )

    def run(self):
        self.load()
        self.wait_for_persistence()
        build_time = self.build_index()
        logger.info(f"index build time: {build_time}")
        self.report_kpi(build_time, 'Initial')


class IndexerFailureDetectionTest(AutoFailoverAndFailureDetectionTest, SecondaryIndexTest):
    # This test should probably be in `rebalance.py`, but currently this will introduce
    # circular dipendency between the files
    ALL_HOSTNAMES = True

    """Measure indexer failover with scan and access workload."""

    COLLECTORS = {'secondary_stats': True, 'iostat': True,
                  'memory': True, 'ns_server_system': True, 'latency': True}

    def _failover(self):
        indexer_nodes = self.rest.get_active_nodes_by_role(self.master_node, 'index')
        failed_nodes = self.rebalance_settings.failed_nodes

        self.t_failure = time.time()
        for node in indexer_nodes[-failed_nodes:]:
            self.remote.kill_indexer(node)

    def run(self):
        self.remove_statsfile()
        self.load()
        self.wait_for_persistence()

        self.build_secondaryindex()

        self.access_bg()
        rest_username, rest_password = self.cluster_spec.rest_credentials
        run_cbindexperf('./opt/couchbase/bin/cbindexperf', self.index_nodes[0],
                        rest_username, rest_password, self.configfile, run_in_background=True,
                        is_ssl=self.test_config.cluster.enable_n2n_encryption,
                        gcpercent=self.cbindexperf_gcpercent)

        self.failover()

        if self.is_balanced():
            self.report_kpi()


class InitialVectorSecondaryIndexTest(InitialandIncrementalandRecoverySecondaryIndexTest):

    def load(self):
       self.cloud_restore()

    def batch_create_index_collection_options(self, indexes, storage):
        indexes_copy = copy.deepcopy(indexes)
        all_options = ""
        ddl_statement = 'CREATE INDEX `{index}` ON `{bucket}`.`{scope}`.`{collection}`({fields})'
        if str(self.test_config.gsi_settings.vector_index_type).lower() == "bhive":
            ddl_statement = ddl_statement.replace('CREATE INDEX', 'CREATE VECTOR INDEX')
        for bucket_name, scope_map in indexes_copy.items():
            for scope_name, collection_map in scope_map.items():
                for collection_name, index_map in collection_map.items():
                    for index, index_config in index_map.items():
                        configs = ""
                        if isinstance(index_config, dict):
                            index_def = index_config.pop("field")
                            if index_config.get("dimension", None):
                                if self.test_config.gsi_settings.vector_dimension == 0:
                                    logger.interrupt("Cannot create index. Vector " \
                                                     "Dimensions not assigned in test file")
                                index_config["dimension"] = \
                                    self.test_config.gsi_settings.vector_dimension
                                if self.test_config.gsi_settings.vector_description:
                                    index_config["description"] = \
                                    f"\'{self.test_config.gsi_settings.vector_description}\'"
                                if self.test_config.gsi_settings.vector_similarity:
                                    index_config["similarity"] = \
                                        f"\'{self.test_config.gsi_settings.vector_similarity}\'"
                                if train_list := self.test_config.gsi_settings.vector_train_list:
                                    index_config["train_list"] = train_list
                            for config, value in index_config.items():
                                configs = configs + f"'{config}':{value}, "
                        else:
                            index_def = index_config
                        if self.test_config.gsi_settings.index_def_prefix:
                            index_def = self.test_config.gsi_settings.index_def_prefix +\
                                ", "+index_def
                        if self.test_config.gsi_settings.override_index_def:
                            index_def = self.test_config.gsi_settings.override_index_def
                        options = "-type n1ql "
                        ddl_statement = ddl_statement.format(index=index,
                                             bucket=bucket_name,
                                             scope=scope_name,
                                             collection=collection_name,
                                             fields=index_def)

                        ddl_statement = ddl_statement + f" WITH {{ {configs}'defer_build':true}}"
                        options = options + f'-index_ddl "{ddl_statement}"'
                        options = options.rstrip(',')
                        all_options = all_options + options
                        logger.info(all_options)
        return all_options


class CloudInitialVectorSecondaryIndexTest(InitialVectorSecondaryIndexTest):

    """CLOUD - Measures time it takes to build a vector index (initial and incremental)."""

    def print_index_disk_usage(self, text="", heap_profile=True):
        """Log index sizes and storage stats from every index node over REST."""
        if text:
            logger.info(text)

        for index_node in self.index_nodes:
            try:
                gsi_stats = self.rest.get_gsi_stats(index_node)
                sizes = {
                    stat: value
                    for stat, value in gsi_stats.items()
                    if stat.endswith(("disk_size", "data_size", "raw_data_size"))
                }
                logger.info(f"[{index_node}] Index sizes:\n{pretty_dict(sizes)}")

                storage_stats = self.rest.get_index_storage_stats(index_node)
                logger.info(f"[{index_node}] Index storage stats:\n{storage_stats.text}")

                if self.storage == "plasma":
                    try:
                        avg_rr = self.calc_avg_rr_compression(storage_stats.json())
                        logger.info(
                            f"[{index_node}] Average RR over all Indexes with compression: "
                            f"{avg_rr}"
                        )
                    except ZeroDivisionError:
                        logger.info(f"[{index_node}] No indexes on this node, skipping RR")

                    stats_mm = self.rest.get_index_storage_stats_mm(index_node)
                    logger.info(f"[{index_node}] Index storage stats mm:\n{stats_mm}")
            except Exception as e:
                # Never fail the run over a stats read: the KPI has already been
                # reported by the time this is called.
                logger.warning(f"Could not collect index stats from {index_node}: {e}")


class BhiveBuildPhasesTest(InitialVectorSecondaryIndexTest):

    """Measure the phases of a BHIVE initial index build.

    The phases come from indexer.log, read once the index is ready, and add up to the initial
    build time. Assumes one index node and one BHIVE index without partitions or replicas.
    """

    BEFORE_TRAINING = "Before training"
    TRAINING = "Training"
    INSERT = "Insert"
    INSERT_THROUGHPUT = "Insert throughput"
    GRAPH_BUILD = "Graph build"
    PHASES = (BEFORE_TRAINING, TRAINING, GRAPH_BUILD)

    TRAINING_DONE_LOG = "Training completed for vector index instance:"
    BUILD_DONE_LOG = "bhiveSlice: BuildDone."
    GRAPH_READY_LOG = "Indexer::handleBhiveGraphReady InstId"

    def __init__(self, *args):
        super().__init__(*args)
        self.build_start_time = None

    @staticmethod
    def parse_log_timestamp(line: str) -> Optional[float]:
        try:
            return datetime.fromisoformat(line.split(" ", 1)[0]).timestamp()
        except ValueError:
            return None

    @classmethod
    def calculate_build_phases(
        cls, lines: list[str], inst_id: str, build_start: Optional[float]
    ) -> dict[str, float]:
        """Return the phases (sec) and the insert throughput (docs/sec) found in the log lines.

        Before training: build start -> training start (assumes synced clocks, skipped if < 0).
        Insert: training completed -> BuildDone. Graph build: BuildDone -> graph ready.
        """
        events = sorted(
            (ts, line) for line in lines if (ts := cls.parse_log_timestamp(line)) is not None
        )
        training = [
            (ts, line)
            for ts, line in events
            if cls.TRAINING_DONE_LOG in line and f"instance: {inst_id}," in line
        ]
        graph_ready = [
            ts
            for ts, line in events
            if cls.GRAPH_READY_LOG in line and f"InstId {inst_id} " in f"{line} "
        ]

        phases = {}
        training_done = graph_done = build_done = None

        if training:
            training_done, line = training[-1]
            match = re.search(r"elapsed: (\S+)", line)
            if match and not math.isnan(elapsed := parse_duration_to_secs(match.group(1))):
                phases[cls.TRAINING] = elapsed
                if build_start is not None:
                    # build_start is client time, training_done is index node time
                    before = training_done - elapsed - build_start
                    if before >= 0:
                        phases[cls.BEFORE_TRAINING] = before
                    else:
                        logger.warning(
                            f"Skipping before training phase ({before:.1f}s): client and index "
                            "node clocks are out of sync"
                        )
        else:
            logger.warning(f"No training completed log line for index instance {inst_id}")

        if graph_ready:
            graph_done = graph_ready[-1]
        else:
            logger.warning(f"No graph ready log line for index instance {inst_id}")

        # BuildDone has no instance ID: take the first one after training
        after = training_done if training_done is not None else build_start
        for ts, line in events:
            if cls.BUILD_DONE_LOG not in line or (after is not None and ts < after):
                continue
            if graph_done is not None and ts > graph_done:
                break
            if match := re.search(r"Item count (\d+)", line):
                build_done = (ts, int(match.group(1)))
                break

        if build_done is None:
            logger.warning("No BuildDone log line for the BHIVE index")
        else:
            if training_done is not None and (insert := build_done[0] - training_done) > 0:
                phases[cls.INSERT] = insert
                phases[cls.INSERT_THROUGHPUT] = build_done[1] / insert
            if graph_done is not None:
                phases[cls.GRAPH_BUILD] = graph_done - build_done[0]

        return phases

    def get_index_inst_id(self) -> Optional[str]:
        index_names = {
            index
            for scope_map in self.indexes.values()
            for collection_map in scope_map.values()
            for index_map in collection_map.values()
            for index in index_map
        }
        for status in self.rest.get_index_status(self.index_nodes[0]).get("status", []):
            if status.get("name") in index_names and status.get("instId"):
                return str(status["instId"])
        logger.warning(f"No instance ID found for index(es) {index_names}")
        return None

    def report_build_phases(self):
        if (inst_id := self.get_index_inst_id()) is None:
            return

        lines = self.remote.grep_indexer_log(
            self.index_nodes[0],
            [self.TRAINING_DONE_LOG, self.BUILD_DONE_LOG, self.GRAPH_READY_LOG],
        )
        phases = self.calculate_build_phases(lines, inst_id, self.build_start_time)
        logger.info(f"BHIVE build phases (sec, docs/sec):\n{pretty_dict(phases)}")

        for phase in self.PHASES + (self.INSERT_THROUGHPUT,):
            if phase in phases:
                self.report_kpi(phases[phase], phase)

    def _report_kpi(self, value, index_type, unit="min"):
        if index_type == self.INSERT_THROUGHPUT:
            self.reporter.post(*self.metrics.bhive_insert_throughput(value))
        elif index_type in self.PHASES:
            self.reporter.post(*self.metrics.bhive_build_phase_time(value, phase=index_type))
        else:
            super()._report_kpi(value, index_type, unit=unit)

    def run(self):
        self.load()
        self.wait_for_persistence()

        time_elapsed = self.build_secondaryindex()
        self.report_kpi(time_elapsed, "Initial")

        self.report_build_phases()
        self.print_index_disk_usage(heap_profile=False)


class VectorSecondaryIndexingScanTest(SecondaryIndexingScanTest, InitialVectorSecondaryIndexTest):

    def batch_create_index_collection_options(self, indexes, storage):
        return InitialVectorSecondaryIndexTest.batch_create_index_collection_options(
            self, indexes, storage
        )

    def run(self):
        self.remove_statsfile()
        self.cloud_restore()
        self.wait_for_persistence()
        initial_index_time = self.build_secondaryindex()
        logger.info(f"Initial index build time is {initial_index_time}")
        self.apply_scanworkload(path_to_tool="./opt/couchbase/bin/cbindexperf", is_ssl=self.is_ssl)
        scan_thr, row_thr = self.read_scanresults()
        percentile_latencies = self.calculate_scan_latencies()
        logger.info(f"Scan throughput: {scan_thr}")
        logger.info(f"Rows throughput: {row_thr}")
        self.print_index_disk_usage()
        self.report_kpi(percentile_latencies, scan_thr, 0)

    def _report_kpi(self,
                    percentile_latencies,
                    scan_thr: float,
                    time_elapsed: float):

        super()._report_kpi(percentile_latencies,
                            scan_thr,
                            time_elapsed,
                            False)


class VectorSecondaryScanWithEqualityFiltersTest(VectorSecondaryIndexingScanTest):

    def cloud_restore(self):
        super().cloud_restore()
        access_settings = self.test_config.access_settings
        access_settings.filtering_percentage = self.vector_filter_percentage
        self.access(settings=access_settings)


class VectorSecondaryScanWithLThanOpFiltersTest(VectorSecondaryIndexingScanTest):

    def __init__(self, *args):
        super().__init__(*args)
        if self.configfile:
            with open(self.configfile, 'r') as f:
                cbindexperf_contents = json.load(f)
                if self.vector_filter_percentage:
                    total_docs = self.test_config.load_settings.items
                    filter_data = [{"Low": 0,
                                    "High": total_docs*int(self.vector_filter_percentage)//100,
                                    "Inclusion":1}]
                    for scan_spec in cbindexperf_contents["ScanSpecs"]:
                        scan_spec["Scans"][0]["Filter"] = filter_data + \
                            scan_spec["Scans"][0]["Filter"]

            with open(self.configfile, 'w') as f:
                json.dump(cbindexperf_contents, f, indent=4)

class VectorSecondaryIndexingScanAndRecallTest(VectorSecondaryIndexingScanTest):

    def calculate_recall(self):
        N1qlVectorSearchTest.downloads_ground_truth_file(self)
        return N1qlVectorSearchTest.vector_recall_and_accuracy_check(self)

    def run(self):
        super().run()
        probes, recalls, accuracies = self.calculate_recall()
        N1qlVectorSearchTest.report_kpi(self, probes, recalls, accuracies)


class CloudVectorSecondaryIndexingScanTest(VectorSecondaryIndexingScanAndRecallTest):

    def apply_scanworkload(self, path_to_tool="./opt/couchbase/bin/cbindexperf",
                           run_in_background=False, is_ssl=False):
        self.cloud_apply_scanworkload(path_to_tool=path_to_tool,
                           run_in_background=run_in_background, is_ssl=is_ssl)

    def read_scanresults(self):
        self.remote.get_gsi_measurements(self.worker_manager.WORKER_HOME)
        return super().read_scanresults()

class CloudVectorSecondaryScanWithEqualityFiltersTest(VectorSecondaryScanWithEqualityFiltersTest
                                                      ,VectorSecondaryIndexingScanAndRecallTest):

    def apply_scanworkload(self, path_to_tool="./opt/couchbase/bin/cbindexperf",
                           run_in_background=False, is_ssl=False):
        VectorSecondaryIndexingScanAndRecallTest.apply_scanworkload(path_to_tool=path_to_tool,
                           run_in_background=run_in_background, is_ssl=is_ssl)

    def read_scanresults(self):
        self.remote.get_gsi_measurements(self.worker_manager.WORKER_HOME)
        return super().read_scanresults()


class DropKeySecondaryIndexTest(InitialandIncrementalSecondaryIndexTest):

    """Measure the perf impact of concurrent Plasma DEK drop (key rotation completion).

    Test flow:
      1. Load + build initial index (requires encryption_at_rest=true on the bucket).
      2. Start background mutation workload.
      3. Trigger DEK rotation (forced if dropkey_force_rotation=1, otherwise
         rely on the short dek_rotation_interval_secs configured on the bucket).
      4. Poll the indexer storage stats every dropkey_polling_interval_secs
         and capture per-index num_keys gauge transitions (2 -> 1) -- this is
         the DEK drop completion event.
      5. Report the average drop completion duration across all monitored indexes
         as the headline KPI. Per-index durations are logged for variance review.
    """

    def __init__(self, *args):
        super().__init__(*args)
        if not self.test_config.bucket.encryption_at_rest:
            raise Exception(
                "DropKeySecondaryIndexTest requires encryption_at_rest=true on the bucket"
            )
        self.polling_interval = self.test_config.gsi_settings.dropkey_polling_interval_secs
        self.test_duration = self.test_config.gsi_settings.dropkey_test_duration_secs
        self.force_rotation = bool(self.test_config.gsi_settings.dropkey_force_rotation)
        self._dropkey_durations = {}
        self._rotation_start_ts = None

    def _report_kpi(self, time_elapsed, index_type, unit="min"):
        if index_type == "DropKey":
            self.reporter.post(
                *self.metrics.get_indexing_meta(value=time_elapsed,
                                                index_type="DropKey",
                                                unit=unit)
            )
        else:
            super()._report_kpi(time_elapsed, index_type, unit=unit)

    def trigger_dek_rotation(self):
        """Trigger DEK rotation -- forced via REST if configured, else rely on auto-rotation."""
        self._rotation_start_ts = time.time()
        if self.force_rotation:
            for master in self.cluster_spec.masters:
                self.rest.force_dek_rotation(master, self.bucket)
            logger.info("Forced DEK rotation issued; waiting for old key drop")
        else:
            interval = self.test_config.bucket.dek_interval_secs
            lifetime = self.test_config.bucket.dek_lifetime_secs
            logger.info(
                f"Relying on auto DEK rotation (interval={interval}s, lifetime={lifetime}s)"
            )

    @with_stats
    @with_profiles
    def drop_phase(self):
        """Trigger DEK rotation and wait for drop completion."""
        self.trigger_dek_rotation()
        self._dropkey_durations = self.monitor.monitor_dropkey_completion(
            host=self.index_nodes[0],
            rotation_start_ts=self._rotation_start_ts,
            duration_secs=self.test_duration,
            polling_interval=self.polling_interval,
        )

    def run(self):
        self.load_and_build_initial_index()
        self.print_index_disk_usage(heap_profile=False)

        # Kick off background mutations so DropKey is measured under load.
        self.access_bg()

        # Start DEK rotation and measure drop completion.
        self.drop_phase()
        durations = list(self._dropkey_durations.values())
        avg_dropkey_secs = sum(durations) / len(durations)

        self.report_kpi(avg_dropkey_secs, "DropKey", unit="sec")
        self.print_index_disk_usage(heap_profile=False)

        self.run_recovery_scenario()


class ConcurrentDropKeySecondaryIndexTest(DropKeySecondaryIndexTest):

    """DropKey perf test for 100 indexes with concurrent key rotations across shards."""

    def run(self):
        self.load_and_build_initial_index()
        self.print_index_disk_usage(heap_profile=False)

        # Background mutations + concurrent scans to exercise read path during rotation.
        self.access_bg()
        if self.configfile:
            self.apply_scanworkload(
                path_to_tool="./opt/couchbase/bin/cbindexperf",
                run_in_background=True,
                is_ssl=self.is_ssl,
            )

        self.drop_phase()
        durations = list(self._dropkey_durations.values())
        avg_dropkey_secs = sum(durations) / len(durations)

        self.report_kpi(avg_dropkey_secs, "DropKey", unit="sec")
        self.print_index_disk_usage(heap_profile=False)


class SecondaryIndexingScanReportTest(SecondaryIndexingScanLatencyTest):

    """Measures the overhead of the generateScanReport indexer feature via N1QL scans.

    Uses N1QL (not cbindexperf) so that profile=timings and scanreport_wait can be
    applied per-query. Each .test file is one scenario/config cell; overhead is the
    delta between a paired baseline (feature off) and feature run.
    """

    INDEX_SCAN_KEY = '#indexStats'

    # Aggregate partition-coverage (Check 3 aggregate) samples 1-in-N responses
    # rather than every response, so the extra recursive parse doesn't add
    # latency to the timed workload loop.
    PARTITION_COVERAGE_SAMPLE_EVERY = 50

    def __init__(self, *args):
        super().__init__(*args)
        gsi = self.test_config.gsi_settings
        self.scan_report_query = (
            gsi.scan_report_join_query
            or gsi.scan_report_nested_query
            or gsi.scan_report_query
        )
        self.scan_report_wait_ms = gsi.scan_report_wait_ms
        self.scan_report_use_profile_timings = bool(gsi.scan_report_use_profile_timings)
        self.scan_report_workers = gsi.scan_report_workers
        self.scan_report_iterations = gsi.scan_report_iterations
        self.scan_report_query_timeout_s = gsi.scan_report_query_timeout_s
        self.latencies_ms = []
        self.index_scan_times_ms = []
        self.throughput = 0.0
        self.errors = 0
        self._sanity_checked = False
        self._sanity_check_lock = threading.Lock()
        self._errors_lock = threading.Lock()
        self.response_sizes_bytes = []
        self._response_sizes_lock = threading.Lock()
        self.partition_instances_seen = set()
        self._partition_sample_lock = threading.Lock()
        self._partition_sample_counter = 0

    def configure_query_node_for_report(self):
        # When profile != "timings", the scan report only lands in
        # system:completed_requests. Make sure every request lands there.
        failures = 0
        for query_node in self.query_nodes:
            try:
                self.rest.set_query_settings(
                    query_node, {"profile": "timings", "completed-threshold": 0}
                )
            except Exception as e:
                failures += 1
                logger.warning(f"set_query_settings failed on {query_node}: {e}")
        if failures == len(self.query_nodes):
            raise Exception("set_query_settings failed on all query nodes")

    def build_query_params(self) -> dict:
        params = {
            # Bound server-side execution so a pathological query (e.g. a wide JOIN with
            # weak selectivity) cannot hang the workload. Slow queries get returned with
            # a timeout error which `_run_one_query` counts as an error and moves on.
            'timeout': f"{self.scan_report_query_timeout_s}s",
        }
        if self.scan_report_use_profile_timings:
            params['profile'] = 'timings'
        if self.scan_report_wait_ms and self.scan_report_wait_ms > 0:
            # Couchbase parses scanreport_wait as a Go time.Duration string -- it must
            # carry a unit suffix (ms / s / etc.), the bare integer is rejected with
            # error 1040. Upper bound enforced by the server is 15 seconds.
            params['scanreport_wait'] = f"{self.scan_report_wait_ms}ms"
        return params

    def _extract_index_scan_time_ms(self, response: dict) -> float:
        # Use metrics.executionTime as the sole KPI source so baseline and feature cells
        # measure the same thing. #indexStats.srvr_avg_* is only present when feature+timings
        # are both active, so mixing sources would make the delta meaningless.
        metrics = response.get('metrics') or {}
        # NaN rather than 0 for a missing executionTime, so the `> 0` filter in
        # run_scan_report_workload drops the sample instead of deflating the KPI.
        if not (execution_time := metrics.get('executionTime')):
            return float('nan')
        return parse_duration_to_secs(execution_time) * 1000

    def _collect_indexstats_blocks(self, node, blocks=None):
        """Return every #indexStats block found anywhere in the response tree."""
        if blocks is None:
            blocks = []
        if isinstance(node, dict):
            if self.INDEX_SCAN_KEY in node:
                blocks.append(node[self.INDEX_SCAN_KEY])
            for v in node.values():
                self._collect_indexstats_blocks(v, blocks)
        elif isinstance(node, list):
            for item in node:
                self._collect_indexstats_blocks(item, blocks)
        return blocks

    def _sample_partition_coverage(self, response: dict):
        # Cheap on every call except the 1-in-N iterations that actually parse the
        # response, so this doesn't add latency to the timed workload loop.
        with self._partition_sample_lock:
            self._partition_sample_counter += 1
            if self._partition_sample_counter % self.PARTITION_COVERAGE_SAMPLE_EVERY != 0:
                return
            for block in self._collect_indexstats_blocks(response):
                if isinstance(block, dict):
                    for entry in (block.get('detailed') or []):
                        if isinstance(entry, dict):
                            self.partition_instances_seen.update(
                                (entry.get('detailed') or {}).keys())

    def _run_sanity_checks(self, response: dict):
        """Sanity checks 1-4 on the first successful response; check 5 deferred to caller."""
        if not self.scan_report_use_profile_timings:
            return

        # Check 1 — non-empty #indexStats block in query response
        blocks = self._collect_indexstats_blocks(response)
        if not blocks:
            logger.warning(
                'SANITY FAIL [Check 1]: No #indexStats block found in response '
                'with profile=timings. generateScanReport may not have been '
                'applied, or the indexer build does not support this feature.'
            )
            return
        logger.info(
            f'SANITY PASS [Check 1]: {len(blocks)} #indexStats block(s) found in query response'
        )

        # Check 2 — system:completed_requests contains the same block
        req_id = response.get('requestID')
        if req_id:
            try:
                cr = self.rest.exec_n1ql_statement(
                    self.query_nodes[0],
                    f"SELECT * FROM system:completed_requests WHERE requestId = '{req_id}'"
                )
                rows = cr.get('results', [])
                if rows:
                    if self.INDEX_SCAN_KEY in json.dumps(rows[0]):
                        logger.info(
                            'SANITY PASS [Check 2]: system:completed_requests '
                            'row contains scan report data'
                        )
                    else:
                        logger.warning(
                            'SANITY WARN [Check 2]: system:completed_requests '
                            'row found but no scan report data in it'
                        )
                else:
                    logger.warning(
                        f'SANITY WARN [Check 2]: No row in system:completed_requests '
                        f'for requestId {req_id} — may have been evicted from the ring buffer'
                    )
            except Exception as exc:
                logger.warning(
                    f'SANITY WARN [Check 2]: Could not query system:completed_requests: {exc}'
                )

        # Checks 3 + 4 — per-instance detailed breakdown and non-zero timings.
        # detailed[*].detailed holds per-instance/partition timings;
        # only present when scanreport_wait > 0.
        indexer_nodes = self.cluster_spec.servers_by_role('index')
        detailed_expected = bool(self.scan_report_wait_ms and self.scan_report_wait_ms > 0)
        for i, block in enumerate(blocks, 1):
            if not isinstance(block, dict):
                continue

            instances = {}
            for entry in (block.get('detailed') or []):
                if isinstance(entry, dict):
                    for inst_key, inst_val in (entry.get('detailed') or {}).items():
                        instances[inst_key] = inst_val

            # Check 3 — detailed per-instance breakdown present when expected.
            if detailed_expected:
                if not instances:
                    logger.warning(
                        f'SANITY FAIL [Check 3]: block {i}: scanreport_wait='
                        f'{self.scan_report_wait_ms}ms but the report has no per-instance '
                        f'"detailed" breakdown — detailed section missing'
                    )
                else:
                    logger.info(
                        f'SANITY PASS [Check 3]: block {i}: {len(instances)} per-instance '
                        f'entrie(s) over {len(indexer_nodes)} indexer node(s) — '
                        f'{sorted(instances)}'
                    )
                    if indexer_nodes and len(instances) < len(indexer_nodes):
                        logger.warning(
                            f'SANITY WARN [Check 3]: block {i}: {len(instances)} instance(s) '
                            f'< {len(indexer_nodes)} index node(s) — scatter/gather may be '
                            f'incomplete'
                        )
            else:
                logger.info(
                    f'SANITY INFO [Check 3]: block {i}: concise mode (scanreport_wait=0), '
                    f'no per-instance breakdown expected'
                )

            # Check 4 — non-zero server-side timings. Prefer per-instance srvr_ns
            # (detailed), else fall back to the block-level srvr_avg_ns (concise).
            timing_sources = {}
            if instances:
                for inst_key, inst_val in instances.items():
                    srvr_ns = inst_val.get('srvr_ns') if isinstance(inst_val, dict) else None
                    if isinstance(srvr_ns, dict):
                        timing_sources[inst_key] = srvr_ns
            else:
                agg = block.get('srvr_avg_ns') or block.get('srvr_avg_ms')
                if isinstance(agg, dict):
                    timing_sources['srvr_avg'] = agg

            if not timing_sources:
                logger.warning(
                    f'SANITY WARN [Check 4]: block {i}: no timing fields found to validate'
                )
            for key, timings in timing_sources.items():
                nonzero = sum(
                    1 for v in timings.values()
                    if isinstance(v, (int, float)) and v != 0
                )
                if nonzero == 0:
                    logger.warning(
                        f'SANITY FAIL [Check 4]: block {i} entry {key} has all-zero timing '
                        f'fields — report may be empty or malformed'
                    )
                else:
                    logger.info(
                        f'SANITY PASS [Check 4]: block {i} entry {key} — {nonzero} non-zero '
                        f'timing field(s)'
                    )

    def _run_one_query(self, query_node: str, query_params: dict):
        start = time.time()
        try:
            response = self.rest.exec_n1ql_statement(
                query_node, self.scan_report_query, query_params=query_params,
                # scanreport_wait (and the other per-request knobs) must ride in the
                # JSON body, otherwise the indexer never emits the detailed report.
                as_json_body=True,
            )
            elapsed_ms = (time.time() - start) * 1000.0
            if response.get('status') != 'success':
                with self._errors_lock:
                    self.errors += 1
                return None
            # Check 5 (payload size) — tracked every response for all configs.
            with self._response_sizes_lock:
                self.response_sizes_bytes.append(len(json.dumps(response)))
            # Checks 1-4 run once on the first successful response.
            with self._sanity_check_lock:
                if not self._sanity_checked:
                    self._sanity_checked = True
                    run_checks = True
                else:
                    run_checks = False
            if run_checks:
                self._run_sanity_checks(response)
            # Only sample when a per-instance "detailed" breakdown can exist at all
            # (same condition as Check 3's detailed_expected).
            if self.scan_report_use_profile_timings and self.scan_report_wait_ms \
                    and self.scan_report_wait_ms > 0:
                self._sample_partition_coverage(response)
            return elapsed_ms, self._extract_index_scan_time_ms(response)
        except Exception as e:
            with self._errors_lock:
                self.errors += 1
            logger.warning(f"scan-report query failed: {e}")
            return None

    @with_stats
    @with_profiles
    def run_scan_report_workload(self):
        if not self.scan_report_query:
            raise Exception(
                "scan_report_query is required in [secondary] for scan-report tests"
            )

        if self.scan_report_use_profile_timings:
            self.configure_query_node_for_report()

        query_params = self.build_query_params()
        query_node = self.query_nodes[0]
        iterations = self.scan_report_iterations
        workers = max(1, self.scan_report_workers)

        # Warm-up: one pass per worker, discarded.
        with ThreadPoolExecutor(max_workers=workers) as pool:
            list(pool.map(lambda _: self._run_one_query(query_node, query_params),
                          range(workers)))
        # Reset counters so warm-up does not contaminate measured-phase stats.
        self.response_sizes_bytes = []
        self.errors = 0
        self.partition_instances_seen = set()
        self._partition_sample_counter = 0

        latencies = []
        scan_times = []
        start_wall = time.time()
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = [pool.submit(self._run_one_query, query_node, query_params)
                       for _ in range(iterations)]
            for fut in futures:
                result = fut.result()
                if result is None:
                    continue
                lat_ms, scan_ms = result
                latencies.append(lat_ms)
                scan_times.append(scan_ms)
        wall_seconds = max(time.time() - start_wall, 1e-6)

        self.latencies_ms = latencies
        self.index_scan_times_ms = [s for s in scan_times if s > 0] or [0.0]
        self.throughput = len(latencies) / wall_seconds

        logger.info(
            f"scan-report workload: completed={len(latencies)} errors={self.errors} "
            f"throughput={self.throughput:.2f} q/s"
        )
        if self.errors:
            logger.warning(f"scan-report workload had {self.errors} errors out of "
                        f"{iterations} iterations")

        # Check 5 — wire-payload size analysis.
        # Logs median response size for manual C0 vs C4 cross-run comparison.
        # Also flags runaway reports within a single run (any response >10× median).
        if self.response_sizes_bytes:
            sizes = sorted(self.response_sizes_bytes)
            median_bytes = sizes[len(sizes) // 2]
            max_bytes = sizes[-1]
            logger.info(
                "SANITY [Check 5]: response payload — "
                f"median={median_bytes} B, max={max_bytes} B, samples={len(sizes)}"
            )
            if max_bytes > 10 * median_bytes:
                logger.warning(
                    f"SANITY WARN [Check 5]: max response ({max_bytes} B) is >10× the "
                    f"median ({median_bytes} B) — possible runaway scan report payload"
                )
            logger.info(
                'SANITY NOTE [Check 5]: compare median payload with paired '
                'C0 baseline run to verify size delta is bounded (<10×)'
            )

        # Check 3 aggregate — confirms scatter/gather stayed consistent across the
        # workload, not just the first response. Sampled (see
        # PARTITION_COVERAGE_SAMPLE_EVERY), so this reflects a subset of iterations.
        if self.scan_report_use_profile_timings and self.scan_report_wait_ms \
                and self.scan_report_wait_ms > 0:
            indexer_nodes = self.cluster_spec.servers_by_role('index')
            if len(indexer_nodes) > 1:
                seen = len(self.partition_instances_seen)
                logger.info(
                    f'SANITY [Check 3 aggregate]: {seen} of {len(indexer_nodes)} indexer '
                    f'node-instance(s) seen across sampled workload responses '
                    f'(1-in-{self.PARTITION_COVERAGE_SAMPLE_EVERY} sample)'
                )
                if seen < len(indexer_nodes):
                    logger.warning(
                        f'SANITY WARN [Check 3 aggregate]: only {seen} of '
                        f'{len(indexer_nodes)} indexer node-instance(s) ever appeared '
                        f'across the sampled responses — scatter/gather coverage may be '
                        f'incomplete or inconsistent'
                    )

    def _report_kpi(self):
        if not self.latencies_ms:
            raise Exception("No successful scan-report queries to report KPIs from")
        self.reporter.post(*self.metrics.scan_report_latency(self.latencies_ms, 90))
        self.reporter.post(*self.metrics.scan_report_latency(self.latencies_ms, 95))
        self.reporter.post(
            *self.metrics.scan_report_index_scan_time(self.index_scan_times_ms)
        )
        if self.scan_report_workers > 1:
            self.reporter.post(
                *self.metrics.scan_report_throughput(self.throughput)
            )

    def safe_print_index_disk_usage(self):
        # `calc_avg_rr_compression` divides by (recs_in_mem + recs_on_disk). For small or
        # partitioned plasma indexes -- and for vector IVF/SQ4 indexes -- those counters
        # come back zero from the indexer's storage stats endpoint, which crashes the
        # default `print_index_disk_usage` flow. The scan-report KPIs (latency, scan time,
        # throughput) are collected upstream of this diagnostic, so we log the limitation
        # and continue rather than failing the run.
        try:
            self.print_index_disk_usage()
        except ZeroDivisionError:
            logger.warning("Skipped index disk usage stats: indexer reported zero plasma "
                        "records (RR calc not applicable here)")

    GENERATE_SCAN_REPORT_KEY = 'indexer.settings.generateScanReport'

    @staticmethod
    def _as_bool(value) -> bool:
        if isinstance(value, bool):
            return value
        if isinstance(value, str):
            return value.strip().lower() == 'true'
        return bool(value)

    def preflight_check_feature_enabled(self):
        """Abort early if generateScanReport on the indexer does not match the .test file."""
        key = self.GENERATE_SCAN_REPORT_KEY
        expected = self.test_config.gsi_settings.settings.get(key)
        if expected is None:
            raise Exception(
                f"{key} is not set in the [secondary] section -- scan-report tests must "
                f"declare it explicitly (true for feature cells, false for baselines)"
            )
        expected = self._as_bool(expected)

        mismatches = []
        for node in self.index_nodes:
            try:
                actual = self._as_bool(self.rest.get_index_settings(node).get(key))
            except Exception as e:
                raise Exception(f"Preflight: could not read indexer settings from {node}: {e}")
            logger.info(f'Preflight [{node}]: {key} expected={expected} actual={actual}')
            if actual != expected:
                mismatches.append((node, actual))

        if mismatches:
            raise Exception(
                f"Preflight FAILED: {key} expected {expected} but indexer reports "
                f"{mismatches} -- the feature under test is not applied. Aborting before "
                f"load/build. Verify the setting was pushed at cluster init and that the "
                f"build supports it."
            )
        logger.info(
            f'Preflight PASSED: {key} = {expected} on all {len(self.index_nodes)} index node(s)'
        )

    def run(self):
        # Bare-minimum gate: confirm the feature under test is actually enabled (or
        # disabled, for baselines) on the indexer before spending an hour on the run.
        self.preflight_check_feature_enabled()
        self.load()
        self.wait_for_persistence()
        self.build_secondaryindex()
        # Sequential: run access to completion then drain mutations before
        # scanning to avoid profile pollution.
        self.access()
        self.monitor.wait_for_mutation_drain(self.index_nodes)
        self.run_scan_report_workload()
        self.safe_print_index_disk_usage()
        self.report_kpi()


class VectorSecondaryIndexingScanReportTest(SecondaryIndexingScanReportTest,
                                            InitialVectorSecondaryIndexTest):

    """Scan-report variant for vector indexes (S5).

    Reuses the vector data load (cloud_restore) and index-build path from
    InitialVectorSecondaryIndexTest, then drives the scan-report N1QL workload
    on top.
    """

    def batch_create_index_collection_options(self, indexes, storage):
        return InitialVectorSecondaryIndexTest.batch_create_index_collection_options(
            self, indexes, storage
        )

    def run(self):
        self.preflight_check_feature_enabled()
        self.cloud_restore()
        self.wait_for_persistence()
        self.build_secondaryindex()
        self.run_scan_report_workload()
        self.safe_print_index_disk_usage()
        self.report_kpi()


class CloudSecondaryIndexingScanReportTest(SecondaryIndexingScanReportTest):
    """Capella variant of the scan-report test.

    Capella clusters are not initialised by perfrunner's cluster utility, so the
    indexer settings from [secondary] (notably generateScanReport) have to be pushed
    here before the feature preflight can read them back. The workload is N1QL-only,
    so the cbindexperf ports are deliberately left closed.
    """

    def apply_capella_index_settings(self):
        settings = self.test_config.gsi_settings.settings
        for cluster_index_servers in self.cluster_spec.servers_by_cluster_and_role("index"):
            self.rest.set_index_settings(cluster_index_servers[0], settings)

    def _exec_ddl(self, statement: str, query_params: dict = None):
        response = self.rest.exec_n1ql_statement(
            self.query_nodes[0], statement, query_params=query_params
        )
        if response.get("status") != "success":
            raise Exception(f"N1QL statement failed: {statement}\n{response.get('errors')}")

    def _build_collection_indexes_n1ql(self, create_options: str) -> float:
        # cbindex plans collection indexes on the client side, which fails against these
        # clusters, so run the same DDL through the query service, which plans server side.
        for ddl in re.findall(r'-index_ddl "([^"]*)"', create_options):
            self._exec_ddl(ddl)

        build_start = time.time()
        for bucket, scope_map in self.indexes.items():
            for scope, collection_map in scope_map.items():
                for collection, index_map in collection_map.items():
                    names = ", ".join(f"`{name}`" for name in index_map)
                    self._exec_ddl(
                        f"BUILD INDEX ON `{bucket}`.`{scope}`.`{collection}`({names}) USING GSI",
                        query_params={"timeout": "7200s"},
                    )
        self.monitor.wait_for_secindex_init_build_collections(self.index_nodes[0], self.indexes)
        return time.time() - build_start

    def _build_secondaryindex(self):
        # The cbindex based paths need SSH to a data node or a client side planner, neither of
        # which works on Capella, so create and build the indexes through the query service.
        if self.test_config.collection.collection_map:
            create_options = self.batch_create_index_collection_options(self.indexes, self.storage)
            if "-index_ddl" in create_options:
                logger.info("building secondary indexes through N1QL")
                return self._build_collection_indexes_n1ql(create_options)
            return super()._build_secondaryindex()

        gsi = self.test_config.gsi_settings
        num_replica = int(gsi.num_index_replica or 0)
        num_partition = int(gsi.num_partition or 0)

        logger.info("building secondary indexes through N1QL")
        for name, fields in self.indexes.items():
            keys = ", ".join(f"`{field}`" for field in fields.split(","))
            partition = ""
            if num_partition > 1:
                partition = f" PARTITION BY HASH(`{fields.split(',')[0]}`)"
            with_options = {"defer_build": True}
            if num_replica:
                with_options["num_replica"] = num_replica
            if num_partition > 1:
                with_options["num_partition"] = num_partition
            self._exec_ddl(
                f"CREATE INDEX `{name}` ON `{self.bucket}`({keys}){partition} "
                f"WITH {json.dumps(with_options)}"
            )

        names = ", ".join(f"`{name}`" for name in self.indexes)
        self._exec_ddl(f"BUILD INDEX ON `{self.bucket}`({names}) USING GSI")
        return self.monitor.wait_for_secindex_init_build(
            self.index_nodes[0], list(self.indexes.keys())
        )

    def safe_print_index_disk_usage(self):
        # Disk usage is read over SSH from the index node, which Capella does not allow.
        logger.info("Skipping index disk usage stats on Capella")

    def check_buckets_exist(self):
        for bucket in self.test_config.buckets:
            if not self.rest.bucket_exists(self.master_node, bucket):
                raise Exception(
                    f"Bucket '{bucket}' does not exist on {self.master_node}; the cluster "
                    f"setup step failed to create it"
                )

    def run(self):
        self.check_buckets_exist()
        self.apply_capella_index_settings()
        super().run()


class CloudVectorSecondaryIndexingScanReportTest(
    CloudSecondaryIndexingScanReportTest, VectorSecondaryIndexingScanReportTest
):
    """Capella variant of the vector scan-report test."""

    def run(self):
        self.check_buckets_exist()
        self.apply_capella_index_settings()
        VectorSecondaryIndexingScanReportTest.run(self)
