import json
import os
import posixpath
import re
import threading
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from contextvars import copy_context
from pathlib import Path
from shlex import quote
from typing import Any, Literal, Optional
from urllib.parse import urlparse

import paramiko

from logger import logger
from perfrunner.helpers.jwt_auth import JWTIssuer
from perfrunner.helpers.misc import (
    pretty_dict,
    s3_repo_logs_url,
    uhex,
)
from perfrunner.helpers.x509 import SSLCertificate, summarise_keystore
from perfrunner.remote import Remote
from perfrunner.remote.api import (
    CommandTimeout,
    NetworkError,
    append,
    cd,
    env,
    execute,
    get,
    parallel,
    put,
    quiet,
    run,
    settings,
    shell_env,
    show,
    warn_only,
)
from perfrunner.remote.context import (
    all_clients,
    all_kafka_nodes,
    all_servers,
    all_stellar_gateways,
    cbl_clients,
    kafka_brokers,
    kafka_zookeepers,
    master_client,
    master_server,
    servers_by_role,
    syncgateway_servers,
)
from perfrunner.settings import CH2, CBProduct, CH2ConnectionSettings, ClusterSpec

# Seconds a SIGABRT-ed cbbackupmgr gets to write its goroutine dump before SIGKILL. The dump
# streams over SSH slowly and is usually cut short, but cbbackupmgr's own goroutines (main, the
# S3 and KV workers) come first. The tail is copies of gocbcore's KV retry sleep: 300s added 15k
# of those and nothing else (Cloud-DGM-Tester/337 vs /338).
RESTORE_WATCHDOG_KILL_WAIT = 60

class RemoteLinux(Remote):

    PLATFORM = 'linux'

    PROCESSES = ('beam.smp', 'memcached', 'epmd', 'cbq-engine', 'indexer',
                 'cbft', 'goport', 'goxdcr', 'couch_view_index_updater',
                 'moxi', 'spring', 'sync_gateway')

    PROCESS_PATTERNS = ('cbas', )

    LINUX_PERF_DELAY = 30

    JWKS_REMOTE_DIR = "/tmp/perfrunner_jwks"
    JWKS_SERVER = (
        f"http.server {JWTIssuer.JWKS_PORT} --bind 127.0.0.1 --directory {JWKS_REMOTE_DIR}"
    )

    CB_DIRS = {
        CBProduct.COUCHBASE_SERVER: "/opt/couchbase",
        CBProduct.ENTERPRISE_ANALYTICS: "/opt/enterprise-analytics",
        CBProduct.OPERATIONAL_INSIGHTS: "/opt/couchbase",
    }

    def __init__(self, cluster_spec: ClusterSpec):
        super().__init__(cluster_spec)
        if not (cluster_spec.capella_infrastructure or cluster_spec.external_client):
            self.distro, self.distro_version = self.detect_distro()

    def get_install_dir(self, host: Optional[str] = None) -> str:
        return self.CB_DIRS[self.get_product(host=host)]

    def get_product(self, host: Optional[str] = None) -> CBProduct:
        host = host or env.host_string
        return self.cluster_spec.products_by_server[host]

    def get_linux_perf_profile_path(self) -> str:
        return f"{self.get_install_dir()}/var/lib/couchbase/logs/"

    @property
    def package_type(self):
        if self.distro.upper() in ('UBUNTU', 'DEBIAN'):
            return 'deb'
        else:
            return 'rpm'

    @master_server
    def detect_distro(self) -> tuple[str, str]:
        logger.info('Detecting Linux distribution on master node')
        cmd = 'grep ^{}= /etc/os-release | cut -d= -f2 | tr -d \'"\''
        distro_id = run(cmd.format('ID'))
        distro_version = run(cmd.format('VERSION_ID'))
        logger.info(f"Detected Linux distribution: {distro_id} {distro_version}")
        return distro_id, distro_version

    def run_cbindex_command(self, options, worker_home='/tmp/perfrunner'):
        cmd = f"/opt/couchbase/bin/cbindex {options}"
        logger.info(f"Running: {cmd}")
        run(cmd, shell_escape=False, pty=False)

    def run_cbindex_command_cloud(self, options:str, worker_home='/tmp/perfrunner'):
        options = options.replace("$", "\\$")
        with cd(worker_home), cd('perfrunner'):
            cmd = f"ulimit -n 20000 && opt/couchbase/bin/cbindex {options}"
            logger.info(f"Running: {cmd}")
            run(cmd, shell_escape=False, pty=False)

    def build_index(self, index_node, indexes, is_ssl, auth):
        port = 8091
        if is_ssl:
            port = 18091
        options = (
            f"-auth='{auth[0]}:{auth[1]}' "
            f"-server {index_node}:{port} "
            "-type build "
            f"-indexes {','.join(indexes)} "
        )
        if is_ssl:
            put("root.pem", "/root/root.pem")
            options = options + " -use_tools=true -cacert ./root.pem"
        options = options + " -refresh_settings true"
        self.run_cbindex_command(options)

    def create_index(self, index_nodes, bucket, indexes, storage, is_ssl, auth, num_replica=0,
                     num_partition=0):
        # Remember what bucket:index was created
        bucket_indexes = []

        for index, index_def in indexes.items():
            where = None
            if ':' in index_def:
                fields, where = index_def.split(":")
            else:
                fields = index_def
            fields_list = fields.split(",")
            port = 8091
            if is_ssl:
                port = 18091
            options = (
                f"-auth='{auth[0]}:{auth[1]}' "
                f"-server {index_nodes[0]}:{port} "
                "-type create "
                f"-bucket {bucket} "
            )
            options += "-fields "
            for field in fields_list:
                options += f"\\\\\\`{field}\\\\\\`,"

            options = options.rstrip(",")
            options = options + " "

            if num_partition > 1:
                # HASH-partition on the leading field, same as the collection index path.
                options += f"--scheme KEY --partitionKeys \\\\\\`{fields_list[0]}\\\\\\` "

            if where is not None:
                options = f'{options} -where \\"{where}\\"'

            if storage == 'memdb' or storage == 'plasma':
                options = f"{options} -using {storage}"

            options = f"{options} -index {index} "
            # cbindex parses -with as JSON. Braces must be escaped from bash so
            # that the comma inside {"defer_build":true,"num_replica":N} doesn't
            # trigger brace expansion and split the arg in two.
            with_clause = '\\\\\\"defer_build\\\\\\":true'
            if num_replica > 0:
                with_clause += ',\\\\\\"num_replica\\\\\\":' + str(num_replica)
            if num_partition > 1:
                with_clause += ',\\\\\\"num_partition\\\\\\":' + str(num_partition)
            options = options + '-with \\{' + with_clause + '\\}'

            bucket_indexes.append(f"{bucket}:{index}")
            if is_ssl:
                put("root.pem", "/root/root.pem")
                options = options + " -use_tools=true -cacert ./root.pem"
            options = options + " -refresh_settings true"
            self.run_cbindex_command(options)

        return bucket_indexes

    def batch_create_index_collection(
        self, index_nodes, options, is_ssl, auth, is_cloud, refresh_settings=True
    ):
        batch_options = " ".join(
            filter(
                None,
                [
                    f"-auth='{auth[0]}:{auth[1]}'",
                    f"-server {index_nodes[0]}:{18091 if is_ssl else 8091}",
                    "-type batch_process",
                    "-input /tmp/batch.txt",
                    "-use_tls" if is_ssl and not is_cloud else None,
                    "-cacert ./root.pem" if is_ssl or is_cloud else None,
                    "-use_tools=true" if is_cloud else None,
                    "-refresh_settings true" if refresh_settings else None,
                ],
            )
        )

        with open("/tmp/batch.txt", "w+") as bf:
            bf.write(options)
        put("/tmp/batch.txt", "/tmp/batch.txt")

        if is_ssl or is_cloud:
            put("root.pem", "/root/root.pem")

        if is_cloud:
            self.run_cbindex_command_cloud(batch_options)
        else:
            self.run_cbindex_command(batch_options)

    def batch_build_index_collection(self, index_nodes, options, is_ssl, auth, is_cloud,
                                     refresh_settings=True):
        batch_options = " ".join(
            filter(
                None,
                [
                    f"-auth='{auth[0]}:{auth[1]}'",
                    f"-server {index_nodes[0]}:{18091 if is_ssl else 8091}",
                    "-type batch_build",
                    "-input /tmp/batch.txt",
                    "-use_tls" if is_ssl and not is_cloud else None,
                    "-cacert ./root.pem" if is_ssl or is_cloud else None,
                    "-use_tools=true" if is_cloud else None,
                    "-refresh_settings true" if refresh_settings else None,
                ],
            )
        )

        with open("/tmp/batch.txt", "w+") as bf:
            bf.write(options)
        put("/tmp/batch.txt", "/tmp/batch.txt")

        if is_ssl or is_cloud:
            put("root.pem", "/root/root.pem")

        if is_cloud:
            self.run_cbindex_command_cloud(batch_options)
        else:
            self.run_cbindex_command(batch_options)

    @master_server
    def build_secondary_index(self, index_nodes, bucket, indexes, storage, is_ssl, auth,
                              num_replica=0, num_partition=0):
        logger.info('building secondary indexes')

        # Create index but do not build
        bucket_indexes = self.create_index(index_nodes, bucket, indexes, storage, is_ssl, auth,
                                           num_replica=num_replica, num_partition=num_partition)

        # build indexes
        self.build_index(index_nodes[0], bucket_indexes, is_ssl, auth)

    @master_server
    def create_secondary_index_collections(self, index_nodes, options, is_ssl, auth,
                                           refresh_settings):
        logger.info('creating secondary indexes')
        self.batch_create_index_collection(index_nodes, options, is_ssl, auth, is_cloud=False,
                                           refresh_settings=refresh_settings)

    @master_client
    def create_secondary_index_collections_cloud(self, index_nodes, options, is_ssl, auth,
                                                 refresh_settings):
        logger.info('creating secondary indexes')
        self.batch_create_index_collection(index_nodes, options, is_ssl, auth, is_cloud=True,
                                           refresh_settings=refresh_settings)

    @master_server
    def build_secondary_index_collections(self, index_nodes, options, is_ssl, auth,
                                          refresh_settings):
        logger.info('building secondary indexes')
        self.batch_build_index_collection(index_nodes, options, is_ssl, auth, is_cloud=False,
                                          refresh_settings=refresh_settings)

    @master_client
    def build_secondary_index_collections_cloud(self, index_nodes, options, is_ssl, auth,
                                                refresh_settings):
        logger.info('building secondary indexes')
        self.batch_build_index_collection(index_nodes, options, is_ssl, auth, is_cloud=True,
                                          refresh_settings=refresh_settings)

    @all_servers
    def reset_swap(self):
        logger.info('Resetting swap')
        run('swapoff --all && swapon --all')

    @all_servers
    def drop_caches(self):
        logger.info('Dropping memory cache')
        run('sync && echo 3 > /proc/sys/vm/drop_caches')

    @all_servers
    def set_swappiness(self):
        logger.info('Changing swappiness to 0')
        run('sysctl vm.swappiness=0')

    @all_servers
    def disable_thp(self):
        for path in (
            '/sys/kernel/mm/transparent_hugepage/enabled',
            '/sys/kernel/mm/redhat_transparent_hugepage/enabled',
            '/sys/kernel/mm/transparent_hugepage/defrag',
        ):
            run(f"echo never > {path}", quiet=True)

    @all_servers
    def flush_iptables(self):
        logger.info('Flushing iptables rules')
        run('iptables -F && ip6tables -F')

    @all_servers
    def collect_info(
        self, redaction: bool = False, timeout: int = 1200, task_regexp: Optional[str] = None
    ):
        redact_level = "none" if not redaction else "partial"
        logger.info(f"Running cbcollect_info with redaction level = {redact_level}")

        run("rm -f /tmp/*.zip")

        fname = f"/tmp/{uhex()}.zip"
        params = [
            fname,
            f"--log-redaction-level={redact_level}",
            f"--task-regexp {quote(task_regexp)}" if task_regexp is not None else None,
        ]

        try:
            r = run(
                f"{self.get_install_dir()}/bin/cbcollect_info {' '.join(filter(None, params))}",
                warn_only=True,
                timeout=timeout,
            )
        except CommandTimeout:
            logger.error("cbcollect_info timed out")
            return

        if not r.return_code:
            get(fname)
            run(f"rm -f {fname}")

    @all_servers
    def collect_index_datafiles(self):
        logger.info('Archiving Index Data Files')

        fname = '/data/@2i'
        cmd_zip = 'zip -rq @2i.zip /data/@2i'
        r = run(f"stat {fname}", quiet=True, warn_only=True)
        if not r.return_code:
            run(cmd_zip, warn_only=True, pty=False)
            get('{}'.format('@2i.zip'), local_path='.')
            run('rm -f {}'.format('@2i.zip'))

    @all_servers
    def clean_data(self):
        for path in self.cluster_spec.paths:
            run(f"rm -fr {path}/*")

        for cb_dir in set(self.CB_DIRS.values()):
            run(f"rm -fr {cb_dir}")

    @all_servers
    def kill_processes(self):
        logger.info('Killing processes that match pattern: {}'
                    .format(', '.join(self.PROCESS_PATTERNS)))
        for pattern in self.PROCESS_PATTERNS:
            run(f"pkill -9 -f {pattern}", quiet=True)

        self._killall(self.PROCESSES)

    def shutdown(self, host):
        with settings(host_string=host):
            self._killall(self.PROCESSES)

    def kill_memcached(self, host: str):
        # Kill memcached with SIGSTOP to ensure it does not get restarted before the failover
        with settings(host_string=host):
            self._killall(('memcached',), signal='SIGSTOP')

    def kill_indexer(self, host: str):
        # Kill indexer with SIGSTOP to ensure it does not get restarted before the failover
        with settings(host_string=host):
            self._killall(('indexer',), signal='SIGSTOP')

    def _killall(self, processes, signal: str = 'SIGKILL'):
        logger.info('Killing {}'.format(', '.join(processes)))
        run('killall -{} {}'.format(signal, ' '.join(processes)), warn_only=True, quiet=True)

    def set_write_permissions(self, mask: str, host: str, path: str):
        with settings(host_string=host):
            logger.info(f"Setting permissions {mask} to CB data folder {path} on host {host}")
            run(f"chmod {mask} {path}")

    @all_servers
    def uninstall_couchbase(self):
        logger.info("Uninstalling Couchbase")
        packages = [
            "couchbase-server",
            "couchbase-columnar",
            "couchbase-server-community",
            "couchbase-server-analytics",
            "couchbase-server-dbg",  # Before Morpheus (deb only)
            "couchbase-server-dbgsym",  # Morpheus and above (deb only)
            "couchbase-server-debuginfo",  # rpm only
            "enterprise-analytics",
            "enterprise-analytics-dbgsym",
            "operational-insights",
            "operational-insights-dbgsym",
        ]
        cli_tool = "apt-get" if self.package_type == "deb" else "yum"
        for package in packages:
            run(f"yes | {cli_tool} remove {package}", quiet=True)

    def upload_iss_files(self, release: str):
        pass

    def _install_couchbase(self, filename: str):
        logger.info("Installing Couchbase")
        if self.package_type == "deb":
            run(f"DEBIAN_FRONTEND=noninteractive apt install -y /tmp/{filename}")
        else:
            run(f'yes | yum localinstall -y /tmp/{filename}')

    @all_servers
    def download_and_install_couchbase(self, url: str):
        self.wget(url, outdir='/tmp')
        filename = Path(urlparse(url).path).name
        self._install_couchbase(filename)

    @all_servers
    def install_uploaded_couchbase(self, filename: str):
        self._install_couchbase(filename)

    @all_servers
    def restart(self):
        logger.info("Restarting server")
        run(f"systemctl restart {self.get_product().value}", pty=False)

    @syncgateway_servers
    def restart_syncgateway(self):
        logger.info("Restarting syncgateway")
        run("systemctl restart sync_gateway", pty=False)

    @all_servers
    def set_systemd_environment(self, env_vars: dict):
        if self.get_product() is not CBProduct.COUCHBASE_SERVER:
            env_vars.pop("COUCHBASE_NUM_VBUCKETS", None)

        if not env_vars:
            return

        logger.info(f"Setting systemd env vars on {env.host_string}: {pretty_dict(env_vars)}")
        env_var_strings = [f"{k}={v}" for k, v in env_vars.items()]
        run(f"systemctl set-environment {' '.join(env_var_strings)}")

    def enable_nonlocal_diag_eval(self):
        for master in self.cluster_spec.masters:
            with settings(host_string=master):
                logger.info(f'Enabling non-local diag/eval on {master}')
                run("curl localhost:8091/diag/eval -u Administrator:password "
                    "-d 'ns_config:set(allow_nonlocal_eval, true).'", pty=False)

    @all_servers
    def stop_server(self):
        product = self.get_product().value
        logger.info(f"Stopping {product}")
        run(f"systemctl stop {product}", pty=False)

    @all_servers
    def start_server(self):
        product = self.get_product().value
        logger.info(f"Starting {product}")
        run(f"systemctl start {product}", pty=False)

    def detect_if(self):
        stdout = run("ip route list | grep default")
        return stdout.strip().split()[4]

    def detect_ip(self, _if):
        stdout = run(f"ifdata -pa {_if}")
        return stdout.strip()

    @all_servers
    def disable_wan(self):
        logger.info('Disabling WAN effects')
        _if = self.detect_if()
        run(f"tc qdisc del dev {_if} root", warn_only=True, quiet=True)

    @all_servers
    def enable_wan(self, delay: int):
        logger.info('Enabling WAN effects')
        _if = self.detect_if()
        for cmd in (
            'tc qdisc add dev {} handle 1: root htb',
            'tc class add dev {} parent 1: classid 1:1 htb rate 1gbit',
            'tc class add dev {} parent 1:1 classid 1:11 htb rate 1gbit',
            'tc qdisc add dev {} parent 1:11 handle 10: netem delay {}ms 2ms '
            'loss 0.010% 50% duplicate 0.005%',
        ):
            run(cmd.format(_if, delay))

    @all_servers
    def filter_wan(self, src_list, dest_list):
        logger.info('Filtering WAN effects')
        _if = self.detect_if()

        if self.detect_ip(_if) in src_list:
            _filter = dest_list
        else:
            _filter = src_list

        for ip in _filter:
            run(f"tc filter add dev {_if} protocol ip prio 1 u32 match ip dst {ip} flowid 1:11")

    def start_haproxy(self, node, config):
        with settings(host_string=node):
            if run('command -v haproxy', quiet=True, warn_only=True).failed:
                logger.info(f'HAProxy not found on {node}, installing')
                with settings(warn_only=False):
                    if run('command -v apt-get', quiet=True, warn_only=True).succeeded:
                        logger.info('Installing HAProxy with apt-get')
                        run('DEBIAN_FRONTEND=noninteractive apt-get update -qq')
                        run('DEBIAN_FRONTEND=noninteractive apt-get install -y -qq haproxy')
                    elif run('command -v dnf', quiet=True, warn_only=True).succeeded:
                        logger.info('Installing HAProxy with dnf')
                        run('dnf install -y -q haproxy')
                    else:
                        logger.info('Installing HAProxy with yum')
                        run('yum install -y -q haproxy')
            run('rm -f /tmp/haproxy_cng.cfg /tmp/haproxy.log', quiet=True)
            run(f'echo "{config}" > /tmp/haproxy_cng.cfg')
            logger.info("Starting HAProxy")
            cmd = "haproxy -f /tmp/haproxy_cng.cfg &>/tmp/haproxy.log &"
            run(cmd, pty=False)

    @all_clients
    def stop_haproxy(self):
        # A bidirectional test runs one instance per client machine, so every client has to
        # be cleaned up. quiet: also called before startup, when nothing is running yet.
        logger.info("Stopping HAProxy")
        run("killall -9 haproxy", quiet=True)
        logger.info("HAProxy successfully stopped")

    def start_stellar_gateway(self, node, server_master, cert, key):
        with settings(host_string=node):
            run('rm -f /tmp/cng_cert.pem /tmp/cng_key.key', quiet=True)
            run(f'echo "{cert}" > /tmp/cng_cert.pem')
            run(f'echo "{key}" > /tmp/cng_key.key')
            logger.info(run('/tmp/stellar-gateway --version 2>&1', pty=False))
            logger.info(f'Starting Stellar Gateway on {node}')
            cmd = "nohup /tmp/stellar-gateway --cert /tmp/cng_cert.pem --key /tmp/cng_key.key "\
                  f"--cb-host {server_master} &>/tmp/stellar_gateway.log &"
            run(cmd, pty=False)

    @all_stellar_gateways
    def download_stellar_gateway(self, url: str):
        self.wget(url, outdir='/tmp')
        filename = Path(urlparse(url).path).name
        logger.info(f'Renaming Stellar Gateway from /tmp/{filename}')
        run(f'mv /tmp/{filename} /tmp/stellar-gateway')
        run('chmod +x /tmp/stellar-gateway')

    @all_stellar_gateways
    def stop_stellar_gateway(self):
        logger.info('Stopping Stellar Gateway')
        # Ask nicely first so the gateway can flush its log, then insist.
        run("killall -TERM stellar-gateway", quiet=True)
        run(
            "for _ in $(seq 1 30); do "
            "pgrep -x stellar-gateway >/dev/null || exit 0; sleep 1; "
            "done; killall -9 stellar-gateway 2>/dev/null; exit 0",
            quiet=True,
        )

    @all_stellar_gateways
    def remove_stellar_gateway(self):
        logger.info('Removing Stellar Gateway binary')
        run('rm -f /tmp/stellar-gateway')

    @all_servers
    def detect_core_dumps(self):
        # Based on kernel.core_pattern = /data/core-%e-%p
        logger.info('Detecting core dumps')
        target_dir = '/data' if not self.cluster_spec.capella_infrastructure else '/var/cb/data'
        r = run(f"ls {target_dir}/core*", quiet=True)
        if not r.return_code:
            return r.split()
        else:
            return []

    @all_servers
    def tune_log_rotation(self):
        logger.info("Tune log rotation so that it happens less frequently")
        run(
            "sed -i 's/num_files, [0-9]*/num_files, 50/' "
            f"{self.get_install_dir()}/etc/couchbase/static_config"
        )

    @master_server
    def purge_restore_progress(self, archive: str, repo: str):
        repo_dir = '{}/{}'.format(archive.rstrip('/'), repo)
        logger.info(f"Purging restore progress from {repo_dir}")
        cmd = f"rm -rf {repo_dir}/.restore"
        logger.info(f"Running: {cmd}")
        run(cmd)
        logger.info(f"Deleting logs directory from {repo_dir}")
        cmd = f"rm -rf {repo_dir}/logs"
        logger.info(f"Running: {cmd}")
        run(cmd)

    @master_server
    def restore_data(self, archive_path: str, repo_path: str, map_data: Optional[str] = None):
        cmd = (
            f"{self.get_install_dir()}/bin/cbbackupmgr restore "
            f"--archive {archive_path} --repo {repo_path} --threads 24 "
            "--cluster http://localhost:8091 "
            "--username Administrator --password password "
            "--disable-ft-indexes --disable-gsi-indexes"
        )

        if map_data:
            cmd += f" --map-data {map_data}"

        logger.info(f"Running: {cmd}")
        run(cmd)

    @master_server
    def export_data(self, num_collections, collection_prefix, scope_prefix, scope, name_of_backup):
        logger.info("Loading data into the collections")
        scope_name = scope_prefix + str(scope)
        name_of_backup = "/fts/backup/exportFiles/" + name_of_backup + ".json"
        cmd = (
            f"python3 /fts/backup/exportFiles/splitData.py --num_col {num_collections} "
            f"--collection_prefix {collection_prefix} "
            f"--scope_name {scope_name} "
            f"--data_file {name_of_backup}"
        )
        logger.info(f"the command {cmd}")
        run(cmd)

    @master_server
    def load_tpcds_data_json(self, import_file: str, bucket: str):
        cmd = (
            f"{self.get_install_dir()}/bin/cbimport json "
            f"--dataset file://{import_file} --threads 24 "
            f"--cluster http://localhost:8091 "
            f"--bucket {bucket} "
            f"--username Administrator --password password "
            "--generate-key '#MONO_INCR#' --format lines"
        )

        logger.info(f"Running: {cmd}")
        run(cmd)

    @master_server
    def load_tpcds_data_json_collection(
        self,
        import_file: str,
        bucket: str,
        scope: str,
        collection: str,
        docs_per_collection: int = 0,
    ):
        cmd = (
            f"{self.get_install_dir()}/bin/cbimport json "
            f"--dataset file://{import_file} --threads 24 "
            f"--cluster http://localhost:8091 "
            f"--bucket {bucket} "
            f"--scope-collection-exp {scope}.{collection} "
            f"--username Administrator --password password "
            "--generate-key '#MONO_INCR#' --format lines"
        )

        if docs_per_collection > 0:
            cmd += f" --limit-docs {docs_per_collection}"

        logger.info(f"Running: {cmd}")
        run(cmd)

    @master_client
    def stage_json_shards_into_kv(
        self,
        cluster_spec: ClusterSpec,
        worker_home: str,
        master_node: str,
        s3_uri: str,
        bucket: str,
        scope: str,
        collection: str,
        generate_key: str = "%seq%",
        threads: int = 24,
        staging_dir: str = "/stage/import",
    ):
        user, pwd = cluster_spec.rest_credentials
        s3_uri = s3_uri if s3_uri.endswith("/") else f"{s3_uri}/"

        logger.info(f"Staging {s3_uri} into {bucket}.{scope}.{collection} via {master_node}")
        script = "stage_json_shards_into_kv.sh"
        with cd(worker_home), cd("perfrunner"), shell_env(CB_USERNAME=user, CB_PASSWORD=pwd):
            put(f"scripts/{script}", script)
            output = run(
                f"bash {script} {s3_uri} {staging_dir} {master_node} {bucket} "
                f"{scope}.{collection} '{generate_key}' {threads}",
                warn_only=True,
            )

        if output.return_code != 0:
            logger.interrupt(
                f"Staging {s3_uri} failed (rc={output.return_code}).\n"
                f"Stdout: {output.stdout}\nStderr: {output.stderr}"
            )

        tail = "\n".join(output.stdout.splitlines()[-3:])
        logger.info(f"Staging finished:\n{tail}")

    @all_servers
    def fio(self, config: str) -> str:
        filename = os.path.basename(config)
        remote_path = os.path.join('/tmp', filename)
        put(config, remote_path)
        return run(f"fio --output-format=json {remote_path}")

    def count_backfill_files_in_log(self, host: str) -> int:
        with settings(host_string=host):
            log_glob = (
                f'{self.get_install_dir()}/var/lib/couchbase/logs/query.log*'
            )
            result = run(
                f'zgrep -h "new temp file" {log_glob} 2>/dev/null | wc -l',
                quiet=True,
                warn_only=True,
            )
            return int(result.strip() or 0)

    def count_backfill_files_by_encryption_in_log(self, host: str,
                                                  is_encrypted: bool) -> int:
        flag = 'isEncrypted:true' if is_encrypted else 'isEncrypted:false'
        with settings(host_string=host):
            log_glob = (
                f'{self.get_install_dir()}/var/lib/couchbase/logs/query.log*'
            )
            result = run(
                f'zgrep -h "new temp file" {log_glob} 2>/dev/null '
                f'| grep -c "{flag}"',
                quiet=True,
                warn_only=True,
            )
            return int(result.strip() or 0)

    def get_gsi_throttle_durations_in_log(self, host: str) -> list[str]:
        """Extract gsi_throttle_duration values from query.log on this host.

        Returns a list of raw value strings (e.g. ['"100ms"', '"1.5s"',
        '"0s"']); the caller parses + normalises. Spans rotated logs
        (query.log + query.log.N + query.log.N.gz). Returns an empty
        list if the field isn't present (older build) or the file is
        missing — never raises so the caller can treat it as purely
        observational.
        """
        with settings(host_string=host):
            log_glob = (
                f'{self.get_install_dir()}/var/lib/couchbase/logs/query.log*'
            )
            # -oE = output only the matched substring. Pattern grabs the
            # field name + its value up to the next comma or close-brace.
            # Tolerates both string ("100ms") and numeric (123456) value
            # forms across Couchbase versions.
            result = run(
                'zgrep -hoE \'"gsi_throttle_duration":[^,}]+\' '
                f'{log_glob} 2>/dev/null',
                quiet=True,
                warn_only=True,
            )
            if not result:
                return []
            return [line.strip() for line in result.split('\n') if line.strip()]

    def count_need_to_spill_in_log(self, host: str) -> int:
        with settings(host_string=host):
            log_glob = (
                f'{self.get_install_dir()}/var/lib/couchbase/logs/query.log*'
            )
            result = run(
                f'zgrep -h "need to spill" {log_glob} 2>/dev/null | wc -l',
                quiet=True,
                warn_only=True,
            )
            return int(result.strip() or 0)

    def start_spill_capture(self, host: str):
        """Stream ``tail -F query.log | grep 'need to spill'`` via paramiko.

        Opens a foreground SSH session on ``host`` running the pipeline;
        a daemon thread consumes stdout and increments a match counter as
        matches arrive. Session state is stashed on the instance so
        ``stop_spill_capture()`` can close the channel (which SIGHUPs the
        remote pipeline) and return the total match count.
        """
        log_path = f'{self.get_install_dir(host)}/var/lib/couchbase/logs/query.log'
        cmd = (
            f"tail -F -n 0 {log_path} 2>/dev/null "
            f"| grep --line-buffered 'need to spill'"
        )
        username, password = self.cluster_spec.ssh_credentials

        client = paramiko.SSHClient()
        client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        client.connect(hostname=host, username=username, password=password)

        # SSH-level keepalive: prevents the server from dropping the
        # session if the spill stream goes quiet for a stretch during
        # the long MERGE probe. Avoids the "Operation timed out / Broken
        # pipe" disconnect seen in manual long-running SSH sessions.
        client.get_transport().set_keepalive(30)

        # get_pty=True so a Ctrl-C-style SIGHUP propagates to the whole
        # pipeline when we close the channel; otherwise tail can survive
        # as an orphan.
        stdin, stdout, stderr = client.exec_command(cmd, get_pty=True)

        match_count = [0]
        stop_event = threading.Event()

        def consume():
            try:
                for line in iter(stdout.readline, ''):
                    if not line:
                        break
                    if stop_event.is_set():
                        break
                    if 'need to spill' in line:
                        match_count[0] += 1
            except Exception as exc:
                logger.warning(f'Spill capture consumer thread error: {exc}')

        thread = threading.Thread(target=consume, daemon=True)
        thread.start()

        self._spill_capture_state = {
            'client': client,
            'stdin': stdin,
            'stdout': stdout,
            'stderr': stderr,
            'thread': thread,
            'stop_event': stop_event,
            'count': match_count,
            'host': host,
        }
        logger.info(f'Spill capture stream opened on {host}')

    def stop_spill_capture(self, host: str) -> int:
        """Close the SSH channel (kills the remote tail) and return match count."""
        state = getattr(self, '_spill_capture_state', None)
        if state is None:
            logger.warning('stop_spill_capture called without an active stream')
            return 0

        state['stop_event'].set()
        try:
            # Closing the channel sends EOF + signals the remote tail to exit.
            state['stdout'].channel.close()
        except Exception:
            pass
        try:
            state['client'].close()
        except Exception:
            pass
        # Give the consumer thread a moment to drain any in-flight lines.
        state['thread'].join(timeout=3)

        count = state['count'][0]
        self._spill_capture_state = None
        return count

    def _grep_info_log(self, pattern: str) -> str:
        # Search current info.log and any rotated info.log.*.gz, since the
        # event may have been rotated out by the time we look for it.
        logdir = f"{self.get_install_dir()}/var/lib/couchbase/logs"
        r = run(
            f"zgrep -h {pattern} {logdir}/info.log {logdir}/info.log.*.gz "
            "2>/dev/null || true",
            warn_only=True,
        )
        out = r.strip()
        if out:
            return out.split(',')[1]

    def detect_auto_failover(self, host):
        with settings(host_string=host):
            return self._grep_info_log("'Starting failing over'")

    def detect_hard_failover_start(self, host):
        with settings(host_string=host):
            return self._grep_info_log('"Starting failing"')

    def detect_graceful_failover_start(self, host):
        with settings(host_string=host):
            return self._grep_info_log("'Starting vbucket moves'")

    def detect_failover_end(self, host):
        with settings(host_string=host):
            return self._grep_info_log("'Failed over .*: ok'")

    @property
    def num_vcpu(self):
        return int(run('lscpu --all --extended | wc -l')) - 1  # Minus header

    def get_cpu_map(self) -> dict[str, list]:
        cores = run('lscpu --all --parse=socket,core,cpu | grep -v "#"')

        cpu_map = defaultdict(list)
        for cpu_info in cores.split():
            socket, core, cpu = cpu_info.split(',')
            core_id = (int(socket) << 10) + int(core)  # sort by socket, core
            cpu_map[core_id].append(cpu)
        return cpu_map

    @all_servers
    def disable_cpu(self, online_cores: int):
        logger.info('Throttling CPU resources')

        cpu_map = self.get_cpu_map()
        offline_cores = sorted(cpu_map)[online_cores:]

        for core in offline_cores:
            for cpu in cpu_map[core]:
                run(f"echo 0 > /sys/devices/system/cpu/cpu{cpu}/online")

    @syncgateway_servers
    def disable_cpu_sgw(self, sgw_online_cores: int):
        logger.info('Throttling CPU resources')

        cpu_map = self.get_cpu_map()
        offline_cores = sorted(cpu_map)[sgw_online_cores:]

        for core in offline_cores:
            for cpu in cpu_map[core]:
                run(f"echo 0 > /sys/devices/system/cpu/cpu{cpu}/online")

    @all_servers
    @syncgateway_servers
    def enable_cpu(self):
        logger.info('Enabling all CPU cores')
        for i in range(1, self.num_vcpu):
            run(f"echo 1 > /sys/devices/system/cpu/cpu{i}/online")

    @servers_by_role(roles=['index'])
    def kill_process_on_index_node(self, process):
        logger.info(f"Killing following process on index node: {process}")
        run(f"killall {process}", warn_only=True)

    def grep_indexer_log(self, host: str, patterns: list[str]) -> list[str]:
        """Return the lines of indexer.log, rotated logs included, that contain any pattern."""
        logdir = f"{self.get_install_dir(host)}/var/lib/couchbase/logs"
        expressions = " ".join(f"-e {quote(pattern)}" for pattern in patterns)
        with settings(host_string=host):
            out = run(
                f"zgrep -h -F {expressions} {logdir}/indexer.log* 2>/dev/null || true",
                warn_only=True,
            )
        return [line for line in out.splitlines() if line.strip()]

    def change_owner(self, host, path, owner='couchbase'):
        with settings(host_string=host):
            run(f"chown -R {owner}:{owner} {path}")

    def get_disk_usage(self, host, path, human_readable=True):
        with settings(host_string=host):
            if human_readable:
                return run(f"du -h {path}")
            data = run(f"du -sb {path}/@2i")
            return int(data.split()[0])

    def get_dir_size_mb(self, host: str, *paths: str) -> float:
        """Return the size in MB of the first of `paths` that exists on `host`, or 0."""
        candidates = " ".join(f'"{path}"' for path in paths)
        cmd = (
            f'for p in {candidates}; do '
            'if [ -d "$p" ]; then du -sm "$p" | cut -f1; exit 0; fi; done; echo 0'
        )
        with settings(host_string=host):
            output = run(cmd, quiet=True)
        return float(str(output).split()[-1])

    def get_indexer_rss(self, host):
        with settings(host_string=host):
            data = run("ps -eo rss,comm | grep indexer")
            return int(data.split()[0])

    def grub_config(self):
        logger.info('Changing GRUB configuration')
        run('update-grub')  # This is for BIOS mode
        run('grub-mkconfig -o /boot/efi/EFI/ubuntu/grub.cfg', warn_only=True)
        # This line cover the machine running in EFI mode

    def reboot(self):
        logger.info('Rebooting the node')
        run('reboot', quiet=True, pty=False)

    def tune_memory_settings(self, host_string: str, size: str):
        logger.info(f"Changing kernel memory to {size} on {host_string}")
        with settings(host_string=host_string):
            run("sed -ir 's/mem=[0-9]*[kmgKMG]//g' /etc/default/grub")
            run(
                f'sed -i \'s/GRUB_CMDLINE_LINUX=""/GRUB_CMDLINE_LINUX="mem={size}"/\'\
                 /etc/default/grub'
            )
            self.grub_config()
            self.reboot()

    def reset_memory_settings(self, host_string: str):
        logger.info('Resetting kernel memory settings')
        with settings(host_string=host_string):
            run("sed -ir 's/mem=[0-9]*[kmgKMG]//' /etc/default/grub")
            self.grub_config()
            self.reboot()

    def is_up(self, host_string: str) -> bool:
        with settings(host_string=host_string):
            try:
                logger.info(f"checking {host_string}")
                result = run(":", timeout=60)
                logger.info(f"done {host_string}")
                return result.return_code == 0  # 0 means success
            except NetworkError:
                return False

    @master_server
    def get_manifest(self):
        logger.info('Getting manifest from host node')
        get(f"{self.get_install_dir()}/manifest.xml", local_path="./")

    @all_servers
    def clear_wtmp(self):
        run('echo > /var/log/wtmp')

    @all_servers
    def enable_ipv6(self):
        logger.info('Enabling IPv6')
        run(
            'sed -i "s/{ipv6, false}/{ipv6, true}/" '
            f"{self.get_install_dir()}/etc/couchbase/static_config"
        )

    @all_servers
    def update_ip_family_cli(self):
        logger.info("Updating IP family")
        cmd = (
            f"{self.get_install_dir()}/bin/couchbase-cli ip-family "
            "-c http://localhost:8091 -u Administrator "
            "-p password --set --ipv6"
        )
        logger.info(f"Running: {cmd}")
        run(cmd)

    @all_servers
    def update_ip_family_rest(self):
        logger.info('Updating IP family')
        cmd = \
            "curl -u Administrator:password -d 'afamily=ipv6' " \
            "http://localhost:8091/node/controller/setupNetConfig"
        logger.info(f"Running: {cmd}")
        run(cmd)

    @all_servers
    def put_inbox_files(self, files: dict[str, str]):
        """Copy local files into each node's inbox.

        `files` maps a local path to its destination relative to the node's `inbox/` directory.
        Copying does not activate anything: certificates and CRLs take effect through the
        corresponding REST calls.
        """
        inbox_base_dir = f"{self.get_install_dir()}/var/lib/couchbase"
        remote_inbox = f"{inbox_base_dir}/{SSLCertificate.INBOX_DIRNAME}"
        logger.info(f"Copying {len(files)} file(s) into {remote_inbox}")

        uploads = {local_path: f"{remote_inbox}/{path}" for local_path, path in files.items()}
        remote_dirs = sorted({os.path.dirname(remote_path) for remote_path in uploads.values()})
        run(f"mkdir -p {' '.join(remote_dirs)}")
        for local_path, remote_path in uploads.items():
            put(local_path, remote_path)

        # The uploads keep the remote default mode, so make them readable by the couchbase user.
        run(f"chmod a+r {' '.join(uploads.values())}")

    # Not just the master: the CA is also uploaded to spare nodes, and a spare is its own
    # standalone cluster until a rebalance joins it, so it has to allow the upload itself.
    @all_servers
    def allow_non_local_ca_upload(self):
        logger.info('Enabling non-local CA upload')
        command = ("curl -X POST -v -u Administrator:password http://localhost:8091" +
                   "/settings/security/allowNonLocalCACertUpload " +
                   "-H 'Content-Type:application/x-www-form-urlencoded" +
                   "' -d 'true'")
        run(command)

    @all_clients
    def generate_ssl_keystore(self, root_certificate: str, keystore_file: str,
                              storepass: str, worker_home: str,
                              client_bundle: Optional[str] = None):
        logger.info('Generating SSL keystore')
        perfrunner_home = f"{worker_home}/perfrunner"
        remote_keystore = f"{perfrunner_home}/{keystore_file}"

        # Rebuild from scratch. Merging into a store left over from an earlier run keeps its
        # stale CA, which fails the handshake with "No trusted certificate found".
        run(f"rm -f {remote_keystore}")
        # Passed by environment rather than on the command line: run() logs the command it
        # runs to perfrunner.log, and the store password is test configuration.
        with shell_env(KEYSTORE_PASS=storepass):
            if client_bundle:
                run(f"keytool -importkeystore -srckeystore "
                    f"{perfrunner_home}/{os.path.basename(client_bundle)} -srcstoretype PKCS12 "
                    f"-srcstorepass:env KEYSTORE_PASS -destkeystore {remote_keystore} "
                    f"-deststoretype JKS -deststorepass:env KEYSTORE_PASS -noprompt")
            run(f"keytool -importcert "
                f"-file {perfrunner_home}/{os.path.basename(root_certificate)} "
                f"-storepass:env KEYSTORE_PASS -trustcacerts -noprompt "
                f"-keystore {remote_keystore} -alias couchbase")
            with quiet():
                listing = run(f"keytool -list -v -keystore {remote_keystore} "
                              "-storepass:env KEYSTORE_PASS", warn_only=True)
        if listing.failed:
            logger.warning(f"Could not list {remote_keystore}: {listing.stderr or listing}")
        else:
            logger.info(f"{remote_keystore} contents:\n{summarise_keystore(listing)}")

    @all_clients
    def cloud_put_certificate(self, cert, worker_home):
        put(cert, worker_home + '/perfrunner')

    @all_clients
    def cloud_put_x509_client_files(self, worker_home: str):
        """Upload the CA and client certificate and key a workload authenticates with.

        They go to the same relative paths as on the driver, so that a workload reads
        `certificates/inbox/...` regardless of where it runs.
        """
        for path in (
            SSLCertificate.CA_CERT_PATH,
            SSLCertificate.CLIENT_CERT_PATH,
            SSLCertificate.CLIENT_KEY_PATH,
        ):
            put(path, f"{worker_home}/perfrunner/{path}")
        run(f"chmod 600 {worker_home}/perfrunner/{SSLCertificate.CLIENT_KEY_PATH}")

    @all_clients
    def cloud_put_jwt_tokens(self, worker_home: str):
        """Upload the JWTs to the same relative path as on the driver."""
        remote_path = f"{worker_home}/perfrunner/{JWTIssuer.TOKENS_PATH}"
        # Renamed into place, so a workload that is starting never reads half a file.
        put(JWTIssuer.TOKENS_PATH, f"{remote_path}.partial")
        run(f"chmod 600 {remote_path}.partial && mv -f {remote_path}.partial {remote_path}")

    @all_servers
    def start_jwks_server(self, jwks_path: str):
        """Serve the JWKS on localhost, where each node's ns_server fetches it from."""
        if run("command -v python3", quiet=True, warn_only=True).failed:
            logger.interrupt(
                "python3 is needed on the cluster nodes to serve the JWKS. "
                "Install it, or set jwt_key_source = pem in the [cluster] section."
            )
        self._kill_jwks_server()
        run(f"mkdir -p {self.JWKS_REMOTE_DIR}")
        put(jwks_path, f"{self.JWKS_REMOTE_DIR}/{JWTIssuer.JWKS_FILENAME}")
        logger.info(f"Starting JWKS server at {JWTIssuer.JWKS_URI}")
        run(f"nohup python3 -m {self.JWKS_SERVER} &>/tmp/jwks_server.log &", pty=False)
        fetch = f"curl -sf --retry 5 --retry-connrefused -o /dev/null {JWTIssuer.JWKS_URI}"
        if run(fetch, quiet=True, warn_only=True).failed:
            logger.interrupt(
                f"The JWKS server did not start on {env.host_string}; "
                "see /tmp/jwks_server.log on that node."
            )

    @all_servers
    def stop_jwks_server(self):
        logger.info("Stopping JWKS server")
        self._kill_jwks_server()

    def _kill_jwks_server(self):
        # Matches this server's full command line only. The brackets keep pkill from matching
        # the shell that runs it.
        run(f"pkill -f '[h]{self.JWKS_SERVER[1:]}'", quiet=True, warn_only=True)

    @all_clients
    def cloud_put_scanfile(self, file, file_path):
        put(file, file_path + '/perfrunner/' + file)

    @master_client
    def run_cbindexperf(self, path_to_tool: str, node: str,
                        rest_username: str,
                        rest_password: str, configfile: str,
                        worker_home: str,
                        run_in_background: bool = False,
                        collect_profile: bool = True,
                        is_ssl: bool = False):
        with cd(worker_home), cd('perfrunner'):
            logger.info('Initiating scan workload')
            cmdstr = (
                f"export CBAUTH_REVRPC_URL=http://Administrator:password@{node}"
                ":8091/query;"
                f" {path_to_tool} -cluster {node}:8091"
                f' -auth="{rest_username}:{rest_password}" -configfile {configfile} '
                "-resultfile result.json "
                "-statsfile /root/statsfile"
            )
            if collect_profile:
                cmdstr += " -cpuprofile cpuprofile.prof -memprofile memprofile.prof "
            if is_ssl:
                cmdstr += " -use_tls -cacert ./root.pem"
            if run_in_background:
                cmdstr += " &"
            logger.info(f"To be applied: {cmdstr}")
            status = run(cmdstr)
            return status

    @master_client
    def kill_client_process(self, process: str):
        logger.info(f"Killing the following process: {process}")
        with quiet():
            run(f"killall -9 {process}")

    @master_client
    def run_cbindexperf_cloud(self, path_to_tool: str, node: str,
                              rest_username: str,
                              rest_password: str, configfile: str,
                              worker_home: str,
                              run_in_background: bool = False,
                              collect_profile: bool = True,
                              is_ssl: bool = False):
        with cd(worker_home), cd('perfrunner'):
            logger.info('Initiating scan workload')
            port = 8091
            if is_ssl:
                port = 18091
            ulimitcmdstr = "ulimit -n 20000 && "
            cmdstr = (
                f"{path_to_tool} -cluster {node}:{port} "
                f"-auth='{rest_username}:{rest_password}' -configfile {configfile} "
                "-resultfile result.json "
                "-statsfile /root/statsfile"
            )
            if collect_profile:
                cmdstr += " -cpuprofile cpuprofile.prof -memprofile memprofile.prof "
            if is_ssl:
                cmdstr += " -use_tools=true -cacert ./root.pem"
            if run_in_background:
                cmdstr = ulimitcmdstr + "nohup " + \
                        cmdstr + " > /tmp/cbindexperf.log < /tmp/cbindexperf.log & sleep 5"
            else:
                cmdstr = ulimitcmdstr + cmdstr
            logger.info(f"To be applied: {cmdstr}")
            status = run(cmdstr)
            return status.return_code

    @master_client
    def get_indexer_heap_profile(self, indexer: str):
        cmd = (
            "export GOPATH=$HOME/go; "
            "export GOROOT=/usr/local/go; "
            "export PATH=$PATH:$GOROOT/bin; "
            f"go tool pprof --text http://Administrator:password@{indexer}:9102"
            "/debug/pprof/heap"
        )
        logger.info(f"Running: {cmd}")
        result = run(cmd)
        return result

    def set_auto_failover(self, host: str, enable: bool, timeout: int = 5):
        logger.info(f"Setting auto failover: {enable} on {host}")
        cmd = f"{self.get_install_dir()}/bin/couchbase-cli setting-autofailover"
        details = f"--cluster {host}:8091 -u Administrator -p password"
        if enable:
            logger.info("Enabling auto failover")
            run(f"{cmd} --enable-auto-failover 1 --auto-failover-timeout {timeout} {details}")
        else:
            logger.info("Disabling auto failover")
            run(f"{cmd} --enable-auto-failover 0 {details}")

    @master_server
    def enable_n2n_encryption(self, host: str, level: str = None):
        logger.info(f"Enabling node to node encryption on {host}")
        self.set_auto_failover(host, False)
        run(
            f"{self.get_install_dir()}/bin/couchbase-cli node-to-node-encryption --enable "
            f"--cluster {host}:8091 -u Administrator -p password"
        )
        self.set_encryption_level(host, level)

    def set_encryption_level(self, host: str, level: str = "control"):
        logger.info(f"Setting node to node encryption level: {level} on {host}")
        run(
            f"{self.get_install_dir()}/bin/couchbase-cli setting-security "
            f"--cluster-encryption-level {level} --set --cluster {host}:8091 "
            "-u Administrator -p password"
        )

    @master_server
    def ui_http_off(self, host: str):
        logger.info("Disabling UI over http.")
        run(
            f"{self.get_install_dir()}/bin/couchbase-cli setting-security "
            f"--set --disable-http-ui 1 --cluster {host}:8091 -u Administrator -p password"
        )

    @master_server
    def run_magma_benchmark(self, cmd: str, stats_file: str):
        logger.info(f"Running magma benchmark cmd: {cmd}")
        stdout = run(cmd)
        logger.info(stdout)
        get(f"{stats_file}", local_path="./")

    def get_disk_stats(self, server: str):
        logger.info(f"Getting disk stats for {server}")
        stats = ""
        with settings(host_string=server):
            stats = run("cat /proc/diskstats")
        return stats

    def get_device(self, server: str):
        logger.info(f"Getting device for {server}")
        device = ""
        with settings(host_string=server):
            device = run("realpath $(df -P /data | awk 'END{print $1}')")
        return device

    def get_device_sector_size(self, server: str, device: str):
        logger.info(f"Getting device sector size for {server} {device}")
        sector_size = 0
        with settings(host_string=server):
            sector_size = run(f"blockdev --getss {device}")
        return sector_size

    def get_process_cpu_seconds(self, server: str, process: str) -> float:
        """Return the user + system CPU seconds ``process`` has used on ``server``."""
        with settings(host_string=server):
            stat, clock_ticks = run(
                f"cat /proc/$(pidof -s {process})/stat && getconf CLK_TCK"
            ).splitlines()
        # utime and stime are fields 14 and 15, the 12th and 13th after "(command name)"
        fields = stat.rsplit(")", 1)[1].split()
        return (int(fields[11]) + int(fields[12])) / int(clock_ticks)

    def get_memcached_io_stats(self, server: str):
        logger.info(f"Getting memcached stats for {server}")
        stats = ""
        with settings(host_string=server):
            stats = run("cat /proc/`pidof memcached`/io")
        return stats

    @master_client
    def calc_backup_size(self, cluster_spec: ClusterSpec,
                         rounded: bool = True) -> float:
        backup_size = run(f"du -sb0 {cluster_spec.backup}")
        backup_size = backup_size.split()[0]
        backup_size = float(backup_size) / 2 ** 30  # B -> GB

        return round(backup_size, 2) if rounded else backup_size

    @master_client
    def backup(
        self,
        master_node: str,
        cluster_spec: ClusterSpec,
        threads: int,
        worker_home: str,
        compression: bool = False,
        storage_type: Optional[str] = None,
        sink_type: Optional[str] = None,
        shards: Optional[int] = None,
        obj_staging_dir: Optional[str] = None,
        obj_region: Optional[str] = None,
        obj_access_key_id: Optional[str] = None,
        use_tls: bool = False,
        encrypted: bool = False,
        passphrase: str = "couchbase",
        env_vars: dict[str, str] = {},
    ):
        logger.info(f"Creating a new backup: {cluster_spec.backup}")

        self.cbbackupmgr_config(cluster_spec, worker_home, obj_staging_dir, obj_region,
                                obj_access_key_id, encrypted, passphrase)

        self.cbbackupmgr_backup(
            master_node,
            cluster_spec,
            threads,
            compression,
            storage_type,
            sink_type,
            shards,
            worker_home,
            obj_staging_dir,
            obj_region,
            obj_access_key_id,
            use_tls,
            encrypted,
            passphrase,
            env_vars,
        )

    @master_client
    def cleanup(self, backup_dir: str):
        logger.info("Clearing the backup directory before backup/export")
        run(f"find {backup_dir} -mindepth 1 -name '*' -delete", warn_only=True)
        run(f"mkdir -p {backup_dir}")

    @master_client
    def create_aws_credential(self, credential):
        logger.info("Creating AWS credential")
        with cd('~/'):
            run('mkdir -p .aws')
            with cd('.aws'):
                cmd = f'echo "{credential}" > credentials'
                run(cmd)

    @all_servers
    def create_aws_config_gsi(self, credential):
        logger.info("Creating AWS config")
        with cd('/home/couchbase/'):
            run('mkdir -p .aws')
            with cd('.aws'):
                cmd = f'echo "{credential}" > credentials'
                run(cmd)
                cmd = 'echo -e "[default] \nregion=us-east-1 \noutput=json" > config'
                run(cmd)

    @master_client
    def cbbackupmgr_version(self, worker_home: str):
        with cd(worker_home), cd('perfrunner'):
            cmd = './opt/couchbase/bin/cbbackupmgr --version'
            logger.info(f"Running: {cmd}")
            result = run(cmd)
            logger.info(result)

    @master_client
    def cbbackupmgr_config(self, cluster_spec: ClusterSpec, worker_home: str,
                           obj_staging_dir: Optional[str] = None, obj_region: Optional[str] = None,
                           obj_access_key_id: Optional[str] = None, encrypted: bool = False,
                           passphrase: str = 'couchbase'):
        with cd(worker_home), cd('perfrunner'):
            flags = [
                f"--archive {cluster_spec.backup}",
                "--repo default",
                f"--obj-region {obj_region}" if obj_region else None,
                f"--obj-staging-dir {obj_staging_dir}" if obj_staging_dir else None,
                f"--obj-access-key-id {obj_access_key_id}" if obj_access_key_id else None,
                f"--encrypted --passphrase '{passphrase}'" if encrypted else None,
            ]

            cmd = f"./opt/couchbase/bin/cbbackupmgr config {' '.join(filter(None, flags))}"

            logger.info(f"Running: {cmd}")
            run(cmd)

    @master_client
    def cbbackupmgr_backup(
        self,
        master_node: str,
        cluster_spec: ClusterSpec,
        threads: int,
        compression: bool,
        storage_type: str,
        sink_type: str,
        shards: int,
        worker_home: str,
        obj_staging_dir: Optional[str] = None,
        obj_region: Optional[str] = None,
        obj_access_key_id: Optional[str] = None,
        use_tls: bool = False,
        encrypted: bool = False,
        passphrase: str = "couchbase",
        env_vars: dict[str, str] = {},
    ):
        with cd(worker_home), cd('perfrunner'):
            flags = filter(
                None,
                [
                    f"--archive {cluster_spec.backup}",
                    "--repo default",
                    f"--cluster http{'s' if use_tls else ''}://{master_node}",
                    "--cacert root.pem" if use_tls else None,
                    f"--username {cluster_spec.rest_credentials[0]}",
                    f"--password '{cluster_spec.rest_credentials[1]}'",
                    f"--threads {threads}" if threads else None,
                    f"--storage {storage_type}" if storage_type else None,
                    f"--sink {sink_type}" if sink_type else None,
                    "--value-compression compressed" if compression else None,
                    f"--shards {shards}" if shards else None,
                    f"--obj-region {obj_region}" if obj_region else None,
                    f"--obj-staging-dir {obj_staging_dir}" if obj_staging_dir else None,
                    f"--obj-access-key-id {obj_access_key_id}" if obj_access_key_id else None,
                    f"--passphrase '{passphrase}'" if encrypted else None,
                    "--no-progress-bar",
                ],
            )

            cmd = f"./opt/couchbase/bin/cbbackupmgr backup {' '.join(flags)}"

            logger.info(f"Running: {cmd}\nEnv: {pretty_dict(env_vars)}")
            with shell_env(**env_vars):
                run(cmd)

    @master_client
    def client_drop_caches(self):
        logger.info('Dropping memory cache')
        run('sync && echo 3 > /proc/sys/vm/drop_caches')

    @master_client
    def delete_existing_staging_dir(self, staging_dir:str):
        logger.info(f"Deleting staging directory {staging_dir}")
        cmd = f"rm -rf {staging_dir}/* {staging_dir}/.*"
        logger.info(f"Running.. {cmd}")
        run(cmd, warn_only=True)

    def restore(
        self,
        master_node: str,
        cluster_spec: ClusterSpec,
        threads: int,
        worker_home: str,
        archive: str = "",
        repo: str = "default",
        obj_staging_dir: Optional[str] = None,
        obj_region: Optional[str] = None,
        obj_access_key_id: Optional[str] = None,
        use_tls: bool = False,
        map_data: str = None,
        encrypted: bool = False,
        passphrase: str = "couchbase",
        filter_keys: Optional[str] = None,
        include_data: Optional[str] = None,
        env_vars: dict[str, str] = {},
        watchdog_timeout: int = 0,
    ):
        logger.info(f"Restore from {archive or cluster_spec.backup}")

        self.cbbackupmgr_restore(
            master_node,
            cluster_spec,
            threads,
            worker_home,
            archive,
            repo,
            obj_staging_dir,
            obj_region,
            obj_access_key_id,
            use_tls,
            map_data,
            encrypted,
            passphrase,
            filter_keys,
            include_data,
            env_vars,
            watchdog_timeout,
        )

    @master_client
    def cbbackupmgr_restore(
        self,
        master_node: str,
        cluster_spec: ClusterSpec,
        threads: int,
        worker_home: str,
        archive: str = "",
        repo: str = "default",
        obj_staging_dir: Optional[str] = None,
        obj_region: Optional[str] = None,
        obj_access_key_id: Optional[str] = None,
        use_tls: bool = False,
        map_data: Optional[str] = None,
        encrypted: bool = False,
        passphrase: str = "couchbase",
        filter_keys: Optional[str] = None,
        include_data: Optional[str] = None,
        env_vars: dict[str, str] = {},
        watchdog_timeout: int = 0,
    ):
        restore_to_capella = cluster_spec.capella_infrastructure
        use_tls = use_tls or restore_to_capella

        user, pwd = (
            cluster_spec.capella_admin_credentials[0]
            if restore_to_capella
            else cluster_spec.rest_credentials
        )

        with cd(worker_home), cd('perfrunner'):
            self._delete_s3_repo_logs(
                archive or cluster_spec.backup, repo, obj_region, obj_staging_dir, env_vars
            )

            flags = filter(
                None,
                [
                    f"--archive {archive or cluster_spec.backup}",
                    f"--repo {repo}",
                    f"--cluster http{'s' if use_tls else ''}://{master_node}",
                    "--cacert root.pem" if use_tls else None,
                    f"--username {user}",
                    f"--password '{pwd}'",
                    f"--threads {threads}" if threads else None,
                    f"--obj-region {obj_region}" if obj_region else None,
                    f"--obj-staging-dir {obj_staging_dir}" if obj_staging_dir else None,
                    f"--obj-access-key-id {obj_access_key_id}" if obj_access_key_id else None,
                    f"--map-data {map_data}" if map_data else None,
                    "--disable-analytics --disable-cluster-analytics"
                    if restore_to_capella
                    else None,
                    f"--passphrase '{passphrase}'" if encrypted else None,
                    f'--filter-keys "{filter_keys}"' if filter_keys else None,
                    "--no-progress-bar --purge --disable-gsi-indexes --disable-ft-indexes",
                    f"--include-data {include_data}" if include_data else None,
                ],
            )

            cmd = f"./opt/couchbase/bin/cbbackupmgr restore --force-updates {' '.join(flags)}"

            logger.info(f"Running: {cmd}\nEnv: {pretty_dict(env_vars)}")
            watchdog = self._restore_watchdog(
                watchdog_timeout, obj_staging_dir, archive or cluster_spec.backup, obj_region
            )
            with shell_env(**env_vars), watchdog:
                run(cmd)

    @contextmanager
    def _restore_watchdog(
        self,
        timeout: int,
        staging_dir: Optional[str],
        archive: str = "",
        obj_region: Optional[str] = None,
    ):
        """Collect evidence and stop cbbackupmgr if the restore outlives ``timeout`` seconds.

        A hung restore otherwise holds the job until Jenkins aborts it, and teardown then destroys
        the client along with any trace of why. Off when ``timeout`` is 0.
        """
        if not timeout:
            yield
            return

        fired = threading.Event()
        stopped_pids = []

        def on_timeout():
            fired.set()
            stopped_pids.extend(self._diagnose_hung_restore(timeout, staging_dir))

        # The timer thread must target the same host as the restore, which lives in contextvars
        timer = threading.Timer(timeout, copy_context().run, args=(on_timeout,))
        timer.daemon = True
        timer.start()
        try:
            # Output is hidden by default and a failure only reports its tail, which would cut
            # the goroutine dump SIGABRT makes cbbackupmgr print. Log the output in full instead.
            with show("output"):
                yield
        finally:
            timer.cancel()
            if fired.is_set():
                timer.join(timeout=RESTORE_WATCHDOG_KILL_WAIT + 60)
                if stopped_pids:
                    self._release_s3_archive_locks(archive, obj_region, stopped_pids)
                logger.error(
                    f"cbbackupmgr restore was stopped by the watchdog after {timeout}s. "
                    "Diagnostics, and the goroutine dump if cbbackupmgr printed one, "
                    "are logged above"
                )

    def _diagnose_hung_restore(self, timeout: int, staging_dir: Optional[str]) -> list[str]:
        """Log what a stuck cbbackupmgr is doing, then SIGABRT it for a Go goroutine dump.

        Returns the PIDs it stopped. Never prints cbbackupmgr's command line: it carries the
        cluster password.
        """
        logger.error(
            f"cbbackupmgr restore still running after {timeout}s, collecting diagnostics"
        )
        with show("output"), warn_only():
            pids = run("pgrep -x cbbackupmgr", pty=False).split()
            if not pids:
                logger.error("No cbbackupmgr process found on the client")
                return []
            pid_list = ",".join(pids)
            pid_args = " ".join(pids)

            # D = blocked on disk, S = sleeping (waiting on network or a lock)
            run(f"ps -o pid,stat,etime,time,pcpu,rss,nlwp,wchan:32 -p {pid_list}", pty=False)
            # Counters that do not move between the two reads mean no progress at all
            io_files = " ".join(f"/proc/{pid}/io" for pid in pids)
            run(f"cat {io_files}; sleep 10; cat {io_files}", pty=False)
            # Who it is talking to (S3 or the cluster) and whether data is stuck in the queues
            pid_regex = "|".join(pids)
            run(f"ss -tnpoi | grep -E -A1 'pid=({pid_regex}),'", pty=False)
            run("free -m; dmesg -T | tail -n 30", pty=False)
            if staging_dir:
                run(f"df -h {staging_dir}; du -sh {staging_dir}", pty=False)
                run(
                    f"find {staging_dir} -name '*.log' -printf '%T@ %p\\n' | sort -n | tail -1"
                    " | cut -d' ' -f2- | xargs -r tail -n 200",
                    pty=False,
                )

            # Not SIGQUIT: cbbackupmgr handles it itself, so it neither dumps nor exits
            # (Cloud-DGM-Tester/335). An unhandled SIGABRT makes the Go runtime print every
            # goroutine's stack to stderr and exit.
            logger.error(f"Sending SIGABRT to cbbackupmgr ({pid_args}) for a goroutine dump")
            run(f"kill -ABRT {pid_args}", pty=False)
            # Make sure it is gone so the restore's run() returns
            run(
                f"for i in $(seq {RESTORE_WATCHDOG_KILL_WAIT}); do "
                f"kill -0 {pid_args} 2>/dev/null || {{ echo 'cbbackupmgr exited after SIGABRT'; "
                f"exit 0; }}; sleep 1; done; "
                f"echo 'cbbackupmgr still running {RESTORE_WATCHDOG_KILL_WAIT}s after SIGABRT, "
                f"sending SIGKILL'; kill -KILL {pid_args}",
                pty=False,
            )
        return pids

    def _release_s3_archive_locks(self, archive: str, obj_region: Optional[str], pids: list[str]):
        """Delete the archive locks held by the cbbackupmgr processes the watchdog stopped.

        A killed cbbackupmgr cannot remove its lock-<uuid>.lk from the archive, and every later
        restore from that archive then fails with "already holds the lock" (Cloud-DGM-Tester/336).
        cbbackupmgr will not clear it, since it cannot tell whether a process on another host is
        alive. Only a lock naming this client and one of ``pids`` is deleted, never another
        client's.
        """
        if not archive.startswith("s3://"):
            return
        root = f"{archive.rstrip('/')}/"
        aws = self._awscli()
        region = f" --region {obj_region}" if obj_region else ""

        with show("output"), warn_only():
            # cbbackupmgr records os.Hostname(), which is what hostname(1) prints
            hostname = run("hostname", pty=False).strip()
            listing = run(f"{aws} s3 ls {root}{region}", pty=False)
            for name in re.findall(r"\s(lock-[\w-]+\.lk)\s*$", listing, re.MULTILINE):
                url = f"{root}{name}"
                body = run(f"{aws} s3 cp {url} -{region}", pty=False)
                try:
                    owner = json.loads(body)
                except ValueError:
                    logger.warning(f"Not touching {url}: unreadable lock {body!r}")
                    continue
                if owner.get("hostname") == hostname and str(owner.get("pid")) in pids:
                    logger.info(f"Deleting {url}, left behind by the stopped cbbackupmgr")
                    run(f"{aws} s3 rm {url}{region}", pty=False)
                else:
                    logger.warning(f"Not touching {url}: held by another client ({owner})")

    def _awscli(self) -> str:
        """Prefer the awscli installed in the perfrunner venv, fall back to the system one."""
        has_venv_awscli = run(
            "env/bin/python3 -c 'import awscli'", quiet=True, warn_only=True
        ).succeeded
        return "env/bin/python3 -m awscli" if has_venv_awscli else "aws"

    def _delete_s3_repo_logs(
        self,
        archive: str,
        repo: str,
        obj_region: Optional[str] = None,
        obj_staging_dir: Optional[str] = None,
        env_vars: dict[str, str] = {},
    ):
        # Delete the repo's `logs/` folder from an S3 archive (and staging dir) if it exists.
        if not (logs_url := s3_repo_logs_url(archive, repo)):
            return

        aws = self._awscli()
        region = f" --region {obj_region}" if obj_region else ""

        with shell_env(**env_vars):
            listing = run(f"{aws} s3 ls {logs_url}{region}", quiet=True, warn_only=True)
            if listing.succeeded and listing.strip():
                logger.info(f"Deleting logs folder {logs_url}")
                run(f"{aws} s3 rm {logs_url} --recursive --quiet{region}", warn_only=True)
            else:
                logger.info(f"No logs folder found at {logs_url}")

        if obj_staging_dir:
            run(f"rm -rf {obj_staging_dir.rstrip('/')}/{repo}/logs", warn_only=True)

    def _install_cb_debug_package(self, url: str, quiet: bool = False):
        logger.info("Installing Couchbase Debug package")
        if url.endswith("deb"):
            self.wget(url, outdir="/tmp")
            filename = urlparse(url).path.split("/")[-1]
            cmd = f"dpkg -i /tmp/{filename}"
        else:
            cmd = f"rpm -iv {url}"

        run(cmd, warn_only=True, quiet=quiet)

    @all_servers
    def install_cb_debug_package(self, url: str):
        self._install_cb_debug_package(url)

    @all_servers
    def maybe_install_debug_package(self, url: str):
        if not self._is_debug_package_installed():
            self._install_cb_debug_package(url, quiet=True)

    @all_servers
    def generate_linux_perf_script(self):
        files = []
        with cd(self.get_linux_perf_profile_path()):
            files = run('for i in *_perf.data; do echo $i; done').replace('\r', '').split('\n')
            # On some shells the pattern is returned if nothing is found
            if files and files[0] == '*_perf.data':
                return

        with ThreadPoolExecutor() as executor:
            executor.map(self._process_and_zip_perf_files, files)

    def _process_and_zip_perf_files(self, filename: str):
        filename = filename.strip()
        if '_c2c_' in filename:
            sub_cmd = 'c2c report --stdio --full-symbols'
        elif '_mem_' in filename:
            sub_cmd = 'mem report'
        else:
            sub_cmd = 'script --no-inline'

        args = [f"perf {sub_cmd}", f"-i {filename} > {filename}.txt"]
        perf_cmd = ' '.join(args)
        logger.info(f"Generating linux perf data report : {perf_cmd}")

        zip_cmd = f"zip -q {filename}.zip {filename}.txt"
        try:
            with settings(warn_only=True), cd(self.get_linux_perf_profile_path()):
                run(perf_cmd, timeout=600, pty=False)
                run(zip_cmd, pty=False)
        except Exception as e:
            logger.error(f"Failed to process perf files. {e}")

    @all_servers
    def get_linuxperf_files(self):

        logger.info('Collecting linux perf files from server nodes')
        with cd(self.get_linux_perf_profile_path()):
            r = run('stat *.zip', quiet=True, warn_only=True)
            if not r.return_code:
                get('*.zip', local_path='.')

    @all_servers
    def txn_query_cleanup(self, timeout):
        logger.info('Running txn cleanup window')

        cmd = (
            "curl -s -u Administrator:password http://localhost:8091/"
            f"settings/querySettings  -d 'queryCleanupWindow={timeout}s'"
        )

        logger.info(f"Running: {cmd}")
        run(cmd, pty=False)

        cmd2 = "curl -u Administrator:password http://localhost:8093/admin/settings" \
               " -XPOST -d '{\"atrcollection\":\"default._default._default\"}'"

        logger.info(f"Running: {cmd2}")

        with settings(warn_only=True):
            run(cmd2, pty=False)

    @master_server
    def enable_developer_preview(self):
        logger.info('Enabling developer preview')
        run("curl -X POST -u Administrator:password "
            "localhost:8091/settings/developerPreview -d 'enabled=true'", pty=False)

    @master_server
    def set_magma_quota(self, bucket: str, storage_quota_percentage: int):
        logger.info(f"Set Magma quota percentage to {storage_quota_percentage}")
        run(
            "curl -s -u Administrator:password "
            f"localhost:8091/pools/default/buckets/{bucket} "
            f"-d 'storageQuotaPercentage={storage_quota_percentage}'",
            pty=False,
        )

    @master_server
    def set_magma_min_memory_quota(self, magma_min_memory_quota: int):
        logger.info(f"Set Magma min memory quota to {magma_min_memory_quota}")
        run(
            "curl -s -u Administrator:password "
            f"localhost:8091/internalSettings -d 'magmaMinMemoryQuota={magma_min_memory_quota}'",
            pty=False,
        )

    @all_servers
    def create_data_backup(self, backup_directory: str):
        logger.info(f"Creating backup file: {backup_directory}")
        cmd = f"tar cf {backup_directory}/backup.tar.bz2 /data/ --use-compress-program=lbzip2"
        logger.info(f"cmd: {cmd}")
        run(cmd, pty=False)
        logger.info('backup create done')

    @all_servers
    def copy_backup(self, backup_directory: str):
        logger.info('Copying data back to /data')
        cmd = f"tar xf {backup_directory}/backup.tar.bz2 --use-compress-program=lbzip2 -C /"
        logger.info(f"cmd: {cmd}")
        run(cmd, pty=False)
        logger.info('backup copy done')

    @all_servers
    def remove_data(self):
        logger.info('Clean up /data/')
        run('rm -rf /data/*')

    @master_client
    def ch2_run_task(
        self,
        conn_settings: CH2ConnectionSettings,
        task_settings: CH2,
        worker_home: str,
        driver: str = "nestcollections",
        log_file: Optional[str] = None,
    ):
        perfrunner_dir = f"{worker_home}/perfrunner"
        if log_file is None:
            log_file = f"{task_settings.schema.value}_mixed"

        conn_settings_str = conn_settings.cli_args_str_run(
            task_settings.tclients, task_settings.aclients, task_settings.fclients
        )

        cmd = (
            f"{perfrunner_dir}/env/bin/python3 ./tpcc.py {driver} "
            f"{conn_settings_str} "
            f"{task_settings.cli_args_str_run()} > {perfrunner_dir}/{log_file}.log"
        )

        with (
            cd(f"{perfrunner_dir}/{task_settings.executable_dir}/"),
            shell_env(PYTHONWARNINGS="ignore:Unverified HTTPS request"),
        ):
            logger.info(f"Running: {cmd}")
            run(cmd)

    @master_client
    def ch2_load_task(
        self,
        conn_settings: CH2ConnectionSettings,
        task_settings: CH2,
        worker_home: str,
        driver: str = "nestcollections",
    ):
        perfrunner_dir = f"{worker_home}/perfrunner"
        if task_settings.load_mode == "qrysvc-load":
            output_dest = "/dev/null 2>&1"
        else:
            output_dest = f"{perfrunner_dir}/{task_settings.schema.value}_load.log"

        cmd = (
            f"{perfrunner_dir}/env/bin/python3 ./tpcc.py {driver} "
            f"{conn_settings.cli_args_str_load(task_settings.load_mode)} "
            f"{task_settings.cli_args_str_load()} > {output_dest}"
        )

        with cd(f"{perfrunner_dir}/{task_settings.executable_dir}/"):
            logger.info(f"Running: {cmd}")
            run(cmd)

    @all_stellar_gateways
    def get_cng_logs(self):
        host = env.host_string
        logger.info(f'Collecting CNG logs from stellar gateway node {host}')
        with cd('/tmp'):
            if run('stat stellar_gateway.log', quiet=True, warn_only=True).succeeded:
                # Every gateway writes to the same remote path, so the local copy has to
                # be namespaced by host or the nodes overwrite each other's log.
                get('stellar_gateway.log', local_path=f'stellar_gateway_{host}.log')

    @master_server
    def compress_sg_logs(self):
        logger.info('Compressing Syncgateway log folders')
        cmd = 'tar cvzf /home/sync_gateway/syncgateway_logs.tar.gz /home/sync_gateway/logs'
        run(cmd, warn_only=True)

    @syncgateway_servers
    def compress_sg_logs_new(self):
        logger.info('Compressing Syncgateway log folders')
        # The config as running, with logging and every database, so it is archived with the logs
        run(
            "curl -sS 'http://localhost:4985/_config?include_runtime=true'"
            " -o /var/tmp/sglogs/sgw_config.json",
            warn_only=True,
        )
        run('rm -rf /tmp/sglogs_temp', warn_only=True)
        run('mkdir /tmp/sglogs_temp', warn_only=True)
        r = run('cp -R /var/tmp/sglogs/* /tmp/sglogs_temp', warn_only=True)
        logger.info(str(r))
        run('tar cvzf /var/tmp/sglogs/syncgateway_logs.tar.gz /tmp/sglogs_temp', warn_only=True)
        run('rm -rf /tmp/sglogs_temp', warn_only=True)

    @syncgateway_servers
    def remove_sglogs(self):
        if not self.cluster_spec.capella_infrastructure:
            logger.info('removing old sglogs')
            cmd = 'rm -rf /var/tmp/sglogs/*'
            run(cmd)

    @all_clients
    def download_blockholepuller(self):
        cmd = 'curl -o blackholePuller-linux-x64 https://github.com/couchbaselabs/sg_dev_tools/'
        run(cmd)
        cmd = 'chmod +x blackholePuller-linux-x64'
        run(cmd)

    @servers_by_role(roles=["index"])
    def set_indexer_systemd_mem_limits(self):
        """Set systemd memory limit for index service equal to total node memory on each node."""
        logger.info(
            f"Adding system_limits.conf to set index service memory limit on {env.host_string}"
        )
        run("mkdir -p /etc/systemd/system/couchbase-server.service.d")
        with cd('/etc/systemd/system/couchbase-server.service.d'):
            meminfo = run('cat /proc/meminfo')
            meminfo = {i.split()[0].rstrip(":"): int(i.split()[1]) for i in meminfo.splitlines()}
            mem_kib = meminfo['MemTotal']
            with open("system_limits.conf", 'w') as f:
                l1 = "[Service]\n"
                l2 = f"MemoryLimit={mem_kib * 1024}"
                f.writelines([l1, l2])
            put('system_limits.conf', 'system_limits.conf')
        run('systemctl daemon-reload')

    def set_systemd_resource_limits(
        self, service: Literal["kv", "n1ql", "index", "fts", "eventing", "cbas"], limits: dict
    ):
        if not (hosts := self.cluster_spec.servers_by_role(service)) or not limits:
            return

        cb_product = self.get_product(hosts[0])
        if cb_product in (
            CBProduct.ENTERPRISE_ANALYTICS,
            CBProduct.OPERATIONAL_INSIGHTS,
        ) and service not in ["kv", "cbas"]:
            logger.warning(
                f"Setting systemd resource limits for {service} "
                "is not supported for Enterprise Analytics/Operational Insights"
            )
            return

        logger.info(
            f"Setting systemd resource limits on nodes running {service} service: "
            f"{pretty_dict(limits)}"
        )
        conf_string = "\n".join([f"{k}={v}" for k, v in limits.items()])

        def task():
            logger.info(f"Setting systemd resource limits on {env.host_string}")
            conf_dir = f"/etc/systemd/system/{self.get_product().value}.service.d"
            run(f"mkdir -p {conf_dir}")
            with cd(conf_dir):
                run(f"echo -e '[Service]\n{conf_string}' > {service}.conf")
            run("systemctl daemon-reload")

        execute(parallel(task), hosts=hosts)

    @all_servers
    def reset_systemd_service_conf(self):
        logger.info(f"Remove custom systemd service configuration on {env.host_string}")
        for product in self.CB_DIRS:
            run(f"rm -rf /etc/systemd/system/{product.value}.service.d")
        run("systemctl daemon-reload")

    @all_servers
    def enable_resource_management_with_cgroup(self):
        product = self.get_product().value
        run(f"mkdir -p /etc/systemd/system/{product}.service.d")
        with cd(f"/etc/systemd/system/{product}.service.d"):
            # This is the content we want to store, keeping it here for now and if it grows,
            # it can be moved in a static file
            content = (
                "[Service]\n"
                "Delegate=yes\n"
                f"ExecStartPre={self.get_install_dir()}/bin/create-provisioned-cgroups.sh"
                f" '/sys/fs/cgroup/system.slice/{product}.service/'\n"
                "DelegateSubgroup=babysitter"
            )
            run(f"echo -e '{content}' > override.conf")
        run("systemctl daemon-reload")

    @master_server
    def configure_columnar_blob_storage(
        self,
        bucket_name: str,
        scheme: Literal["s3", "gs", "azblob"],
        region: Optional[str],
        endpoint: Optional[str],
        storage_partitions: int = 0,
    ):
        custom_sps = storage_partitions > 0

        logger.info(
            "Configuring Columnar blob storage bucket. "
            f"{bucket_name=}, {region=}, {scheme=}, {endpoint=}, "
            f"storage_partitions={storage_partitions if custom_sps else '<default>'}"
        )

        if not (bucket_name and scheme):
            logger.interrupt("Bucket name and scheme must both be provided.")

        if not endpoint:
            endpoint = ""

        settings = [
            "blobStoragePrefix=",
            f"blobStorageBucket={bucket_name}",
            f"blobStorageScheme={scheme}",
            f"blobStorageEndpoint='{endpoint}'",
        ]

        if scheme == "s3":
            settings += [
                f"blobStorageRegion={region}",
                f"blobStoragePathStyleAddressing={str(bool(endpoint)).lower()}",
            ]

        if scheme != "azblob":
            settings.append("blobStorageAnonymousAuth=false")

        if custom_sps:
            settings.append(f"numStoragePartitions={storage_partitions}")

        command = (
            "curl --fail --connect-timeout 5 --max-time 120 --retry 10 --retry-connrefused -i "
            "--request POST "
            "--url http://localhost:8091/settings/analytics "
            "--header 'Content-Type: application/x-www-form-urlencoded' "
            "--write-out '\n%{http_code}' "
        ) + " ".join(f"--data {setting}" for setting in settings)

        output = run(command, warn_only=True)

        success = output.return_code == 0
        if output_lines := output.stdout.strip().splitlines():
            http_code = output_lines[-1]
            success = http_code.startswith("2")

        if not success:
            logger.interrupt(
                f"Failed to configure columnar blob storage.\n"
                f"Stdout: {output.stdout}\n"
                f"Stderr: {output.stderr}"
            )

    @all_servers
    def store_analytics_blob_storage_creds(self, access_key_id: str, secret_access_key: str):
        base_url = "http://localhost:8091/_metakv/cbas/debug/settings"

        for setting, value in [
            ("blob_storage_access_key_id", access_key_id),
            ("blob_storage_secret_access_key", secret_access_key),
        ]:
            logger.info(f"Setting {setting}")
            run(
                "curl --fail --connect-timeout 5 --max-time 120 --retry 10 --retry-connrefused -i "
                f"-X PUT {base_url}/{setting} --data-urlencode value={quote(value)}"
            )

    @all_kafka_nodes
    def install_kafka(self, version: str):
        logger.info(f"Installing Kafka version: {version}")
        archive_name = f"kafka_2.12-{version}.tgz"

        run(f"wget https://archive.apache.org/dist/kafka/{version}/{archive_name}")
        logger.info(f"Downloaded {archive_name}")

        run('mkdir kafka')
        run(f"tar xzf {archive_name} -C kafka --strip-components=1")
        logger.info(f"Extracted {archive_name}")

    def configure_kafka_brokers(self, partitions_per_topic: int = 1):
        jump_host = self.cluster_spec.servers[0]
        broker_config_file = 'kafka/config/server.properties'

        for broker_id, broker in enumerate(self.cluster_spec.kafka_brokers):
            zks = [f"{zk}:2181" for zk in self.cluster_spec.kafka_zookeepers]
            zk_conn_string = ",".join(zks).replace(broker, "localhost")
            logger.info(
                f"Configuring Kafka broker: {broker} with broker id: {broker_id} and "
                f"zookeeper conn string: {zk_conn_string}"
            )
            with settings(host_string=broker, gateway=jump_host):
                # Set unique broker ID on each broker
                run(f"sed -i 's/broker.id=0/broker.id={broker_id}/' {broker_config_file}")

                # Set Zookeeper connection string
                run(
                    "sed -i 's/zookeeper.connect=localhost:2181/"
                    f"zookeeper.connect={zk_conn_string}/' {broker_config_file}"
                )

                # Set Kafka log dir
                run(
                    rf"sed -i -e 's/log\.dirs=.*/log.dirs=\/data\/kafka-logs/' {broker_config_file}"
                )

                # Set partitions per topic
                run(
                    f"sed -i 's/num.partitions=1/num.partitions={partitions_per_topic}/'"
                    f" {broker_config_file}"
                )

    @kafka_zookeepers
    def start_kafka_zookeepers(self):
        logger.info('Starting Zookeeper on Kafka ZK nodes')
        command = 'kafka/bin/zookeeper-server-start.sh -daemon kafka/config/zookeeper.properties'

        # For some reason we really need pty=False here otherwise Zookeeper doesn't start.
        # I think its something to do with the fact that the zookeeper-server-start.sh script
        # uses the bash builtin 'exec' command, and/or the fact we are using a jump host
        run(command, pty=False)

    @kafka_brokers
    def start_kafka_brokers(self):
        logger.info('Starting Kafka on Kafka broker nodes')
        command = 'kafka/bin/kafka-server-start.sh -daemon kafka/config/server.properties'

        # For some reason we really need pty=False here otherwise Kafka doesn't start.
        # I think its something to do with the fact that the kafka-server-start.sh script
        # uses the bash builtin 'exec' command, and/or the fact we are using a jump host
        run(command, pty=False)

    @all_servers
    def set_kafka_links_env_vars(self, settings: dict[str, Any]):
        logger.info('Setting environment variables for Kafka Links to work')
        env_var_list_str = " ".join([f"{k}={v}" for k, v in settings.items()])
        run(f"systemctl set-environment {env_var_list_str}")

    @all_servers
    def set_kafka_links_metakv_settings(self, settings: dict[str, Any]):
        logger.info('Adding Kafka Links settings to metakv')
        api = 'http://localhost:8091/_metakv/cbas/settings/kafkaClusterDetails/{}'
        for k, v in settings.items():
            url = api.format(k)
            run(f"curl -X PUT {url} --data-urlencode value='{v}'")

    def find_java_home(self):
        java_home = None
        java_dir = "/usr/lib/jvm/"
        try:
            with settings(warn_only=True):
                if run(f"test -d {java_dir}").succeeded:
                    java_versions = run(f"ls -d {java_dir}java-*").split()
                    if java_versions:
                        java_versions.sort(reverse=True)
                        java_home = java_versions[0]
            logger.info(f"Java home found: {java_home}")
        except Exception as e:
            logger.error(f"Failed to find Java home: {e}")
        return java_home

    @cbl_clients
    def stop_daemon_manager(self, javatestserver_dir: str, cbl_testserver_dir_name: str):
        daemon_manager_path = f"{javatestserver_dir}/daemon_manager.sh"
        service_status = "stop"
        binary_location = f"{javatestserver_dir}/{cbl_testserver_dir_name}.jar"
        output_location = f"{javatestserver_dir}/output"
        java_home = self.find_java_home()
        jsvc_location = "/usr/bin/jsvc"
        working_location = javatestserver_dir
        command = f"{daemon_manager_path} {service_status} {binary_location} {output_location} \
                {java_home} {jsvc_location} {working_location}"
        try:
            result = run(command, warn_only=True)
            logger.info(result)
            logger.info("Couchbase Lite Test Server stopped.")
        except Exception as e:
            logger.error(f"Failed to run daemon_manager.sh: {e}")

    @cbl_clients
    def remove_line_from_setenv(
        self, ld_library_path: str, catalina_base: str = "/opt/tomcat/updated"
    ):
        setenv_path = f"{catalina_base}/bin/setenv.sh"
        line_to_remove = f"export LD_LIBRARY_PATH={ld_library_path}:$LD_LIBRARY_PATH"
        try:
            logger.info("Removing line from setenv.sh file...")
            setenv_content = run(f"cat {setenv_path}", quiet=True)
            if line_to_remove in setenv_content:
                updated_content = "\n".join([line for line in setenv_content.splitlines() \
                    if line.strip() != line_to_remove])
                run(f"echo '{updated_content}' > {setenv_path}")
                logger.info("Line removed from setenv.sh.")
            else:
                logger.info("Line not found in setenv.sh, no changes made.")
        except Exception as e:
            logger.error(f"Failed to remove line from setenv.sh: {e}")

    @cbl_clients
    def uninstall_cbl(
        self,
        cbl_support_dir: str,
        cbl_support_zip_path: str,
        cbl_testserver_zip_path: str,
        javatestserver_dir: str,
    ):
        try:
            result = run("lsof -i :8080", warn_only=True)
            if result.succeeded:
                lines = result.splitlines()
                for line in lines:
                    if "jsvc" in line:
                        pid = line.split()[1]
                        run(f"kill -9 {pid}")
                        logger.info(f"Killed process with PID {pid} running on port 8080.")
                        break
            cleanup_command = (
                f"rm -r javatestserver {javatestserver_dir} {cbl_testserver_zip_path} \
                    {cbl_support_dir} {cbl_support_zip_path}"
            )
            run(f"{cleanup_command}", warn_only=True)
            logger.info("Removed Couchbase Lite Test Server files and directories.")
            port_check = run("curl http://localhost:8080", warn_only=True)
            if port_check.failed:
                logger.info("Port 8080 is free after cleanup.")
        except Exception as e:
            logger.error(f"Failed to uninstall Couchbase Lite Test Server: {e}")

    @cbl_clients
    def download_cbl_support_libs(self, cbl_support_zip_url: str, cbl_support_zip_path: str):
        try:
            run(f"wget {cbl_support_zip_url} -O {cbl_support_zip_path}")
            logger.info("Download of support libraries completed.")
        except Exception as e:
            logger.error(f"Failed to download Couchbase Lite Test Server: {e}")

    @cbl_clients
    def unzip_cbl_support_libs(self, cbl_support_zip_path: str, cbl_support_dir: str):
        try:
            with cd("~"):
                run(f"mkdir {cbl_support_dir}")
                run(f"unzip {cbl_support_zip_path} -d {cbl_support_dir}")
            logger.info("Extraction of support libraries completed.")
        except Exception as e:
            logger.error(f"Failed to unzip the test server: {e}")

    @cbl_clients
    def update_setenv(self, ld_library_path: str, catalina_base: str = "/opt/tomcat/updated"):
        setenv_path = f"{catalina_base}/bin/setenv.sh"
        try:
            logger.info("Updating Tomcat setenv.sh file...")
            run(f"touch {setenv_path}")
            append(setenv_path, f"export LD_LIBRARY_PATH={ld_library_path}:$LD_LIBRARY_PATH", \
                use_sudo=True)
            logger.info("setenv.sh updated.")
        except Exception as e:
            logger.error(f"Failed to update setenv.sh: {e}")

    @cbl_clients
    def download_cbl_testserver(self, cbl_testserver_zip_url: str, cbl_testserver_zip_path: str):
        try:
            run(f"wget {cbl_testserver_zip_url} -O {cbl_testserver_zip_path}")
            logger.info("Download of CBL package completed.")
        except Exception as e:
            logger.error(f"Failed to download Couchbase Lite Test Server: {e}")

    @cbl_clients
    def unzip_cbl_testserver(self, cbl_testserver_zip_path: str, javatestserver_dir: str):
        try:
            with cd("~"):
                run(f"mkdir {javatestserver_dir}")
                run(f"unzip {cbl_testserver_zip_path} -d {javatestserver_dir}")
            logger.info("Extraction of CBL package completed.")
        except Exception as e:
            logger.error(f"Failed to unzip the test server: {e}")

    @cbl_clients
    def make_executable(self, javatestserver_dir: str):
        daemon_manager_path = f"{javatestserver_dir}/daemon_manager.sh"
        try:
            run(f"chmod +x {daemon_manager_path}")
            logger.info("daemon_manager.sh script made executable.")
        except Exception as e:
            logger.error(f"Failed to make daemon_manager.sh executable: {e}")

    @cbl_clients
    def run_daemon_manager(
        self, ld_library_path: str, javatestserver_dir: str, cbl_testserver_dir_name: str
    ):
        daemon_manager_path = f"{javatestserver_dir}/daemon_manager.sh"
        service_status = "start"
        binary_location = f"{javatestserver_dir}/{cbl_testserver_dir_name}.jar"
        output_location = f"{javatestserver_dir}/output"
        java_home = self.find_java_home()
        jsvc_location = "/usr/bin/jsvc"
        working_location = javatestserver_dir
        command = f"export LD_LIBRARY_PATH={ld_library_path}:$LD_LIBRARY_PATH && \
            {daemon_manager_path} {service_status} {binary_location} {output_location} \
                {java_home} {jsvc_location} {working_location}"
        try:
            result = run(command)
            logger.info(result)
            logger.info("Couchbase Lite Test Server installation and startup completed.")
        except Exception as e:
            logger.error(f"Failed to run daemon_manager.sh: {e}")

    @master_server
    def run_cbqueryreportgen_command(self, keyspace: str, start_time: str, end_time: str):
        command = (f"/opt/couchbase/bin/cbqueryreportgen -c couchbase://localhost -u Administrator "
                   f"-p password -k {keyspace} -t1 {start_time},{end_time} -o /tmp/rpt.html")

        logger.info(f"Running: {command}")
        run(command)

    @all_servers
    def generate_minidump_backtrace(self):
        install_dir = self.get_install_dir()
        response = run(f"ls {install_dir}/var/lib/couchbase/crash/*.dmp", quiet=True)
        if response.return_code:
            return  # This node does not contain any crash minidumps

        crash_files = response.stdout.split()
        if not self._is_debug_package_installed():
            logger.warning(
                "Crash files exists but debug symbols are missing. Will not generate backtraces."
            )
            return

        for crash_file in crash_files:
            core_file = crash_file.replace(".dmp", ".core")
            backtrace_file = crash_file.replace(".dmp", ".txt")
            # Generate the native core file
            run(f"{install_dir}/bin/minidump-2-core {crash_file} > {core_file}")
            # Produce the full backtrace using gdb and store it in a file
            run(
                f"gdb -batch -iex 'set auto-load safe-path /' -iex 'set pagination off' "
                f"-ex 'backtrace full' -ex 'quit' {install_dir}/bin/memcached -c {core_file} "
                f"| sed '/^\\[New LWP/d' > {backtrace_file}"
            )
        # Now zip all the backtraces files into a single file
        backtraces_zip = (
            f"{install_dir}/var/lib/couchbase/crash/backtraces_{env.host_string}.zip"
        )
        run(f"zip -q {backtraces_zip} {install_dir}/var/lib/couchbase/crash/*.txt")
        get(backtraces_zip, local_path=".")

    def _is_debug_package_installed(self) -> bool:
        """Return true if the debug package is installed."""
        # This assumes we are on a Debian based system.
        pattern = f"({'|'.join(product.value for product in self.CB_DIRS)})-dbg(sym)?"
        return_code = run(f"dpkg -l | grep -E '{pattern}'", quiet=True).return_code
        return return_code == 0

    # Node-local sockets of the library servlet, named after the node id
    UDF_LIBRARY_SOCKETS = {
        CBProduct.ENTERPRISE_ANALYTICS: "/opt/enterprise-analytics/var/*_ea_lib.sock",
        CBProduct.OPERATIONAL_INSIGHTS: "/opt/couchbase/var/*_oi_lib.sock",
    }

    UDF_SOCKET_DIR = "/var/run/udf-sockets"

    def upload_analytics_python_library(
        self,
        host: str,
        local_path: str,
        dataverse: str,
        library_name: str,
        credentials: tuple[str, str],
    ):
        pattern = self.UDF_LIBRARY_SOCKETS[self.get_product(host=host)]
        remote_path = posixpath.join("/tmp", os.path.basename(local_path))
        path = f"/api/v1/library/{dataverse}/{library_name}"
        user, password = credentials

        # Credentials go by environment, not on the command line: run() logs its command
        with settings(host_string=host), shell_env(UDF_USER=user, UDF_PASSWORD=password):
            sockets = run(f"ls -1 {pattern}", quiet=True, warn_only=True).split()
            if len(sockets) != 1:
                raise RuntimeError(f"Expected one socket matching {pattern} on {host}: {sockets}")

            put(local_path, remote_path)
            logger.info(f"Uploading Python UDF library {library_name} via {sockets[0]}{path}")
            result = run(
                f"curl -sS -u \"$UDF_USER:$UDF_PASSWORD\" -w '\nHTTP %{{http_code}}' "
                f"-F 'type=python' -F 'data=@{remote_path}' "
                f"--unix-socket {quote(sockets[0])} localhost{path}",
                warn_only=True,
            )
            run(f"rm -f {remote_path}", quiet=True)

        if result.return_code or not result.splitlines()[-1].startswith("HTTP 20"):
            raise RuntimeError(f"Python UDF library upload failed on {host}: {result}")

    @all_servers
    def ensure_docker(self):
        if run("command -v docker", quiet=True, warn_only=True).return_code:
            logger.info("Installing docker")
            run("DEBIAN_FRONTEND=noninteractive apt-get update -qq", warn_only=True)
            run("DEBIAN_FRONTEND=noninteractive apt-get install -y docker.io")
        run("systemctl enable --now docker", pty=False)

    @all_servers
    def docker_registry_login(self, registry: str, username: str, password: str):
        logger.info(f"Logging in to {registry}")
        with shell_env(UDF_PASSWORD=password):
            run(
                f'echo "$UDF_PASSWORD" | docker login {quote(registry)} -u {quote(username)} '
                "--password-stdin",
                pty=False,
            )

    @all_servers
    def upload_udf_executor(self, local_path: str):
        put(local_path, posixpath.join("/tmp", os.path.basename(local_path)))

    @all_servers
    def install_udf_executor(self, filename: str, executor_image: Optional[str] = None):
        env_prefix = f"UDF_EXECUTOR_IMAGE={quote(executor_image)} " if executor_image else ""
        logger.info(f"Installing UDF executor package {filename} (image: {executor_image})")
        result = run(
            f"{env_prefix}DEBIAN_FRONTEND=noninteractive apt install -y /tmp/{filename} 2>&1",
            warn_only=True,
        )
        if result.return_code:
            raise RuntimeError(f"UDF executor install failed on {env.host_string}:\n{result}")

    def udf_executor_unit(self, host: Optional[str] = None) -> str:
        return f"{self.get_product(host=host).value}-udf-appdir"

    @all_servers
    def set_udf_executor_autostart(self, enabled: bool):
        unit = self.udf_executor_unit()
        logger.info(f"{'Enabling' if enabled else 'Disabling'} {unit}.path on {env.host_string}")
        if enabled:
            run(f"systemctl reset-failed {unit}.service {unit}.path", warn_only=True, quiet=True)
            run(f"systemctl enable {unit}.path && systemctl restart {unit}.path", pty=False)
        else:
            run(f"systemctl disable --now {unit}.path", pty=False)

    def wait_for_udf_socket(self, host: str, timeout_secs: int = 180) -> bool:
        logger.info(f"Waiting for a socket in {self.UDF_SOCKET_DIR} on {host}")
        found = f"find {self.UDF_SOCKET_DIR} -maxdepth 1 -type s | grep -q ."
        with settings(host_string=host):
            result = run(
                f"end=$(( $(date +%s) + {timeout_secs} )); until {found}; do "
                f"[ $(date +%s) -ge $end ] && exit 1; sleep 2; done",
                warn_only=True,
                timeout=timeout_secs + 30,
            )
        return result.return_code == 0
