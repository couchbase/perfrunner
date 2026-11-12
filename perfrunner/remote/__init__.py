import os
import re
import shutil
import time
from pathlib import Path
from typing import Optional
from uuid import uuid4

from logger import logger
from perfrunner.helpers.local import (
    CB_EXTRACT_CMDS,
    CB_TOOLS_DIR,
    _resolve_repo_url,
    _sanitize_repo_url,
    cb_package_candidates,
)
from perfrunner.helpers.misc import get_python_sdk_installation
from perfrunner.remote.api import (
    CommandTimeout,
    NetworkError,
    cd,
    env,
    execute,
    get,
    hide,
    parallel,
    put,
    run,
    settings,
    shell_env,
)
from perfrunner.remote.context import (
    all_clients,
    master_client,
    mcp_servers,
    syncgateway_servers,
)
from perfrunner.settings import REPO, ClusterSpec

# Skip checkstyle in case upstream branch doesn't enforce it.
# Also configure stack size for clients that haven't set anything.
YCSB_MAVEN_OPTS = "-Dcheckstyle.skip=true -Xss16m"

# The cblite CLI the multi-client E2E tests run, and its dbs
CBLITE_HOME = "/opt/cblite"
CBLITE = f"{CBLITE_HOME}/bin/cblite"
CBLITE_DB_DIR = "/tmp/couchbase-mobile-tools"
# Writes and updates the delta sync push docs on the client
CBLITE_DOCS_SCRIPT = Path(__file__).with_name("cblite_docs.py")
# Seconds apt waits for the dpkg lock, which a fresh VM's unattended upgrade can hold
APT_LOCK_TIMEOUT = 1200
# run() passes a command to bash as one argument, which Linux caps at 128 KiB
MAX_COMMAND_BYTES = 100 * 1024


def cblite_db_path(db_name: str) -> str:
    return f"{CBLITE_DB_DIR}/{db_name}.cblite2"


def cblite_collection_flag(collections: list[str]) -> str:
    """Return the cblite flag naming ``collections`` ("scope.collection"), none for _default."""
    return f" --collection {','.join(collections)}" if collections else ""


class Remote:
    CLIENT_PROCESSES = "celery", "cbc-pillowfight", "memcached", "cblite", "com.yahoo.ycsb", "tpcc"

    def __init__(self, cluster_spec: ClusterSpec):
        self.cluster_spec = cluster_spec

    @staticmethod
    def wget(url, outdir='/tmp', outfile=None):
        logger.info(f"Fetching {url}")
        if outfile is not None:
            run(f'wget -nc "{url}" -P {outdir} -O {outfile}')
        else:
            run(f'wget -N "{url}" -P {outdir}')

    @all_clients
    def terminate_client_processes(self):
        run(f"killall -9 {' '.join(self.CLIENT_PROCESSES)}", quiet=True)
        # Kill the rest of client processes by pattern matching.
        run(
            f"kill -9 $(ps -eo pid,cmd | grep -E '{'|'.join(self.CLIENT_PROCESSES)}' "
            "| awk '{print $1}')",
            quiet=True,
        )

    @all_clients
    def init_repo(self, worker_home: str, cherrypick: Optional[str] = None):
        run(f"rm -fr {worker_home}")
        run(f"mkdir -p {worker_home}")

        with cd(worker_home):
            run(f"git clone -q {REPO}")
            with cd("perfrunner"):
                if cherrypick:
                    run(cherrypick)
                run('make')

    @all_clients
    def install_clients(self, perfrunner_home: str, python_client: str, need_pymongo: bool = False):
        if python_client is not None:
            logger.info(f"Installing Python SDK on remote client: {python_client}")
            with cd(perfrunner_home):
                package = get_python_sdk_installation(python_client)
                run(
                    f"PYCBC_USE_CPM_CACHE=OFF env/bin/pip install {package} --no-cache-dir",
                    warn_only=True,
                )

                if need_pymongo:
                    run("env/bin/pip install pymongo --no-cache-dir", warn_only=True)

    @master_client
    def remote_copy(self, worker_home: str):
        with cd(worker_home):
            with cd('perfrunner'):
                logger.info('move couchbase package to perfrunner')
                run('mv /tmp/couchbase.deb ./ || mv /tmp/couchbase.rpm ./')

    def start_celery_worker(self, worker, worker_home, broker_url):
        with settings(host_string=worker):
            with cd(worker_home), shell_env(PYTHONOPTIMIZE='1',
                                            PYTHONWARNINGS='ignore',
                                            C_FORCE_ROOT='1'):
                run(
                    "ulimit -n 10240; "
                    "WORKER_TYPE=remote "
                    f"BROKER_URL={broker_url} "
                    "nohup env/bin/celery -A perfrunner.helpers.worker worker "
                    f"-l INFO -Q {worker} -n {worker} --discard "
                    f"&>worker_{worker}.log &",
                    pty=False,
                )

    def clone_git_repo(
        self,
        repo: str,
        branch: str,
        worker_home: str,
        commit: Optional[str] = None,
        cherrypick: Optional[str] = None,
        target_dir: Optional[str] = None,
    ):
        repo = repo.replace("git://", "https://")
        repo = _resolve_repo_url(repo)
        logger.info(f"Cloning repository: {_sanitize_repo_url(repo)} branch {branch}")
        repo_name = target_dir or repo.split("/")[-1].split(".")[0]

        with cd(worker_home), cd("perfrunner"):
            clone_cmd = f"git clone -q -b {branch} {repo}"
            if target_dir:
                clone_cmd += f" {target_dir}"
            run(clone_cmd)

        if commit:
            with cd(worker_home), cd("perfrunner"), cd(repo_name):
                run(f"git checkout {commit}")

        if cherrypick:
            with cd(worker_home), cd("perfrunner"), cd(repo_name):
                run(cherrypick)

    @all_clients
    def build_ycsb(self, worker_home: str, ycsb_client: str):
        cmd = f"pyenv local 2.7.18 && bin/ycsb build {ycsb_client}"

        logger.info(f"Running: {cmd}")
        with cd(worker_home), cd("perfrunner"), cd("YCSB"):
            with settings(hide("output", "warnings"), warn_only=True):
                result = run(cmd)
            if result.return_code == 0:
                return

            logger.warning(
                "bin/ycsb build is not supported by this branch; falling back to direct Maven build"
            )
            mvn_cmd = f"mvn -pl ./{ycsb_client} -am package -DskipTests"
            logger.info(f"Running: {mvn_cmd}")
            with shell_env(MAVEN_OPTS=YCSB_MAVEN_OPTS):
                run(mvn_cmd)

    @all_clients
    def init_ycsb(self, repo: str, branch: str, worker_home: str, sdk_version: None):
        shutil.rmtree("YCSB", ignore_errors=True)
        self.clone_git_repo(repo=repo, branch=branch, worker_home=worker_home, target_dir="YCSB")
        if sdk_version is not None:
            sdk_version = sdk_version.replace(":", ".")
            major_version = sdk_version.split(".")[0]
            with cd(worker_home), cd('perfrunner'), cd('YCSB'):
                cb_version = "couchbase"
                if major_version == "1":
                    cb_version += ""
                else:
                    cb_version += major_version
                original_string = f"<{cb_version}.version>*.*.*<\\/{cb_version}.version>"
                new_string = f"<{cb_version}.version>{sdk_version}<\\/{cb_version}.version>"
                cmd = f"sed -i 's/{original_string}/{new_string}/g' pom.xml"
                run(cmd)

    @all_clients
    def init_tpcds_couchbase_loader(self, repo: str, branch: str, worker_home: str):
        self.clone_git_repo(repo, branch, worker_home)
        with cd(worker_home), \
                cd('perfrunner'), \
                cd("cbas-perf-support"), \
                cd("tpcds-couchbase-loader"):
            run('mvn install')

    @all_clients
    def init_java_dcp_client(self, repo: str, branch: str, worker_home: str, commit: str = None):
        self.clone_git_repo(repo, branch, worker_home, commit)
        with cd(worker_home), cd('perfrunner'), cd("java-dcp-client"):
            run('perf/build.sh')

    @all_clients
    def init_jts(self, repo: str, branch: str, worker_home: str, jts_home: str):
        self.clone_git_repo(repo, branch, worker_home)
        with cd(worker_home), cd('perfrunner'), cd(jts_home):
            run('mvn install')

    @all_clients
    def clear_jts_logs(self, worker_home: str, jts_home: str):
        """Remove previously collected JTS logs on the workers for run isolation."""
        with cd(worker_home), cd('perfrunner'), cd(jts_home):
            before = run("ls logs 2>/dev/null | wc -l", quiet=True)
            run("rm -rf logs", quiet=True)
            run("mkdir -p logs", quiet=True)
            logger.info(f"Cleared JTS logs on worker (had {str(before).strip()} entries)")

    @all_clients
    def get_jts_logs(self, worker_home: str, jts_home: str, local_dir: str):
        logger.info("Collecting remote JTS logs")
        jts_logs_dir = f"{jts_home}/logs"
        with cd(worker_home), cd('perfrunner'), cd(jts_logs_dir):
            directories = run('ls -d */')
            directories = directories.split()
            for directory in directories:
                target_dir = f"{local_dir}/{directory}"
                if not os.path.exists(target_dir):
                    os.mkdir(target_dir)
                r = run(f"stat {directory}*.log", quiet=True)
                if not r.return_code:
                    get(f"{directory}*.log", local_path=target_dir)

    @all_clients
    def get_celery_logs(self, worker_home: str):
        logger.info('Collecting remote Celery logs')
        with cd(worker_home), cd('perfrunner'):
            r = run('stat worker_*.log', quiet=True)
            if not r.return_code:
                get('worker_*.log', local_path='celery/')

    @all_clients
    def get_pprof_files(self, worker_home: str):
        logger.info("Collecting remote pprof files")
        target_dir = "pprof"
        with cd(worker_home), cd("perfrunner"):
            r = run("stat *.pprof", quiet=True)
            if not r.return_code:
                if not os.path.exists(target_dir):
                    os.mkdir(target_dir)
                get("*.pprof", local_path=target_dir)

    @all_clients
    def get_export_files(self, worker_home: str):
        logger.info('Collecting YCSB export files')
        with cd(worker_home), cd('perfrunner'):
            r = run('stat YCSB/ycsb_*.log', quiet=True)
            if not r.return_code:
                get('YCSB/ycsb_*.log', local_path='YCSB/')

    @all_clients
    def get_gsi_measurements(self, worker_home: str):
        logger.info('Collecting GSI measurements')
        with cd(worker_home), cd('perfrunner'):
            r = run('stat result.json', quiet=True)
            if not r.return_code:
                get('result.json', local_path='.')
            r = run('stat /root/statsfile', quiet=True)
            if not r.return_code:
                get('/root/statsfile', local_path='/root/')

    @master_client
    def extract_cb(self, worker_home: str, filename: str = "couchbase", force: bool = False):
        with cd(worker_home), cd("perfrunner"):
            if not force and not run(f"stat {CB_TOOLS_DIR}", quiet=True).return_code:
                logger.info(f"Couchbase tools are already extracted on {env.host_string}; skipping")
                return

            candidates = cb_package_candidates(filename)
            if not candidates:
                logger.warning(
                    f"Cannot extract the Couchbase tools from '{filename}' on {env.host_string}: "
                    "unsupported file type"
                )
                return

            for package in candidates:
                if run(f"stat {package}", quiet=True).return_code:
                    continue

                logger.info(f"Extracting {package} on {env.host_string}")
                cmd = CB_EXTRACT_CMDS[Path(package).suffix].format(package=package)
                with settings(shell='/bin/bash -l -c'):  # Ignore pipefails for this command
                    run(cmd)

                # A clean extraction is no proof this was the right package: a
                # debuginfo/dbgsym .deb unpacks happily under ./usr and returns zero.
                if run(f"stat {CB_TOOLS_DIR}", quiet=True).return_code:
                    logger.warning(
                        f"Failed to extract the Couchbase tools from {package} on {env.host_string}"
                    )
                return

            logger.warning(
                "Cannot extract the Couchbase tools: found none of "
                f"{', '.join(candidates)} in {worker_home}/perfrunner on {env.host_string}"
            )

    @all_clients
    def get_ch2_logfile(self, worker_home: str, logfile: str):
        logger.info('Collecting CH2 log')
        with cd(worker_home), cd('perfrunner'):
            r = run(f"stat {logfile}*.log", quiet=True)
            if not r.return_code:
                get(f"{logfile}*.log", local_path="./")

    @all_clients
    def init_ch2(self, repo: str, branch: str, worker_home: str, cherrypick: Optional[str] = None):
        self.clone_git_repo(
            repo=repo, branch=branch, worker_home=worker_home, cherrypick=cherrypick
        )

    @all_clients
    def clone_ycsb(self, repo: str, branch: str, worker_home: str, ycsb_instances: int):
        repo = repo.replace("git://", "https://")
        repo = _resolve_repo_url(repo)
        logger.info(f"Cloning YCSB repository: {_sanitize_repo_url(repo)} branch: {branch}")

        for instance in range(ycsb_instances):
            with cd(worker_home), cd('perfrunner'):
                run(f"git clone -q -b {branch} {repo} YCSB")
                run(f"mv YCSB YCSB_{instance + 1}")

        with cd(worker_home), cd('perfrunner'):
            run(f"git clone -q -b {branch} {repo} YCSB")

    @all_clients
    def build_syncgateway_ycsb(self, worker_home: str, ycsb_instances: int):
        logger.info('Building YCSB jar...')
        for instance in range(ycsb_instances):
            with cd(worker_home), cd("perfrunner"), cd(f"YCSB_{instance + 1}"):
                run('mvn -pl com.yahoo.ycsb:syncgateway-binding '
                    '-am package '
                    '-DskipTests dependency:build-classpath '
                    '-DincludeScope=compile '
                    '-Dmdep.outputFilterFile=true')
                run('mvn -pl com.yahoo.ycsb:couchbase2-binding '
                    '-am package '
                    '-DskipTests dependency:build-classpath '
                    '-DincludeScope=compile '
                    '-Dmdep.outputFilterFile=true')

    @all_clients
    def get_syncgateway_ycsb_logs(self, worker_home, sgs, local_dir):
        localpath = f"{local_dir}/"
        instances = int(sgs.instances_per_client)
        pattern = f"{sgs.log_title}*"
        extensions = ("log", "result")
        logger.info('Collecting YCSB logs')
        with cd(worker_home), cd('perfrunner'):
            for ycsb_dir in ["YCSB"] + [f"YCSB_{i + 1}" for i in range(instances)]:
                r = run(f"stat {ycsb_dir}/{pattern}", quiet=True)
                if not r.return_code:
                    for extension in extensions:
                        get(f"{ycsb_dir}/{pattern}.{extension}", local_path=localpath)

    def get_cblite_logs(self, worker, instance_id, local_dir):
        localpath = f"{local_dir}/"
        pattern = f"serve_db_{instance_id}.log"
        logger.info('Collecting cblite serve logs')
        with settings(host_string=worker):
            with cd('/root'):
                r = run(f"stat {pattern}", quiet=True)
                if not r.return_code:
                    get(f"{pattern}", local_path=localpath)
                    try:
                        os.rename(localpath + pattern, localpath + f"{worker}_{pattern}")
                    except Exception as ex:
                        print(ex)

    @all_clients
    def download_blackholepuller(self, worker_home: str):
        logger.info("downloading blackholepuller")
        with cd('/root/sg_dev_tools/replicator/blackholePuller'):
            # Record which build runs, so that runs meant to compare can be checked to match
            build = run('git log -1 --format=%H; sha256sum blackholePuller', quiet=True)
            logger.info(f"blackholePuller build on {env.host_string}: {build}")
            run('cp blackholePuller /tmp/perfrunner/perfrunner/')
            run('chmod +x /tmp/perfrunner/perfrunner/blackholePuller')

    @all_clients
    def download_newdocpusher(self, worker_home: str):
        logger.info('downloading newdocpusher')
        with cd('/root/sg_dev_tools/replicator/newDocPusher'):
            run('cp newDocPusher /tmp/perfrunner/perfrunner/')
            run('chmod +x /tmp/perfrunner/perfrunner/newDocPusher')

    @all_clients
    def get_sg_blackholepuller_logs(self, worker_home, sgs):
        pattern = "*{}*".format('_blackholepuller_')
        logger.info('Collecting SG blackholepuller logs')
        with cd(worker_home), cd('perfrunner'):
            r = run(f"stat {pattern}", quiet=True)
            if not r.return_code:
                get(f"{pattern}", local_path=".")

    @all_clients
    def get_sgblackholepuller_result_files(self):
        logger.info('Collecting blackholepuller result files')
        with cd('/tmp/perfrunner'), cd('perfrunner'):
            r = run('stat sg_blackholepuller_result*.log', quiet=True)
            if not r.return_code:
                get('sg_blackholepuller_result*.log', local_path='/')

    @all_clients
    def get_sg_newdocpusher_logs(self, worker_home, sgs):
        pattern = "*{}*".format('_newdocpusher_')
        logger.info('Collecting SG newdocpusher logs')
        with cd(worker_home), cd('perfrunner'):
            r = run(f"stat {pattern}", quiet=True)
            if not r.return_code:
                get(f"{pattern}", local_path=".")

    @all_clients
    def get_newdocpusher_result_files(self):
        logger.info('Collecting newdocpusher result files')
        with cd('/tmp/perfrunner'), cd('perfrunner'):
            r = run('stat sg_newdocpusher_result*.log', quiet=True)
            if not r.return_code:
                get('sg_newdocpusher_result*.log', local_path='/')

    @all_clients
    def create_cblite_directory(self):
        """Create CBLITE_DB_DIR, or empty it in place, as a ramdisk may be mounted on it."""
        logger.info('Creating cblite directory')
        run(
            f'mkdir -p {CBLITE_DB_DIR} && find {CBLITE_DB_DIR} -mindepth 1 -delete'
            f' && chmod 777 {CBLITE_DB_DIR}',
            warn_only=True,
        )

    @all_clients
    def create_cblite_ramdisk(self, ramdisk_size):
        logger.info('Creating cblite ramdisk')
        run(
            f"mount -t tmpfs -o size={ramdisk_size}m cbliteramdisk {CBLITE_DB_DIR}",
            quiet=True,
            warn_only=True,
        )

    @all_clients
    def destroy_cblite_ramdisk(self):
        logger.info('Destroying cblite ramdisk')
        run(f'umount {CBLITE_DB_DIR}', quiet=True, warn_only=True)

    @all_clients
    def install_cblite(self, package: str):
        # Outside CBLITE_DB_DIR, which each E2E test wipes and may mount a ramdisk over
        logger.info('Installing cblite')
        put(package, '/tmp/cblite.zip')
        run(
            f'command -v unzip >/dev/null || DEBIAN_FRONTEND=noninteractive apt-get'
            f' -o DPkg::Lock::Timeout={APT_LOCK_TIMEOUT} install -y -qq unzip'
        )
        run(f'rm -rf {CBLITE_HOME}')
        run(f'unzip -q /tmp/cblite.zip -d {CBLITE_HOME}')
        run(f'chmod +x {CBLITE}')
        logger.info(f'Installed cblite {run(f"{CBLITE} --version", quiet=True)} on {env.host}')

    def create_cblite_dbs(self, clients: list[str], db_names: list[str], collections: list[str]):
        """Create the cblite dbs, with their named collections, one client per thread."""
        def create():
            for db_name in db_names:
                db_path = cblite_db_path(db_name)
                if collections:
                    for collection in collections:
                        run(f'{CBLITE} --create mkcoll {db_path} {collection}', pty=False)
                else:
                    run(f'{CBLITE} --create info {db_path}', pty=False, quiet=True)

        execute(parallel(create), hosts=clients)

    def start_cblite_replications(
        self,
        replications: dict[str, list[tuple[str, str, Optional[str], Optional[str]]]],
        replication_type: str,
        collections: list[str],
    ):
        """Start each client's continuous replications, given as (db, SGW URL, user, password).

        One command per client, run in parallel, so they all start at once.
        """
        def start():
            cmds = [
                self._cblite_replication_cmd(replication_type, sgw_url, cblite_db, user,
                                             password, collections)
                for cblite_db, sgw_url, user, password in replications[env.host_string]
            ]
            batches, size = [[]], 0
            for cmd in cmds:
                logger.info(f'{env.host_string}: {cmd}')
                if size + len(cmd) > MAX_COMMAND_BYTES:
                    batches.append([])
                    size = 0
                batches[-1].append(cmd)
                size += len(cmd) + 1
            # Each command ends in &, so a batch returns once its replicators are started
            for batch in batches:
                run(' '.join(batch), pty=False)

        execute(parallel(start), hosts=list(replications))

    @staticmethod
    def _cblite_replication_cmd(replication_type: str,
                                sgw_url: str,
                                cblite_db: str,
                                user: Optional[str],
                                password: Optional[str],
                                collections: list[str]) -> str:
        db_path = cblite_db_path(cblite_db)
        if replication_type == 'E2E_PUSH':
            subcommand, endpoints, log_name = 'push', f'{db_path} {sgw_url}', 'push'
        elif replication_type == 'E2E_PULL':
            # `cblite pull` reverses SOURCE and DESTINATION: this pulls from SGW into the local db
            subcommand, endpoints, log_name = 'pull', f'{db_path} {sgw_url}', 'pull'
        elif replication_type == 'E2E_BIDI':
            subcommand, endpoints, log_name = 'cp --bidi', f'{sgw_url} {db_path}', 'bidi'
        else:
            raise Exception(f'Unknown replication type: {replication_type}')
        # Without a user the replicator connects as GUEST, as when replication_auth is disabled
        auth = f' --user {user}:{password}' if user else ''
        # Named after the db, unique on the client, as several replicators can share a user
        return (
            f'nohup {CBLITE} {subcommand} --replicate --continuous{auth}'
            f'{cblite_collection_flag(collections)} {endpoints}'
            f' &>{log_name}_{cblite_db}.log &'
        )

    def load_cblite_docs(
        self, imports: dict[str, list[tuple[str, str]]], collections: list[str]
    ) -> dict[str, list[tuple[str, int, int]]]:
        def load():
            return [
                (db_name, *self._load_cblite_docs(db_name, json_file, collections))
                for db_name, json_file in imports[env.host_string]
            ]

        return execute(parallel(load), hosts=list(imports))

    def _load_cblite_docs(
        self, db_name: str, json_file: str, collections: list[str]
    ) -> tuple[int, int]:
        """Import ``json_file`` into ``db_name``; return (docs in the file, docs in the db).

        cblite builds without the CBL-8778 fix segfault after committing an import, so the exit
        code doesn't tell whether the docs landed. The counts do.
        """
        db_path = cblite_db_path(db_name)
        start_time = time.time()
        with settings(warn_only=True):
            r = run(f'wc -l < {json_file}', quiet=True)
            exported = int(r.strip()) if not r.return_code and r.strip().isdigit() else 0
            if len(collections) > 1:
                # cblite imports JSON into one collection at a time, and YCSB loads the same keys
                # into every collection, so the export holds each _id once per collection. The
                # k-th copy goes to the k-th collection: "_id" is the first field, and keys have
                # no commas. The parts keep the .json extension, which tells cblite their format.
                part = json_file.removesuffix('.json') + '.part'
                run(f"awk -F, '{{ print > (\"{part}\" seen[$1]++ \".json\") }}' {json_file}")
                parts = [([collection], f'{part}{k}.json') for k, collection in
                         enumerate(collections)]
            else:
                parts = [(collections, json_file)]
            for part_collections, part_file in parts:
                cmd = (
                    f'{CBLITE} import{cblite_collection_flag(part_collections)}'
                    f' {db_path} {part_file}'
                )
                logger.info(cmd)
                run(cmd, pty=False)
            if len(collections) > 1:
                run(f'rm -f {part}*.json', quiet=True)
            # Not lscoll: it stops at the first named collection, as it counts the deleted docs
            # with a query that quotes "scope.collection" as a single name
            r = run(f'{CBLITE} info {db_path}', quiet=True)
        total = re.search(r' -- (\d+) docs total', r)
        loaded = int(total.group(1)) if total else 0
        logger.info(
            f'Loaded {loaded} of {exported} exported docs into {db_name} on {env.host} '
            f'in {time.time() - start_time:.1f} seconds'
        )
        return exported, loaded

    def _put_cblite_docs_script(self) -> str:
        put(str(CBLITE_DOCS_SCRIPT), f"/tmp/{CBLITE_DOCS_SCRIPT.name}")
        return f"/tmp/{CBLITE_DOCS_SCRIPT.name}"

    @master_client
    def load_deltasync_docs(
        self, db_name: str, docs: int, fields: int, fieldlength: int, channels: int
    ):
        script = self._put_cblite_docs_script()
        json_file = f"{CBLITE_DB_DIR}/{db_name}.json"
        run(
            f"python3 {script} generate --docs {docs} --fields {fields}"
            f" --fieldlength {fieldlength} --channels {channels} {json_file}"
        )
        written, loaded = self._load_cblite_docs(db_name, json_file, collections=[])
        if loaded < written:
            raise Exception(f"{db_name} holds {loaded} of the {written} docs written")

    @master_client
    def update_deltasync_docs(self, db_name: str, fields: int, updates: int):
        script = self._put_cblite_docs_script()
        start_time = time.time()
        r = run(
            f"python3 {script} update --cblite {CBLITE} --update-fields {fields}"
            f" --updates {updates} {cblite_db_path(db_name)} {CBLITE_DB_DIR}/{db_name}.json",
            pty=False,
        )
        logger.info(f"{r.strip()} in {db_name} in {time.time() - start_time:.1f} seconds")

    @master_client
    def replicate_cblite_once(
        self, replication_type: str, sgw_url: str, db_names: list[str]
    ) -> dict[str, str]:
        """Replicate each of ``db_names`` once, concurrently; return each db's log file."""
        subcommand = {"PUSH": "push", "PULL": "pull"}[replication_type]
        logs = {db_name: f"{CBLITE_DB_DIR}/{subcommand}_{db_name}.log" for db_name in db_names}
        cmds = [
            f"{CBLITE} {subcommand} --user guest:guest {cblite_db_path(db_name)} {sgw_url}"
            f" &>{log} &"
            for db_name, log in logs.items()
        ]
        logger.info(f"Running {len(cmds)} cblite {subcommand}: {cmds[0]} ...")
        run(f"{' '.join(cmds)} wait", pty=False)
        return logs

    @master_client
    def read_files(self, paths: list[str]) -> dict[str, str]:
        """Return the content of each of ``paths`` that exists, read in one SSH call."""
        output = run(f"tail -v -n +1 {' '.join(paths)}", pty=False, quiet=True)
        parts = re.split(r"^==> (.+) <==$", output, flags=re.M)[1:]
        return {path: content.strip() for path, content in zip(parts[::2], parts[1::2])}

    def get_cblite_info(self, worker: str, db_names: list[str], timeout: int = 120):
        cmd = "; ".join(f"{CBLITE} info {cblite_db_path(db_name)} 2>&1" for db_name in db_names)
        with settings(host_string=worker, warn_only=True):
            try:
                info = run(cmd, pty=False, timeout=timeout, quiet=True)
                logger.info(f"cblite info on {worker}:\n{info}")
            except CommandTimeout:
                logger.warning(f"cblite info timed out after {timeout}s on {worker}")

    def get_cblite_replication_logs(self, worker: str, local_dir: str):
        with settings(host_string=worker):
            names = run("ls -1 push_*.log pull_*.log bidi_*.log 2>/dev/null", quiet=True)
            for name in names.split():
                get(name, local_path=f"{local_dir}/{name}")

    @all_clients
    def kill_cblite(self):
        logger.info("cleaning up cblite db continuous")
        cmd = "killall -9 cblite"
        with settings(quiet=True, warn_only=True):
            run(cmd)

    @all_clients
    def modify_fd_limits(self):
        logger.info("modifying fd limits")
        with settings(quiet=True, warn_only=True):
            run("sed -i 's/LimitNOFILE=70000/LimitNOFILE=1000000/")

    @all_clients
    def modify_tcp_settings(self):
        logger.info("modifying tcp settings")
        with settings(quiet=True, warn_only=True):
            run("sysctl net.ipv4.ip_local_port_range=1024")
            run("sysctl net.ipv4.tcp_fin_timeout=15")
            run("sysctl net.ipv4.tcp_tw_recycle=0")
            run("sysctl net.ipv4.tcp_tw_reuse=0")

    def replicate_push_continuous(self, worker: str, db_name: str, sgw_ip: str):
        cmd = (
            "/tmp/couchbase-mobile-tools/cblite/build_cmake/cblite "
            f"push --continuous --user guest:guest /tmp/couchbase-mobile-tools/{db_name}.cblite2 "
            f"ws://{sgw_ip}:4984/db-1 &>push_{db_name}.log &"
        )
        logger.info(cmd)
        with settings(host_string=worker):
            run(cmd, pty=False)

    def replicate_pull_continuous(self, worker: str, db_name: str, sgw_ip: str):
        cmd = (
            "/tmp/couchbase-mobile-tools/cblite/build_cmake/cblite "
            f"pull --continuous --user guest:guest /tmp/couchbase-mobile-tools/{db_name}.cblite2 "
            f"ws://{sgw_ip}:4984/db-1 &>pull_{db_name}.log &"
        )
        logger.info(cmd)
        with settings(host_string=worker):
            run(cmd, pty=False)

    @all_clients
    def cleanup_cblite_db_coninuous(self):
        logger.info("cleaning up cblite db continuous")
        cmd = 'rm -rf *.cblite2'
        with cd('/tmp/couchbase-mobile-tools/'):
            run(cmd)

    @syncgateway_servers
    def build_troublemaker(self):
        with cd('/tmp/'):
            run('rm -rf troublemaker', quiet=True)
            run('mkdir troublemaker')
        with cd('/tmp/troublemaker/'):
            run('wget '
                'https://github.com/couchbaselabs/TroublemakerProxy/'
                'releases/download/v1.2.4/TroublemakerProxy-v1.2.4-linux-x64.tar.gz')
            run('tar -xvf TroublemakerProxy-v1.2.4-linux-x64.tar.gz ')
        with cd('/tmp/troublemaker/TroublemakerProxy-v1.2.4-linux-x64/'):
            run('mkdir no_compression_plugin')
        with cd('/tmp/troublemaker/TroublemakerProxy-v1.2.4-linux-x64/no_compression_plugin/'):
            run('wget '
                'https://github.com/couchbaselabs/TroublemakerProxy/'
                'releases/download/v1.2.4/NoCompressionPlugin-v1.2.4.zip')
            run('yum install unzip -y')
            run('unzip NoCompressionPlugin-v1.2.4.zip ')
        with cd('/tmp/troublemaker/TroublemakerProxy-v1.2.4-linux-x64/'):
            run('''echo '{"FromPort": 4900, "ToPort": 4984, "Plugins":
                [{"Path": "/tmp/troublemaker/TroublemakerProxy-v1.2.4-linux-x64/
                no_compression_plugin/NoCompressionPlugin.dll"}]}' > troublemaker.json''',
                shell=False)
        run('/tmp/troublemaker/TroublemakerProxy-v1.2.4-linux-x64/TroublemakerProxy '
            '--config /tmp/troublemaker/TroublemakerProxy-v1.2.4-linux-x64/troublemaker.json '
            '&>troublemaker.log &', pty=False)

    @syncgateway_servers
    def kill_troublemaker(self):
        logger.info("killing troublemaker")
        cmd = " killall -9 TroublemakerProxy"
        with settings(quiet=True, warn_only=True):
            run(cmd)

    @all_clients
    def download_vectordb_bench(self, repo: str, branch: str, worker_home: str):
        shutil.rmtree("VectorDBBench", ignore_errors=True)
        self.clone_git_repo(repo=repo, branch=branch, worker_home=worker_home)

    @all_clients
    def build_vectordb_bench(self, worker_home: str):
        logger.info("Building VectorDB Bench")
        with cd(worker_home), cd("perfrunner"), cd("VectorDBBench"):
            run("make")

    @all_clients
    def get_vectordb_result_files(self, worker_home: str, pattern: str):
        logger.info("Collecting VectorDB result files")
        with cd(worker_home), cd("perfrunner"):
            r = run(f"stat {pattern}", quiet=True)
            if not r.return_code:
                get(pattern, local_path="VectorDBBench/")

    @all_clients
    def build_aibench(self, worker_home: str):
        logger.info("Building AI Bench")
        with cd(worker_home), cd("ai_bench"):
            run("echo 3.11.8 > .python-version && make", shell_escape=False, pty=True)

    @all_clients
    def get_aibench_result_files(self, worker_home: str):
        logger.info("Collecting AI Bench result files")
        with cd(worker_home), cd("ai_bench"):
            r = run("stat results/*.json", quiet=True)
            if not r.return_code:
                get("results/*.json", local_path="ai_bench/results/")

    PERF_AGENTMEMORY_PYTHON = "3.11.8"

    @all_clients
    def build_perf_agentmemory_on_clients(self, worker_home: str):
        """Build the perf-agentmemory driver venv and install k6 on every client."""
        logger.info("Building perf-agentmemory driver venv + k6")
        with cd(worker_home), cd("perf-agentmemory"):
            run(f"echo {self.PERF_AGENTMEMORY_PYTHON} > .python-version")
            run("test -d .venv || python3 -m venv .venv")
            run(".venv/bin/pip install --quiet --upgrade pip")
            run(".venv/bin/pip install --quiet -r requirements.txt")
            self._install_k6()

    @all_clients
    def clean_perf_agentmemory_clients(self):
        """Best effort: kill driver processes left behind by a crashed previous run."""
        self._kill_by_pattern(r"k6 run|perf-agentmemory/run\.sh")

    @all_clients
    def clean_perf_agentmemory_results(self, worker_home: str):
        """Remove the previous driver run's results pointer from every client."""
        with cd(worker_home):
            run("rm -f perf-agentmemory/results/latest", warn_only=True, quiet=True)

    def get_perf_agentmemory_result_files(self, host: str, worker_home: str, local_path: str):
        """Fetch the latest driver run's result files from one client.

        Explicit filename whitelist, each stat-guarded, so a file a scenario does
        not produce is skipped silently.
        """
        result_files = (
            "k6_summary.json",
            "k6_summary_native.json",
            "run_config.json",
            "report.md",
            "k6_stdout.log",
            "metrics_timeseries.csv",
            "k6_raw.csv.gz",
        )
        try:
            with settings(host_string=host):
                with cd(worker_home), cd("perf-agentmemory"):
                    for result_file in result_files:
                        r = run(f"stat results/latest/{result_file}", quiet=True, warn_only=True)
                        if not r.return_code:
                            get(f"results/latest/{result_file}", local_path=local_path)
                    r = run("stat perf_agentmemory.log", quiet=True, warn_only=True)
                    if not r.return_code:
                        get("perf_agentmemory.log", local_path=local_path)
        except Exception as e:
            logger.warning(f"Could not fetch perf-agentmemory results from {host}: {e}")

    @all_clients
    def update_pyenv_and_install_python(self, py_version: Optional[str] = None):
        """Update pyenv and maybe install another python version if provided."""
        logger.info("Updating pyenv ...")
        with cd("/root/.pyenv/"):
            run("git pull")

        if py_version:
            logger.info(f"Installing python {py_version} using pyenv")
            run(f"pyenv install {py_version} -s")
            # A workaround for ModuleNotFoundError pip._vendor.six issue
            logger.info("Updating virtualenv")
            # Remove any root installation of virtualenv
            run("pip uninstall --yes virtualenv", warn_only=True)
            run("pip3 uninstall --yes virtualenv", warn_only=True)
            run("apt purge -y python3-virtualenv", warn_only=True)
            run(f"pyenv local {py_version} && yes | pip install virtualenv", warn_only=True)
            run("pyenv local 3.9.7 && yes | pip install virtualenv", warn_only=True)

    @all_clients
    def cleanup_spring_data_files(self, worker_home: str, live_dir: str):
        perfrunner_dir = f"{worker_home}/perfrunner"
        logger.info(f"Deleting all files in {perfrunner_dir}/{live_dir}/ on {env.host_string}")
        with cd(perfrunner_dir):
            # `warn_only` so an unreachable worker does not abort the run. Without it
            # fabric calls `abort()`, which raises `SystemExit` - not an `Exception` - and
            # an unhandled `SystemExit` is printed as nothing at all.
            run(f"rm -rf {live_dir}/*", warn_only=True)

    @all_clients
    def get_spring_data_files(
        self, worker_home: str, file_pattern: str, live_dir: str, remote_snapshot_dir: str
    ):
        """
        Fetch latency data files from `live_dir` on all remote workers into local `live_dir`.

        Then move latency data files from remote worker `live_dir`s to snapshot-specific dirs.
        """
        perfrunner_dir = f"{worker_home}/perfrunner"
        logger.info(
            f"Fetching all files matching {perfrunner_dir}/{live_dir}/{file_pattern} "
            f"from {env.host_string}"
        )
        with cd(perfrunner_dir):
            pattern = f"{live_dir}/{file_pattern}"
            r = run(f"stat {pattern}", quiet=True)
            if not r.return_code:
                # Append a uuid to mark files from different workers without invalidating
                # the glob pattern
                run(f"for f in {pattern}; do mv $f $f-{uuid4().hex[:6]}; done")
                get(pattern, local_path=f"./{live_dir}")
                run(f"mkdir -p {remote_snapshot_dir} && mv {pattern} {remote_snapshot_dir}/")

    K6_VERSION = "0.51.0"
    MCP_PYTHON_VERSION = "3.11.8"  # matches build_aibench's own pinned pyenv version

    def _install_k6(self):
        run(
            "command -v k6 >/dev/null 2>&1 || "
            f"(curl -sL https://github.com/grafana/k6/releases/download/"
            f"v{self.K6_VERSION}/k6-v{self.K6_VERSION}-linux-amd64.tar.gz | "
            f"tar xz --strip-components 1 -C /usr/local/bin "
            f"k6-v{self.K6_VERSION}-linux-amd64/k6)",
            warn_only=True,
        )

    def _build_mcp_venv(self, worker_home: str, python_bin: str):
        """Create perf-mcp/.venv from `python_bin` install its pip deps."""
        logger.info(f"Building perf-mcp driver venv (from {python_bin}) + k6")
        with cd(worker_home), cd("perf-mcp"):
            run(f"test -d .venv || {python_bin} -m venv .venv")
            run(".venv/bin/pip install --quiet --upgrade pip")
            run(".venv/bin/pip install --quiet -r requirements.txt")
            self._install_k6()

    def _ensure_mcp_servers_python(self) -> str:
        """Bootstrap pip via apt, then upgrade to python3.11 if the system's is too old."""
        run(
            "command -v pip3 >/dev/null 2>&1 || "
            "(apt-get update -qq && DEBIAN_FRONTEND=noninteractive "
            "apt-get install -y -qq python3-pip python3-venv)",
            warn_only=True,
        )
        is_new_enough = run(
            "python3 -c 'import sys; print(int(sys.version_info >= (3, 10)))'",
            quiet=True,
            warn_only=True,
        )
        if str(is_new_enough).strip() == "1":
            return "python3"

        pyenv = "/root/.pyenv/bin/pyenv"
        if run(f"test -x {pyenv}", warn_only=True, quiet=True).succeeded:
            logger.info("System python3 <3.10; installing via pyenv (already present)")
            with cd("/root/.pyenv/"):
                run("git pull")
            run(f"{pyenv} install -s {self.MCP_PYTHON_VERSION}")
            return f"/root/.pyenv/versions/{self.MCP_PYTHON_VERSION}/bin/python3"

        logger.info(
            "System python3 <3.10 (perf-mcp's `mcp` dependency requires >=3.10); "
            "installing python3.11 via deadsnakes"
        )
        run("apt-get install -y -qq software-properties-common", warn_only=True)
        run("add-apt-repository -y ppa:deadsnakes/ppa", warn_only=True)
        run("apt-get update -qq", warn_only=True)
        run(
            "DEBIAN_FRONTEND=noninteractive apt-get install -y -qq python3.11 python3.11-venv",
            warn_only=True,
        )
        return "python3.11"

    @staticmethod
    def _kill_by_pattern(pattern: str):
        # Not `pkill -f`: the pattern would also appear in THIS command's own argv,
        # so pkill -f would match and kill the invoking shell too.
        # Excluding `$$` (this script's own PID) explicitly avoids that self-kill.
        run(
            f"ps -eo pid,cmd | grep -E '{pattern}' | grep -v grep | "
            "awk -v me=$$ '$1 != me {print $1}' | xargs -r kill -9",
            warn_only=True,
        )

    @mcp_servers
    def clean_mcp_servers(self, worker_home: str):
        """Remove stale MCP-server state left behind on [mcp_servers] hosts.

        A crashed or aborted run can leave server/mock_idp/recorder processes holding their
        ports, and a stale perf-mcp checkout. perf-http-*.scope units are stopped first: run.sh
        wraps the server in `systemd-run --scope`, and a scope can outlive its killed process
        while still holding port 8000, which no process-pattern kill finds.
        """
        run(
            "for u in $(systemctl list-units 'perf-http-*' --all --no-legend "
            "2>/dev/null | awk '{print $1}'); do systemctl stop \"$u\"; done",
            warn_only=True,
        )
        self._kill_by_pattern(
            r"run\.sh --protocol http --role server"
            r"|http/mock_idp\.py"
            r"|\.venv/bin/couchbase-mcp-server"
            r"|resource_sampling/recorder\.py"
        )
        with cd(worker_home):
            run("rm -rf perf-mcp", warn_only=True)

    @all_clients
    def clean_mcp_clients(self):
        """Kill stale k6/run.sh --role driver processes on [clients] hosts."""
        self._kill_by_pattern(r"run\.sh --protocol http --role driver|bin/k6")

    @all_clients
    def clean_mcp_client_results(self, worker_home: str):
        """Remove driver results and logs left on [clients] hosts by earlier runs."""
        with cd(worker_home), cd("perf-mcp"):
            run("rm -rf results mcp_http_*.log", warn_only=True)

    def _install_mcp_server_package(
        self,
        worker_home: str,
        version: str,
        git_repo: Optional[str] = None,
        git_branch: Optional[str] = None,
    ):
        """Install/verify couchbase-mcp-server itself into perf-mcp/.venv."""
        if git_branch:
            # Unreleased server build straight from a git ref.
            spec = f"couchbase-mcp-server @ git+{git_repo}@{git_branch}"
            install_flags = "--quiet --force-reinstall --no-cache-dir"
        else:
            spec = (
                f"couchbase-mcp-server=={version}"
                if version and version != "latest"
                else "couchbase-mcp-server"
            )
            install_flags = "--quiet --upgrade"
        with cd(worker_home), cd("perf-mcp"):
            if git_branch:
                # The spec contains spaces, so it is quoted. GIT_TERMINAL_PROMPT=0 stops git
                # from waiting on a credential prompt; retries cover transient clone failures.
                attempts = 3
                for attempt in range(1, attempts + 1):
                    try:
                        with shell_env(GIT_TERMINAL_PROMPT="0"):
                            run(f".venv/bin/pip install {install_flags} '{spec}'", pty=False)
                        break
                    except SystemExit:
                        if attempt == attempts:
                            raise
                        logger.warning(
                            f"pip install of {git_repo}@{git_branch} failed "
                            f"(attempt {attempt}/{attempts}), retrying in 10s"
                        )
                        time.sleep(10)
            else:
                run(f".venv/bin/pip install {install_flags} '{spec}'")
            if git_branch:
                # A successful pip exit does not prove the branch build is live; --workers
                # exists only in the branch build, so fail fast if it is missing.
                help_text = run(".venv/bin/couchbase-mcp-server --help", quiet=True)
                if "--workers" not in help_text:
                    raise RuntimeError(
                        f"couchbase-mcp-server was installed from {git_repo}@{git_branch} "
                        f"but --help shows no --workers flag -- the branch install did not "
                        f"actually take effect (see _install_mcp_server_package). Refusing "
                        f"to run the test against an unverified server binary."
                    )

    @mcp_servers
    def build_mcp_driver_on_mcp_servers(
        self,
        worker_home: str,
        version: str,
        git_repo: Optional[str] = None,
        git_branch: Optional[str] = None,
    ):
        python_bin = self._ensure_mcp_servers_python()
        self._build_mcp_venv(worker_home, python_bin=python_bin)
        self._install_mcp_server_package(worker_home, version, git_repo, git_branch)

    @all_clients
    def build_mcp_driver_on_clients(self, worker_home: str):
        with cd(worker_home), cd("perf-mcp"):
            run(f"echo {self.MCP_PYTHON_VERSION} > .python-version")
        self._build_mcp_venv(worker_home, python_bin="python3")

    @all_clients
    def uninstall_mcp_driver_on_clients(self, worker_home: str):
        logger.info("Removing perf-mcp driver from client host")
        with cd(worker_home):
            run("rm -rf perf-mcp", warn_only=True)

    @master_client
    def install_haproxy(self):
        run(
            "command -v haproxy >/dev/null 2>&1 || "
            "(apt-get update -qq && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq haproxy)",
            warn_only=True,
        )

    @master_client
    def configure_haproxy(self, worker_home: str, backends: list[str], listen_port: int):
        """(Re)configure HAProxy on the client host to front the given MCP-server backends.

        Session-sticky load balancing via an HAProxy stick-table (perf-mcp's
        http/lb/generate_haproxy_config.py). `haproxy -c` validates the generated config
        before it is applied, so a bad backend list fails.
        """
        logger.info(f"Configuring HAProxy on client host: backends={backends}, port={listen_port}")
        backend_args = " ".join(f"--backend {b}" for b in backends)
        with cd(worker_home), cd("perf-mcp"):
            run(
                f"python3 http/lb/generate_haproxy_config.py "
                f"--listen-port {listen_port} {backend_args} > /tmp/haproxy_mcp.cfg"
            )
            run("haproxy -c -f /tmp/haproxy_mcp.cfg")
            run("cp /tmp/haproxy_mcp.cfg /etc/haproxy/haproxy.cfg")
            run("systemctl restart haproxy")

    @master_client
    def stop_haproxy(self):
        run("systemctl stop haproxy", warn_only=True)

    @mcp_servers
    def start_mcp_server(
        self,
        connection_string: str,
        username: str,
        password: str,
        bucket: str,
        tier: str,
        oauth_enabled: bool,
        worker_home: str,
        workers: int = 1,
        thread_pool_size: Optional[int] = None,
        stateless_http: Optional[str] = None,
        disable_structured_output: Optional[str] = None,
        mix: str = "kv_only",
        n_seed_docs: int = 10000,
        log_level: str = "warning",
    ):
        logger.info(
            f"Starting MCP server (perf/run.sh --role server, tier={tier}, "
            f"workers={workers}, mix={mix}, n_seed_docs={n_seed_docs}, "
            f"log_level={log_level})"
        )
        tuning_env = f"CB_MCP_WORKERS={workers} "
        if thread_pool_size is not None:
            tuning_env += f"CB_MCP_THREAD_POOL_SIZE={thread_pool_size} "
        if stateless_http is not None:
            tuning_env += f"CB_MCP_STATELESS_HTTP={stateless_http} "
        if disable_structured_output is not None:
            tuning_env += f"CB_MCP_DISABLE_STRUCTURED_OUTPUT={disable_structured_output} "
        # Credentials go through shell_env so they stay out of the logged command.
        with (
            cd(worker_home),
            cd("perf-mcp"),
            shell_env(
                CB_CONNECTION_STRING=connection_string, CB_USERNAME=username, CB_PASSWORD=password
            ),
        ):
            run(
                f"("
                f'PATH="$(pwd)/.venv/bin:$PATH" '
                f"CB_BUCKET={bucket} MCP_LAUNCH_MODE=pypi "
                f"OAUTH_ENABLED={'true' if oauth_enabled else 'false'} "
                # run.sh always creates the SQL++ index; --mix makes a missing
                # index fatal for SQL++ mixes and records call_mix. Telemetry
                # opt-out is run.sh's own default (MCP_SERVER_TELEMETRY=false).
                f"N_SEED_DOCS={n_seed_docs} CB_MCP_LOG_LEVEL={log_level} "
                f"{tuning_env}"
                f"nohup ./run.sh --protocol http --role server --tier {tier} "
                f"--mix {mix} &>server.log &"
                f")",
                pty=False,
                # Only backgrounds a process. The SSH channel can fail to report
                # closed, which would otherwise block the job indefinitely.
                timeout=30,
            )

    @mcp_servers
    def stop_mcp_server(self, worker_home: str):
        logger.info("Stopping MCP server")
        with cd(worker_home), cd("perf-mcp"):
            run("kill -TERM $(cat results/latest/server.pid) 2>/dev/null", warn_only=True)

    def run_mcp_stdio_workload(
        self,
        host: str,
        connection_string: str,
        username: str,
        password: str,
        bucket: str,
        tier: str,
        mix: str,
        concurrency: int,
        rps_levels: str,
        step_duration: int,
        worker_home: str,
        no_seed: bool = True,
        n_seed_docs: int = 10000,
        log_level: str = "warning",
    ):
        """Run perf/run.sh --protocol stdio synchronously over SSH.

        STDIO's driver spawns its own co-located MCP-server subprocess(es) directly.
        """
        logger.info(
            f"Running MCP STDIO workload on {host}: mix={mix} concurrency={concurrency} tier={tier}"
        )
        with settings(host_string=host):
            with (
                cd(worker_home),
                cd("perf-mcp"),
                shell_env(
                    CB_CONNECTION_STRING=connection_string,
                    CB_USERNAME=username,
                    CB_PASSWORD=password,
                ),
            ):
                # Drop the previous run's link so a run.sh that dies before
                # repointing it yields no results rather than stale ones.
                run("rm -f results/latest", warn_only=True)
                run(
                    f'PATH="$(pwd)/.venv/bin:$PATH" '
                    f"CB_BUCKET={bucket} "
                    f"RPS_LEVELS='{rps_levels}' STEP_DURATION_SECONDS={step_duration} "
                    f"N_SEED_DOCS={n_seed_docs} CB_MCP_LOG_LEVEL={log_level} "
                    f"MCP_LAUNCH_MODE=pypi "
                    f"./run.sh --protocol stdio --tier {tier} --mix {mix} "
                    f"--concurrency {concurrency}{' --no-seed' if no_seed else ''} "
                    f"> stdio.log 2>&1",
                    # High concurrency on a small tier can OOM the whole cgroup (N subprocesses,
                    # each ~25-30MB RSS, exceeding MemoryMax). systemd's default OOMPolicy=stop then
                    # SIGTERMs the entire scope (run.sh exits 143), something sweep.py's own
                    # exception handling can never catch since it's an external signal, not a Python
                    # exception. warn_only lets access() still fetch whatever partial results exist.
                    warn_only=True,
                )

    def get_mcp_result_files(
        self, host: str, worker_home: str, local_path: str, run_id: Optional[str] = None
    ):
        """Fetch results back from `host`.

        For HTTP, since Celery's queue round-robin means the test class can't know in advance which
        one actually ran a given task. So it fetches from every client and whichever host(s) just
        ran a workload will have a matching results.
        """
        logger.info(f"Collecting MCP result files from {host}")
        if os.path.isfile(local_path.rstrip("/")):
            os.remove(local_path.rstrip("/"))
        os.makedirs(local_path, exist_ok=True)
        results_dir = f"results/latest_{run_id}" if run_id else "results/latest"
        try:
            with settings(host_string=host):
                with cd(worker_home), cd("perf-mcp"):
                    for result_file in (
                        "levels.jsonl",
                        "k6_summary_native.json",
                        "k6_stdout.log",
                        "steps.jsonl",
                        "run_config.json",
                        "report.md",
                    ):
                        r = run(f"stat {results_dir}/{result_file}", quiet=True, warn_only=True)
                        if not r.return_code:
                            get(f"{results_dir}/{result_file}", local_path=local_path)
                    if run_id:
                        driver_logs = [f"mcp_http_{run_id}.log"]
                    else:
                        listed = run("ls -1 mcp_http_*.log", quiet=True, warn_only=True)
                        driver_logs = str(listed).split() if listed.succeeded else []
                    for log_file in (*driver_logs, "server.log", "stdio.log"):
                        r = run(f"stat {log_file}", quiet=True, warn_only=True)
                        if not r.return_code:
                            get(log_file, local_path=local_path)
        except NetworkError as e:
            # The pooled connection sat idle through the sweep and can come back dead.
            # Treat it like a client that never ran this target's task.
            logger.warning(f"get_mcp_result_files: transport error fetching from {host}, "
                            f"treating as no data from this host: {e}")
