import os
import shlex
import shutil
import time
import urllib.parse
from datetime import date
from glob import glob
from pathlib import Path
from sys import platform
from typing import Optional
from uuid import uuid4

import paramiko
from mc_bin_client.mc_bin_client import MemcachedClient, MemcachedError

from logger import logger
from perfrunner.helpers.misc import (
    get_max_arg_strlen,
    pretty_dict,
    run_aws_cli_command,
    run_local_shell_command,
    s3_repo_logs_url,
)
from perfrunner.helpers.shell import hide, lcd, local, quiet, settings, shell_env, warn_only
from perfrunner.helpers.x509 import SSLCertificate, X509CertPathPair, summarise_keystore
from perfrunner.settings import CH2, CH2ConnectionSettings, ClusterSpec

YCSB_ENV = {
    # Skip checkstyle in case upstream branch does not enforce it.
    # Also configure stack size for clients that haven't set anything
    "MAVEN_OPTS": "-Dcheckstyle.skip=true -Xss16m",
}


CB_TOOLS_DIR = "./opt/couchbase/bin"
CB_LIB_DIR = "./opt/couchbase/lib"
CB_EXTRACT_CMDS = {
    ".deb": "ar p ./{package} data.tar.xz | unxz | tar x",
    ".rpm": "rpm2cpio ./{package} | cpio -idm",
}


def cb_package_candidates(filename: str) -> list[str]:
    """Return the Couchbase Server package names to look for, in order.

    Empty when the filename has an extension we cannot extract.
    """
    if suffix := Path(filename).suffix:
        if suffix not in CB_EXTRACT_CMDS:
            return []
        return [filename]

    return [filename + ext for ext in CB_EXTRACT_CMDS]


def cb_tools_available() -> bool:
    """Whether the Couchbase Server tools have been extracted into ./opt/couchbase/bin."""
    return Path(CB_TOOLS_DIR).is_dir()


def require_cb_tools():
    """Abort unless the Couchbase Server tools are available locally.

    For callers that go on to run one: "No such file or directory" out of a shell is a poor
    way to learn that env/bin/install ran without --local-copy (or --remote-copy if its a cloud
    test).
    """
    if not cb_tools_available():
        logger.interrupt(
            f"The Couchbase tools are not available under {CB_TOOLS_DIR}. They are extracted "
            "from the package that env/bin/install downloads with --local-copy "
            "(or --remote-copy for a cloud test)."
        )


def extract_cb(package: str) -> bool:
    """Extract the Couchbase Server tools from the given .deb/.rpm into ./opt.

    Returns whether ./opt/couchbase/bin ended up there. Failure warns rather than aborts:
    installing the server is the caller's actual job, and the consumers of the tools decide
    for themselves what a missing ./opt means for them.
    """
    path = Path(package)
    if path.suffix not in CB_EXTRACT_CMDS:
        logger.warning(f"Cannot extract the Couchbase tools from {package}: unsupported file type")
        return False

    if not path.is_file():
        logger.warning(f"Cannot extract the Couchbase tools: {package} is not in {os.getcwd()}")
        return False

    logger.info(f"Extracting {package}")
    _, _, returncode = run_local_shell_command(
        CB_EXTRACT_CMDS[path.suffix].format(package=path.name),
        err_msg=f"Failed to extract {package}",
    )

    # A clean extraction is no proof this was the right package: a debuginfo/dbgsym .deb
    # unpacks happily under ./usr and returns zero.
    if returncode or not cb_tools_available():
        logger.warning(f"Failed to extract the Couchbase tools from {package}")
        return False

    return True



def extract_any(filename: str, to_path: str = None, remove_after: bool = True):
    """Extract the given file and store the content to the specified path.

    If `remove_after` is specified, delete the file after extraction.
    """
    cmd = [
        f"tar xfv {filename}",
        f"--one-top-level={to_path} --strip-components 1" if to_path else "",
    ]
    with warn_only():
        local(" ".join(cmd))
        if remove_after:
            local(f"rm -f {filename}")


def upload_directory(
    directory: str, dest_host: str, dest_user: str, dest_password: str, dest_directory: str
):
    """Upload a directory to a remote host.

    Args:
        directory: Local directory to upload
        dest_host: Remote host address
        dest_user: Remote host username
        dest_password: Remote host password
        dest_directory: Remote directory path where to upload (default: current directory)
    """
    logger.info(f"Uploading directory {directory} to {dest_host}:{dest_directory}")

    client = paramiko.SSHClient()
    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    client.connect(dest_host, username=dest_user, password=dest_password)
    sftp = client.open_sftp()

    # Create remote directory, and any missing parents, if it doesn't exist.
    # sftp.mkdir() has no `mkdir -p` equivalent and fails if the parent is missing.
    path = "/" if dest_directory.startswith("/") else ""
    for part in dest_directory.strip("/").split("/"):
        path = f"{path}{part}" if path.endswith("/") else f"{path}/{part}"
        try:
            sftp.stat(path)
        except FileNotFoundError:
            sftp.mkdir(path)

    # Walk through the local directory and upload all files
    for root, _, files in os.walk(directory):
        # Create relative path
        relative_path = os.path.relpath(root, directory)
        if relative_path == ".":
            remote_dir = dest_directory
        else:
            remote_dir = os.path.join(dest_directory, relative_path)
            # Create remote directory if it doesn't exist
            try:
                sftp.stat(remote_dir)
            except FileNotFoundError:
                sftp.mkdir(remote_dir)

        # Upload all files in the current directory
        for file in files:
            local_file_path = os.path.join(root, file)
            remote_file_path = os.path.join(remote_dir, file)
            sftp.put(local_file_path, remote_file_path)
            # sftp.put() doesn't preserve the source file's mode, unlike scp/rsync, carry it over.
            sftp.chmod(remote_file_path, os.stat(local_file_path).st_mode)

    sftp.close()
    client.close()


def cleanup(backup_dir: str):
    logger.info("Clearing the backup directory before backup/export")

    if (path := Path(backup_dir)).exists():
        local(f"find {backup_dir} -mindepth 1 -name '*' -delete")
    else:
        path.mkdir(parents=True)

    # Discard unused blocks. Twice.
    if platform == "linux2":  # this never gets run? platform is "linux" on linux
        logger.info('Running fstrim on backup directory to discard unused blocks')
        local(f"fstrim -v {backup_dir} && fstrim -v {backup_dir}")


def drop_caches():
    logger.info('Dropping memory cache')
    local('sync && echo 3 > /proc/sys/vm/drop_caches')


def _kms_flags(km_key_url: Optional[str], km_region: Optional[str]) -> list[str]:
    """Point a backup tool at the AWS KMS key; the AWS credentials come from the environment."""
    if not km_key_url:
        return []
    return [f"--km-key-url '{km_key_url}'", f"--km-region '{km_region}'" if km_region else ""]


def _tool_env(cluster_spec: ClusterSpec, env_vars: dict[str, str]) -> dict[str, str]:
    """Pass the cluster credentials through the environment so they stay off the command line."""
    username, password = cluster_spec.rest_credentials
    return {**env_vars, "CB_USERNAME": username, "CB_PASSWORD": password}


def backup(
    master_node: str,
    cluster_spec: ClusterSpec,
    threads: int,
    wrapper: bool = False,
    mode: Optional[str] = None,
    compression: bool = False,
    storage_type: Optional[str] = None,
    sink_type: Optional[str] = None,
    shards: Optional[int] = None,
    include_data: Optional[str] = None,
    use_tls: bool = False,
    encrypted: bool = False,
    passphrase: str = "couchbase",
    env_vars: dict[str, str] = {},
    auto_select_threads: bool = False,
    km_key_url: Optional[str] = None,
    km_region: Optional[str] = None,
) -> Optional[str]:
    if not mode:
        cleanup(cluster_spec.backup)

    if wrapper:
        cbbackupwrapper(master_node, cluster_spec, 16, mode)
    else:
        return cbbackupmgr_backup(
            master_node,
            cluster_spec,
            threads,
            mode,
            compression,
            storage_type,
            sink_type,
            shards,
            include_data,
            use_tls,
            encrypted,
            passphrase,
            env_vars,
            auto_select_threads=auto_select_threads,
            km_key_url=km_key_url,
            km_region=km_region,
        )


def compact(cluster_spec: ClusterSpec, snapshots: list[str], threads, wrapper: bool = False):
    if wrapper:
        return
    cbbackupmgr_compact(cluster_spec, snapshots, threads)


def cbbackupwrapper(master_node: str, cluster_spec: ClusterSpec,
                    threads: int, mode: str):
    postfix = ''
    if mode:
        postfix = f"-m {mode}"

    cmd = (
        f"./cbbackupwrapper http://{master_node}:8091 {cluster_spec.backup} "
        f"-u {cluster_spec.rest_credentials[0]} -p {cluster_spec.rest_credentials[1]} "
        f"-P {threads} {postfix}"
    )
    logger.info(f"Running: {cmd}")
    with lcd('./opt/couchbase/bin'):
        local(cmd)

def run_couchbase_tool_command(
    tool: str,
    args: str,
    success_msg: str = "",
    err_msg: str = "",
    raise_error: bool = False,
):
    """Run a Couchbase CLI tool command with fallback from relative to absolute path.

    Tries ./opt/couchbase/bin/<tool> first (locally extracted tools),
    falls back to /opt/couchbase/bin/<tool> if relative path fails with
    return code 127.

    Args:
        tool: The tool name (e.g., 'cbbackupmgr', 'cbimport', 'cbexport')
        args: Arguments to pass to the tool
        success_msg: Message to print on success
        err_msg: Message to print on failure
        raise_error: if True, raise exception if the command fails

    Returns:
        stdout, stderr, returncode tuple
    """
    rel_path = f'./opt/couchbase/bin/{tool}'
    abs_path = f'/opt/couchbase/bin/{tool}'

    # Check if tool exists at relative path first
    if os.path.exists(rel_path):
        cmd = f"{rel_path} {args}"
    elif os.path.exists(abs_path):
        # Fallback to absolute path (system-installed tools)
        cmd = f"{abs_path} {args}"
    else:
        # Tool not found at either location
        msg = f"Tool {tool} not found at {rel_path} or {abs_path}"
        if raise_error:
            raise Exception(msg)
        logger.warning(msg)
        return "", f"{tool}: command not found", 127

    logger.info(f"Running: {cmd}")
    return run_local_shell_command(
        cmd, success_msg=success_msg, err_msg=err_msg, raise_error=raise_error
    )


def cb_tool_version(tool: str):
    try:
        stdout, stderr, returncode = run_couchbase_tool_command(tool, '--version')
        if returncode == 0:
            logger.info(stdout.strip())
    except (Exception, SystemExit) as e:
        logger.warning(f'Failed to get {tool} version: {e}')

def cbbackupmgr_backup(
    master_node: str,
    cluster_spec: ClusterSpec,
    threads: int,
    mode: str,
    compression: bool,
    storage_type: str,
    sink_type: str,
    shards: int,
    include_data: str,
    use_tls: bool = False,
    encrypted: bool = False,
    passphrase: str = "couchbase",
    env_vars: dict[str, str] = {},
    auto_select_threads: bool = False,
    km_key_url: Optional[str] = None,
    km_region: Optional[str] = None,
) -> str:
    kms_flags = _kms_flags(km_key_url, km_region)

    if not mode:
        flags = filter(
            None,
            [
                f"--archive {cluster_spec.backup}",
                "--repo default",
                f"--include-data {include_data}" if include_data else None,
                f"--encrypted --passphrase {passphrase}" if encrypted else None,
                "--encrypted" if km_key_url and not encrypted else None,
                *kms_flags,
            ],
        )

        cmd = f"./opt/couchbase/bin/cbbackupmgr config {' '.join(flags)}"
        logger.info(f"Running: {cmd}")
        run_local_shell_command(cmd, raise_error=True)

    flags = filter(
        None,
        [
            f"--archive {cluster_spec.backup}",
            "--repo default",
            f"--cluster http{'s' if use_tls else ''}://{master_node}",
            "--cacert root.pem" if use_tls else None,
            "--auto-select-threads" if auto_select_threads else None,
            f"--threads {threads}" if threads and not auto_select_threads else None,
            f"--storage {storage_type}" if storage_type else None,
            f"--sink {sink_type}" if sink_type else None,
            f"--value-compression {'compressed' if compression else 'unchanged'}",
            f"--shards {shards}" if shards else None,
            f"--passphrase '{passphrase}'" if encrypted else None,
            *kms_flags,
            "--no-progress-bar",
        ],
    )

    cmd = f"./opt/couchbase/bin/cbbackupmgr backup {' '.join(flags)}"

    logger.info(f"Running: {cmd}\nEnv: {pretty_dict(env_vars)}")
    stdout, _, _ = run_local_shell_command(
        cmd, env=_tool_env(cluster_spec, env_vars), raise_error=True
    )
    return stdout


def cbbackupmgr_collectlogs(cluster_spec: ClusterSpec, obj_region: str = None,
                            obj_staging_dir: str = None, obj_access_key_id: str = None,
                            encrypted: bool = False, passphrase: str = "couchbase"):
    logger.info('Running cbbackumgr cbcollect-logs on localhost ')

    flags = [
        f"--archive {cluster_spec.backup}",
        "--output-dir .",
        f"--obj-region {obj_region}" if obj_region else None,
        f"--obj-staging-dir {obj_staging_dir}" if obj_staging_dir else None,
        f"--obj-access-key-id {obj_access_key_id}" if obj_access_key_id else None,
        f"--passphrase {passphrase}" if encrypted else None,
    ]

    cmd = './opt/couchbase/bin/cbbackupmgr collect-logs {}'.format(
          ' '.join(filter(None, flags)))

    logger.info(f"Running: {cmd}")
    local(cmd)


def get_backup_snapshots(
    cluster_spec: ClusterSpec, km_key_url: Optional[str] = None, km_region: Optional[str] = None
) -> list[str]:

    logger.info('running cbbackupmgr info command ')

    flags = [
        f"--archive {cluster_spec.backup}",
        "--repo default",
        *_kms_flags(km_key_url, km_region),
    ]
    cmd = f"./opt/couchbase/bin/cbbackupmgr info {' '.join(filter(None, flags))} "

    logger.info(f"Running: {cmd}")

    snapshots = []
    pattern = f"  {date.today().year}-"
    for line in local(cmd, capture=True).split('\n'):
        if pattern in line:
            snapshot = line.strip().split()[1]
            snapshots.append(snapshot)
    return snapshots



def cbbackupmgr_merge(
    cluster_spec: ClusterSpec, snapshots: list[str], storage_type: str, threads: int
):
    flags = [
        f"--archive {cluster_spec.backup}",
        "--repo default",
        f"--start {snapshots[0]}",
        f"--end {snapshots[1]}",
        f"--storage {storage_type}" if storage_type else None,
        f"--threads {threads}" if threads else None,
    ]

    cmd = f"./opt/couchbase/bin/cbbackupmgr merge {' '.join(filter(None, flags))}"

    logger.info(f"Running: {cmd}")
    run_local_shell_command(cmd, raise_error=True)


def calc_backup_size(backup_dir: str, rounded: bool = True) -> float:
    """Calculate the size of a backup directory.

    Args:
        backup_dir: Path to the backup directory
        rounded: If True, return size rounded to 2 decimal places

    Returns:
        Size in GB
    """
    backup_size = local(f'du -sb0 {backup_dir}', capture=True)
    backup_size = backup_size.split()[0]
    backup_size = float(backup_size) / 2 ** 30  # B -> GB

    return round(backup_size, 2) if rounded else backup_size

def sample_dir_growth(path: str, duration_secs: int, poll_secs: int = 1) -> list[tuple[int, float]]:
    """Poll the size of a local directory; return (elapsed secs, MB added since the last poll)."""

    def size_mb() -> float:
        stdout, _, _ = run_local_shell_command(f"du -sm {path}", quiet=True)
        return float(stdout.split()[0]) if stdout else 0.0

    samples = []
    started = time.time()
    previous = size_mb()
    while time.time() - started < duration_secs:
        time.sleep(poll_secs)
        current = size_mb()
        samples.append((round(time.time() - started), current - previous))
        previous = current
    return samples


def restore(
    master_node: str,
    cluster_spec: ClusterSpec,
    threads: int,
    wrapper: bool = False,
    include_data: Optional[str] = None,
    use_tls: bool = False,
    encrypted: bool = False,
    passphrase: str = "couchbase",
    disable_hlv: bool = False,
    env_vars: dict[str, str] = {},
    force_update: bool = True,
    auto_select_threads: bool = False,
    km_key_url: Optional[str] = None,
    km_region: Optional[str] = None,
) -> Optional[str]:
    purge_restore_progress(cluster_spec)

    if wrapper:
        cbrestorewrapper(master_node, cluster_spec)
    else:
        return cbbackupmgr_restore(
            master_node,
            cluster_spec,
            threads,
            include_data,
            use_tls=use_tls,
            encrypted=encrypted,
            passphrase=passphrase,
            disable_hlv=disable_hlv,
            force_update=force_update,
            env_vars=env_vars,
            auto_select_threads=auto_select_threads,
            km_key_url=km_key_url,
            km_region=km_region,
        )


def purge_restore_progress(cluster_spec: ClusterSpec, archive: str = '',
                           repo: str = 'default'):
    # Remove restore progress and the repo's `logs/` folder before a restore.
    archive_path = archive or cluster_spec.backup

    if logs_url := s3_repo_logs_url(archive_path, repo):
        if not run_aws_cli_command("s3 ls {}", logs_url):
            logger.info(f"No logs folder found at {logs_url}")
            return
        logger.info(f"Deleting logs folder {logs_url}")
        if run_aws_cli_command("s3 rm {} --recursive --quiet", logs_url) is None:
            logger.warning(f"Failed to delete logs folder {logs_url}")
        return

    repo_dir = '{}/{}'.format(archive_path.rstrip('/'), repo)
    logger.info(f"Purging restore progress from {repo_dir}")
    cmd = f"rm -rf {repo_dir}/.restore"
    logger.info(f"Running: {cmd}")
    local(cmd)
    logger.info(f"Deleting logs directory from {repo_dir}")
    cmd = f"rm -rf {repo_dir}/logs"
    logger.info(f"Running: {cmd}")
    local(cmd)


def cbrestorewrapper(master_node: str, cluster_spec: ClusterSpec):
    cmd = (
        f"./cbrestorewrapper {cluster_spec.backup} http://{master_node}:8091 "
        f"-u {cluster_spec.rest_credentials[0]} -p {cluster_spec.rest_credentials[1]}"
    )
    logger.info(f"Running: {cmd}")
    with lcd('./opt/couchbase/bin'):
        local(cmd)


def cbbackupmgr_restore(
    master_node: str,
    cluster_spec: ClusterSpec,
    threads: int,
    include_data: str,
    archive: str = "",
    repo: str = "default",
    map_data: Optional[str] = None,
    use_tls: bool = False,
    encrypted: bool = False,
    passphrase: str = "couchbase",
    disable_hlv: bool = False,
    disable_analytics: bool = False,
    env_vars: dict[str, str] = {},
    force_update: bool = True,
    auto_select_threads: bool = False,
    km_key_url: Optional[str] = None,
    km_region: Optional[str] = None,
) -> str:
    flags = filter(
        None,
        [
            "--force-updates" if force_update else None,
            f"--archive {archive or cluster_spec.backup}",
            f"--repo {repo}",
            f"--include-data {include_data}" if include_data else None,
            "--auto-select-threads" if auto_select_threads else f"--threads {threads}",
            f"--cluster http{'s' if use_tls else ''}://{master_node}",
            "--cacert root.pem" if use_tls else None,
            f"--map-data {map_data}" if map_data else None,
            f"--passphrase '{passphrase}'" if encrypted else None,
            *_kms_flags(km_key_url, km_region),
            "--disable-hlv" if disable_hlv else None,
            "--disable-analytics --disable-cluster-analytics" if disable_analytics else None,
            "--no-progress-bar",
        ],
    )
    cmd = f"./opt/couchbase/bin/cbbackupmgr restore {' '.join(flags)}"

    logger.info(f"Running: {cmd}\nEnv: {pretty_dict(env_vars)}")
    stdout, _, _ = run_local_shell_command(
        cmd, env=_tool_env(cluster_spec, env_vars), raise_error=True
    )
    return stdout


def cbcontbk_restore(
    master_node: str,
    cluster_spec: ClusterSpec,
    threads: int,
    include_data: str,
    location: str,
    tmp_dir: str,
    target_time: str,
    archive: str = "",
    repo: str = "default",
    map_data: Optional[str] = None,
    use_tls: bool = False,
    start: Optional[str] = None,
    end: Optional[str] = None,
    km_key_url: Optional[str] = None,
    km_region: Optional[str] = None,
    force_updates: bool = False,
) -> str:
    """Replay the continuous backup up to `target_time` and return the tool's output.

    Giving a base backup `start` selects `restore-continuous`, which replays on top of that
    snapshot. Without it the plain `restore` subcommand runs.
    """
    username, password = cluster_spec.rest_credentials
    if start:
        if use_tls:
            raise RuntimeError("restore-continuous does not support use_tls")
        subcommand = "restore-continuous"
        flags = [
            f"-a {archive or cluster_spec.backup}",
            f"-r {repo}",
            f"-l {location}",
            f"-d {tmp_dir}",
            f"-c {master_node}",
            f"-u {username}",
            f"-p '{password}'",
            f"-t {threads}",
            f"-T '{target_time}'",
            f"--start '{start}'",
            f"--end '{end or start}'",
            f"--include-data {include_data}" if include_data else None,
            f"--map-data {map_data}" if map_data else None,
            *_kms_flags(km_key_url, km_region),
            "--force-updates" if force_updates else None,
        ]
    else:
        subcommand = "restore"
        flags = [
            f"--archive {archive or cluster_spec.backup}",
            f"--repo {repo}",
            f"--include-data {include_data}" if include_data else None,
            f"--threads {threads}",
            f"--cluster http{'s' if use_tls else ''}://{master_node}",
            "--cacert root.pem" if use_tls else None,
            f"--username {username}",
            f"--password '{password}'",
            f"--map-data {map_data}" if map_data else None,
            f"--target {target_time}",
            f"--location {location}",
            f"--tmp-dir {tmp_dir}",
        ]

    cmd = f"./opt/couchbase/bin/cbcontbk {subcommand} {' '.join(filter(None, flags))}"

    logger.info(f"Running: {cmd.replace(password, '*****')}")
    # Run quietly: the failure log would otherwise carry the command line, password included
    stdout, stderr, returncode = run_local_shell_command(cmd, quiet=True)
    output = f"{stdout}{stderr}"
    if returncode:
        raise RuntimeError(f"cbcontbk {subcommand} failed with code {returncode}:\n{output}")
    return output


def cbbackupmgr_compact(cluster_spec: ClusterSpec, snapshots: list[str], threads: int):
    flags = [
        f"--archive {cluster_spec.backup}",
        "--repo default",
        f"--backup {snapshots[0]}",
        f"--threads {threads}" if threads else None,
    ]

    cmd = f"./opt/couchbase/bin/cbbackupmgr compact {' '.join(filter(None, flags))}"

    logger.info(f"Running: {cmd}")
    run_local_shell_command(cmd, raise_error=True)


def cbbackupmgr_list(cluster_spec: ClusterSpec, snapshots: list[str], bucket: Optional[str] = None):
    flags = [
        f"--archive {cluster_spec.backup}",
        "--repo default",
        f"--backup {snapshots[0]}",
        f"--bucket {bucket}" if bucket else None,
    ]

    cmd = f"./opt/couchbase/bin/cbbackupmgr list {' '.join(filter(None, flags))}"

    logger.info(f"Running: {cmd}")
    run_local_shell_command(cmd, raise_error=True)


def cbexport(
    master_node: str,
    cluster_spec: ClusterSpec,
    bucket: str,
    data_format: str,
    threads: int,
    collection_field: str,
    scope_field: str,
    key_field: Optional[str] = None,
    log_file: Optional[str] = None,
):
    export_path = os.path.join(cluster_spec.backup, 'data.json')

    cleanup(cluster_spec.backup)

    flags = [
        f"--format {data_format}",
        f"--output {export_path}",
        f"--cluster http://{master_node}",
        f"--bucket {bucket}",
        f"--username {cluster_spec.rest_credentials[0]}",
        f"--password '{cluster_spec.rest_credentials[1]}'",
        f"--threads {threads}" if threads else None,
        f"--include-key {key_field}" if key_field else None,
        f"--verbose --log-file {log_file}" if log_file else None,
    ]

    if collection_field and scope_field:
        flags += [
            f"--collection-field {collection_field}",
            f"--scope-field {scope_field}",
        ]

    cmd = f"./opt/couchbase/bin/cbexport json {' '.join(filter(None, flags))}"

    logger.info(f"Running: {cmd}")
    run_local_shell_command(cmd, raise_error=True)


def cbimport(
    master_node: str,
    cluster_spec: ClusterSpec,
    bucket: str,
    data_type: str,
    data_format: str,
    import_file: str,
    threads: int,
    scope_collection_exp: str,
    field_separator: Optional[str] = None,
    limit_rows: Optional[int] = None,
    skip_rows: Optional[int] = None,
    infer_types: Optional[int] = None,
    omit_empty: Optional[int] = None,
    errors_log: Optional[str] = None,
    generate_key: str = '"#MONO_INCR#"',
    log_file: Optional[str] = None,
    is_sample_format: bool = False,
    use_tls: bool = False,
):
    flags = [
        f"--format {data_format}" if data_type == "json" else None,
        f"--dataset {import_file}",
        f"--cluster http{'s' if use_tls else ''}://{master_node}",
        "--cacert root.pem" if use_tls else None,
        f"--bucket {bucket}",
        f"--username {cluster_spec.rest_credentials[0]}",
        f"--password '{cluster_spec.rest_credentials[1]}'",
        f"--generate-key {generate_key}" if not is_sample_format else None,
        f"--threads {threads}" if threads else None,
        f"--field-separator {field_separator}" if field_separator else None,
        f"--limit-rows {limit_rows}" if limit_rows else None,
        f"--skip-rows {skip_rows}" if skip_rows else None,
        "--infer-types" if infer_types else None,
        "--omit-empty" if omit_empty else None,
        f"--errors-log {errors_log}" if errors_log else None,
        f"--verbose --log-file {log_file}" if log_file else None,
    ]

    if scope_collection_exp:
        flags.append(f"--scope-collection-exp {scope_collection_exp}")

    args = f"{data_type} {' '.join(filter(None, flags))}"
    run_couchbase_tool_command("cbimport", args, raise_error=True)


def run_cbc_pillowfight(
    host: str,
    bucket: str,
    password: str,
    username: str,
    num_items: int,
    num_threads: int,
    num_cycles: int,
    size: int,
    batch_size: int,
    writes: int,
    persist_to: int,
    replicate_to: int,
    connstr_params: dict,
    durability: int,
    doc_gen: str = "binary",
    ssl_mode: str = "none",
    populate: bool = False,
    time: int = 0,
    collections: Optional[dict] = None,
    custom_pillowfight: bool = False,
    start_at: int = 0,
    rate_limit: int = 0,
    random_body: int = 0,
    random_seed: Optional[int] = None,
):
    """Run cbc-pillowfight against one bucket.

    `start_at`: first key, i.e. keys are [start_at, start_at + num_items).
    `rate_limit`: approximate ops/sec cap for the whole process (not per thread, as --help says).
    `random_body`: times to pass --random-body (1: alphanumeric, 2: printable); otherwise bodies
    are a single repeated character, which compresses away.
    `random_seed`: if set, each thread gets its own random key sequence; otherwise all threads
    and processes walk the same one.
    """
    executable = "cbc-pillowfight"
    if custom_pillowfight:
        executable = f"/tmp/libcouchbase_custom/libcouchbase/build/bin/{executable}"

    cmd_args = [
        executable,
        "--password",
        password,
        "--batch-size",
        batch_size,
        "--num-items",
        num_items,
        "--num-threads",
        num_threads,
        "--min-size",
        size,
        "--max-size",
        size,
        "--persist-to",
        persist_to,
        "--replicate-to",
        replicate_to,
    ]

    if collections:
        for scope, collections in collections[bucket].items():
            for collection, options in collections.items():
                if populate and options["load"] == 1 or not populate and options["access"] == 1:
                    cmd_args += ["--collection", f"{scope}.{collection}"]

    if doc_gen == "json":
        cmd_args += ["--json"]
    elif doc_gen == "json_snappy":
        cmd_args += ["--json", "--compress", "--compress"]

    params = urllib.parse.urlencode(connstr_params)
    if ssl_mode in ["data", "n2n", "capella"]:
        cmd_args += [
            "--spec",
            f"couchbases://{host}/{bucket}?ssl=no_verify&{params}",
            "-u",
            username,
        ]
    else:
        cmd_args += ["--spec", f"couchbase://{host}/{bucket}?{params}"]

    if populate:
        cmd_args += ["--populate-only"]
    else:
        cmd_args += ["--set-pct", writes, "--num-cycles", num_cycles, "--no-population"]

    if start_at:
        cmd_args += ["--start-at", start_at]

    if rate_limit:
        cmd_args += ["--rate-limit", rate_limit]

    cmd_args += ["--random-body"] * random_body

    if random_seed is not None:
        cmd_args += ["--rand-space-per-thread", "--random-seed", random_seed]

    if durability:
        durability_options = {
            1: "majority",
            2: "majority_and_persist_to_active",
            3: "persist_to_majority",
        }
        cmd_args += ["--durability", durability_options[durability]]

    if time > 0:
        # We hit temporary failures when using SIGINT (Ctrl+C) to exit pillowfight gracefully.
        # So we revert to handling timeout manually.
        cmd_args = ["timeout", time] + cmd_args

    cmd_args = list(map(str, cmd_args))
    logger.info(f"Running: {shlex.join(cmd_args)}")
    _, stderr, return_code = run_local_shell_command(cmd_args, quiet=True)

    if return_code != 0:
        if time > 0 and return_code == 124:
            # When using `timeout` command, exit code 124 is returned on timeout.
            return

        logger.interrupt(f"Pillowfight failed with exit code {return_code}. stderr:\n{stderr}")


def run_dcptest(host: str, username: str, password: str, bucket: str,
                num_items: int, num_connections: int):
    cmd = './dcptest ' \
        '-kvaddrs {host}:11210 ' \
        '-buckets {bucket} ' \
        '-nummessages {num_items} ' \
        '-numconnections {num_connections} ' \
        '-outputfile dcpstatsfile ' \
        '{host}:8091 > dcptest.log 2>&1'

    cmd = cmd.format(host=host,
                     bucket=bucket,
                     num_items=num_items,
                     num_connections=num_connections)

    cbauth = f"http://{username}:{password}@{host}:8091"

    logger.info(f"Running: {cmd}")

    with shell_env(CBAUTH_REVRPC_URL=cbauth):
        local(cmd)


def run_kvgen(hostname: str, num_docs: int, prefix: str):
    cmd = f"./kvgen -hostname {hostname} -docs {num_docs} -prefix {prefix}"
    logger.info(f"Running: {cmd}")
    with shell_env(GOGC='300'):
        local(cmd)


def build_ycsb(ycsb_client: str):
    cmd = f"pyenv local 2.7.18 && bin/ycsb build {ycsb_client}"

    logger.info(f"Running: {cmd}")
    with lcd('YCSB'):
        with settings(hide("output", "warnings"), warn_only=True):
            result = local(cmd, capture=True)
        if result.return_code == 0:
            return

        logger.warning(
            "bin/ycsb build is not supported in this branch; falling back to direct Maven build"
        )
        mvn_cmd = f"mvn -pl ./{ycsb_client} -am package -DskipTests"
        logger.info(f"Running: {mvn_cmd}")
        run_local_shell_command(mvn_cmd, env=YCSB_ENV)


def run_ycsb(
    host: str,
    bucket: str,
    password: str,
    action: str,
    ycsb_client: str,
    workload: str,
    items: int,
    workers: int,
    target: int,
    epoll: str,
    boost: int,
    persist_to: int,
    replicate_to: int,
    num_atrs: int,
    documentsintransaction: int,
    transactionreadproportion: str,
    transactionupdateproportion: str,
    transactioninsertproportion: str,
    requestdistribution: str,
    ssl_keystore_file: str = "",
    ssl_keystore_password: str = "",
    ssl_mode: str = "none",
    certificate_file: str = "",
    soe_params: Optional[dict] = None,
    ops: Optional[int] = None,
    execution_time: Optional[int] = None,
    timeseries: int = 0,
    transactionsenabled: int = 0,
    instance: int = 0,
    fieldlength: int = 1024,
    fieldcount: int = 10,
    durability: Optional[int] = None,
    kv_endpoints: int = 1,
    enable_mutation_token: Optional[str] = None,
    retry_strategy: str = "default",
    retry_lower: int = 1,
    retry_upper: int = 500,
    retry_factor: int = 2,
    range_scan_sampling: Optional[bool] = None,
    ordered: Optional[bool] = None,
    prefix_scan: Optional[bool] = None,
    ycsb_jvm_args: Optional[str] = None,
    collections_map: Optional[dict] = None,
    out_of_order: int = 0,
    phase_params: Optional[dict] = None,
    insert_test_params: Optional[dict] = None,
    measurement_type: Optional[str] = None,
    histogram_buckets: Optional[int] = None,
    histogram_bucket_size: Optional[int] = None,
    verbose_histogram: Optional[str] = None,
    aggregate_minoccurrences: int = 100,
    typedfields: str = "true",
    nesteddata: str = "true",
):
    parameters = [
        "writeallfields=true",
        f"target={target}",
        f"fieldlength={fieldlength}",
        f"fieldcount={fieldcount}",
        f"requestdistribution={requestdistribution}",
        f"couchbase.host={host}",
        f"couchbase.bucket={bucket}",
        "couchbase.upsert=true",
        f"couchbase.epoll={epoll}",
        f"couchbase.boost={boost}",
        f"couchbase.kvEndpoints={kv_endpoints}",
        f"couchbase.sslMode={ssl_mode}",
        f"couchbase.certKeystoreFile=../{ssl_keystore_file}",
        f"couchbase.certKeystorePassword={ssl_keystore_password}",
        f"couchbase.certificateFile=../{certificate_file}",
        f"couchbase.password={password}",
        f"exportfile=ycsb_{action}_{instance}_{bucket}.log",
        f"couchbase.retryStrategy={retry_strategy}",
        f"couchbase.retryLower={retry_lower}",
        f"couchbase.retryUpper={retry_upper}",
        f"couchbase.retryFactor={retry_factor}",
        f"couchbase.rangeScanSampling={range_scan_sampling}",
        f"couchbase.prefixScan={prefix_scan}",
        f"couchbase.ordered={ordered}",
    ]

    if durability is None:
        parameters += [f"couchbase.persistTo={persist_to}", f"couchbase.replicateTo={replicate_to}"]
    else:
        parameters += [f"couchbase.durability={durability}"]

    if enable_mutation_token is not None:
        parameters += [f"couchbase.enableMutationToken={enable_mutation_token}"]

    if ops is not None:
        parameters += [f"operationcount={ops}"]
    if execution_time is not None:
        parameters += [f"maxexecutiontime={execution_time}"]
    if timeseries:
        parameters += ["measurementtype=timeseries"]

    if transactionsenabled:
        parameters += [
            "couchbase.transactionsEnabled=true",
            f"couchbase.atrs={num_atrs}",
            f"documentsintransaction={documentsintransaction}",
            f"transactionreadproportion={transactionreadproportion}",
            f"transactionupdateproportion={transactionupdateproportion}",
            f"transactioninsertproportion={transactioninsertproportion}",
        ]

    if ycsb_jvm_args is not None:
        parameters += [f"jvm-args='{ycsb_jvm_args}'"]

    if soe_params is None:
        if phase_params:
            parameters += [
                f"totalrecordcount={items}",
                f"recordcount={phase_params['inserts_per_workerinstance']}",
                f"insertstart={phase_params['insertstart']}",
            ]
        elif insert_test_params:
            parameters += [
                f"recordcount={insert_test_params['recordcount']}",
                f"insertstart={insert_test_params['insertstart']}",
            ]
        else:
            parameters += [f"recordcount={items}"]
    else:
        parameters += [
            f"totalrecordcount={items}",
            f"recordcount={soe_params['recorded_load_cache_size']}",
            f"insertstart={soe_params['insertstart']}",
        ]

    if out_of_order:
        parameters += ["couchbase.outOfOrderExecution=true"]

    if measurement_type:
        parameters += [f"measurementtype={measurement_type}"]

    if histogram_buckets:
        parameters += [f"histogram.buckets={histogram_buckets}"]

    if histogram_bucket_size:
        parameters += [f"histogram.bucket.size={histogram_bucket_size}"]

    if verbose_histogram:
        parameters += [f"measurement.histogram.verbose={'true' if verbose_histogram else 'false'}"]

    parameters += [
        f"aggregate.minoccurrences={aggregate_minoccurrences}",
        f"typedfields={typedfields}",
        f"nesteddata={nesteddata}",
    ]

    if collections_map:
        target_scopes = set()
        target_collections = set()

        for scope, collections in collections_map[bucket].items():
            for collection, options in collections.items():
                if options["load"] == 1 and options["access"] == 1:
                    target_scopes.add(scope)
                    target_collections.add(collection)

        parameters += [
            f"recordspercollection={items // len(target_collections)}",
            f"collectioncount={len(target_collections)}",
            f"scopecount={len(target_scopes)}",
            f"collectionsparam={','.join(target_collections)}",
            f"scopesparam={','.join(target_scopes)}",
        ]

    cwd = "YCSB"
    max_arg_strlen = get_max_arg_strlen()
    if too_long_params := [arg for arg in parameters if len(arg) > max_arg_strlen]:
        parameters = [arg for arg in parameters if arg not in too_long_params]
        logger.info(f"Some parameters are too long to provide via CLI: {too_long_params}")
        custom_workload = f"{workload}_custom_{uuid4().hex[:6]}"
        logger.info(
            f"Copying {workload} file to {custom_workload} and inserting long parameters there."
        )
        inject_params_into_ycsb_workload_file(
            f"{cwd}/{workload}", f"{cwd}/{custom_workload}", too_long_params
        )
        workload = custom_workload

    cmd_args = ["bin/ycsb", action, ycsb_client, "-threads", workers, "-P", workload] + [
        arg for param in parameters for arg in ["-p", param]
    ]
    cmd_args = list(map(str, cmd_args))

    logger.info(f"Running: {shlex.join(cmd_args)}")
    run_local_shell_command("pyenv local 2.7.18", quiet=True, cwd=cwd)
    with open(f"{cwd}/ycsb_{action}_{instance}_{bucket}_stderr.log", "w") as stderr_file:
        run_local_shell_command(cmd_args, quiet=True, cwd=cwd, stderr=stderr_file, env=YCSB_ENV)


def run_mongo_ycsb(
    hosts: list[str],
    database: str,
    action: str,
    workload: str,
    items: int,
    workers: int,
    target: int,
    port: int = 27017,
    instance: int = 0,
    username: Optional[str] = None,
    password: Optional[str] = None,
    replica_set_name: Optional[str] = None,
    ycsb_client: str = "mongodb",
    write_concern: str = "majority",
    batch_size: int = 1,
    requestdistribution: str = "zipfian",
    fieldlength: int = 1024,
    fieldcount: int = 10,
    upsert: bool = False,
    write_all_fields: bool = True,
    journal_ack: bool = True,
    read_preference: Optional[str] = None,
    read_concern: Optional[str] = None,
    max_pool_size: Optional[int] = None,
    ops: Optional[int] = None,
    execution_time: Optional[int] = None,
    timeseries: int = 0,
    phase_params: Optional[dict] = None,
    insert_test_params: Optional[dict] = None,
    soe_params: Optional[dict] = None,
    ycsb_jvm_args: Optional[str] = None,
    measurement_type: Optional[str] = None,
    histogram_buckets: Optional[int] = None,
    histogram_bucket_size: Optional[int] = None,
    verbose_histogram: bool = False,
    ycsb_status_output: bool = True,
    aggregate_minoccurrences: int = 100,
    typedfields: str = "true",
    nesteddata: str = "true",
):
    seeds = ",".join(f"{h}:{port}" for h in hosts)

    cred = ""
    if username and password:
        cred = (
            f"{urllib.parse.quote(username, safe='')}:"
            f"{urllib.parse.quote(password, safe='')}@"
        )

    uri_params = [f"w={write_concern}"]
    if replica_set_name:
        uri_params.append(f"replicaSet={replica_set_name}")
    if not journal_ack:
        uri_params.append("journal=false")
    if read_preference:
        uri_params.append(f"readPreference={read_preference}")
    if read_concern:
        uri_params.append(f"readConcernLevel={read_concern}")
    if max_pool_size:
        uri_params.append(f"maxPoolSize={max_pool_size}")
    mongo_url = f"mongodb://{cred}{seeds}/{database}?" + "&".join(uri_params)

    parameters = [
        f"target={target}",
        f"fieldlength={fieldlength}",
        f"fieldcount={fieldcount}",
        f"requestdistribution={requestdistribution}",
        f"writeallfields={str(write_all_fields).lower()}",
        f"mongodb.url={mongo_url}",
        f"mongodb.database={database}",
        f"mongodb.batchsize={batch_size}",
        f"mongodb.writeConcern={write_concern}",
        f"mongodb.upsert={str(upsert).lower()}",
        f"exportfile=ycsb_{action}_{instance}_{database}.log",
    ]

    if ops is not None:
        parameters += [f"operationcount={ops}"]
    if execution_time is not None:
        parameters += [f"maxexecutiontime={execution_time}"]
    if ycsb_jvm_args is not None:
        parameters += [f"jvm-args='{ycsb_jvm_args}'"]

    if timeseries:
        parameters += ["measurementtype=timeseries"]
    elif measurement_type:
        parameters += [f"measurementtype={measurement_type}"]
    if histogram_buckets:
        parameters += [f"histogram.buckets={histogram_buckets}"]
    if histogram_bucket_size:
        parameters += [f"histogram.bucket.size={histogram_bucket_size}"]
    if verbose_histogram:
        parameters += ["measurement.histogram.verbose=true"]

    parameters += [
        f"aggregate.minoccurrences={aggregate_minoccurrences}",
        f"typedfields={typedfields}",
        f"nesteddata={nesteddata}",
    ]

    if soe_params:
        parameters += [
            f"totalrecordcount={items}",
            f"recordcount={soe_params['recorded_load_cache_size']}",
            f"insertstart={soe_params['insertstart']}",
        ]
    elif phase_params:
        parameters += [
            f"totalrecordcount={items}",
            f"recordcount={phase_params['inserts_per_workerinstance']}",
            f"insertstart={phase_params['insertstart']}",
        ]
    elif insert_test_params:
        parameters += [
            f"recordcount={insert_test_params['recordcount']}",
            f"insertstart={insert_test_params['insertstart']}",
        ]
    else:
        parameters += [f"recordcount={items}"]

    cwd = "YCSB"
    max_arg_strlen = get_max_arg_strlen()
    if too_long_params := [arg for arg in parameters if len(arg) > max_arg_strlen]:
        parameters = [arg for arg in parameters if arg not in too_long_params]
        logger.info(f"Some parameters are too long to provide via CLI: {too_long_params}")
        custom_workload = f"{workload}_custom_{uuid4().hex[:6]}"
        logger.info(
            f"Copying {workload} file to {custom_workload} and inserting long parameters there."
        )
        inject_params_into_ycsb_workload_file(
            f"{cwd}/{workload}", f"{cwd}/{custom_workload}", too_long_params
        )
        workload = custom_workload

    cmd_args = ["bin/ycsb", action, ycsb_client]
    if ycsb_status_output:
        cmd_args.append("-s")
    cmd_args += ["-threads", workers, "-P", workload] + [
        arg for param in parameters for arg in ["-p", param]
    ]
    cmd_args = list(map(str, cmd_args))

    logger.info(f"Running: {shlex.join(cmd_args)}")
    run_local_shell_command("pyenv local 2.7.18", quiet=True, cwd=cwd)
    with open(f"{cwd}/ycsb_{action}_{instance}_{database}_stderr.log", "w") as stderr_file:
        run_local_shell_command(cmd_args, quiet=True, cwd=cwd, stderr=stderr_file, env=YCSB_ENV)


def inject_params_into_ycsb_workload_file(
    source_filename: str, target_filename: str, params: list[str]
):
    with open(source_filename, "r") as f:
        lines = f.readlines()
        for i, line in enumerate(lines):
            for param in params:
                if line.startswith(param.split("=", 1)[0]):
                    lines[i] = param + "\n"
                    params.remove(param)
                    break
        lines.extend(param + "\n" for param in params)

    with open(target_filename, "w") as f:
        f.writelines(lines)


def run_tpcds_loader(host: str,
                     bucket: str,
                     password: str,
                     partitions: int,
                     instance: int,
                     scale_factor: int):

    cmd = "java -jar tpcds.jar" \
          " partitions={partitions}" \
          " partition={partition}" \
          " scalefactor={scalefactor}" \
          " hostname={host}" \
          " bucketname={bucket}" \
          " username={user}" \
          " password={password}"

    cmd = cmd.format(
        partitions=partitions,
        partition=instance+1,
        scalefactor=scale_factor,
        host=host,
        bucket=bucket,
        user="Administrator",
        password=password)

    with lcd("cbas-perf-support"), lcd("tpcds-couchbase-loader"), lcd("target"):
        local(cmd)


def run_custom_cmd(path: str, binary: str, params: str):
    logger.info(f"Executing command {binary} {params}")
    cmd = f"{binary} {params}"
    with lcd(path):
        local(cmd)


def clear_jts_logs(jts_home: str):
    """Remove previously generated JTS logs.

    Ensure subsequent runs are measured in isolation.
    """
    logs_dir = f"{jts_home}/logs"
    if os.path.exists(logs_dir):
        local(f"rm -rf {logs_dir}/*")


def get_jts_logs(jts_home: str, local_dir: str):
    logger.info("Collecting remote JTS logs")
    source_dir = f"{jts_home}/logs"
    for file in glob(f"{source_dir}"):
        local(f"cp -r {file} {local_dir}/")


def run_cmd(path, command, parameters, output_file):
    cmd = f"{command} {parameters} 2>{output_file}"
    logger.info(f"Running : {cmd}")
    with lcd(path):
        local(cmd)


def restart_memcached(mem_host: str = 'localhost', mem_limit: int = 10000, port: int = 8000):
    cmd1 = 'systemctl stop memcached'
    logger.info(f"Running: {cmd1}")
    with settings(warn_only=True):
        local(cmd1, capture=True)

    for counter in range(5):
        time.sleep(2)
        with settings(warn_only=True):
            result = local('pgrep memcached', capture=True)
        if result.return_code == 1:
            break
        else:
            logger.info('memcached still running')
    else:
        raise Exception('memcached was not killed properly')

    cmd2 = 'memcached -u root -m {mem_limit} -l {memhost} -p {port} -d'
    cmd2 = cmd2.format(mem_limit=mem_limit, port=port, memhost=mem_host)
    logger.info(f"Running: {cmd2}")
    local(cmd2, capture=True)

    for counter in range(5):
        try:
            time.sleep(2)
            mc = MemcachedClient(host=mem_host, port=port)
            mc.stats()
            mc.close()
            break
        except (OSError, EOFError, MemcachedError):
            logger.info("Can not connect to memcached")
    else:
        raise Exception('memcached did not start properly')

    logger.info('memcached restarted')


def run_cbindexperf(path_to_tool: str, node: str, rest_username: str,
                    rest_password: str, configfile: str,
                    run_in_background: bool = False,
                    collect_profile: bool = True,
                    is_ssl: bool = False,
                    gcpercent: int = None):
    logger.info('Initiating scan workload')
    if gcpercent:
        cmdstr = (
            f'{path_to_tool} -cluster {node}:8091 -auth="{rest_username}:{rest_password}" '
            f"-configfile {configfile} -resultfile result.json "
            f"-statsfile /root/statsfile -gcpercent {gcpercent}"
        )
    else:
        cmdstr = (
            f'{path_to_tool} -cluster {node}:8091 -auth="{rest_username}:{rest_password}" '
            f"-configfile {configfile} -resultfile result.json "
            "-statsfile /root/statsfile"
        )

    if collect_profile:
        cmdstr += " -cpuprofile cpuprofile.prof -memprofile memprofile.prof "
    if is_ssl:
        cmdstr += " -use_tls -cacert ./root.pem"
    if run_in_background:
        cmdstr += " &"
    logger.info(f"To be applied: {cmdstr}")
    ret = local(cmdstr)
    return ret.return_code


def run_cbindex(path_to_tool: str, options: str, index_nodes):
    batch_options = (
        "-auth=Administrator:password "
        f"-server {index_nodes[0]}:8091 "
        "-type batch_process "
        "-input /tmp/batch.txt "
        "-refresh_settings=true"
    )
    with open("/tmp/batch.txt", "w+") as bf:
        bf.write(options)
    logger.info('Running cbindex on the client')
    cmdstr = f"{path_to_tool} {batch_options}"
    logger.info(f"Running {cmdstr}")
    ret = local(cmdstr)
    return ret.return_code, ret.stderr


def kill_process(process: str):
    logger.info(f"Killing the following process: {process}")
    with quiet():
        local(f"killall -9 {process}")


def start_celery_worker(queue: str):
    with shell_env(PYTHONOPTIMIZE='1', PYTHONWARNINGS='ignore', C_FORCE_ROOT='1'):
        local(
            "WORKER_TYPE=local "
            "BROKER_URL=sqla+sqlite:///perfrunner.db "
            "nohup env/bin/celery -A perfrunner.helpers.worker worker "
            f"-l INFO -Q {queue} -f worker.log &"
        )


def _resolve_repo_url(url: str) -> str:
    """Resolve a repo URL, injecting credentials when the URL starts with '@'.

    '@https://github.com/org/repo.git' signals a private repo. Strip the
    '@', embed GITHUB_ACCESS_TOKEN, and return the authenticated URL.
    All other URLs are returned unchanged.
    """
    if not url.startswith("@"):
        return url
    url = url[1:]
    token = os.getenv("GITHUB_ACCESS_TOKEN")
    if not token:
        logger.warning("GITHUB_ACCESS_TOKEN not set; cloning private repo without credentials")
        return url
    if url.startswith("https://github.com/") and "@" not in url:
        url = url.replace("https://", f"https://{token}@", 1)
    return url


def _sanitize_repo_url(url: str) -> str:
    """Strip embedded credentials from a URL for safe logging."""
    if url.startswith("https://") and "@" in url:
        return "https://" + url.split("@", 1)[1]
    return url


def clone_git_repo(
    repo: str,
    branch: str,
    commit: Optional[str] = None,
    cherrypick: Optional[str] = None,
    keep_if_exists: bool = False,
    target_dir: Optional[str] = None,
):
    repo = _resolve_repo_url(repo)
    repo_name = target_dir or repo.split("/")[-1].split(".")[0]
    logger.info(f"checking if repo {repo_name} exists...")

    if os.path.exists(repo_name):
        if keep_if_exists:
            logger.info(f"repo {repo_name} exists...keeping local version...")
            return
        logger.info(f"repo {repo_name} exists...removing...")
        shutil.rmtree(repo_name, ignore_errors=True)

    logger.info(f"Cloning repository: {_sanitize_repo_url(repo)} branch: {branch}")
    clone_cmd = f"git clone -q -b {branch} --single-branch {repo}"
    if target_dir:
        clone_cmd += f" {target_dir}"
    local(clone_cmd)

    if commit:
        with lcd(repo_name):
            local(f"git checkout {commit}")

    if cherrypick:
        with lcd(repo_name):
            local(cherrypick)


def download_raw_github_file(
    file_path: str,
    owner: str = "couchbaselabs",
    repo: str = "perf-datasets",
    branch: str = "main",
    output_file: Optional[str] = None,
    ignore_if_exists: bool = True,
) -> str:
    dest_file = output_file if output_file else file_path.split("/")[-1]
    if os.path.exists(dest_file):
        if ignore_if_exists:
            logger.info(f"File {dest_file} already exists...skipping download...")
            return dest_file
        logger.info(f"File {dest_file} already exists. will overwrite...")
        os.remove(dest_file)

    github_token = os.getenv("GITHUB_ACCESS_TOKEN")
    auth_header = ""
    if github_token:
        # If Github token is provided, use it to authenticate the request.
        auth_header = f"--header 'Authorization: token {github_token}'"

    url = f"https://raw.githubusercontent.com/{owner}/{repo}/refs/heads/{branch}/{file_path}"
    run_local_shell_command(f"wget {auth_header} -O {dest_file} {url}", quiet=True)

    return dest_file


def check_if_remote_branch_exists(repo: str, branch: str) -> bool:
    """Return true if a specified branch exists in the specified repo."""
    repo = _resolve_repo_url(repo)
    logger.info(f"Checking if branch {branch} exists on {_sanitize_repo_url(repo)}")
    ret = local(f"git ls-remote -q --heads {repo} refs/heads/{branch}", capture=True)
    return f"refs/heads/{branch}" in ret.stdout


def init_tpcds_couchbase_loader(repo: str, branch: str):
    clone_git_repo(repo, branch)
    with lcd("cbas-perf-support"), lcd("tpcds-couchbase-loader"):
        local('mvn install')


def init_jts(repo: str, branch: str, jts_home: str):
    clone_git_repo(repo, branch)
    with lcd(jts_home):
        local('mvn install')


def generate_bigfun_data(user_docs: int):
    logger.info(f"Generating socialGen documents for {user_docs} users")
    with lcd('socialGen'):
        cmd = f"./scripts/initb.sh data 1 0 {user_docs} -f JSON -k STRING#%015d > socialGen.log"
        local('mvn clean package')
        local(cmd)


def run_loader(hostname: str, bucket: str, password: str, workers: int,
               table: str, path: str = 'socialGen/data/p1'):
    logger.info(f'Loading socialGen documents ("{table}" table)')
    cmd = (
        f"./loader -hostname {hostname} -bucket {bucket} -password {password} "
        f"-workers {workers} -table {table} -path {path} > loader.log"
    )
    local(cmd)


def load_bigfun_data(hostname: str, bucket: str, password: str, workers: int):
    for table in 'gbook_users', 'gbook_messages', 'chirp_messages':
        run_loader(hostname, bucket, password, workers, table)


def get_indexer_heap_profile(indexer: str, user: str, password: str) -> str:
    cmd = f"go tool pprof --text http://{user}:{password}@{indexer}:9102/debug/pprof/heap"
    logger.info(f"Running: {cmd}")
    for counter in range(10):
        time.sleep(2)
        with settings(warn_only=True):
            result = local(cmd, capture=True)
        if result.succeeded:
            break
        else:
            logger.info(f"Error: {result.stderr}")
    else:
        raise Exception(f"Command failed: {cmd}")
    return result


def govendor_fetch(path: str, revision: str, package: str):
    logger.info(f"Fetching: {path} with revision {revision} and package as {package}")
    local(f"govendor fetch {path}/{package}@{revision}")


def generate_ssl_keystore(root_certificate: str, keystore_file: str, storepass: str,
                          client_bundle: Optional[str] = None):
    """Build the keystore the clients use: the cluster CA, plus a client key entry if given."""
    logger.info('Generating SSL keystore')
    local(f"rm -f {keystore_file}")
    # Passed by environment rather than on the command line: local() logs the command it runs
    # to perfrunner.log, and the store password is test configuration.
    with shell_env(KEYSTORE_PASS=storepass):
        if client_bundle:
            local(f"keytool -importkeystore -srckeystore {client_bundle} -srcstoretype PKCS12 "
                  f"-srcstorepass:env KEYSTORE_PASS -destkeystore {keystore_file} "
                  f"-deststoretype JKS -deststorepass:env KEYSTORE_PASS -noprompt")
        local(f"keytool -importcert -file {root_certificate} -storepass:env KEYSTORE_PASS "
              f"-trustcacerts -noprompt -keystore {keystore_file} -alias couchbase")
        with quiet():
            listing = local(f"keytool -list -v -keystore {keystore_file} "
                            "-storepass:env KEYSTORE_PASS", capture=True)
    if listing.failed:
        logger.warning(f"Could not list {keystore_file}: {listing.stderr or listing}")
    else:
        logger.info(f"{keystore_file} contents:\n{summarise_keystore(listing)}")


def build_java_dcp_client():
    with lcd('java-dcp-client'):
        local('perf/build.sh')


def run_java_dcp_client(connection_string: str, messages: int,
                        config_file: str, instance: int = None, collections: list = None):

    cmd = f"perf/run.sh {connection_string} {messages} {config_file} "

    if collections:
        for collection in collections:
            cmd += collection+","
        cmd = cmd[:-1]
    if instance:
        cmd += f" > java_dcp_{instance!s}.log"
    else:
        cmd += ' > java_dcp.log'
    with lcd('java-dcp-client'):
        logger.info(f"Running: {cmd}")
        local(cmd)


def run_cbstats(
    command: str, server: str, port: int, username: str, password: str, bucket: Optional[str] = None
) -> tuple[str, int]:
    """Run cbstats on the given server, returning (stdout, returncode).

    If `bucket` not provided, then run cbstats with the -a flag (iterating over all buckets).
    """
    args = [
        f"{server}:{port}",
        f"-u {username}",
        f"-p {password}",
        f"-b {bucket}" if bucket else "-a",
        "-j",
        command,
    ]
    cmd = "./opt/couchbase/bin/cbstats {}".format(' '.join(args))
    stdout, _, returncode = run_local_shell_command(cmd)
    return stdout, returncode


def run_mcstat(
    server: str,
    port: int,
    command: Optional[str] = None,
    username: Optional[str] = None,
    password: Optional[str] = None,
    bucket: Optional[str] = None,
    tls: bool = False,
    quiet: bool = False,
) -> tuple[str, str, int]:
    """Run mcstat against the given server.

    This executes the mcstat binary from the extracted Couchbase tools directory
    (./opt/couchbase/bin/mcstat) and returns (stdout, stderr, returncode).

    If `bucket` not provided, then run mcstat with the -a flag (iterating over all buckets).
    """
    args = [
        f"-h {server}:{port}",
        f"-u {username}" if username else "",
        f"-P '{password}'" if password else "",
        "--tls --no-peer-verify" if tls else "",
        f"-b {bucket}" if bucket else "-a",
        "-j",
        command if command else "",
    ]
    cmd = f"./opt/couchbase/bin/mcstat {' '.join(filter(None, args))}"
    stdout, stderr, returncode = run_local_shell_command(cmd, quiet=quiet)
    return stdout, stderr, returncode


def run_mctimings(server: str, port: int, username: str, password: str,
                  bucket: str, operations: Optional[list[str]] = None,
                  tls: bool = False) -> tuple[str, int]:
    args = [
        f"-h {server}:{port}",
        f"-u {username}" if username else "",
        f"-P '{password}'" if password else "",
        "--tls --no-peer-verify" if tls else "",
        f"-b {bucket}" if bucket else "-a",
        "-v",
    ]
    if operations:
        args.extend(operations)
    cmd = f"./opt/couchbase/bin/mctimings {' '.join(filter(None, args))}"
    logger.info(f"Running: {cmd}")
    stdout, _, returncode = run_local_shell_command(cmd)
    logger.info(f"mctimings output:\n{stdout}")
    return stdout, returncode


def read_aws_credential(credential_path: str, delete_file: bool = True) -> str:
    logger.info("Reading AWS credential")
    cmd = f'cat {credential_path}/aws_credential'
    credential = local(cmd, capture=True)
    if delete_file:
        cmd = f'rm {credential_path}/aws_credential'
        local(cmd)
    return credential


def get_aws_credential(credential_path: str, delete_file: bool = True):
    logger.info("Reading AWS credential")
    with open(f"{credential_path}/aws_credential") as f:
        lines = f.read().splitlines()
    aws_access_key_id = ''
    aws_secret_access_key = ''
    for line in lines:
        if "aws_access_key_id" in line:
            aws_access_key_id = line.replace(" ", "").split("=")[-1]
        if 'aws_secret_access_key' in line:
            aws_secret_access_key = line.replace(" ", "").split("=")[-1]

    if delete_file:
        cmd = f"rm {credential_path}/aws_credential"
        local(cmd)

    if aws_access_key_id and aws_secret_access_key:
        return aws_access_key_id, aws_secret_access_key
    else:
        raise Exception('cannot get aws credential')


def cbepctl(master_node: str, cluster_spec: ClusterSpec, bucket: str,
            option: str, value: int):
    flags = [
        f"{master_node}:11209",
        f"-u {cluster_spec.rest_credentials[0]}",
        f"-p {cluster_spec.rest_credentials[1]}",
        f"-b {bucket}",
        f"set flush_param {option} {value}",
    ]

    cmd = './opt/couchbase/bin/cbepctl {}'.format(
        ' '.join(flags))

    logger.info(f"Running: {cmd}")
    local(cmd)


def download_pytppc(repo: str, branch: str):
    cmd = f"git clone -q -b {branch} {repo}"
    local(cmd)


def download_all_s3_logs(path_name: str, file_name: str):
    logger.info(f"Downloading {file_name}")
    # <organization name>/<date as YYYY-MM-DD>/<logfile>
    cmd = f"aws s3 cp {path_name} {file_name}"
    local(cmd)

def pytpcc_create_collections(collection_config: str, master_node:  str):

    cmd = 'cp py-tpcc/pytpcc/constants.py.collections py-tpcc/pytpcc/constants.py'
    logger.info(f"Copied constants.py.collections {cmd}")

    local(cmd)
    cmd = f"./py-tpcc/pytpcc/util/{collection_config} {master_node}"

    logger.info(f"Creating Collections : {cmd}")
    local(cmd)


def pytpcc_create_indexes(master_node: str, run_sql_shell: str, cbrindex_sql: str,
                          port: str, index_replica: int):

    cmd = (
        f"./py-tpcc/pytpcc/util/{run_sql_shell} {master_node}:{port} {index_replica} "
        f"< ./py-tpcc/pytpcc/util/{cbrindex_sql} "
    )

    logger.info(f"Creating pytpcc Indexes : {cmd}")

    local(cmd)


def pytpcc_create_functions(master_node: str, run_function_shell: str, cbrfunction_sql: str,
                            port: str, index_replica: int):

    cmd = (
        f"./py-tpcc/pytpcc/util/{run_function_shell} {master_node}:{port} {index_replica} "
        f"< ./py-tpcc/pytpcc/util/{cbrfunction_sql} "
    )

    logger.info(f"Creating pytpcc Functions : {cmd}")

    local(cmd)


def pytpcc_load_data(
    warehouses: int,
    client_threads: int,
    master_node: str,
    port: str,
    cluster_spec: ClusterSpec,
    multi_query_node: bool,
    driver: str,
    nodes: list,
):
    flags = [
        "--no-execute",
        f"--warehouses {warehouses}",
        f"--clients {client_threads}",
        f"--userid {cluster_spec.rest_credentials[0]}",
        f"--password='{cluster_spec.rest_credentials[1]}'",
        f"--query-url {master_node}:{port}",
    ]

    if multi_query_node:
        multi_query_url = ",".join(f"{node}:{port}" for node in [master_node] + nodes[1:])
        flags.append(f"--multi-query-url {multi_query_url}")

    cmd = f"../../env/bin/python3 ./tpcc.py {driver} {' '.join(flags)}"

    logger.info(f"Loading Docs: {cmd}")

    with lcd("py-tpcc/pytpcc/"):
        for line in local(cmd, capture=True).split('\n'):
            print(line)


def pytpcc_run_task(
    warehouses: int,
    duration: int,
    client_threads: int,
    driver: str,
    master_node: str,
    multi_query_node: bool,
    cluster_spec: ClusterSpec,
    port: str,
    nodes: list,
    durability_level: str,
    scan_consistency: str,
    txtimeout: str,
):
    flags = [
        "--no-load",
        f"--warehouses {warehouses}",
        f"--duration {duration}",
        f"--clients {client_threads}",
        f"--userid {cluster_spec.rest_credentials[0]}",
        f"--password='{cluster_spec.rest_credentials[1]}'",
        f"--durability_level {durability_level}",
        f"--scan_consistency {scan_consistency}",
        f"--txtimeout {txtimeout}",
        f"--query-url {master_node}:{port}",
    ]

    if multi_query_node:
        multi_query_url = ",".join(f"{node}:{port}" for node in [master_node] + nodes[1:])
        flags.append(f"--multi-query-url {multi_query_url}")

    cmd = f"../../env/bin/python3 ./tpcc.py {driver} {' '.join(flags)} > pytpcc_run_result.log"

    logger.info(f"Running: {cmd}")

    with lcd("py-tpcc/pytpcc/"):
        for line in local(cmd, capture=True).split("\n"):
            print(line)


def copy_pytpcc_run_output():
    cmd = 'cp py-tpcc/pytpcc/pytpcc_run_result.log .'
    local(cmd)


def ch2_run_task(
    conn_settings: CH2ConnectionSettings,
    task_settings: CH2,
    driver: str = "nestcollections",
    log_file: Optional[str] = None,
):
    cwd = os.getcwd()
    if log_file is None:
        log_file = f"{task_settings.schema.value}_mixed"

    conn_settings_str = conn_settings.cli_args_str_run(
        task_settings.tclients, task_settings.aclients, task_settings.fclients
    )

    cmd = (
        f"{cwd}/env/bin/python3 ./tpcc.py {driver} {conn_settings_str} "
        f"{task_settings.cli_args_str_run()} > {cwd}/{log_file}.log"
    )

    with lcd(task_settings.executable_dir):
        logger.info(f"Running: {cmd}")
        local(cmd)


def ch2_load_task(
    conn_settings: CH2ConnectionSettings,
    task_settings: CH2,
    driver: str = "nestcollections",
    log_file: Optional[str] = None,
):
    cwd = os.getcwd()
    if log_file is None:
        log_file = f"{task_settings.schema.value}_load"

    if task_settings.load_mode == "qrysvc-load":
        output_dest = "/dev/null 2>&1"
    else:
        output_dest = f"{cwd}/{log_file}.log"

    cmd = (
        f"{cwd}/env/bin/python3 ./tpcc.py {driver} "
        f"{conn_settings.cli_args_str_load(task_settings.load_mode)} "
        f"{task_settings.cli_args_str_load()} > {output_dest}"
    )

    with lcd(task_settings.executable_dir):
        logger.info(f"Running: {cmd}")
        local(cmd)


def ch3_create_fts_index(cluster_spec: ClusterSpec, fts_node: str):

    cmd = (
        f"sh -x ./cbcrftsindexcollection.sh {fts_node} "
        f"{cluster_spec.rest_credentials[0]}:{cluster_spec.rest_credentials[1]}"
    )

    with lcd('ch3/ch3driver/pytpcc/util'):
        logger.info(f"Running: {cmd}")
        local(cmd)


def get_sg_logs(host: str, ssh_user: str, ssh_pass: str):
    local(f"sshpass -p {ssh_pass} scp {ssh_user}@{host}:/home/sync_gateway/*logs.tar.gz ./")


def get_sg_logs_new(host: str, ssh_user: str, ssh_pass: str):
    local(
        f"sshpass -p {ssh_pass} scp {ssh_user}@{host}:/var/tmp/sglogs/syncgateway_logs.tar.gz "
        f"./{host}_syncgateway_logs.tar.gz"
    )


def get_sg_console(host: str, ssh_user: str, ssh_pass: str):
    with settings(warn_only=True):
        local(
            f"sshpass -p {ssh_pass} scp {ssh_user}@{host}:/var/tmp/sg_console* ./{host}_sg_console*"
        )


def get_troublemaker_logs(host: str, ssh_user: str, ssh_pass: str):
    local(f"sshpass -p {ssh_pass} scp {ssh_user}@{host}:/root/troublemaker.log ./")


def get_default_troublemaker_logs(host: str, ssh_user: str, ssh_pass: str):
    local(f"sshpass -p {ssh_pass} scp {ssh_user}@{host}:/tmp/Logs/troublemaker-log.txt ./")


def rename_troublemaker_logs(from_host: str):
    local(f"cp ./troublemaker.log ./{from_host}_troublemaker.log")
    local('rm ./troublemaker.log')


def run_blackholepuller(host: str, clients: int, timeout: int, subprotocolVersion: int,
                        stderr_file_name: str, log_file_name: str):
    local(f'./blackholePuller -url http://sg-user-0:password@{host}:4984/db-1 -clients {clients}'
          f' -timeout {timeout}s -subprotocolVersion {subprotocolVersion}'
          f' 2>{stderr_file_name}.log 1>{log_file_name}.json')


def run_blackholepuller_adv(url_str: str, clients: int, timeout: int, subprotocolVersion: int,
                            stderr_file_name: str, log_file_name: str):
    local(f'./blackholePuller -url {url_str} -clients {clients}'
          f' -timeout {timeout}s -subprotocolVersion {subprotocolVersion}'
          f' 2>{stderr_file_name}.log 1>{log_file_name}.json')


def run_blackholepuller_users(host: str, clients: int, timeout: int, subprotocolVersion: int,
                              users_file_name: str, stderr_file_name: str, log_file_name: str):
    local(f'./blackholePuller -url http://sg-user-0:password@{host}:4984/db-1 -clients {clients}'
          f' -timeout {timeout}s -userPasswordFilepath {users_file_name}'
          f' -subprotocolVersion {subprotocolVersion}'
          f' 2>{stderr_file_name}.log 1>{log_file_name}.json')


def run_blackholepuller_users_adv(url_str: str, clients: int, timeout: int,
                                  subprotocolVersion: int, users_file_name: str,
                                  stderr_file_name: str, log_file_name: str):
    local(f'./blackholePuller -url {url_str} -clients {clients}'
          f' -timeout {timeout}s -userPasswordFilepath {users_file_name}'
          f' -subprotocolVersion {subprotocolVersion}'
          f' 2>{stderr_file_name}.log 1>{log_file_name}.json')


def run_blackholepuller_continuous(
    url_str: str,
    clients: int,
    timeout: int,
    subprotocolVersion: int,
    since: Optional[int],
    users_file_name: str,
    stderr_file_name: str,
    log_file_name: str,
):
    since_arg = f' -since {since}' if since is not None else ''
    local(
        f'./blackholePuller -url {url_str} -clients {clients}'
        f' -timeout {timeout}s -subprotocolVersion {subprotocolVersion}'
        f' -continuous{since_arg} -userPasswordFilepath {users_file_name}'
        f' 2>{stderr_file_name}.log 1>{log_file_name}.json'
    )


def run_newdocpusher(host: str, changebatchset: int, clients: int, timeout: int,
                     subprotocolVersion: int, useProposeChanges: bool, stderr_file_name: str,
                     log_file_name: str, doc_id_prefix: str, doc_size: int):

    args = filter(None, [
        f"-url http://sg-user-0:password@{host}:4984/db-1",
        f"-changesBatchSize {changebatchset}",
        f"-clients {clients}",
        f"-docSize {doc_size}",
        f"-docIDPrefix {doc_id_prefix}",
        f"-timeout {timeout}s",
        f"-subprotocolVersion {subprotocolVersion}",
        "-useProposeChanges" if useProposeChanges else None,
        ])

    local(f"./newDocPusher {' '.join(args)} 2>{stderr_file_name}.log 1>{log_file_name}.json")


def run_newdocpusher_adv(url_str: str, changebatchset: int, clients: int, timeout: int,
                         subprotocolVersion: int, useProposeChanges: bool, stderr_file_name: str,
                         log_file_name: str, doc_id_prefix: str, doc_size: int):
    print('printing url string', url_str)
    args = filter(None, [
        f"-url {url_str}",
        f"-changesBatchSize {changebatchset}",
        f"-clients {clients}",
        f"-docSize {doc_size}",
        f"-docIDPrefix {doc_id_prefix}",
        f"-timeout {timeout}s",
        f"-subprotocolVersion {subprotocolVersion}",
        "-useProposeChanges" if useProposeChanges else None,
        ])

    local(f"./newDocPusher {' '.join(args)} 2>{stderr_file_name}.log 1>{log_file_name}.json")


def download_blockholepuller():
    local('curl -o blackholePuller-linux-x64 https://github.com/couchbaselabs/sg_dev_tools/')
    local('chmod +x blackholePuller-linux-x64')


def download_newdocpusher():
    local('curl -o newDocPusher-linux-x64 https://github.com/couchbaselabs/sg_dev_tools/')
    local('chmod +x newDocPusher-linux-x64')


def remove_sg_bp_logs():
    local('rm -rf *blackholepuller*')
    local('rm -rf *newdocpush*')


def remove_sg_newdocpusher_logs():
    local('rm -rf *blackholepuller*')
    local('rm -rf *newdocpush*')


def replicate_push(cluster_spec: ClusterSpec, cblite_db: str, sgw_ip: str):
    if cluster_spec.capella_infrastructure:
        cmd = (
            "/root/couchbase-mobile-tools/cblite/build_cmake/cblite "
            f"push --user guest:guest /root/couchbase-mobile-tools/{cblite_db}.cblite2 "
            f"wss://{sgw_ip}:4984/db-1"
        )
    else:
        cmd = (
            "/root/couchbase-mobile-tools/cblite/build_cmake/cblite "
            f"push --user guest:guest /root/couchbase-mobile-tools/{cblite_db}.cblite2 "
            f"ws://{sgw_ip}:4984/db-1"
        )
    logger.info(f"Running: {cmd}")
    with quiet():
        return local(cmd, capture=True)


def replicate_pull(cluster_spec: ClusterSpec, cblite_db: str, sgw_ip: str):
    if cluster_spec.capella_infrastructure:
        cmd = (
            "/root/couchbase-mobile-tools/cblite/build_cmake/cblite "
            f"pull --user guest:guest /root/couchbase-mobile-tools/{cblite_db}.cblite2 "
            f"wss://{sgw_ip}:4984/db-1"
        )
    else:
        cmd = (
            "/root/couchbase-mobile-tools/cblite/build_cmake/cblite "
            f"pull --user guest:guest /root/couchbase-mobile-tools/{cblite_db}.cblite2 "
            f"ws://{sgw_ip}:4984/db-1"
        )
    logger.info(f"Running: {cmd}")
    with quiet():
        return local(cmd, capture=True)


def start_cblitedb(port: str, db_name: str):
    cmd = (
        "nohup /root/couchbase-mobile-tools/cblite/build_cmake/cblite --create serve --port"
        f" {port} /root/couchbase-mobile-tools/{db_name}.cblite2 &>/dev/null &"
    )
    logger.info(f"Running: {cmd}")
    with lcd('/root/couchbase-mobile-tools/'):
        local(cmd)


def cleanup_cblite_db():
    cmd = 'rm -rf db*'
    with lcd('/root/couchbase-mobile-tools/'):
        local(cmd)


def clone_cblite():
    with lcd('/tmp/'):
        local('rm -rf couchbase-mobile-tools/')
        local('mkdir /tmp/couchbase-mobile-tools/')
        local('chmod 777 /tmp/couchbase-mobile-tools')
        with lcd("couchbase-mobile-tools"):
            local('git clone https://github.com/couchbaselabs/couchbase-mobile-tools .')
            local('git checkout 1755d395131073e173f9a4f984e84084c144c18f')


def build_cblite():
    with lcd('/tmp/couchbase-mobile-tools/'):
        local('git submodule update --init --recursive')
    with lcd('/tmp/couchbase-mobile-tools/cblite/'):
        local('mkdir build_cmake')
    with lcd('/tmp/couchbase-mobile-tools/cblite/build_cmake'):
        local('/snap/bin/cmake ..')
        local('/usr/bin/make -j 5')


def replicate_push_continuous(cluster_spec: ClusterSpec, cblite_db: str, sgw_ip: str):
    if cluster_spec.capella_infrastructure:
        cmd = (
            "nohup /tmp/couchbase-mobile-tools/cblite/build_cmake/cblite "
            f"push --continuous --user guest:guest /tmp/couchbase-mobile-tools/{cblite_db}.cblite2 "
            f"wss://{sgw_ip}:4984/db-1 &>/dev/null &"
        )
    else:
        cmd = (
            "nohup /tmp/couchbase-mobile-tools/cblite/build_cmake/cblite "
            f"push --continuous --user guest:guest /tmp/couchbase-mobile-tools/{cblite_db}.cblite2 "
            f"ws://{sgw_ip}:4984/db-1 &>/dev/null &"
        )
    logger.info(f"Running: {cmd}")
    with quiet():
        local(cmd)


def replicate_pull_continuous(cluster_spec: ClusterSpec, cblite_db: str, sgw_ip: str):
    if cluster_spec.capella_infrastructure:
        cmd = (
            "nohup /tmp/couchbase-mobile-tools/cblite/build_cmake/cblite "
            f"pull --continuous --user guest:guest /tmp/couchbase-mobile-tools/{cblite_db}.cblite2 "
            f"wss://{sgw_ip}:4984/db-1 &>/dev/null &"
        )
    else:
        cmd = (
            "nohup /tmp/couchbase-mobile-tools/cblite/build_cmake/cblite "
            f"pull --continuous --user guest:guest /tmp/couchbase-mobile-tools/{cblite_db}.cblite2 "
            f"ws://{sgw_ip}:4984/db-1 &>/dev/null &"
        )
    logger.info(f"Running: {cmd}")
    with quiet():
        local(cmd)


def cleanup_cblite_db_coninuous():
    logger.info("cleaning up cblite db continuous")
    cmd = 'rm -rf db*'
    with lcd('/tmp/couchbase-mobile-tools/'):
        local(cmd)


def start_cblitedb_continuous(port: str, db_name: str):
    cmd = (
        "nohup /tmp/couchbase-mobile-tools/cblite/build_cmake/cblite --create serve --port"
        f" {port} {db_name}.cblite2 &>/dev/null &"
    )
    logger.info(f"Running: {cmd}")
    with lcd('/tmp/couchbase-mobile-tools/'), quiet():
        local(cmd)
    logger.info('cblite started')


def clone_ycsb(repo: str, branch: str):
    repo = repo.replace("git://", "https://")
    repo = _resolve_repo_url(repo)
    logger.info(f"Cloning YCSB repository: {_sanitize_repo_url(repo)} branch: {branch}")
    local(f"git clone -q -b {branch} {repo} YCSB")


def kill_cblite():
    logger.info("cleaning up cblite db continuous")
    cmd = "ps auxww | grep 'cblite' | awk '{print $2}' | xargs kill -9"
    with settings(warn_only=True):
        local(cmd)


def build_python_udf_library(module_dir: str, library_name: str) -> str:
    output_path = os.path.abspath(f"{library_name}.pyz")
    logger.info(f"Building Python UDF library {output_path} from {module_dir}")
    local(f"env/bin/shiv -o {shlex.quote(output_path)} --site-packages {shlex.quote(module_dir)}")
    return output_path


def create_javascript_udf(node, udflib, user, password, security):
    logger.info('Create Javascript UDF function')
    cmd = (
        "curl -k -v -X POST "
        f"http://{node}:8093/evaluator/v1/libraries/{udflib} "
        f"-u {user}:{password}"
    )
    if security:
        cmd = cmd.replace("http", "https")
        cmd = cmd.replace("8093", "18093")
    cmd = cmd + " -d 'function udf(id) { return id}'"
    local(cmd)


def generate_server_x509_cert(nodes: list[str]):
    ssl = SSLCertificate(nodes)
    ssl.generate_server_cert()


def generate_client_x509_cert(
    username: str = SSLCertificate.DEFAULT_CLIENT_CN,
    storepass: str = SSLCertificate.DEFAULT_STOREPASS,
) -> X509CertPathPair:
    ssl = SSLCertificate()
    return ssl.generate_client_cert(username, storepass)


def generate_x509_crl(revoked_serial_numbers: Optional[list[int]] = None) -> str:
    ssl = SSLCertificate()
    return ssl.generate_crl(revoked_serial_numbers)


def build_sdk_benchmark(benchmark_name: str, sdk_type: str, build_cmd: str = None):
    """Build the specified benchmark using the provided command."""
    if not build_cmd:
        return

    # Clean any existing log files
    with settings(hide("everything"), lcd(f"sdks/{sdk_type}/"), warn_only=True):
        local(f"rm {benchmark_name} {benchmark_name}*.log {benchmark_name}*.out")

    run_cmd(f"sdks/{sdk_type}/", build_cmd, "", f"{benchmark_name}.out")


def get_java_classpath(benchmark_name: str) -> str:
    """Return the cp.txt content as generated by maven during `build_sdk_benchmark`."""
    # Filename should be the sameone specified by `-Dmdep.outputFile=` in `get_sdk_build_command`.
    with open(f"sdks/java/{benchmark_name}/cp.txt", "r") as cp:
        first_line = cp.readline()
        return first_line.replace('classpath=', '') if first_line else ''


def download_dotnet_client(version: str):
    """Download dotnet client from source.

    The version can be either a gerrit change reference or a commit/git hash.
    """
    local('git clone https://github.com/couchbase/couchbase-net-client.git')
    with lcd('couchbase-net-client'):
        if 'refs/changes/' in version:
            local(
                "git fetch https://review.couchbase.org/couchbase-net-client "
                f"{version} && git cherry-pick FETCH_HEAD"
            )
        else:
            local(f"git checkout {version}")
        local('dotnet build --configuration Release couchbase-net-client.sln')
        return local('pwd', capture=True)

def cbq(node: str, cluster_spec: ClusterSpec, script: str, port: int = 8095):

    cmd = (f'./opt/couchbase/bin/cbq -e={node}:{port} '
           f'-u={cluster_spec.rest_credentials[0]} '
           f'-p={cluster_spec.rest_credentials[1]} < {script}')

    logger.info(f"Running: {cmd}")
    local(cmd)

def build_vectordb_bench():
    # Build using Makefile. When using couchbase-client branch,
    # this file is enhanced for easy of use
    logger.info("Building VectorDB Bench")
    with lcd("VectorDBBench"):
        local("make")


def run_vectordb_bench(
    options: str, dataset_dir: str, use_shuffled_data: bool = True, batch_size: int = 5000
):
    with lcd("VectorDBBench"):
        # Set `PYTHONPATH` to avoid package not found issues in some setup
        vectordb_path = local("pwd", capture=True)
        with shell_env(
            USE_SHUFFLED_DATA=str(use_shuffled_data),
            PYTHONPATH=vectordb_path,
            DATASET_LOCAL_DIR=dataset_dir,
            NUM_PER_BATCH=str(batch_size),
        ):
            # Run using a command line tool which may not exist in upstream version
            local(f"env/bin/cmd_run {options}")


def collect_cbopinfo_logs(kubeconfig: str):
    """Collect operator logs using cbopinfo."""
    # If the cao binaries exists, use them to collect extra logs
    with settings(warn_only=True), shell_env(KUBECONFIG=kubeconfig):
        local("couchbase-operator/bin/cao collect-logs --collectinfo --collectinfo-collect=all")

def cao_generate_config(
    command: str, operator_image_tag: Optional[str] = None, dest_dir: str = "."
):
    # Command can be either: admission, operator, backup
    if not os.path.exists(dest_dir):
        os.makedirs(dest_dir)

    with settings(warn_only=True):
        cmd = f"couchbase-operator/bin/cao generate {command} "
        if operator_image_tag:
            # Operator image details section is not available for the backup command
            cmd += f"--image {operator_image_tag} --image-pull-secret regcred "

        local(f"{cmd} > {dest_dir}/{command}.yaml")

def run_aibench(options: str, api_key: str, gateway_endpoint: str):
    with lcd("../ai_bench"):
        with shell_env(AIGATEWAY_API_KEY=api_key, AIGATEWAY_BASE_URL=gateway_endpoint):
            local(f"env/bin/ai_bench {options} > ai_bench.log 2>&1")


PERF_AGENTMEMORY_DIR = "perf-agentmemory"


def clone_perf_agentmemory(repo: str, branch: str):
    clone_git_repo(repo=repo, branch=branch, target_dir=PERF_AGENTMEMORY_DIR)
    # The clone is uploaded to the clients as-is, so keep the access token out of .git/config
    local(f"git -C {PERF_AGENTMEMORY_DIR} remote set-url origin {repo.removeprefix('@')}")


def copy_perf_agentmemory_to_remote(hosts: list[str], user: str, password: str, worker_home: str):
    to_directory = os.path.join(worker_home, PERF_AGENTMEMORY_DIR)
    for host in hosts:
        upload_directory(PERF_AGENTMEMORY_DIR, host, user, password, to_directory)


def _perf_agentmemory_path_prefix() -> str:
    """Put the driver's own venv and perfrunner's env/bin first on PATH.

    run.sh execs bare `python3` and `k6`; the venv is built next to the driver
    on the worker (see Remote.build_perf_agentmemory_on_clients).
    """
    perfrunner_env_bin = os.path.abspath(os.path.join(os.getcwd(), "env", "bin"))
    return f'PATH="$(pwd)/.venv/bin:{perfrunner_env_bin}:$PATH"'


def run_perf_agentmemory(driver_dir: str, scenario: str, flags: str, env: dict):
    """Run one perf-agentmemory scenario via its run.sh (results land in its results/).

    warn_only so a driver failure degrades to a warning instead of killing the celery
    worker.
    """
    with lcd(driver_dir):
        # run.sh can fail before creating its results dir; clearing the pointer
        # stops the previous run's results/latest being reported as this run's
        local("rm -f results/latest")
        with shell_env(**env), warn_only():
            result = local(
                f"{_perf_agentmemory_path_prefix()} "
                f"bash run.sh {scenario} {flags} > perf_agentmemory.log 2>&1"
            )
            if result.failed:
                logger.warning(
                    f"perf-agentmemory driver exited {result.return_code} for scenario "
                    f"{scenario}; see perf_agentmemory.log"
                )


def copy_aibench_to_remote(hosts: list[str], user: str, password: str, worker_home: str):
    to_directory = os.path.join(worker_home, "ai_bench")
    for host in hosts:
        upload_directory("ai_bench", host, user, password, to_directory)


def clone_mcp_driver(repo: str, branch: str, keep_if_exists: bool = True):
    clone_git_repo(repo=repo, branch=branch, keep_if_exists=keep_if_exists, target_dir="perf-mcp")
    # The clone is uploaded to remote hosts as-is, so keep the access token out of .git/config.
    if os.path.isdir("perf-mcp/.git"):
        local(f"git -C perf-mcp remote set-url origin {repo.removeprefix('@')}")


def run_mcp(
    options: str,
    target_url: str,
    cb_bucket: str,
    rps_levels: str,
    step_duration: int,
    run_id: str,
    oauth_enabled: bool = True,
    prom_rw_url: Optional[str] = None,
    prom_rw_job: Optional[str] = None,
    n_seed_docs: int = 10000,
):
    """Invoke run.sh --role driver from inside a Celery task.

    run_id must be unique per concurrently-running target (e.g. derived from the target host):
    perfrunner's Scale dimension can dispatch several of these to the SAME [clients] host at once,
    and without it they'd collide on run.sh's shared RUN_DIR/results-latest naming (same second,
    mix/concurrency) and each other's output file.

    prom_rw_url/prom_rw_job: when both are set, run.sh pushes k6's own native metrics live via k6's
    built-in Prometheus remote-write output, tagged so they land in this test's cbmonitor2 snapshot.
    """
    env = {
        "CB_BUCKET": cb_bucket,
        "RPS_LEVELS": rps_levels,
        "STEP_DURATION_SECONDS": str(step_duration),
        "RUN_ID": run_id,
        "OAUTH_ENABLED": "true" if oauth_enabled else "false",
        # Driver key range; must equal what the server role seeded.
        "N_SEED_DOCS": str(n_seed_docs),
    }
    if prom_rw_url and prom_rw_job:
        env["K6_PROM_RW_URL"] = prom_rw_url
        env["K6_PROM_RW_JOB"] = prom_rw_job
    # Targets with no levels is reported as missing data, which fails the run at the end.
    with lcd("../perf-mcp"), shell_env(**env), warn_only():
        local(
            f'PATH="$(pwd)/.venv/bin:$PATH" '
            f"./run.sh {options} --target-url {target_url} > mcp_http_{run_id}.log 2>&1"
        )


def copy_mcp_driver_to_remote(hosts: list[str], user: str, password: str, worker_home: str):
    to_directory = os.path.join(worker_home, "perf-mcp")
    for host in hosts:
        upload_directory("perf-mcp", host, user, password, to_directory)


def cleanup_spring_data_files(spring_live_dir: str):
    if os.path.exists(spring_live_dir):
        local(f"rm -rf {spring_live_dir}/*")
