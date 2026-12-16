import base64
import datetime
import gzip
import json
import os
import shutil
import subprocess
import time
from typing import Optional, Union
from uuid import uuid4

import requests
import yaml

from logger import logger
from perfrunner.helpers.config_files import (
    CAOCouchbaseBackupFile,
    CAOHorizontalAutoscalerFile,
    IngressFile,
)
from perfrunner.helpers.x509 import SSLCertificate
from perfrunner.remote import YCSB_MAVEN_OPTS, Remote
from perfrunner.settings import ClusterSpec, SyncgatewaySettings


class RemoteKubernetes(Remote):

    PLATFORM = 'kubernetes'

    def __init__(self, cluster_spec: ClusterSpec, cluster_name: Optional[str] = None):
        super().__init__(cluster_spec)
        if cluster_spec.is_openshift:
            self.k8s_client = self._oc
        else:
            self.k8s_client = self._kubectl

        self.kube_config_path = "cloud/infrastructure/generated/kube_configs/k8s_cluster_1"
        with open(cluster_spec.generated_cloud_config_path) as f:
            infra_config = json.load(f)
            self.kube_config_path = infra_config.get("kubeconfigs", [self.kube_config_path])[0]
            self.k8s_cluster_name = infra_config.get("cluster_map").get("k8s_cluster_1")

        self.cb_cluster_name = cluster_name or cluster_spec.clusters_modified_names[0]

    @property
    def _git_access_token(self):
        return os.environ.get('GITHUB_ACCESS_TOKEN', None)

    @property
    def _git_username(self):
        return os.environ.get('GITHUB_USERNAME', None)

    @property
    def _certificate_arn(self):
        return os.environ.get('CERTIFICATE_ARN', None)

    def run_subprocess(self, params, split_lines=True, max_attempts=3):
        attempt = 1
        while attempt <= max_attempts:
            if attempt > 1:
                time.sleep(1)
            try:
                res = subprocess.run(params,
                                     check=True,
                                     stderr=subprocess.PIPE,
                                     stdout=subprocess.PIPE)

                if split_lines:
                    return res.stdout.splitlines()
                else:
                    return res.stdout
            except Exception as ex:
                logger.info(ex.stderr.decode('ascii'))
            finally:
                attempt += 1
        raise Exception("max attempts exceeded")

    # kubectl client
    def _kubectl(self, params, split_lines=True, max_attempts=3):
        """Kubectl client helper. Do not use directly. Use {k8s_client} instead."""
        params = params.split()
        if params[0] == 'exec':
            params = params[0:5] + [" ".join(params[5::])]
        params = ['kubectl', '--kubeconfig', self.kube_config_path] + params
        return self.run_subprocess(params, split_lines=split_lines, max_attempts=max_attempts)

    # openshift client (oc)
    def _oc(self, params, split_lines=True, max_attempts=3):
        """Openshift client helper. Do not use directly. Use {k8s_client} instead."""
        params = params.split()
        if params[0] == 'exec':
            params = params[0:5] + [" ".join(params[5::])]
        params = ['oc'] + params
        return self.run_subprocess(params, split_lines=split_lines, max_attempts=max_attempts)

    def kubectl_exec(self, pod, params):
        return self.k8s_client(f"exec {pod} -- bash -c {params}")

    def copy_from_pod(self, pod: str, src: str, dest: str):
        # Streams out of the cluster can stall or drop, so copy a compressed file and resume
        self.kubectl_exec(pod, f"gzip -c {src} > {src}.gz")
        try:
            self.k8s_client(f"cp --retries=10 default/{pod}:{src}.gz {dest}.gz")
        finally:
            self.kubectl_exec(pod, f"rm -f {src}.gz")

        with gzip.open(f"{dest}.gz", "rb") as compressed, open(dest, "wb") as out:
            shutil.copyfileobj(compressed, out)
        os.remove(f"{dest}.gz")

    def create_namespace(self, name):
        self.k8s_client(f"create namespace {name}")

    def delete_namespace(self, name):
        self.k8s_client(f"delete namespace {name}")

    def get_pods(
        self,
        namespace: Optional[str] = "default",
        output: str = "json",
        selector: Optional[str] = None,
    ) -> Union[list[dict], str]:
        # If namespace is None, get pods from all namespaces
        namespace_flag = f"-n {namespace}" if namespace else "-A"
        selector_flag = f"-l {selector}" if selector else ""
        raw_pods = self.k8s_client(
            f"get pods -o {output} {namespace_flag} {selector_flag}", split_lines=False
        )
        try:
            pods = json.loads(raw_pods.decode("utf8"))
            return pods["items"]
        except Exception:
            return raw_pods.decode("utf8")

    def get_cb_cluster_pod_nodes(self) -> list[str]:
        """Return a list of ec2 nodes currently having a couchbase cluster pod."""
        return [
            pod["spec"]["nodeName"]
            for pod in self.get_pods()
            if self.cb_cluster_name in pod.get("metadata", {}).get("name", "")
        ]

    def get_all_server_nodes(self) -> dict:
        """Return a dictionary of server reserved nodes and their associated zone."""
        return {
            node["metadata"]["name"]: node.get("metadata", {})
            .get("labels", {})
            .get("topology.kubernetes.io/zone", "")
            for node in self.get_nodes()
            if "couchbase1" in node.get("metadata", {}).get("labels", {}).get("NodeRoles", "")
        }

    def get_services(self, namespace="default"):
        raw_svcs = self.k8s_client(f"get svc -o json -n {namespace}", split_lines=False)
        svcs = json.loads(raw_svcs.decode('utf8'))
        return svcs["items"]

    def get_nodes(self, selector: Optional[str] = None):
        node_filter = f"-l {selector}" if selector else ""
        raw_nodes = self.k8s_client(f"get nodes {node_filter} -o json", split_lines=False)
        nodes = json.loads(raw_nodes.decode('utf8'))
        return nodes["items"]

    def get_storage_classes(self):
        raw_sc = self.k8s_client(
            "get sc -o json",
            split_lines=False
        )
        sc = json.loads(raw_sc.decode('utf8'))
        return sc

    def get_jobs(self):
        raw_jobs = self.k8s_client(
            "get jobs -o json",
            split_lines=False
        )
        jobs = json.loads(raw_jobs.decode('utf8'))
        return jobs

    def get_cronjobs(self):
        raw_cronjobs = self.k8s_client(
            "get cronjobs -o json",
            split_lines=False
        )
        cronjobs = json.loads(raw_cronjobs.decode('utf8'))
        return cronjobs

    def delete_storage_class(self, storage_class, ignore_errors=True):
        try:
            self.k8s_client(f"delete sc {storage_class}")
        except Exception as ex:
            if not ignore_errors:
                raise ex

    def make_storage_class_non_default(self, storage_class: str):
        patch = {
            "metadata": {
                "annotations": {"storageclass.kubernetes.io/is-default-class": "false"}
            }
        }
        cmd = f"patch sc {storage_class} -p {json.dumps(patch, separators=(',', ':'))}"
        self.k8s_client(cmd)

    def get_worker_pods(self):
        return [
            pod["metadata"]["name"]
            for pod in self.get_pods()
            if "worker" in pod.get("metadata", {}).get("name", "")]

    def create_secret(self, secret_name, secret_type, file):
        if secret_type == 'docker':
            cmd = (
                f"create secret generic {secret_name} "
                f"--from-file=.dockerconfigjson={file} "
                "--type=kubernetes.io/dockerconfigjson"
            )
        elif secret_type == 'generic':
            cmd = f"create secret generic {secret_name} --from-file={file}"
        elif secret_type == 'tls':
            cert, key = file
            cmd = f"create secret tls {secret_name} --cert={cert} --key={key}"
        elif secret_type == 'docker-registry':
            cmd = (
                f"create secret docker-registry {secret_name} "
                "--docker-server=ghcr.io "
                f"--docker-username={self._git_username} "
                f"--docker-password={self._git_access_token} "
            )
        else:
            raise Exception('unknown secret type')
        self.k8s_client(cmd)

    def create_docker_secret(self, docker_config_path):
        self.create_secret(
            "regcred",
            "docker-registry",
            docker_config_path)

    def create_certificate_secrets(self):
        self.create_secret("couchbase-operator-tls", "generic", SSLCertificate.CA_CERT_PATH)
        self.create_secret(
            "couchbase-server-ca", "tls", (SSLCertificate.CA_CERT_PATH, SSLCertificate.CA_KEY_PATH)
        )
        self.create_secret(
            "couchbase-server-tls",
            "tls",
            (SSLCertificate.SERVER_CERT_PATH, SSLCertificate.SERVER_KEY_PATH),
        )

    def delete_secret(self, secret_name, ignore_errors=True):
        try:
            self.k8s_client(f"delete secret {secret_name}")
        except Exception as ex:
            if not ignore_errors:
                raise ex

    def delete_secrets(self, secrets):
        for secret in secrets:
            self.delete_secret(secret)

    def create_from_file(self, file_path: str, command: str = "create", options: str = ""):
        self.k8s_client(f"{command} {options} -f {file_path}")

    def delete_from_file(self, file_path, ignore_errors=True):
        try:
            self.k8s_client("{} -f {}".format('delete', file_path))
        except Exception as ex:
            if not ignore_errors:
                raise ex

    def delete_from_files(self, file_paths):
        for file in file_paths:
            self.delete_from_file(file)

    def delete_cluster(self, ignore_errors=True):
        try:
            self.k8s_client(f"delete cbc {self.cb_cluster_name}")
        except Exception as ex:
            if not ignore_errors:
                raise ex

    def describe_cluster(self):
        ret = self.k8s_client('describe cbc', split_lines=False)
        return yaml.safe_load(ret)

    def get_cluster(self):
        raw_cluster = self.k8s_client(f"get cbc {self.cb_cluster_name} -o json", split_lines=False)
        cluster = json.loads(raw_cluster.decode('utf8'))
        return cluster

    def get_backups(self):
        raw_backups = self.k8s_client("get couchbasebackups -o json", split_lines=False)
        backups = json.loads(raw_backups.decode('utf8'))
        return backups

    def get_backup(self, backup_name):
        raw_backup = self.k8s_client(
            f"get couchbasebackup {backup_name} -o json", split_lines=False
        )
        backup = json.loads(raw_backup.decode('utf8'))
        return backup

    def get_restore(self, restore_name):
        raw_restore = self.k8s_client(
            f"get couchbasebackuprestore {restore_name} -o json", split_lines=False, max_attempts=1
        )
        backup = json.loads(raw_restore.decode('utf8'))
        return backup

    def get_bucket(self):
        raw_cluster = self.k8s_client(f"get cbc {self.cb_cluster_name} -o json", split_lines=False)
        cluster = json.loads(raw_cluster.decode('utf8'))
        return cluster

    def get_operator_version(self) -> str:
        for pod in self.get_pods():
            name = pod['metadata']['name']
            if 'couchbase-operator' in name and 'admission' not in name:
                containers = pod['spec']['containers']
                for container in containers:
                    if container['name'] == 'couchbase-operator':
                        image = container['image']
                        return image.split(":")[-1]
        return ""

    def delete_all_buckets(self, timeout=1200):
        self.k8s_client('delete couchbasebuckets --all')
        self.wait_for_cluster_ready(timeout=timeout)

    def delete_all_pvc(self):
        self.k8s_client('delete pvc --all')

    def delete_all_backups(self, ignore_errors=True):
        try:
            self.k8s_client('delete couchbasebackups --all')
        except Exception as ex:
            if not ignore_errors:
                raise ex

    def delete_all_pods(self):
        self.k8s_client('delete pods --all')

    def wait_for(self, condition_func, condition_params=None, timeout: int = 1200, delay: int = 30):
        start_time = time.time()
        while time.time() - start_time < timeout:
            if condition_params:
                if condition_func(condition_params=condition_params):
                    return
            else:
                if condition_func():
                    return
            time.sleep(delay)
        raise Exception('timeout: condition not reached')

    def wait_for_cluster_ready(self, timeout: int = 1200):
        self.wait_for(self.cluster_ready, timeout=timeout)

    def wait_for_cluster_upgrade(self):
        # Wait for upgrading to start before monitoring for cluster ready as there may be a delay
        # in starting the upgrade, in which time, the cluster is ready and balanced
        self.wait_for(self.condition_started, condition_params="Upgrading", timeout=300)
        self.wait_for(self.cluster_ready, timeout=99999, delay=60)

    def condition_started(self, condition_params: str) -> bool:
        """Check if the specified condition is present and has a `True` status."""
        cluster = self.get_cluster()
        conditions = cluster.get("status", {}).get("conditions", {})
        for condition in conditions:
            if condition.get("type") == condition_params and condition.get("status") == "True":
                return True
        return False

    def cluster_ready(self) -> bool:
        cluster = self.get_cluster()
        conditions = cluster.get("status", {}).get("conditions", {})
        if not conditions:
            return False

        # In a ready state, the cluster should have exactly two conditions left,
        # 'Available' and 'Balanced', both with status = 'True'
        statuses = []
        for condition in conditions:
            if condition.get("type") in ("Available", "Balanced"):
                statuses.append(condition.get("status") == "True")
            else:
                logger.info(f'{condition.get("reason")}: {condition.get("message")}')
                statuses.append(False)

        return all(statuses)

    def wait_for_pods_ready(self, deployment, desired_num, namespace="default", timeout=1200):
        self.wait_for(
            self.pods_ready, condition_params=(deployment, desired_num, namespace), timeout=timeout
        )

    def pods_ready(self, condition_params):
        deployment = condition_params[0]
        desired_num = condition_params[1]
        namespace = condition_params[2]
        pods = self.get_pods(namespace=namespace)
        num_rdy = 0
        for check_pod in pods:
            check_pod_name = check_pod.get("metadata", {}).get("name", "")
            if self._pod_name_belongs_to_deployment(deployment, check_pod_name):
                check_pod_status = check_pod["status"]
                initialized = False
                ready = False
                containers_ready = False
                pod_scheduled = False
                for condition in check_pod_status.get("conditions", []):
                    if condition["status"] == "True":
                        if condition["type"] == "Initialized":
                            initialized = True
                        elif condition["type"] == "Ready":
                            ready = True
                        elif condition["type"] == "ContainersReady":
                            containers_ready = True
                        elif condition["type"] == "PodScheduled":
                            pod_scheduled = True
                if pod_scheduled and initialized and containers_ready and ready:
                    num_rdy += 1
        return num_rdy == desired_num

    def _pod_name_belongs_to_deployment(self, deployment_name: str, pod_name: str) -> bool:
        """
        Check if the pod name belongs to the deployment.

        Args:
            deployment_name: The expected deployment name.
            pod_name: The pod name to check.

        Returns:
            Pods created from a deployment will conventionally have a naming pattern of
            <deployment-name>-<replica-set-hash>-<random-string>.

            While those created by a stateful set, such as the CouchbaseCluster CRD, rolling
            numbers are used to form the pod name <deployment-name>-<rolling-number>.

            This function provides a workaround by checking that the pod name follows one of the
            above patterns. This function does not cover corner cases where the pod names are
            created using custom tagging.
        """
        # Notes: A better way to do this is to use the ownerReferences metadata in the pod spec
        # and also filter pods by labels instead of looping through all pods.
        pod_name_dash_count = pod_name.count("-")
        dep_name_dash_count = deployment_name.count("-")
        return (
            deployment_name in pod_name
            and (
                pod_name_dash_count == dep_name_dash_count + 1
                or pod_name_dash_count == dep_name_dash_count + 2
            )
        )

    def wait_for_admission_controller_ready(self):
        self.wait_for_pods_ready("couchbase-operator-admission", 1)

    def wait_for_operator_ready(self):
        self.wait_for_pods_ready("couchbase-operator", 1)

    def wait_for_rabbitmq_operator_ready(self):
        self.wait_for_pods_ready("rabbitmq-cluster-operator", 1, "rabbitmq-system")

    def wait_for_rabbitmq_broker_ready(self):
        self.wait_for_pods_ready("rabbitmq-rabbitmq", 1)

    def wait_for_pods_deleted(self, deployment, namespace="default", timeout=1200):
        self.wait_for(self.pods_deleted, condition_params=(deployment, namespace), timeout=timeout)

    def wait_for_operator_deletion(self):
        self.wait_for_pods_deleted(self.cb_cluster_name)
        self.wait_for_pods_deleted('couchbase-operator-admission')
        self.wait_for_pods_deleted('couchbase-operator')

    def wait_for_rabbitmq_deletion(self):
        self.wait_for_pods_deleted('rabbitmq-rabbitmq-server')
        self.wait_for_pods_deleted("rabbitmq-cluster-operator", "rabbitmq-system")

    def wait_for_workers_deletion(self):
        self.wait_for_pods_deleted("worker")

    def pods_deleted(self, condition_params):
        deployment = condition_params[0]
        namespace = condition_params[1]
        pods = self.get_pods(namespace=namespace)
        for check_pod in pods:
            check_pod_name = check_pod.get("metadata", {}).get("name", "")
            if self._pod_name_belongs_to_deployment(deployment, check_pod_name):
                return False
        return True

    def wait_for_svc_deployment(
        self, svc_name: str, namespace: str = "default", timeout: int = 120
    ):
        """Wait until a service is listed by k8s or a timeout is reached."""
        self.wait_for(self.service_up, condition_params=(svc_name, namespace), timeout=timeout)

    def service_up(self, condition_params: tuple[str, str]) -> bool:
        """Check if service is listed by k8s."""
        svc_name, namespace = condition_params
        for svc in self.get_services(namespace):
            if svc.get("metadata", {}).get("name") == svc_name:
                return True
        return False

    def get_broker_urls(self):
        ret = self.k8s_client(
            "get secret rabbitmq-rabbitmq-default-user -o jsonpath='{.data.username}'")
        b64_username = ret[0].decode("utf-8")
        username = base64.b64decode(b64_username).decode("utf-8")
        ret = self.k8s_client(
            "get secret rabbitmq-rabbitmq-default-user -o jsonpath='{.data.password}'")
        b64_password = ret[0].decode("utf-8")
        password = base64.b64decode(b64_password).decode("utf-8")

        if self.cluster_spec.is_openshift:
            return self._get_broker_route_urls(username, password)
        else:
            return self._get_broker_node_port_urls(username, password)

    def _get_broker_node_port_urls(self, username: str, password: str) -> tuple[str, str]:
        ret = self.k8s_client("get pods -o wide")
        for line in ret:
            line = line.decode("utf-8")
            if "rabbitmq-rabbitmq-server" in line:
                node = line.split()[6]
        ret = self.k8s_client("get nodes -o wide")
        for line in ret:
            line = line.decode("utf-8")
            if node in line:
                ip = line.split()[6]
        ret = self.k8s_client("get svc -o wide")
        for line in ret:
            line = line.decode("utf-8")
            if "rabbitmq-rabbitmq-client" in line:
                ports = line.split()[4].split(",")
                ports = [port.split("/")[0] for port in ports]
                ports = [port.split(":") for port in ports]
                for port in ports:
                    if port[0] == '5672':
                        mapped_port = port[1]
                    if port[0] == '15672':
                        ui_port = port[1]
        broker_ui_url = f"amqp://{username}:{password}@{ip}:{ui_port}"
        broker_url = f"amqp://{username}:{password}@{ip}:{mapped_port}/broker"
        return broker_url, broker_ui_url

    def _get_broker_route_urls(self, username: str, password: str) -> tuple[str, str]:
        routes = self.k8s_client(
            "get routes --no-headers -o custom-columns=:metadata.name,:spec.host"
        )
        for route in routes:
            route = route.decode("utf-8")
            if "rabbitmq-amqp" in route:
                broker_url = f"amqp://{username}:{password}@{route.split()[1]}/broker"
            elif 'rabbitmq-mgmt' in route:
                broker_ui_url = f"amqp://{username}:{password}@{route.split()[1]}"

        return broker_url, broker_ui_url

    def upload_rabbitmq_config(self):
        rabbitmq_config_path = "cloud/broker/rabbitmq/0.48/definitions.json"
        raw_url = self.get_broker_urls()[1]
        username_password = raw_url.split("//")[1].split("@")[0]
        url = raw_url.split("//")[1].split("@")[1]
        with open(rabbitmq_config_path) as data:
            requests.post(
                f"http://{url}/api/definitions",
                headers={"Content-Type": "application/json"},
                data=data,
                auth=(username_password.split(":")[0], username_password.split(":")[1]),
            )

    def start_memcached(self, mem_limit: int = 20000, port: int = 11211):
        # Deploy memcached and its headless service
        logger.info(f"Starting memcached with mem_limit: {mem_limit} on port {port}")
        self.create_from_file("cloud/operator/memcached.yaml")
        self.wait_for_pods_ready("memcached", 1)
        self.wait_for_svc_deployment("memcached-service")

    def clone_ycsb(self, repo: str, branch: str, worker_home: str, ycsb_instances: int):
        repo = repo.replace("git://", "https://")
        self.init_ycsb(repo, branch, worker_home, None)
        workers = self.get_worker_pods()
        for worker in workers:
            for instance in range(1, ycsb_instances + 1):
                self.kubectl_exec(worker, f"cp -r YCSB YCSB_{instance}")

    def init_ycsb(self, repo: str, branch: str, worker_home: str, sdk_version: None):
        ret = self.k8s_client("get pods")
        for line in ret:
            line = line.decode("utf-8")
            if "worker" in line:
                worker_name = line.split()[0]
                self.kubectl_exec(worker_name, "rm -rf YCSB")
                self.kubectl_exec(worker_name, f"git clone -q -b {branch} {repo} YCSB")
                if sdk_version is not None:
                    sdk_version = sdk_version.replace(":", ".")
                    major_version = sdk_version.split(".")[0]
                    cb_version = "couchbase"
                    if major_version == "1":
                        cb_version += ""
                    else:
                        cb_version += major_version
                    original_string = f"<{cb_version}.version>*.*.*<\\/{cb_version}.version>"
                    new_string = f"<{cb_version}.version>{sdk_version}<\\/{cb_version}.version>"
                    cmd = f"sed -i 's/{original_string}/{new_string}/g' pom.xml"
                    self.kubectl_exec(worker_name, f"cd YCSB; {cmd}")

    def build_ycsb(self, worker_home: str, ycsb_client: str):
        ret = self.k8s_client("get pods")
        for line in ret:
            line = line.decode("utf-8")
            if "worker" in line:
                worker_name = line.split()[0]
                cmd = f"pyenv local 2.7.18 && bin/ycsb build {ycsb_client}"

                logger.info(f"Running: {cmd}")
                try:
                    self.kubectl_exec(worker_name, f"cd YCSB; {cmd}")
                except Exception:
                    logger.warning(
                        "bin/ycsb build is not supported by this branch; "
                        "falling back to direct Maven build"
                    )
                    mvn_cmd = f"mvn -pl ./{ycsb_client} -am package -DskipTests"
                    logger.info(f"Running: {mvn_cmd}")
                    self.kubectl_exec(
                        worker_name, f"cd YCSB; MAVEN_OPTS='{YCSB_MAVEN_OPTS}' {mvn_cmd}"
                    )

    def sanitize_meta(self, config):
        config['generation'] = 0
        config['resourceVersion'] = ''
        config.pop('creationTimestamp', None)
        return config

    def dump_config_to_yaml_file(self, config, path):
        with open(path, 'w+') as file:
            yaml.dump(config, file)

    def cleanup_spring_data_files(self, worker_home: str, live_dir: str):
        for worker in self.get_worker_pods():
            logger.info(f"Deleting all files in {live_dir}/ on {worker}")
            self.kubectl_exec(worker, f"rm -rf {live_dir}/*")

    def get_spring_data_files(
        self, worker_home: str, file_pattern: str, live_dir: str, remote_snapshot_dir: str
    ):
        """
        Fetch latency data files from `live_dir` on all remote workers into local `live_dir`.

        Then move latency data files from remote worker `live_dir`s to snapshot-specific dirs.
        """
        pattern = f"{live_dir}/{file_pattern}"
        for worker in self.get_worker_pods():
            logger.info(f"Fetching all files matching {live_dir}/{file_pattern} from {worker}")
            # Append a uuid to mark files from different workers without invalidating
            # the glob pattern. Rename before listing so the paths we copy are the final ones.
            self.kubectl_exec(
                worker,
                f'for f in {pattern}; do [ -e "$f" ] || continue; mv $f $f-{uuid4().hex[:6]}; done',
            )

            ls_out = self.kubectl_exec(worker, f"ls {pattern} 2>/dev/null || true")
            paths = [path for line in ls_out for path in line.decode("utf-8").split()]
            if not paths:
                logger.info(f"No files matching {pattern} on {worker}")
                continue

            # kubectl cp takes one concrete path at a time - it does not expand globs.
            for path in paths:
                self.copy_from_pod(worker, path, f"{live_dir}/{path.split('/')[-1]}")

            self.kubectl_exec(
                worker, f"mkdir -p {remote_snapshot_dir} && mv {pattern} {remote_snapshot_dir}/"
            )

    def get_celery_logs(self, worker_home: str):
        logger.info('Collecting remote Celery logs')
        for worker in self.get_worker_pods():
            self.copy_from_pod(worker, f"worker_{worker}.log", f"celery/worker_{worker}.log")

    def get_export_files(self, worker_home: str):
        logger.info('Collecting YCSB export files')
        for worker in self.get_worker_pods():
            self.get_worker_ycsb_files(worker, "ycsb*.log")

    def get_worker_ycsb_files(self, worker: str, pattern: str):
        lines = self.kubectl_exec(worker, f"ls YCSB*/{pattern}")
        for line in lines:
            for member in line.decode("utf-8").split():
                self.copy_from_pod(worker, member, f"YCSB/{member.split('/')[-1]}")

    def get_syncgateway_ycsb_logs(self, worker_home: str, sgs: SyncgatewaySettings, local_dir: str):
        pattern = f"{sgs.log_title}*"
        logger.info("Collecting YCSB logs")
        for worker in self.get_worker_pods():
            self.get_worker_ycsb_files(worker, pattern)

    def create_backup(self):
        # 2020-12-04T23:33:57Z
        current_utc = datetime.datetime.now(datetime.timezone.utc)
        minute = (current_utc.minute + 5) % 60
        with CAOCouchbaseBackupFile() as backup_config:
            backup_config.set_schedule_time(f"{minute} * * * *")
            backup_path = backup_config.dest_file
        self.create_from_file(backup_path)

    def wait_for_backup_complete(self, timeout=7200):
        self.wait_for(self.backup_complete, timeout=timeout)

    def backup_complete(self):
        backup = self.get_backup('my-backup')
        status = backup.get('status', None)
        if status:
            failed = status.get('failed', None)
            if failed:
                raise Exception('backup failed')
            running = status.get('running', None)
            last_run = status.get('lastRun', None)
            last_success = status.get('lastSuccess', None)
            duration = status.get('duration', None)
            capacity_used = status.get('capacityUsed', None)
            if last_run and last_success and duration and capacity_used and not running:
                return True
        return False

    def create_restore(self):
        self.create_from_file("cloud/operator/restore.yaml")

    def create_horizontal_pod_autoscaler(
        self,
        cluster_name: str,
        server_group: str,
        min_nodes: int,
        max_nodes: int,
        target_metric: str,
        target_type: str,
        target_value: str,
    ):
        with CAOHorizontalAutoscalerFile() as autoscaler_config:
            autoscaler_config.setup_pod_autoscaler(
                cluster_name,
                server_group,
                min_nodes,
                max_nodes,
                target_metric,
                target_type,
                target_value,
            )
            autoscaler_path = autoscaler_config.dest_file

        self.create_from_file(autoscaler_path)

    def get_logs(self, pod_name: str, container: str = None, options: str = '') -> str:
        # Get from all pod's containers if none is specified, useful for our usecase here
        c_flag = f"-c {container}" if container else "--all-containers=true"
        return self.k8s_client(f"logs {pod_name} {c_flag} {options}", split_lines=False).decode(
            "utf8"
        )

    def collect_k8s_logs(self):
        pods = self.get_pods(namespace=None)  # Get all pods in all namespaces
        # Collect logs for operator, backup and server pods (server, metrics & CNG)
        # and other relevant pods
        pod_prefixes = (
            "couchbase-operator-",
            "my-backup-",
            f"{self.cb_cluster_name}-",
            "sync-gateway",
            "external-dns-",
            "aws-load-balancer-controller-",
        )
        for pod in pods:
            pod_name = pod.get("metadata", {}).get("name", "")
            if not pod_name.startswith(pod_prefixes) or "admission" in pod_name:
                continue
            logger.info(f"Collecting pod '{pod_name}' logs")
            options = ""
            if pod_name.startswith("aws-load-balancer-controller-"):
                options = "-n kube-system"

            logs = self.get_logs(pod_name, options=options)
            with open(f"{pod_name}.log", "w") as file:
                file.write(logs)

    def istioctl(self, params, kube_config=None, split_lines=True, max_attempts=1):
        kube_config = kube_config or self.kube_config_path
        params = params.split()
        params = ['istioctl', '--kubeconfig', kube_config] + params

        attempt = 1
        ex = Exception("max attempts exceeded")
        while attempt <= max_attempts:
            if attempt > 1:
                time.sleep(1)
            try:
                res = subprocess.run(params,
                                     check=True,
                                     stderr=subprocess.STDOUT,
                                     stdout=subprocess.PIPE).stdout
                if split_lines:
                    return res.splitlines()
                else:
                    return res
            except Exception as ex_new:
                ex = ex_new
            finally:
                attempt += 1
        raise ex

    def get_ip_port_mapping(self):
        host_to_ip = {}
        port_translation = {}
        pods = self.get_pods()
        nodes = self.get_nodes()
        svcs = self.get_services()

        for node_dict in nodes:
            node_name = node_dict['metadata']['name']
            for addr in node_dict['status']['addresses']:
                if addr['type'] == "ExternalIP":
                    host_to_ip[node_name] = addr['address']

        for pod in pods:
            pod_name = pod['metadata']['name']
            if self.cb_cluster_name in pod_name:
                pod_node = pod['spec']['nodeName']
                pod_node_ip = host_to_ip[pod_node]
                pod_host_name = f"{pod_name}.{self.cb_cluster_name}.default.svc"
                host_to_ip[pod_host_name] = pod_node_ip
                host_to_ip[pod_name] = pod_node_ip
                host_to_ip[pod_node_ip] = pod_node_ip
                for svc_dict in svcs:
                    if svc_dict['metadata']['name'] == pod_name:
                        forwarded_ports = {
                            str(port_dict['targetPort']): str(port_dict['nodePort'])
                            for port_dict in svc_dict['spec']['ports']
                        }
                        ports = {
                            str(port_dict['nodePort']): str(port_dict['nodePort'])
                            for port_dict in svc_dict['spec']['ports']
                        }

                        port_translation[pod_node_ip] = dict(ports, **forwarded_ports)
                        break
            elif "sync-gateway" in pod_name:
                pod_node = pod["spec"]["nodeName"]
                pod_node_ip = host_to_ip[pod_node]
                host_to_ip[pod_name] = pod_node_ip
                host_to_ip[pod_node_ip] = pod_node_ip
                for svc_dict in svcs:
                    if svc_dict["metadata"]["name"] == "syncgateway-service":
                        forwarded_ports = {
                            str(port_dict["targetPort"]): str(port_dict["nodePort"])
                            for port_dict in svc_dict["spec"]["ports"]
                        }
                        ports = {
                            str(port_dict["nodePort"]): str(port_dict["nodePort"])
                            for port_dict in svc_dict["spec"]["ports"]
                        }
                        port_translation[pod_node_ip] = dict(ports, **forwarded_ports)
                        break
        return host_to_ip, port_translation

    def get_nodes_with_service(self, service: str) -> list[str]:
        server_pods = self.get_pods(selector=f"app=couchbase,couchbase_service_{service}=enabled")
        service_ips = []
        for pod in server_pods:
            try:
                node_name = pod["spec"]["nodeName"]
                node_ip = self.k8s_client(
                    f"get node {node_name} "
                    '-o jsonpath={.status.addresses[?(@.type=="ExternalIP")].address}'
                )[0].decode("utf-8")
                service_ips.append(node_ip)
            except Exception:
                pass

        return service_ips

    def start_celery_worker(self,
                            worker_name,
                            worker_hostname,
                            broker_url):
        cmd = (
            "C_FORCE_ROOT=1 "
            "PYTHONOPTIMIZE=1 "
            "PYTHONWARNINGS=ignore "
            "WORKER_TYPE=remote "
            f"BROKER_URL={broker_url} "
            "nohup env/bin/celery -A perfrunner.helpers.worker worker"
            f" -l INFO -Q {worker_hostname} -n {worker_hostname}"
            f" --discard &>worker_{worker_name}.log &"
        )
        self.kubectl_exec(worker_name, cmd)

    def terminate_client_pods(self, worker_path):
        try:
            self.delete_from_file(worker_path)
            self.wait_for_pods_deleted("worker")
        except Exception as ex:
            logger.info(ex)

    def pull_perfrunner_patch(self, cherrypick: str = None):
        pull_cmd = "git pull origin master"
        if cherrypick:
            pull_cmd = f"{pull_cmd} && {cherrypick}"
        workers = self.get_worker_pods()
        for worker in workers:
            self.kubectl_exec(
                worker,
                pull_cmd,
            )
            self.kubectl_exec(worker, "make docker-cloud-worker")

    def detect_core_dumps(self):
        return {}

    def enable_cpu(self):
        pass

    def collect_info(self, timeout: int = 1200, task_regexp: str = None):
        pass

    def get_pprof_files(self, worker_home: str):
        pass

    def reset_memory_settings(self, host_string: str):
        pass

    def upgrade_couchbase_server(self, target_version: str):
        new_spec = json.dumps({"spec": {"image": target_version}}, separators=(",", ":"))
        cmd = f"patch --type=merge cbc {self.cb_cluster_name} -p {new_spec}"
        self.k8s_client(cmd)

    def get_current_server_version(self) -> str:
        cluster = self.get_cluster()
        return cluster.get("status", {}).get("currentVersion")

    def cordon_a_node(self, node: str):
        logger.info(f"Cordoning node {node}")
        self.k8s_client(f"cordon {node}")

    def uncordon_a_node(self, node: str):
        logger.info(f"Uncordoning node {node}")
        self.k8s_client(f"uncordon {node}")

    def drain_a_node(self, node: str):
        logger.info(f"Draining node {node}")
        self.k8s_client(f"drain --ignore-daemonsets --delete-emptydir-data {node}")

    def cloud_put_certificate(self, cert, worker_home):
        for worker in self.get_worker_pods():
            self.k8s_client(f"cp {cert} default/{worker}:{worker_home}/")

    def generate_ssl_keystore(self, root_certificate: str, keystore_file: str,
                              storepass: str, worker_home: str,
                              client_bundle: Optional[str] = None):
        logger.warning("Keystore generation is not implemented on dynamic infrastructure, so "
                       f"{keystore_file} will be missing on the worker pods. Any SSL workload "
                       "pointed at it is expected to fail the handshake.")

    # Networking and load balancing
    def setup_lb_controller(self, cert_manager_version: str, lbc_file: str, lbc_ingclass_file: str):
        # Install cert-manager
        self.create_from_file(
            f"https://github.com/cert-manager/cert-manager/releases/download/v{cert_manager_version}/cert-manager.yaml",
            command="apply",
            options="--validate=false",
        )
        self.wait_for_pods_ready("cert-manager", 1, namespace="cert-manager", timeout=300)
        self.wait_for_pods_ready("cert-manager-webhook", 1, namespace="cert-manager", timeout=300)

        # Install load-balancer controller
        self.create_from_file(lbc_file, command="apply")
        self.create_from_file(lbc_ingclass_file, command="apply")
        self.wait_for_pods_ready(
            "aws-load-balancer-controller", 1, namespace="kube-system", timeout=300
        )

    def create_ingresses(self, lb_scheme: str, cng_enabled: bool = False):
        with IngressFile(self.cb_cluster_name) as ingress:
            ingress.configure_ingress(cng_enabled, lb_scheme, self._certificate_arn)
            ingress_file = ingress.dest_file

        self.create_from_file(ingress_file)

    def get_external_service_dns(self) -> str:
        return self.k8s_client(
            f"get service {self.cb_cluster_name}-ui "
            "-o jsonpath={.status.loadBalancer.ingress[0].hostname}",
            split_lines=False,
        ).decode("utf8")
