import base64
import json
import math
import os
import shlex
import time
from collections import namedtuple
from collections.abc import Iterator
from json import JSONDecodeError
from typing import Callable, Literal, Optional, Union
from urllib.parse import urlparse

import requests
from capella.columnar.CapellaAPI import CapellaAPI as CapellaAPIColumnar
from capella.dedicated.CapellaAPI import CapellaAPI as CapellaAPIDedicated
from decorator import decorator
from requests.exceptions import ConnectionError

from logger import logger
from perfrunner.helpers.misc import (
    iter_prometheus_samples,
    my_public_ip,
    parse_duration_to_secs,
    pretty_dict,
    remove_nulls,
)
from perfrunner.helpers.remote import RemoteHelper
from perfrunner.helpers.x509 import SSLCertificate
from perfrunner.settings import BucketSettings, ClusterSpec
from perfrunner.utils.terraform import SERVICES_CAPELLA_TO_PERFRUNNER, ControlPlaneManager

MAX_RETRY = 20
RETRY_DELAY = 10
# Bounds a hung request; a Timeout is retried like a connection error.
REST_TIMEOUT = 300

# Used ports, named to match doc:
# https://docs.couchbase.com/server/current/install/install-ports.html#detailed-port-description
REST_PORT = 8091
REST_PORT_SSL = 18091
ANALYTICS_PORT = 8095
ANALYTICS_PORT_SSL = 18095
ANALYTICS_ADMIN_PORT = 9110
ANALYTICS_ADMIN_PORT_SSL = 19110
EVENTING_PORT = 8096
EVENTING_PORT_SSL = 18096
FTS_PORT = 8094
FTS_PORT_SSL = 18094
INDEXING_PORT = 9102
INDEXING_PORT_SSL = 19102
QUERY_PORT = 8093
QUERY_PORT_SSL = 18093
SGW_ADMIN_PORT = 4985
SGW_PUBLIC_PORT = 4984
SGW_METRICS_PORT = 4986
SGW_APPSERVICE_METRICS_PORT = 4988
SGW_APPSERVICE_SPLIT_ENDPOINTS_PORT = 443  # See ClusterSpec.sgw_split_endpoints

# Elasticsearch
ELASTICSEARCH_REST_PORT = 9200
ELASTICSEARCH_REST_PORT_SSL = 19200

# CNG Ports
CNG_DATA_PORT = 18098


# Secret values (e.g. AWS keys injected into external-collection DDL) that must never appear in
# logs, since server error responses can echo the failing statement.
_SENSITIVE_STRINGS: set[str] = set()


def register_sensitive(*values: str):
    """Register secret values to be scrubbed from any logged REST response."""
    _SENSITIVE_STRINGS.update(v for v in values if v)


def redact(text) -> str:
    """Replace any registered secret value in `text` before it is logged."""
    text = text if isinstance(text, str) else str(text)
    for secret in _SENSITIVE_STRINGS:
        text = text.replace(secret, "***REDACTED***")
    return text


@decorator
def retry(method: Callable, *args, **kwargs):
    r = namedtuple('request', ['url', 'text'])('', '')
    url = kwargs.get('url')
    for attempt in range(1, MAX_RETRY + 1):
        try:
            r = method(*args, **kwargs)
            r.raise_for_status()
            return r
        except (ConnectionError, requests.exceptions.Timeout) as e:
            logger.warning(
                f"{type(e).__name__} on {url} (attempt {attempt}/{MAX_RETRY}), "
                f"retrying in {RETRY_DELAY * 2}s: {e}"
            )
            time.sleep(RETRY_DELAY * 2)
            continue
        except requests.exceptions.HTTPError as e:
            logger.warning(e)
            # `r` is still the placeholder if `method` raised from inside raise_for_status(),
            # so prefer the response carried on the exception.
            resp = e.response if e.response is not None else r
            logger.warning(redact(getattr(resp, "text", "")))
            logger.warning(f"Retrying {getattr(resp, 'url', url)}")
            time.sleep(RETRY_DELAY)
    logger.interrupt(f"Request {url} failed after {MAX_RETRY} attempts")


class RestHelper:
    def __new__(cls, cluster_spec: ClusterSpec, use_tls: bool):
        if cluster_spec.dynamic_infrastructure:
            return KubernetesRestHelper(cluster_spec, use_tls)
        elif cluster_spec.capella_infrastructure:
            if cluster_spec.columnar_infrastructure:
                return CapellaColumnarRestHelper(cluster_spec)
            return CapellaProvisionedRestHelper(cluster_spec)
        else:
            return DefaultRestHelper(cluster_spec, use_tls)


class RestBase:
    def __init__(self, cluster_spec: ClusterSpec, use_tls: bool):
        self.rest_username, self.rest_password = cluster_spec.rest_credentials
        self.auth = self.rest_username, self.rest_password
        self.cluster_spec = cluster_spec
        self.use_tls = use_tls
        # (cert_path, key_path) tuple for mTLS client-cert auth, attached to
        # every request. Auto-detected here so all independently-constructed
        # RestHelpers pick it up: once a client cert exists (ssl_mode=auth),
        # a cluster with mandatory clientCertAuth rejects plain user/password
        # auth over HTTPS.
        self.client_cert = SSLCertificate.client_cert_pair()

    def _set_auth(self, **kwargs) -> tuple[str, str]:
        return self.auth

    def _get(self, **kwargs) -> requests.Response:
        kwargs.setdefault("auth", self._set_auth(**kwargs))
        kwargs.setdefault("cert", self.client_cert)
        kwargs.setdefault("timeout", REST_TIMEOUT)
        return requests.get(verify=False, **kwargs)

    @retry
    def get(self, **kwargs) -> requests.Response:
        return self._get(**kwargs)

    def _post(self, **kwargs) -> requests.Response:
        kwargs.setdefault("auth", self._set_auth(**kwargs))
        kwargs.setdefault("cert", self.client_cert)
        return requests.post(verify=False, **kwargs)

    @retry
    def post(self, **kwargs) -> requests.Response:
        return self._post(**kwargs)

    def _session_post(self, session: requests.Session, **kwargs) -> requests.Response:
        kwargs.setdefault("auth", self._set_auth(**kwargs))
        kwargs.setdefault("cert", self.client_cert)
        return session.post(verify=False, **kwargs)

    @retry
    def session_post(self, session: requests.Session, **kwargs) -> requests.Response:
        return self._session_post(session, **kwargs)

    def _put(self, **kwargs) -> requests.Response:
        kwargs.setdefault("auth", self._set_auth(**kwargs))
        kwargs.setdefault("cert", self.client_cert)
        return requests.put(verify=False, **kwargs)

    @retry
    def put(self, **kwargs) -> requests.Response:
        return self._put(**kwargs)

    def _delete(self, **kwargs) -> requests.Response:
        kwargs.setdefault("auth", self._set_auth(**kwargs))
        kwargs.setdefault("cert", self.client_cert)
        return requests.delete(verify=False, **kwargs)

    def delete(self, **kwargs) -> requests.Response:
        return self._delete(**kwargs)

    def _patch(self, **kwargs) -> requests.Response:
        kwargs.setdefault("auth", self._set_auth(**kwargs))
        kwargs.setdefault("cert", self.client_cert)
        return requests.patch(verify=False, **kwargs)

    @retry
    def patch(self, **kwargs) -> requests.Response:
        return self._patch(**kwargs)

    def _get_api_url(self, host: str, path: str,
                     plain_port: str = REST_PORT, ssl_port: str = REST_PORT_SSL) -> str:
        """Return a url in the form of `{proto}://{host}:{port}/{path}`."""
        port, proto = (ssl_port, 'https') if self.use_tls else (plain_port, 'http')

        return f"{proto}://{host}:{port}/{path.lstrip('/')}"


class DefaultRestHelper(RestBase):
    def __init__(self, cluster_spec: ClusterSpec, use_tls: bool):
        super().__init__(cluster_spec=cluster_spec, use_tls=use_tls)

    def _set_service_path(
        self, host: str, service: Literal["data", "index", "cbas"], path: Union[str, list[str]]
    ):
        logger.info(f"Configuring {service} path on {host}: {path}")

        api = self._get_api_url(host=host, path="nodes/self/controller/settings")
        setting = f"{service}_path" if service != "data" else "path"
        data = {setting: path}
        self.post(url=api, data=data)

    def set_data_path(self, host: str, path: str):
        self._set_service_path(host, "data", path)

    def set_index_path(self, host: str, path: str):
        self._set_service_path(host, "index", path)

    def set_analytics_paths(self, host: str, paths: list[str]):
        self._set_service_path(host, "cbas", paths)

    def set_legacy_password_policy(self, host: str):
        logger.info(f"Setting legacy password policy: {host}")

        api = self._get_api_url(host=host, path="settings/passwordPolicy")
        data = {
            "minLength": 6,
            "enforceUppercase": "false",
            "enforceLowercase": "false",
            "enforceDigits": "false",
            "enforceSpecialChars": "false",
        }
        self.post(url=api, data=data)

    def set_auth(self, host: str):
        logger.info(f"Configuring cluster authentication: {host}")

        api = self._get_api_url(host=host, path="settings/web")
        data = {"username": self.rest_username, "password": self.rest_password, "port": "SAME"}
        self.post(url=api, data=data)

    def set_cluster_name(self, host: str, cluster_name: str):
        logger.info(f"Configuring cluster object name on {host}: {cluster_name}")

        api = self._get_api_url(host=host, path="pools/default")
        data = {"clusterName": cluster_name}
        self.post(url=api, data=data)

    def rename(self, host: str, new_host: str = None):
        new_host = new_host or host
        logger.info(f"Changing server name: {host} -> {new_host}")

        api = self._get_api_url(host=host, path="node/controller/rename")
        data = {"hostname": new_host}
        self.post(url=api, data=data)

    def set_alternate_address(self, host: str, alternate_address: str):
        logger.info(f"Setting alternate address for {host}: {alternate_address}")
        api = self._get_api_url(host=host, path="node/controller/setupAlternateAddresses/external")
        data = {"hostname": alternate_address}
        self.put(url=api, data=data)

    def _set_service_mem_quota(
        self,
        host: str,
        service: Literal["data", "index", "fts", "cbas", "eventing", "query"],
        mem_quota: int,
    ):
        logger.info(f"Configuring {service} RAM quota: {mem_quota} MB")

        api = self._get_api_url(host=host, path="pools/default")
        setting = f"{service}MemoryQuota" if service != "data" else "memoryQuota"
        data = {setting: mem_quota}
        self.post(url=api, data=data)

    def set_kv_mem_quota(self, host: str, mem_quota: str):
        self._set_service_mem_quota(host, "data", mem_quota)

    def set_index_mem_quota(self, host: str, mem_quota: int):
        self._set_service_mem_quota(host, "index", mem_quota)

    def set_fts_index_mem_quota(self, host: str, mem_quota: int):
        self._set_service_mem_quota(host, "fts", mem_quota)

    def set_analytics_mem_quota(self, host: str, mem_quota: int):
        self._set_service_mem_quota(host, "cbas", mem_quota)

    def set_eventing_mem_quota(self, host: str, mem_quota: int):
        self._set_service_mem_quota(host, "eventing", mem_quota)

    def set_query_mem_quota(self, host: str, mem_quota: int):
        self._set_service_mem_quota(host, "query", mem_quota)

    def set_query_settings(self, host: str, override_settings: dict):
        api = self._get_api_url(
            host=host, path="admin/settings", plain_port=QUERY_PORT, ssl_port=QUERY_PORT_SSL
        )

        current_settings = self.get(url=api).json()
        updated_settings = {}
        for override, value in override_settings.items():
            if override not in current_settings:
                logger.error(f"Cannot change query setting {override} to {value}, setting invalid")
                continue
            updated_settings[override] = value
            logger.info(f"Changing {override} to {value}")
        self.post(url=api, data=json.dumps(updated_settings), timeout=60)

    def get_query_settings(self, host: str) -> dict:
        api = self._get_api_url(
            host=host, path="admin/settings", plain_port=QUERY_PORT, ssl_port=QUERY_PORT_SSL
        )

        return self.get(url=api).json()

    def trigger_fusion_sync(self, host: str):
        logger.info(f"Triggering fusion sync on {host}")
        api = self._get_api_url(host=host, path="controller/fusion/syncLogStore")
        self.post(url=api)

    def set_index_settings(self, host: str, settings: dict):
        api = self._get_api_url(
            host=host, path="settings", plain_port=INDEXING_PORT, ssl_port=INDEXING_PORT_SSL
        )
        count = 0
        curr_settings = self.get_index_settings(host)
        for option, value in settings.items():
            if option in curr_settings:
                if "enableInMemoryCompression" in option and not value:
                    while count <= 10:
                        compression = self.get_index_settings(host)[option]
                        if compression:
                            logger.info(f"current compression settings {compression}")
                            break
                        else:
                            time.sleep(30)
                            compression = self.get_index_settings(host)[option]
                        count += 1
                    if count == 10:
                        raise Exception("Unable to set compression disabled after 5 min")
                logger.info(f"Changing {option} to {value}")
                self.post(url=api, data=json.dumps({option: value}))
            else:
                logger.warning(f"Skipping unknown option: {option}")

    def set_planner_settings(self, host: str, settings: dict):
        logger.info(f"Changing host {host} to {settings}")
        url = self._get_api_url(host=host, path='settings/planner', plain_port=INDEXING_PORT,
                                ssl_port=INDEXING_PORT_SSL)
        self.post(url=url, data=settings)

    def get_index_metadata(self, host: str) -> dict:
        url = self._get_api_url(host=host, path='getLocalIndexMetadata',
                                plain_port=INDEXING_PORT, ssl_port=INDEXING_PORT_SSL)
        return self.get(url=url).json()

    def get_index_settings(self, host: str) -> dict:
        url = self._get_api_url(host=host, path='settings?internal=ok',
                                plain_port=INDEXING_PORT, ssl_port=INDEXING_PORT_SSL)
        return self.get(url=url).json()

    def get_gsi_stats(self, host: str) -> dict:
        url = self._get_api_url(host=host, path='stats',
                                plain_port=INDEXING_PORT, ssl_port=INDEXING_PORT_SSL)
        return self.get(url=url).json()

    def create_index(self, host: str, bucket: str, name: str, field: str,
                     storage: str = 'memdb', scope: str = '_default',
                     collection: str = '_default'):
        data = {
            "index": {
                "bucket": bucket,
                "scope": scope,
                "collection": collection,
                "using": storage,
                "name": name,
                "secExprs": [f"`{field}`"],
                "exprType": "N1QL",
                "isPrimary": False,
                "where": "",
                "deferred": False,
                "partitionKey": "",
                "partitionScheme": "SINGLE",
            },
            "type": "create",
            "version": 1,
        }
        logger.info(f"Creating index {pretty_dict(data)}")
        url = self._get_api_url(host=host, path='createIndex', plain_port=INDEXING_PORT,
                                ssl_port=INDEXING_PORT_SSL)
        self.post(url=url, data=json.dumps(data))

    def set_services(self, host: str, services: str):
        logger.info(f"Configuring services on {host}: {services}")

        api = self._get_api_url(host=host, path="node/controller/setupServices")
        data = {'services': services}
        self.post(url=api, data=data)

    def add_node(self, host: str, new_host: str, services: str = None):
        """
        Add a new node to the cluster with the given services.

        Args:
            host: The host of the cluster to add the node to.
            new_host: The hostname of the new node to add.
            services: A comma separated list of services to add to the new node.
            If None, kv will be set. If empty string, nothing will be set (Arbiter node).
        """
        logger.info(f"Adding new node: {new_host}, services: {services}")
        data = {
            'hostname': new_host,
            'user': self.rest_username,
            'password': self.rest_password,
            'services': services,
        }

        url = self._get_api_url(host=host, path='controller/addNode')
        self.post(url=url, data=data)

    def add_node_to_group(self, host: str, new_host: str, services: str = None, group: str = None):
        logger.info(f"Adding new node: {new_host} to group {group}")
        server_group_info = self.get_server_group_info(host)["groups"]
        for group_info in server_group_info:
            if group_info['name'] == group:
                add_node_uri = group_info['addNodeURI']
                break

        data = {
            'hostname': new_host,
            'user': self.rest_username,
            'password': self.rest_password,
            'services': services,
        }

        url = self._get_api_url(host=host, path=add_node_uri[1:])
        self.post(url=url, data=data)

    def rebalance(
        self,
        host: str,
        known_nodes: list[str],
        ejected_nodes: list[str],
        topology: dict = {},
    ):
        known_nodes = ','.join(map(self.get_otp_node_name, known_nodes))
        ejected_nodes = ','.join(map(self.get_otp_node_name, ejected_nodes))
        data = {
            'knownNodes': known_nodes,
            'ejectedNodes': ejected_nodes
        }

        if topology:
            for svc_topology, nodes in topology.items():
                data[svc_topology] = ",".join(map(self.get_otp_node_name, nodes))

        logger.info(f"Starting rebalance with payload: {pretty_dict(data)}")

        url = self._get_api_url(host=host, path='controller/rebalance')
        self.post(url=url, data=data)

    def increase_bucket_limit(self, host: str, num_buckets: int):
        logger.info(f"increasing bucket limit to {num_buckets}")

        data = {
            'maxBucketCount': num_buckets
        }

        url = self._get_api_url(host=host, path='internalSettings')
        self.post(url=url, data=data)

    def get_counters(self, host: str) -> dict:
        return self.get(url=self._get_api_url(host=host, path='pools/default')).json()['counters']

    def is_balanced(self, host: str) -> bool:
        logger.info(f"Checking if cluster is balanced using rebalance counters ({host})")
        counters = self.get_counters(host)
        logger.info(f"counters : {counters}")
        return counters.get("rebalance_start", 0) == counters.get("rebalance_success", 0)

    def get_failover_counter(self, host: str) -> int:
        logger.info(f"Checking failover counter ({host})")
        counters = self.get_counters(host)
        return counters.get('failover_node')

    def get_tasks(self, host: str) -> dict:
        return self.get(url=self._get_api_url(host=host, path='pools/default/tasks')).json()

    def get_task_status(self, host: str, task_type: str) -> tuple[bool, float]:
        for task in self.get_tasks(host):
            if task['type'] == task_type:
                is_running = task['status'] == 'running'
                progress = task.get('progress')
                return is_running, progress
        return False, 0

    def get_xdcrlink_status(self, host: str, task_type: str, uuid: str) -> tuple[bool, float]:
        for task in self.get_tasks(host):
            if task['type'] == task_type and uuid in task['target']:
                is_running = task['status'] == 'running'
                progress = task.get('progress')
                return is_running, progress
        return False, 0

    def get_xdcr_replication_id(self, host: str):
        replication_id = ''
        for task in self.get_tasks(host):
            if 'settingsURI' in task:
                replication_id = task['settingsURI']
        return replication_id.split('/')[-1]

    def bypass_encryption_config(self, host: str):
        logger.info("Enabling encryption config restrictions bypass")
        self.run_diag_eval(host, 'ns_config:set(test_bypass_encr_cfg_restrictions, true).')

    def create_encryption_key(self, host: str, name: str, key_type: str, data: dict,
                              usage: Optional[list[str]] = None) -> str:
        if usage is None:
            usage = ["bucket-encryption", "config-encryption"]
        payload = {
            "type": key_type,
            "usage": usage,
            "data": data,
            "name": name,
        }
        logger.info(f"Creating encryption key with payload: {pretty_dict(payload)}")
        url = self._get_api_url(host=host, path="settings/encryptionKeys")
        secret_id = self.post(url=url, data=json.dumps(payload)).json()["id"]
        logger.info(f"Created encryption key with ID: {secret_id}")
        return secret_id

    def get_encryption_keys(self, host: str) -> list[dict]:
        """Return all cluster-level encryption keys (id, name, type, ...)."""
        url = self._get_api_url(host=host, path="settings/encryptionKeys")
        return self.get(url=url).json()

    def find_encryption_key_id_by_name(self, host: str, name: str) -> Optional[str]:
        """Return the id of the encryption key named ``name``, or None if absent."""
        try:
            keys = self.get_encryption_keys(host)
        except Exception as e:
            logger.warning(f"Failed to list encryption keys on {host}: {e}")
            return None
        for key in keys:
            if key.get("name") == name:
                return str(key.get("id"))
        return None

    def set_credential_store(
        self,
        host: str,
        config_encryption_override: bool = False,
        n2n_encryption_override: bool = True,
    ):
        """Apply the one-time credential-store settings required before creating credentials.

        n2nEncryptionOverride=true lets credentials be stored without full node-to-node
        encryption; configEncryptionOverride=false keeps the strict config-encryption link.
        """
        payload = {
            "configEncryptionOverride": config_encryption_override,
            "n2nEncryptionOverride": n2n_encryption_override,
        }
        url = self._get_api_url(host=host, path="settings/credentialStore")
        logger.info(f"Configuring credential store: {payload}")
        return self.put(url=url, json=payload)

    def create_credential(
        self,
        host: str,
        cred_id: str,
        cred_type: str,
        fields: dict,
        allowed_services: Optional[list[str]] = None,
        allowed_urls: Optional[list[str]] = None,
        secret_fields: Optional[list[str]] = None,
    ):
        """Create a named credential in ns_server's credential store.

        External collections store their object-store (S3/GCS/Azure) access credentials this way;
        the Query service references them by name (AT <cred_id>) in CREATE CATALOG /
        CREATE EXTERNAL COLLECTION. `allowed_urls` restricts an http credential to the given
        endpoints (e.g. the AI_RERANK provider URI). `secret_fields` names the fields to redact
        from logs; all field values are redacted if it is not given.
        """
        payload = {"type": cred_type, "fields": fields}
        guardrails = {}
        if allowed_services:
            guardrails["allowedServices"] = allowed_services
        if allowed_urls:
            guardrails["urlWhitelist"] = {"allowedUrls": allowed_urls}
        if guardrails:
            payload["guardrails"] = guardrails
        secrets = fields if secret_fields is None else {f: fields[f] for f in secret_fields}
        register_sensitive(*[str(v) for v in secrets.values()])
        url = self._get_api_url(host=host, path=f"settings/credentials/{cred_id}")
        logger.info(f"Creating credential '{cred_id}' (type={cred_type}) in credential store")
        return self.post(url=url, json=payload)

    def set_query_curl_allowlist(self, host: str, allowed_urls: list[str]):
        """Restrict N1QL CURL() and AI functions to the given URLs."""
        url = self._get_api_url(host=host, path="settings/querySettings/curlAllowlist")
        logger.info(f"Configuring query curl allowlist: {allowed_urls}")
        return self.post(
            url=url,
            json={"all_access": False, "allowed_urls": allowed_urls, "disallowed_urls": []},
        )

    def grant_service_credential_consumer(self, host: str, service: str, cred_id: str):
        """Grant a service (e.g. n1ql) the credential_consumer role for a credential."""
        url = self._get_api_url(host=host, path=f"settings/rbac/services/{service}/roles")
        logger.info(f"Granting {service} credential_consumer[{cred_id}]")
        return self.put(url=url, data={"roles": f"credential_consumer[{cred_id}]"})

    def rest_encrypt_bucket(self, host: str, bucket: str, secret_id: str):
        url = self._get_api_url(host=host, path=f"pools/default/buckets/{bucket}")
        data = {"encryptionAtRestKeyId": secret_id}
        logger.info(f"Encrypting bucket {bucket} with key {secret_id}")
        self.post(url=url, data=data)

    def get_bucket_uuid(self, host: str, bucket: str) -> Optional[str]:
        logger.info(f"Getting UUID for bucket {bucket}")
        url = self._get_api_url(host=host, path=f"pools/default/buckets/{bucket}")
        bucket_uuid = self.get(url=url).json().get("uuid")
        logger.info(f"UUID for bucket {bucket}: {bucket_uuid}")
        return bucket_uuid

    def set_max_deks(self, host: str, bucket: str, max_deks: int):
        if (bucket_uuid := self.get_bucket_uuid(host, bucket)) is None:
            logger.interrupt(f"UUID for bucket {bucket} not found. Cannot set max DEKs.")
            return

        logger.info(f"Setting max DEKs for bucket {bucket}: {max_deks}")
        dek_kind = f'{{bucketDek, <<"{bucket_uuid}">>}}'
        self.run_diag_eval(
            host,
            f"ns_config:set({{cb_cluster_secrets, {{max_dek_num, {dek_kind}}}}}, {max_deks}).",
        )

    def configure_dek(self, host: str, bucket: str, interval_secs: int, lifetime_secs: int):
        if interval_secs <= 0 or lifetime_secs <= 0:
            raise ValueError("DEK interval and lifetime must be positive.")

        url = self._get_api_url(host=host, path=f"pools/default/buckets/{bucket}")
        data = {
            "encryptionAtRestDekRotationInterval": interval_secs,
            "encryptionAtRestDekLifetime": lifetime_secs,
        }
        logger.info(
            f"Setting DEK rotation settings for bucket {bucket} (in seconds): {pretty_dict(data)}"
        )
        self.post(url=url, data=data)

    def force_dek_rotation(self, host: str, bucket: str):
        """Force an immediate DEK rotation + drop for the bucket.

        Per Couchbase docs, this endpoint creates a new DEK, re-encrypts all
        data with it, and deletes the old DEK -- giving us the full
        num_keys: 1 -> 2 -> 1 cycle in a single deterministic call.

        Ref: https://docs.couchbase.com/server/current/rest-api/security/
             encryption-at-rest/drop-encryption-deks.html
        """
        url = self._get_api_url(
            host=host, path=f"controller/dropEncryptionAtRestDeks/bucket/{bucket}"
        )
        logger.info(f"Forcing DEK rotation + drop for bucket {bucket}")
        return self.post(url=url, data="")

    def delete_bucket(self, host: str, name: str):
        logger.info(f"Deleting new bucket: {name}")
        self.delete(url=self._get_api_url(host=host, path=f"pools/default/buckets/{name}"))

    def create_bucket(
        self,
        host: str,
        name: str,
        ram_quota: int,
        replica_number: int,
        replica_index: int,
        eviction_policy: str,
        bucket_type: str,
        magma_seq_tree_data_block_size: int = 0,
        backend_storage: Optional[str] = None,
        conflict_resolution_type: Optional[str] = None,
        compression_mode: Optional[str] = None,
        history_seconds: int = 0,
        history_bytes: int = 0,
        max_ttl: int = 0,
    ) -> requests.Response:
        logger.info(f"Adding new bucket: {name}")

        data = {
            'name': name,
            'bucketType': bucket_type,
            'ramQuotaMB': ram_quota,
            'evictionPolicy': eviction_policy,
            'flushEnabled': 1,
            'replicaNumber': replica_number,
        }

        if bucket_type == BucketSettings.BUCKET_TYPE:
            data['replicaIndex'] = replica_index

        if conflict_resolution_type:
            data['conflictResolutionType'] = conflict_resolution_type

        if compression_mode:
            data['compressionMode'] = compression_mode

        if backend_storage:
            data['storageBackend'] = backend_storage

        if magma_seq_tree_data_block_size:
            data['magmaSeqTreeDataBlockSize'] = magma_seq_tree_data_block_size

        if history_seconds:
            data['historyRetentionSeconds'] = history_seconds

        if history_bytes:
            data['historyRetentionBytes'] = history_bytes

        if max_ttl:
            data['maxTTL'] = max_ttl

        logger.info(f"Bucket configuration: {pretty_dict(data)}")

        url = self._get_api_url(host=host, path='pools/default/buckets')
        self.post(url=url, data=data)

    def flush_bucket(self, host: str, bucket: str, retry: bool = True):
        """Flush a bucket; retry=False sends doFlush once and raises on an error response."""
        logger.info(f"Flushing bucket: {bucket}")
        url = self._get_api_url(
            host=host, path=f"pools/default/buckets/{bucket}/controller/doFlush"
        )
        if retry:
            self.post(url=url)
        else:
            self._post(url=url).raise_for_status()

    def configure_auto_compaction(self, host, settings):
        logger.info(f"Applying auto-compaction settings: {settings}")
        data = {
            'databaseFragmentationThreshold[percentage]': settings.db_percentage,
            'viewFragmentationThreshold[percentage]': settings.view_percentage,
            'parallelDBAndViewCompaction': str(settings.parallel).lower(),
            'magmaFragmentationPercentage': settings.magma_fragmentation_percentage
        }
        url = self._get_api_url(host=host, path='controller/setAutoCompaction')
        self.post(url=url, data=data)

    def get_auto_compaction_settings(self, host: str) -> dict:
        return self.get(url=self._get_api_url(host=host, path='settings/autoCompaction')).json()

    def get_bucket_stats(self, host: str, bucket: str) -> dict:
        url = self._get_api_url(host=host, path=f"pools/default/buckets/{bucket}/stats")
        return self.get(url=url).json()

    def get_scope_and_collection_items(self, host: str, bucket: str, scope: str,
                                       coll: str = None) -> dict:
        api = (
            f"pools/default/stats/range/kv_collection_item_count?bucket={bucket}&"
            f"scope={scope}&start=-1"
        )
        if coll:
            api += f"&collection={coll}"

        return self.get(url=self._get_api_url(host=host, path=api)).json()

    def get_dcp_replication_items(self, host: str, bucket: str) -> dict:
        api = (
            f"pools/default/stats/range/kv_dcp_items_remaining?bucket={bucket}&"
            "connection_type=replication&aggregationFunction=sum"
        )
        return self.get(url=self._get_api_url(host=host, path=api)).json()

    def get_dcp_replication_items_v2(self, host: str, bucket: str) -> dict:
        api = (
            f"pools/default/stats/range/kv_dcp_items_remaining?bucket={bucket}"
            "&connection_type=replication&nodesAggregation=sum"
        )
        return self.get(url=self._get_api_url(host=host, path=api)).json()

    def get_xdcr_stats(self, host: str, bucket: str) -> dict:
        api = f'pools/default/buckets/@xdcr-{bucket}/stats'
        return self.get(url=self._get_api_url(host=host, path=api)).json()

    def get_xdcr_changes_left_total(self, host: str, bucket: str) -> int:
        api = 'pools/default/stats/range/xdcr_changes_left_total?' \
            f'sourceBucketName={bucket}&pipelineType=Main'
        resp = self.get(url=self._get_api_url(host=host, path=api)).json()
        if data := resp["data"]:
            return sum(int(series["values"][-1][1]) for series in data)
        return -1

    def get_xdcr_docs_written_total(self, host: str, bucket: str) -> int:
        api = 'pools/default/stats/range/xdcr_docs_written_total?' \
            f'sourceBucketName={bucket}&pipelineType=Main'
        resp = self.get(url=self._get_api_url(host=host, path=api)).json()
        return int(resp["data"][0]["values"][-1][1])

    def get_xdcr_docs_received_from_dcp_total(self, host: str, bucket: str) -> int:
        api = 'pools/default/stats/range/xdcr_docs_received_from_dcp_total?' \
            f'sourceBucketName={bucket}&pipelineType=Main'
        resp = self.get(url=self._get_api_url(host=host, path=api)).json()
        return int(resp["data"][0]["values"][-1][1])

    def xdcr_mobile_docs_filtered_total(self, host: str, bucket: str) -> int:
        api = 'pools/default/stats/range/xdcr_mobile_docs_filtered_total?' \
            f'sourceBucketName={bucket}&pipelineType=Main'
        resp = self.get(url=self._get_api_url(host=host, path=api)).json()
        return int(resp["data"][0]["values"][-1][1])

    def get_xdcr_changes_left_link(self, host: str, bucket: str, link: str) -> int:
        api = 'pools/default/stats/range/xdcr_changes_left_total?' \
            f'sourceBucketName={bucket}&pipelineType=Main&targetClusterUUID={link}'
        resp = self.get(url=self._get_api_url(host=host, path=api)).json()
        if resp["data"] != []:
            return int(resp["data"][0]["values"][-1][1])
        return -1

    def get_xdcr_completeness(self, host: str, bucket: str, link: str) -> int:
        api = 'pools/default/stats/range/xdcr_percent_completeness?' \
            f'sourceBucketName={bucket}&pipelineType=Main&targetClusterUUID={link}'
        resp = self.get(url=self._get_api_url(host=host, path=api)).json()
        return int(float(resp["data"][0]["values"][-1][1]))

    def get_xdcr_items(self, host: str, bucket: str, link: str) -> int:
        api = 'pools/default/stats/range/xdcr_docs_written_total?' \
            f'sourceBucketName={bucket}&pipelineType=Main&targetClusterUUID={link}'
        resp = self.get(url=self._get_api_url(host=host, path=api)).json()
        return int(resp["data"][0]["values"][-1][1])

    def add_remote_cluster(self,
                           local_host: str,
                           remote_host: str,
                           name: str,
                           secure_type: str,
                           certificate: str):
        logger.info(f"Adding a remote cluster: {remote_host}")
        payload = {
            'name': name,
            'hostname': remote_host,
            'username': self.rest_username,
            'password': self.rest_password,
        }
        if secure_type:
            payload['secureType'] = secure_type
        if certificate:
            payload['demandEncryption'] = 1
            payload['certificate'] = certificate

        url = self._get_api_url(host=local_host, path='pools/default/remoteClusters')
        self.post(url=url, data=payload)

    def get_remote_clusters(self, host: str) -> list[dict]:
        logger.info('Getting remote clusters')
        url = self._get_api_url(host=host, path='pools/default/remoteClusters')
        resp = self.get(url=url)
        logger.info(f'The remote cluster response is: {resp.json()}')
        return resp.json()

    def create_replication(self, host: str, params: dict):
        logger.info(f"Starting replication with parameters {params}")
        url = self._get_api_url(host=host, path='controller/createReplication')
        self.post(url=url, data=params)

    def edit_replication(self, host: str, params: dict, replicationid: str):
        logger.info(f"Editing replication {replicationid} with parameters {params}")
        url = self._get_api_url(host=host, path=f"settings/replications/{replicationid}")
        self.post(url=url, data=params)

    def delete_replication(self, host: str, replicationid: str):
        logger.info(f"Deleting replication {replicationid}")
        url = self._get_api_url(host=host, path=f'controller/cancelXDCR/{replicationid}')
        self.delete(url=url)

    def trigger_bucket_compaction(self, host: str, bucket: str):
        logger.info(f"Triggering bucket {bucket} compaction")
        url = self._get_api_url(
            host=host, path=f"pools/default/buckets/{bucket}/controller/compactBucket"
        )
        self.post(url=url)

    def trigger_index_compaction(self, host: str, bucket: str, ddoc: str):
        logger.info(f"Triggering ddoc {ddoc} compaction, bucket {bucket}")
        api = f"pools/default/buckets/{bucket}/ddocs/_design%2F{ddoc}/controller/compactView"
        self.post(url=self._get_api_url(host=host, path=api))

    def create_ddoc(self, host: str, bucket: str, ddoc_name: str, ddoc: dict):
        logger.info(f"Creating new ddoc {ddoc_name}, bucket {bucket}")
        data = json.dumps(ddoc)
        headers = {'Content-type': 'application/json'}
        url = self._get_api_url(host=host, path=f"couchBase/{bucket}/_design/{ddoc_name}")
        self.put(url=url, data=data, headers=headers)

    def query_view(self, host: str, bucket: str, ddoc_name: str,
                   view_name: str, params: dict):
        logger.info(f"Querying view: {bucket}/_design/{ddoc_name}/_view/{view_name}")
        url = self._get_api_url(
            host=host, path=f"couchBase/{bucket}/_design/{ddoc_name}/_view/{view_name}"
        )
        self.get(url=url, params=params)

    def get_version_raw(self, host: str) -> str:
        """Get the raw version of the cluster."""
        return self.get(url=self._get_api_url(host=host, path="pools")).json()[
            "implementationVersion"
        ]

    def supports_rbac(self, host: str) -> bool:
        """Return true if the cluster supports RBAC."""
        rbac_url = self._get_api_url(host=host, path="settings/rbac/roles")
        r = self.get(url=rbac_url)
        return r.status_code == requests.codes.ok

    def get_memcached_port(self, host: str) -> int:
        logger.info(f"Getting memcached port from {host}")
        r = self.get(url=self._get_api_url(host=host, path='nodes/self')).json()
        return r['ports']['direct']

    def get_otp_node_name(self, host: str) -> str:
        logger.info(f"Getting OTP node name from {host}")
        r = self.get(url=self._get_api_url(host=host, path='nodes/self')).json()
        return r['otpNode']

    def set_internal_settings(self, host: str, data: dict):
        logger.info(f"Updating internal settings: {pretty_dict(data)}")
        url = self._get_api_url(host=host, path="internalSettings")
        self.post(url=url, data=data)

    def get_internal_settings(self, host: str) -> dict:
        logger.info(f"Getting internal settings from {host}")
        url = self._get_api_url(host=host, path="internalSettings")
        return self.get(url=url).json()

    def set_bucket_internal_settings(self, host: str, bucket: str, settings: dict):
        logger.info(f"Setting internal settings on bucket '{bucket}': {pretty_dict(settings)}")
        url = self._get_api_url(host=host, path=f"pools/default/buckets/{bucket}?internal=1")
        self.post(url=url, data=settings)

    def set_xdcr_cluster_settings(self, host: str, data: dict):
        logger.info(f"Updating xdcr cluster settings: {data}")
        url = self._get_api_url(host=host, path='settings/replications')
        self.post(url=url, data=data)

    def enable_cross_clustering_versioning(self, host: str, bucket: str):
        logger.info(f"Enabling cross clustering versioning on node: {host}")
        api = self._get_api_url(host=host, path=f"pools/default/buckets/{bucket}")
        data = {
            'enableCrossClusterVersioning': 'true'
        }
        self.post(url=api, data=data)

    def disable_cross_clustering_versioning(self, host: str, bucket: str):
        logger.info(f"Disabling cross clustering versioning on node: {host}")
        api = self._get_api_url(host=host, path=f"pools/default/buckets/{bucket}")
        data = {
            'enableCrossClusterVersioning': 'false'
        }
        self.post(url=api, data=data)

    def set_xdcr_conflict_settings(self, host: str, params: dict):
        logger.info(f"Setting XDCR conflict settings on node: {host}")
        api = self._get_api_url(host=host, path="xdcr/conflictlog")
        resp = self.post(url=api, data=params)
        logger.info(f"The resp is: {resp.json()}")

    def run_diag_eval(self, host: str, cmd: str) -> str:
        url = self._get_api_url(host=host, path='diag/eval')
        return self.post(url=url, data=cmd).text

    def get_auto_failover_settings(self, host: str) -> dict:
        logger.info(f"Getting auto-failover settings on {host}")
        url = self._get_api_url(host=host, path="settings/autoFailover")
        return self.get(url=url).json()

    def set_auto_failover(self, host: str, enabled: str, failover_timeouts: list[int],
                          disk_failover_timeout: int):
        logger.info(f"Setting auto-failover on {host} to: {enabled}")

        for timeout in failover_timeouts:
            data = {'enabled': enabled,
                    'timeout': timeout,
                    'failoverOnDataDiskIssues[enabled]': enabled,
                    'failoverOnDataDiskIssues[timePeriod]': disk_failover_timeout
                    }
            url = self._get_api_url(host=host, path='settings/autoFailover')
            r = self._post(url=url, data=data)
            if r.status_code == 200:
                return
            else:
                logger.warning(f"Auto-failover settings rejected: {r.reason}, Data: {data}")

        raise Exception('Autofailover setting combinations rejected')

    def get_certificate(self, host: str) -> str:
        logger.info(f"Getting remote certificate on host: {host}")
        r = self.get(url=self._get_api_url(host=host, path="pools/default/trustedCAs"))
        certs = "".join(cert["pem"] for cert in r.json())
        return certs

    def fail_over(self, host: str, node: str):
        logger.info(f"Failing over node: {node}")
        data = {'otpNode': self.get_otp_node_name(node)}
        url = self._get_api_url(host=host, path='controller/failOver')
        self.post(url=url, data=data)

    def graceful_fail_over(self, host: str, node: str):
        logger.info(f"Gracefully failing over node: {node}")
        data = {'otpNode': self.get_otp_node_name(node)}
        url = self._get_api_url(host=host, path='controller/startGracefulFailover')
        self.post(url=url, data=data)

    def add_back(self, host: str, node: str):
        logger.info(f"Adding node back: {node}")
        data = {'otpNode': self.get_otp_node_name(node)}
        url = self._get_api_url(host=host, path='controller/reAddNode')
        self.post(url=url, data=data)

    def set_delta_recovery_type(self, host: str, node: str):
        logger.info(f"Enabling delta recovery: {node}")
        data = {
            'otpNode': self.get_otp_node_name(node),
            'recoveryType': 'delta'  # alt: full
        }
        url = self._get_api_url(host=host, path='controller/setRecoveryType')
        self.post(url=url, data=data)

    def node_statuses(self, host: str) -> dict:
        data = self.get(url=self._get_api_url(host=host, path='nodeStatuses')).json()
        return {node: info['status'] for node, info in data.items()}

    def node_statuses_v2(self, host: str) -> dict:
        data = self.get(url=self._get_api_url(host=host, path='pools/default')).json()
        return {node['hostname']: node['status'] for node in data['nodes']}

    def get_node_stats(self, host: str, bucket: str) -> Iterator:
        api = f"pools/default/buckets/{bucket}/nodes"
        data = self.get(url=self._get_api_url(host=host, path=api)).json()
        for server in data['servers']:
            url = self._get_api_url(host=host, path=server['stats']['uri'][1:])
            node_data = self.get(url=url).json()
            yield node_data['hostname'], node_data['op']['samples']

    def get_vbmap(self, host: str, bucket: str) -> dict:
        logger.info(f"Reading vbucket map: {host}/{bucket}")
        data = self.get_bucket_info(host, bucket)

        return data['vBucketServerMap']['vBucketMap']

    def get_server_list(self, host: str, bucket: str) -> list[str]:
        data = self.get_bucket_info(host, bucket)

        return [server.split(':')[0]
                for server in data['vBucketServerMap']['serverList']]

    def get_bucket_info(self, host: str, bucket: str) -> dict:
        url = self._get_api_url(host=host, path=f"pools/default/buckets/{bucket}")
        return self.get(url=url).json()

    def bucket_exists(self, host: str, bucket: str) -> bool:
        url = self._get_api_url(host=host, path=f"pools/default/buckets/{bucket}")
        return self._get(url=url).status_code == 200

    def set_bucket_history(self, host: str, bucket: str, history_bytes: int = 0,
                           history_seconds: int = 0) -> requests.Response:
        data = {
            'historyRetentionBytes': history_bytes,
            'historyRetentionSeconds': history_seconds
        }
        url = self._get_api_url(host=host, path=f"pools/default/buckets/{bucket}")
        return self.post(url=url, data=data)

    def update_bucket_storage_backend(self, host: str, bucket: str, mode: str):
        data = {
            'storageBackend': mode
        }
        url = self._get_api_url(host=host, path=f"pools/default/buckets/{bucket}")
        response = self.post(url=url, data=data)
        response.raise_for_status()

    def get_bucket_storage_backend_info(self, host: str, bucket: str) -> dict:
        bucket_info = self.get_bucket_info(host, bucket)
        storage_backend_info = {
            'storageBackend': bucket_info['storageBackend'],
            'nodes': {node['otpNode']: node.get('storageBackend') for node in bucket_info['nodes']}
        }
        return storage_backend_info

    def exec_n1ql_statement(
        self,
        host: str,
        statement: str,
        query_context: Optional[str] = None,
        query_params: Optional[dict] = None,
        as_json_body: bool = False,
        timeout: Optional[str] = None,
    ) -> dict:
        data = {
            'statement': statement,
        }
        if query_context:
            data['query_context'] = query_context
        if query_params:
            for k, v in query_params.items():
                # For a JSON body the values stay as-is (the query service reads
                # request params from the JSON object). For the default
                # form-urlencoded path, non-string values are JSON-encoded.
                data[k] = v if (as_json_body or isinstance(v, str)) else json.dumps(v)
        socket_timeout = None
        if timeout:
            # Server-side query timeout (Go duration string, e.g. "300s")
            data["timeout"] = timeout
            if not math.isnan(timeout_secs := parse_duration_to_secs(timeout)):
                socket_timeout = timeout_secs + 120

        url = self._get_api_url(host=host, path='query/service', plain_port=QUERY_PORT,
                                ssl_port=QUERY_PORT_SSL)
        post_kwargs = {"url": url}
        # scanreport_wait is only honoured in a JSON body, not form-urlencoded.
        if as_json_body:
            post_kwargs["json"] = data
        else:
            post_kwargs["data"] = data
        if socket_timeout is not None:
            post_kwargs["timeout"] = socket_timeout
        response = self.post(**post_kwargs)
        resp_data = response.json()
        if errors := resp_data.get("errors"):
            logger.warning(f"Query failed: {redact(str(errors))}")
        return resp_data

    def explain_n1ql_statement(
        self,
        host: str,
        statement: str,
        query_context: Optional[str] = None,
        timeout: Optional[str] = None,
    ):
        statement = f"EXPLAIN {statement}"
        return self.exec_n1ql_statement(host, statement, query_context, timeout=timeout)

    def get_query_stats(self, host: str) -> dict:
        logger.info('Getting query engine stats')
        url = self._get_api_url(host=host, path='admin/stats', plain_port=QUERY_PORT,
                                ssl_port=QUERY_PORT_SSL)
        response = self.get(url=url)
        return response.json()

    def get_query_vitals(self, host: str) -> dict:
        logger.info('Getting query engine vitals')
        url = self._get_api_url(host=host, path='admin/vitals', plain_port=QUERY_PORT,
                                ssl_port=QUERY_PORT_SSL)
        response = self.get(url=url)
        return response.json()

    def set_query_log_level(self, host: str, level: str):
        logger.info(f'Setting Query Service log level to {level}')
        url = self._get_api_url(host=host, path='settings/querySettings')
        self.post(url=url, data={'queryLogLevel': level})

    def set_query_tmp_space_size(self, host: str, size_mib: int):
        """Set the Query Service temp-space size (``queryTmpSpaceSize``).

        Lives on the ns_server ``/settings/querySettings`` endpoint;
        the cbq-engine ``/admin/settings`` endpoint does not expose it.
        """
        logger.info(
            f'Setting Query Service tmp space size to {size_mib} MiB on {host}'
        )
        url = self._get_api_url(host=host, path='settings/querySettings')
        self.post(url=url, data={'queryTmpSpaceSize': size_mib})

    def enable_other_encryption(self, host: str, key_id: int = 0):
        logger.info(f"Enabling Other Encryption with encryptionKeyId={key_id}")
        url = self._get_api_url(host=host, path='settings/security/encryptionAtRest/other')
        payload = {'encryptionMethod': 'encryptionKey', 'encryptionKeyId': key_id}
        self.post(url=url, data=json.dumps(payload),
                  headers={'Content-Type': 'application/json'})

    def force_other_encryption(self, host: str):
        logger.info('Forcing Other Encryption of pre-existing data on disk')
        url = self._get_api_url(host=host, path='controller/forceEncryptionAtRest/other')
        self.post(url=url, data='')

    def get_encryption_at_rest_config(self, host: str) -> dict:
        url = self._get_api_url(host=host, path='settings/security/encryptionAtRest/config')
        return self.get(url=url).json()

    def delete_fts_index(self, host: str, index: str):
        logger.info(f"Deleting FTS index: {index}")
        url = self._get_api_url(
            host=host, path=f"api/index/{index}", plain_port=FTS_PORT, ssl_port=FTS_PORT_SSL
        )
        self.delete(url=url)

    def create_fts_index(self, host: str, index: str, definition: dict) -> str:
        logger.info(f"Creating a new FTS index: {index}")
        headers = {'Content-Type': 'application/json'}
        data = json.dumps(definition, ensure_ascii=False)
        url = self._get_api_url(
            host=host, path=f"api/index/{index}", plain_port=FTS_PORT, ssl_port=FTS_PORT_SSL
        )
        response = self.put(url=url, data=data, headers=headers)
        response.raise_for_status()
        return response.json().get('name', index)

    def get_fts_doc_count(self, host: str, index: str, bucket: str) -> int:
        url = self._get_api_url(
            host=host, path=f"api/index/{index}/count", plain_port=FTS_PORT, ssl_port=FTS_PORT_SSL
        )
        response = self.get(url=url).json()
        return response['count']

    def get_fts_stats(self, host: str) -> dict:
        url = self._get_api_url(host=host, path='api/nsstats',
                                plain_port=FTS_PORT, ssl_port=FTS_PORT_SSL)
        response = self.get(url=url)
        return response.json()

    def get_elastic_stats(self, host: str) -> dict:
        url = self._get_api_url(host=host, path='_stats', plain_port=ELASTICSEARCH_REST_PORT,
                                ssl_port=ELASTICSEARCH_REST_PORT_SSL)
        response = self.get(url=url)
        return response.json()

    def delete_elastic_index(self, host: str, index: str):
        logger.info(f"Deleting Elasticsearch index: {index}")
        url = self._get_api_url(host=host, path=index, plain_port=ELASTICSEARCH_REST_PORT,
                                ssl_port=ELASTICSEARCH_REST_PORT_SSL)
        self.delete(url=url)

    def create_elastic_index(self, host: str, index: str, definition: dict):
        logger.info(f"Creating a new Elasticsearch index: {index}")
        headers = {'Content-Type': 'application/json'}
        data = json.dumps(definition, ensure_ascii=False)

        url = self._get_api_url(host=host, path=index, plain_port=ELASTICSEARCH_REST_PORT,
                                ssl_port=ELASTICSEARCH_REST_PORT_SSL)
        self.put(url=url, data=data, headers=headers)

    def get_elastic_doc_count(self, host: str, index: str) -> int:
        url = self._get_api_url(
            host=host,
            path=f"{index}/_count",
            plain_port=ELASTICSEARCH_REST_PORT,
            ssl_port=ELASTICSEARCH_REST_PORT_SSL,
        )
        response = self.get(url=url).json()
        return response['count']

    def get_index_status(self, host: str) -> dict:
        url = self._get_api_url(host=host, path='getIndexStatus', plain_port=INDEXING_PORT,
                                ssl_port=INDEXING_PORT_SSL)
        response = self.get(url=url)
        return response.json()

    def get_index_stats(self, hosts: list[str]) -> dict:
        data = {}
        for host in hosts:
            url = self._get_api_url(host=host, path='stats', plain_port=INDEXING_PORT,
                                    ssl_port=INDEXING_PORT_SSL)
            host_data = self.get(url=url)
            data.update(host_data.json())
        return data

    def get_index_num_connections(self, host: str) -> int:
        url = self._get_api_url(host=host, path='stats', plain_port=INDEXING_PORT,
                                ssl_port=INDEXING_PORT_SSL)
        response = self.get(url=url).json()
        return response['num_connections']

    def get_index_storage_stats(self, host: str) -> requests.Response:
        url = self._get_api_url(host=host, path='stats/storage', plain_port=INDEXING_PORT,
                                ssl_port=INDEXING_PORT_SSL)
        return self.get(url=url)

    def get_index_storage_stats_mm(self, host: str) -> str:
        url = self._get_api_url(host=host, path='stats/storage/mm', plain_port=INDEXING_PORT,
                                ssl_port=INDEXING_PORT_SSL)
        return self.get(url=url).text

    def get_audit_settings(self, host: str) -> dict:
        logger.info('Getting current audit settings')
        return self.get(url=self._get_api_url(host=host, path='settings/audit')).json()

    def enable_audit(self, host: str, disabled: list[str]):
        logger.info('Enabling audit')
        data = {
            'auditdEnabled': 'true',
        }
        if disabled:
            data['disabled'] = ','.join(disabled)

        url = self._get_api_url(host=host, path='settings/audit')
        self.post(url=url, data=data)

    def get_rbac_roles(self, host: str) -> list[dict]:
        logger.info('Getting the existing RBAC roles')
        return self.get(url=self._get_api_url(host=host, path='settings/rbac/roles')).json()

    def delete_rbac_user(self, host: str, bucket: str):
        logger.info(f"Deleting an RBAC user: {bucket}")
        for domain in 'local', 'builtin':
            api = f"settings/rbac/users/{domain}/{bucket}"
            r = self._delete(url=self._get_api_url(host=host, path=api))
            if r.status_code == 200:
                break

    def add_rbac_user(self, host: str, user: str, password: str, roles: list[str]):
        logger.info(f"Adding an RBAC user: {user}, roles: {roles}")
        data = {
            'password': password,
            'roles': ','.join(roles),
        }

        for domain in 'local', 'builtin':
            url = self._get_api_url(host=host, path=f"settings/rbac/users/{domain}/{user}")
            r = self._put(url=url, data=data)
            if r.status_code == 200:
                break

    def add_external_rbac_user(self, host: str, user: str, roles: list[str]):
        """Give roles to a user that authenticates outside the cluster."""
        logger.info(f"Adding an external RBAC user: {user}, roles: {roles}")
        url = self._get_api_url(host=host, path=f"settings/rbac/users/external/{user}")
        self.put(url=url, data={"roles": ",".join(roles)})

    def get_analytics_cluster_info(self, host: str) -> dict:
        url = self._get_api_url(host=host, path='analytics/cluster', plain_port=ANALYTICS_PORT,
                                ssl_port=ANALYTICS_PORT_SSL)
        return self.get(url=url).json()

    def analytics_node_active(self, host: str) -> bool:
        logger.info(f"Checking if analytics node is active: {host}")
        cluster_info = self.get_analytics_cluster_info(host)
        return cluster_info["state"] == "ACTIVE"

    def exec_analytics_statement(
        self, analytics_node: str, statement: str, params: Optional[dict] = None
    ) -> requests.Response:
        data = (params or {}) | {"statement": statement}
        url = self._get_api_url(host=analytics_node, path='analytics/service',
                                plain_port=ANALYTICS_PORT, ssl_port=ANALYTICS_PORT_SSL)
        return self.post(url=url, data=data)

    def get_analytics_stats(self, analytics_node: str) -> dict:
        url = self._get_api_url(host=analytics_node, path='analytics/node/stats',
                                plain_port=ANALYTICS_ADMIN_PORT, ssl_port=ANALYTICS_ADMIN_PORT_SSL)
        return self.get(url=url).json()

    def get_pending_mutations(self, analytics_node: str) -> dict:
        url = self._get_api_url(host=analytics_node, path='analytics/node/agg/stats/remaining',
                                plain_port=ANALYTICS_PORT, ssl_port=ANALYTICS_PORT_SSL)
        return self.get(url=url).json()

    def get_pending_mutations_v2(self, analytics_node: str) -> dict:
        url = self._get_api_url(host=analytics_node, path='analytics/status/ingestion',
                                plain_port=ANALYTICS_PORT, ssl_port=ANALYTICS_PORT_SSL)
        return self.get(url=url).json()

    def get_ingestion_v2(self, analytics_node: str) -> dict:
        url = self._get_api_url(host=analytics_node, path='analytics/status/ingestion/v2',
                                plain_port=ANALYTICS_PORT, ssl_port=ANALYTICS_PORT_SSL)
        return self.get(url=url).json()

    def set_analytics_config_settings(self, analytics_node: str, level: Literal["service", "node"],
                                      settings: dict[str, str]):
        logger.info(f'Updating analytics {level}-level parameters on {analytics_node}:\n'
                    f'{pretty_dict(settings)}')
        api = self._get_api_url(
            host=analytics_node,
            path=f"analytics/config/{level}",
            plain_port=ANALYTICS_PORT,
            ssl_port=ANALYTICS_PORT_SSL,
        )
        r = self.put(url=api, data=settings)
        if r.status_code not in (200, 202):
            logger.warning(f'Unexpected request status code {r.status_code}')

    def restart_analytics_cluster(self, analytics_node: str):
        logger.info('Restarting analytics cluster')
        api = self._get_api_url(
            host=analytics_node,
            path="analytics/cluster/restart",
            plain_port=ANALYTICS_PORT,
            ssl_port=ANALYTICS_PORT_SSL,
        )
        r = self.post(url=api)
        if r.status_code not in (200, 202,):
            logger.warning(f"Unexpected request status code {r.status_code}")

    def validate_analytics_settings(
        self, analytics_node: str, level: Literal["service", "node"], settings: dict[str, str]
    ):
        logger.info(
            f"Verifying analytics {level}-level parameters on {analytics_node}:\n"
            f"{pretty_dict(settings)}"
        )
        config = self.get_analytics_config(analytics_node, level)
        for setting, value in settings.items():
            assert str(config[setting]) == str(value)

    def get_analytics_config(self, analytics_node: str, level: Literal["service", "node"]) -> dict:
        logger.info(f'Grabbing analytics {level} config from {analytics_node}')
        api = self._get_api_url(
            host=analytics_node,
            path=f"analytics/config/{level}",
            plain_port=ANALYTICS_PORT,
            ssl_port=ANALYTICS_PORT_SSL,
        )
        config = self.get(url=api).json()
        return config

    def get_cbas_incoming_records_count(
        self,
        host: str,
        bucket: str = None,
        metric: str = "cbas_incoming_records_total",
    ) -> dict:
        path=f"pools/default/stats/range/{metric}?nodesAggregation=sum"
        if bucket is not None:
            path = f"{path}&bucket={bucket}"
        api = self._get_api_url(
            host=host,
            path=path,
        )
        return self.get(url=api).json()

    def pause_analytics_cluster(self, analytics_node: str):
        url = self._get_api_url(host=analytics_node, path='analytics/cluster/pause',
                                plain_port=ANALYTICS_PORT, ssl_port=ANALYTICS_PORT_SSL)
        self.post(url=url)

    def get_analytics_pause_status(self, analytics_node: str) -> dict:
        url = self._get_api_url(host=analytics_node, path='analytics/cluster/pause/status',
                                plain_port=ANALYTICS_PORT, ssl_port=ANALYTICS_PORT_SSL)
        return self.get(url=url).json()

    def get_analytics_link_info(self, analytics_node: str, link_name: str,
                                link_scope: str = 'Default') -> dict:
        path = f"analytics/link/{link_scope}/{link_name}"
        url = self._get_api_url(host=analytics_node, path=path,
                                plain_port=ANALYTICS_PORT, ssl_port=ANALYTICS_PORT_SSL)

        resp = self.get(url=url)

        # The Analytics Links API returns a list, even though there is only one link returned
        # So we just return the single list element
        return resp.json()[0]

    def create_analytics_link(
        self,
        analytics_node: str,
        link_name: str,
        link_type: str,
        dataverse: str = "Default",
        cb_data_node: Optional[str] = None,
        cb_data_node_user: Optional[str] = None,
        cb_data_node_pwd: Optional[str] = None,
        s3_region: str = "us-east-1",
        s3_access_key_id: Optional[str] = None,
        s3_secret_access_key: Optional[str] = None,
        gcs_json_creds: Optional[dict] = None,
        az_account_name: Optional[str] = None,
        az_account_key: Optional[str] = None,
        az_endpoint: Optional[str] = None,
    ):
        logger.info(f"Creating analytics {link_type} link '{link_name}' in dataverse '{dataverse}'")

        url = self._get_api_url(
            host=analytics_node,
            path="analytics/link",
            plain_port=ANALYTICS_PORT,
            ssl_port=ANALYTICS_PORT_SSL,
        )

        params = {
            "dataverse": dataverse,
            "name": link_name,
            "type": link_type,
        }

        if link_type == "couchbase":
            logger.info(
                f"Creating link between {analytics_node} (analytics) and {cb_data_node} (data)"
            )
            default_auth = self._set_auth()
            params |= {
                "hostname": f"{cb_data_node}:{REST_PORT_SSL if self.use_tls else REST_PORT}",
                "username": cb_data_node_user or default_auth[0],
                "password": cb_data_node_pwd or default_auth[1],
                "encryption": "none",
            }
            if url.startswith("https"):
                with open("root.pem", "r") as f:
                    params |= {
                        "encryption": "full",
                        "certificate": f.read(),
                    }
        elif link_type == "s3":
            params |= {
                "region": s3_region,
                "accessKeyId": s3_access_key_id,
                "secretAccessKey": s3_secret_access_key,
            }
        elif link_type == "gcs":
            params |= {
                "jsonCredentials": json.dumps(gcs_json_creds),
            }
        elif link_type == "azureblob":
            params |= {
                "accountName": az_account_name,
                "accountKey": az_account_key,
                "endpoint": az_endpoint,
            }

        resp = self.post(url=url, data=params)
        resp.raise_for_status()

    def deploy_function(self, node: str, func: dict, name: str):
        logger.info(f'Deploying function on node {node}: {pretty_dict(func)}')
        url = self._get_api_url(host=node, path=f'api/v1/functions/{name}',
                                plain_port=EVENTING_PORT, ssl_port=EVENTING_PORT_SSL)
        self.post(url=url, data=json.dumps(func))

    def deploy_multi_function(self, node: str, func: dict, name: str):
        func["appname"] = name
        logger.info(f'Deploying function on node {node}: {pretty_dict(func)}')
        url = self._get_api_url(host=node, path=f'api/v1/functions/{name}',
                                plain_port=EVENTING_PORT, ssl_port=EVENTING_PORT_SSL)
        self.post(url=url, data=json.dumps(func))

    def deploy_with_num_nodes_running(
        self, node: str, bucket: str, scope: str, num_nodes_running: int
    ):
        payload = {"num_nodes_running": num_nodes_running}
        url = self._get_api_url(
            host=node,
            path=f'/api/v1/config/?bucket={bucket}&scope={scope}',
            plain_port=EVENTING_PORT,
            ssl_port=EVENTING_PORT_SSL
        )
        self.post(
            url=url,
            data=json.dumps(payload)
        )

    def get_functions(self, node: str):
        logger.info('Getting all functions')
        url = self._get_api_url(host=node, path='api/v1/functions', plain_port=EVENTING_PORT,
                                ssl_port=EVENTING_PORT_SSL)
        return self.get(url=url).json()

    def change_function_settings(self, node: str, func: dict, name: str, func_scope: dict):
        logger.info(f"Changing function settings on node {node}: {pretty_dict(func)}")
        logger.info(f"function scope for {name} is {pretty_dict(func_scope)}")
        api = f"api/v1/functions/{name}/settings"
        if func_scope:
            api += '?bucket={}&scope={}'.format(func_scope['bucket'], func_scope['scope'])
        logger.info(f"API path {api}")
        url = self._get_api_url(host=node, path=api, plain_port=EVENTING_PORT,
                                ssl_port=EVENTING_PORT_SSL)
        self.post(url=url, data=func)

    def get_num_events_processed(self, event: str, node: str, name: str):
        logger.info(f"get stats on node {node} for {name}")

        data = {}
        all_stats = self.get_eventing_stats(node=node)
        for stat in all_stats:
            if name == stat["function_name"]:
                data = stat["event_processing_stats"]
                break

        logger.info(data)
        if event == "ALL":
            return data
        if event in data:
            return data[event]

        return 0

    def get_apps_with_status(self, node: str, status: str):
        data = self.get_eventing_apps(node)
        apps = []
        for app in data.get("apps", []) or []:
            if app["composite_status"] == status:
                apps.append(app["name"])
        return apps

    def get_eventing_apps(self, node: str) -> dict:
        url = self._get_api_url(
            host=node, path="api/v1/status", plain_port=EVENTING_PORT, ssl_port=EVENTING_PORT_SSL
        )
        return self.get(url=url).json()

    def get_eventing_stats(self, node: str, full_stats: bool = False) -> dict:
        logger.info(f"get eventing stats on node {node}")
        api = 'api/v1/stats'
        if full_stats:
            api += "?type=full"

        url = self._get_api_url(host=node, path=api, plain_port=EVENTING_PORT,
                                ssl_port=EVENTING_PORT_SSL)
        return self.get(url=url).json()

    def get_active_nodes_by_role(self, master_node: str, role: str) -> list[str]:
        active_nodes = self.node_statuses(master_node)
        active_nodes_by_role = []

        if use_private_ips := self.cluster_spec.using_private_cluster_ips:
            ip_map = self.cluster_spec.servers_public_to_private_ip

        for node in self.cluster_spec.servers_by_role(role):
            lookup = ip_map[node] if use_private_ips else node
            lookup = lookup + f":{REST_PORT}"
            if lookup in active_nodes:
                active_nodes_by_role.append(node)
        return active_nodes_by_role

    def fts_set_node_level_parameters(self, parameter: dict, host: str):
        logger.info(f"Adding in the parameter {parameter}")
        api = self._get_api_url(
            host=host, path="api/managerOptions", plain_port=FTS_PORT, ssl_port=FTS_PORT_SSL
        )
        headers = {'Content-Type': 'application/json'}
        data = json.dumps(parameter, ensure_ascii=False)
        self.put(url=api, data=data, headers=headers)

    def upload_cluster_certificate(self, node: str):
        logger.info(f"Uploading cluster certificate to {node}")
        data = open(SSLCertificate.CA_CERT_PATH, 'rb').read()
        url = self._get_api_url(host=node, path='controller/uploadClusterCA')
        self.post(url=url, data=data)

    def reload_cluster_certificate(self, node: str):
        logger.info(f"Reloading certificate on {node}")
        api = self._get_api_url(host=node, path="node/controller/reloadCertificate")
        self.post(url=api)

    def enable_certificate_auth(self, node: str, state: str = 'enable'):
        """Configure client-certificate authentication.

        `state` is one of: disable, enable, hybrid, mandatory (see
        POST /settings/clientCertAuth). `mandatory` rejects any client that does
        not present a certificate; `enable` still allows SASL/password fallback.
        """
        logger.info(f"Setting certificate-based client auth on {node} to '{state}'")
        api = self._get_api_url(host=node, path="settings/clientCertAuth")
        data = {
            'state': state,
            'prefixes': [
                {'path': 'subject.cn', 'prefix': '', 'delimiter': ''}
            ]
        }
        self.post(url=api, json=data)

    def set_jwt_settings(self, node: str, settings: dict):
        """Replace the cluster-wide JWT configuration (PUT /settings/jwt)."""
        logger.info(f"Updating JWT settings on {node}: {pretty_dict(settings)}")
        api = self._get_api_url(host=node, path="settings/jwt")
        self.put(url=api, json=settings)

    def verify_jwt(self, node: str, token: str):
        """Check that `node` accepts `token` and that its user may read the cluster."""
        logger.info(f"Verifying JWT authentication on {node}")
        url = f"https://{node}:{REST_PORT_SSL}/pools/default"
        self.get(url=url, auth=None, cert=None, headers={"Authorization": f"Bearer {token}"})

    def set_crl_settings(self, node: str, settings: dict) -> dict:
        """Update the cluster-wide CRL configuration (POST /settings/crl).

        `settings` may contain `policyPerScope` (a dict of `clientAuth` and `nodeToNode` to a
        policy) and `checkIntermediateCerts`. The setting is stored cluster-wide, but the call only
        waits for the node that receives it to apply the change.
        """
        logger.info(f"Updating CRL settings on {node}: {pretty_dict(settings)}")
        api = self._get_api_url(host=node, path="settings/crl")
        return self.post(url=api, json=settings).json()

    def reload_crl(self, node: str) -> dict:
        """Make `node` rescan its CRL sources now and return its CRL status.

        This is node-local: each node scans its own copy of the CRL directory.
        """
        logger.info(f"Reloading CRLs on {node}")
        api = self._get_api_url(host=node, path="node/controller/reloadCrl")
        return self.post(url=api).json()

    def validate_crl(
        self, node: str, policy: Optional[str] = None, certs: Optional[list[str]] = None
    ) -> dict:
        """Check certificates against the CRLs loaded on `node`, under a policy of the caller's.

        The check ignores the policy configured on the cluster and defaults to `Require`; the
        endpoint does not accept `Disabled`. Without `certs` it checks the cluster's own node and
        client certificates.
        """
        logger.info(f"Validating CRL revocation status on {node}")
        api = self._get_api_url(host=node, path="settings/crl/diagnostics/validate")
        data = remove_nulls({"policy": policy, "certs": certs})
        return self.post(url=api, json=data).json()

    def get_minimum_tls_version(self, node: str) -> str:
        # Because tlsv1.3 cannot be the global tls min version (unlike previous tls versions),
        # we must add additional checks to ensure that version is correctly identified
        logger.info(f"Getting TLS version of {node}")
        api = self._get_api_url(host=node, path="settings/security")
        global_tls_min_version = self.get(url=api).json()['tlsMinVersion']
        try:
            api = self._get_api_url(host=node, path="settings/security/data")
            local_tls_min_version = self.get(url=api).json()['tlsMinVersion']
            if local_tls_min_version == global_tls_min_version:
                return global_tls_min_version
            else:
                return local_tls_min_version
        except KeyError:
            return global_tls_min_version

    def get_memcached_global_settings(self, node: str) -> dict:
        logger.info(f"Getting memcached global settings from {node}")
        api = self._get_api_url(host=node, path="pools/default/settings/memcached/global")
        resp = self.get(url=api)
        return resp.json()

    def set_memcached_global_settings(self, node: str, settings: dict):
        logger.info(f"Setting memcached global settings on {node}: {pretty_dict(settings)}")
        api = self._get_api_url(host=node, path="pools/default/settings/memcached/global")
        self.post(url=api, data=settings)

    def get_supported_ciphers(self, node: str, service: str) -> list[str]:
        logger.info(f"Getting the supported ciphers for the {service} service")
        api = self._get_api_url(host=node, path=f"settings/security/{service}")
        return self.get(url=api).json()['supportedCipherSuites']

    def get_cipher_suite(self, node: str) -> list[str]:
        logger.info(f"Getting cipher suites of {node}")
        api = self._get_api_url(host=node, path="settings/security")
        return self.get(url=api).json()['cipherSuites']

    def set_cipher_suite(self, node: str, cipher_list: list):
        # There are around 200 different supported ciphers, but only 10 of them are supported by all
        # services. Only these 10 ciphers can be set globally. They are:
        # "TLS_RSA_WITH_AES_128_CBC_SHA256", "TLS_RSA_WITH_AES_128_GCM_SHA256",
        # "TLS_RSA_WITH_AES_256_GCM_SHA384", "TLS_ECDHE_ECDSA_WITH_AES_128_CBC_SHA",
        # "TLS_ECDHE_ECDSA_WITH_AES_256_CBC_SHA", "TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA",
        # "TLS_ECDHE_RSA_WITH_AES_256_CBC_SHA", "TLS_ECDHE_ECDSA_WITH_AES_128_CBC_SHA256",
        # "TLS_AES_256_GCM_SHA384", "TLS_AES_128_GCM_SHA256". If we want to set any other cipher,
        # it needs to be set individually for each service that supports the cipher.
        logger.info(f"Setting cipher suite of {cipher_list}")
        try:
            api = self._get_api_url(host=node, path="settings/security")
            data = {
                'cipherSuites': json.dumps(cipher_list)
            }
            self.post(url=api, data=data)
            logger.info("The entire cipher suite has been set globally")
        except Exception:
            logger.info("The cipher suite cannot be set globally, will be set for each service")
            service_list = [
                "data",
                "fullTextSearch",
                "index",
                "query",
                "eventing",
                "analytics",
                "backup",
                "clusterManager",
            ]
            for service in service_list:
                api = self._get_api_url(host=node, path=f"settings/security/{service}")
                try:
                    data = {"cipherSuites": json.dumps(cipher_list)}
                    self.post(url=api, data=data)
                    logger.info(f"The entire cipher suite has been set for the {service} service")
                except Exception:
                    valid_cipher_list = []
                    supported_cipher_list = self.get_supported_ciphers(node, service)
                    for cipher in cipher_list:
                        if cipher in supported_cipher_list:
                            valid_cipher_list.append(cipher)
                    data = {"cipherSuites": json.dumps(valid_cipher_list)}
                    self.post(url=api, data=data)
                    logger.info(
                        f"The following cipher suite: {valid_cipher_list} "
                        f"has been set for the {service} service"
                    )

    def set_minimum_tls_version(self, node: str, tls_version: str):
        logger.info(f'Setting minimum TLS version of {tls_version}')
        # ClusterManager does not support tlsv1.3, so tlsv1.3 cannot be set as the global
        # minimum tls version. As a result, for all the services that support tlsv1.3
        # (Data, Search, Index, Query, Eventing, Analytics, Backup),
        # the minimum tls version must be set separately.
        url_prefix = f'http://{node}:{REST_PORT}/settings/security'
        if tls_version != 'tlsv1.3':
            api = url_prefix
            data = {'tlsMinVersion': tls_version}
            self.post(url=api, data=data)
        else:
            data = {"tlsMinVersion": tls_version}

            for suffix in [
                "data",
                "fullTextSearch",
                "index",
                "query",
                "eventing",
                "analytics",
                "backup",
            ]:
                api = f"{url_prefix}/{suffix}"
                self.post(url=api, data=data)

    def create_scope(self, host, bucket, scope):
        logger.info(f"Creating scope {bucket}:{scope}")
        data = {
            'name': scope
        }
        url = self._get_api_url(host=host, path=f"pools/default/buckets/{bucket}/scopes")
        self.post(url=url, data=data)

    def delete_scope(self, host, bucket, scope):
        logger.info(f"Deleting scope {bucket}:{scope}")
        path = f"pools/default/buckets/{bucket}/scopes/{scope}"
        self.delete(url=self._get_api_url(host=host, path=path))

    def create_collection(self, host: str, bucket: str, scope: str, collection: str,
                          history: Optional[bool] = None) -> requests.Response:
        logger.info(f"Creating collection {bucket}:{scope}.{collection} (history={history})")
        data = {
            'name': collection,
        }
        if history is not None:
            data['history'] = str(history).lower()

        path = f"pools/default/buckets/{bucket}/scopes/{scope}/collections"
        url = self._get_api_url(host=host, path=path)
        self.post(url=url, data=data)

    def delete_collection(self, host, bucket, scope, collection):
        logger.info(f"Dropping collection {bucket}:{scope}.{collection}")
        api = f"pools/default/buckets/{bucket}/scopes/{scope}/collections/{collection}"
        self.delete(url=self._get_api_url(host=host, path=api))

    def set_collection_map(self, host, bucket, collection_map):
        logger.info(f"Setting collection map on {bucket} via bulk api")
        url = self._get_api_url(host=host, path=f"pools/default/buckets/{bucket}/scopes")
        self.put(url=url, data=json.dumps(collection_map))

    def create_server_group(self, host: str, server_group: str) -> requests.Response:
        logger.info(f"Creating Server Group {server_group}")
        api = self._get_api_url(host=host, path="pools/default/serverGroups")
        data = {
            'name': server_group
        }
        return self.post(url=api, data=data)

    def get_server_group_info(self, host: str) -> dict:
        api = self._get_api_url(host=host, path="pools/default/serverGroups")
        return self.get(url=api).json()

    def change_group_membership(self, host: str, uri: str, node_json: dict):
        api = self._get_api_url(host=host, path=uri)
        self.put(url=api, data=json.dumps(node_json))

    def delete_server_group(self, host: str, uri: str):
        api = self._get_api_url(host=host, path=uri)
        self.delete(url=api)

    def indexes_per_node(self, host: str) -> int:
        api = self._get_api_url(
            host=host, path="stats", plain_port=INDEXING_PORT, ssl_port=INDEXING_PORT_SSL
        )
        return self.get(url=api).json()['num_indexes']

    def indexes_instances_per_node(self, host: str, with_retry: bool = True) -> int:
        api = self._get_api_url(
            host=host, path="stats", plain_port=INDEXING_PORT, ssl_port=INDEXING_PORT_SSL
        )
        if with_retry:
            return self.get(url=api).json()["num_storage_instances"]
        else:
            return self._get(url=api).json()["num_storage_instances"]

    def backup_index(self, host: str, bucket: str) -> dict:
        logger.info(f"Backing up index metadata on host {host} bucket {bucket}")
        api = self._get_api_url(
            host=host,
            path=f"api/v1/bucket/{bucket}/backup?keyspace={bucket}",
            plain_port=INDEXING_PORT,
            ssl_port=INDEXING_PORT_SSL,
        )
        return self.get(url=api).json()["result"]

    def restore_index(
        self, host: str, bucket: str, metadata: dict, from_keyspace: str, to_keyspace: str
    ) -> requests.Response:
        logger.info(f"Restoring indexes on host {host} bucket {bucket}")
        api = self._get_api_url(
            host=host,
            path=f"api/v1/bucket/{bucket}/backup?keyspace={from_keyspace}:{to_keyspace}",
            plain_port=INDEXING_PORT,
            ssl_port=INDEXING_PORT_SSL,
        )
        return self.post(url=api, data=json.dumps(metadata))

    def set_plasma_diag(self, host: str, cmd: str, arg: str):
        logger.info(f"setting plasma diag to {cmd} for {arg}")
        api = self._get_api_url(
            host=host, path="plasmaDiag", plain_port=INDEXING_PORT, ssl_port=INDEXING_PORT_SSL
        )
        data = {
            'Cmd': cmd, "Args": [arg]
        }
        r = self.post(url=api, data=json.dumps(data))
        if r.status_code not in (200, 202):
            logger.warning(f"Unexpected request status code {r.status_code}")

    def get_plasma_dbs(self, host: str) -> list[str]:
        api = self._get_api_url(
            host=host, path="plasmaDiag", plain_port=INDEXING_PORT, ssl_port=INDEXING_PORT_SSL
        )
        data = {
            'Cmd': 'listDBs'
        }
        r = self.post(url=api, data=json.dumps(data))
        if r.status_code not in (200, 202):
            logger.warning(f"Unexpected request status code {r.status_code}")
        ids = [line.split()[-1] for line in r.text.split("\n")[1:-1]]
        logger.info(f"Plasma db list {ids}")
        return ids

    def set_analytics_replica(self, host: str, analytics_replica: int):
        logger.info(f"Setting analytics replica to: {analytics_replica}")
        api = self._get_api_url(host=host, path="settings/analytics")
        data = {
            'numReplicas': analytics_replica,
        }
        self.post(url=api, data=data)

    def get_analytics_settings(self, host: str) -> dict:
        api = self._get_api_url(host=host, path="settings/analytics")
        return self.get(url=api).json()

    def get_analytics_prometheus_stats(self, host: str) -> dict[str, float]:
        url = self._get_api_url(
            host=host,
            path="_prometheusMetrics",
            plain_port=ANALYTICS_PORT,
            ssl_port=ANALYTICS_PORT_SSL,
        )
        resp = self.get(url=url)
        return {
            name: value
            for name, labels, value in iter_prometheus_samples(resp.text)
            if not labels
        }

    def get_sgversion(self, host: str) -> str:
        logger.info(f"Getting SG Server version on server: {host}")
        url = self._get_api_url(host=host, path='', plain_port=SGW_ADMIN_PORT,
                                ssl_port=SGW_ADMIN_PORT)
        r = self.get(url=url).json()
        return r['version'] \
            .replace('Couchbase Sync Gateway/', '') \
            .replace(') EE', '').replace('(', '-').split(';')[0]

    def get_sg_stats(self, host: str) -> str:
        """Return the Sync Gateway stats of ``host`` in Prometheus text exposition format."""
        if self.cluster_spec.sgw_split_endpoints:
            url = f"https://{self.cluster_spec.sgw_api_host(host, 'metric')}/metrics"
        elif self.cluster_spec.capella_infrastructure:
            url = f"https://{host}:{SGW_APPSERVICE_METRICS_PORT}/metrics"
        else:
            url = self._get_api_url(host=host, path='_metrics', plain_port=SGW_METRICS_PORT,
                                    ssl_port=SGW_METRICS_PORT)
        return self.get(url=url).text

    def start_sg_replication(self, host, payload):
        logger.info(f"Start sg replication. Payload: {payload}")
        url = self._get_api_url(host=host, path='_replicate', plain_port=SGW_ADMIN_PORT,
                                ssl_port=SGW_ADMIN_PORT)
        logger.info(f"api: {url}")
        self.post(url=url, data=json.dumps(payload))

    def start_sg_replication2(self, host, payload):
        logger.info(f"Start sg replication. Payload: {payload}")
        url = self._get_api_url(host=host, path='db-1/_replication/', plain_port=SGW_ADMIN_PORT,
                                ssl_port=SGW_ADMIN_PORT)
        logger.info(f"api: {url}")
        self.post(url=url, data=json.dumps(payload))

    def get_sgreplicate_stats(self, host: str, version: int) -> dict:
        if version == 1:
            url = self._get_api_url(host=host, path='_active_tasks', plain_port=SGW_ADMIN_PORT,
                                    ssl_port=SGW_ADMIN_PORT)
        elif version == 2:
            url = self._get_api_url(host=host, path='db-1/_replicationStatus',
                                    plain_port=SGW_ADMIN_PORT, ssl_port=SGW_ADMIN_PORT)
        response = self.get(url=url)
        return response.json()

    def sgw_create_db(self, db_name: str, db_config: dict, host: str):
        logger.info(f'Creating database: {db_name} using {host}')
        api = self._get_api_url(
            host=host,
            path=f"{db_name}/",
            plain_port=SGW_ADMIN_PORT,
            ssl_port=SGW_ADMIN_PORT,
        )
        resp = self.put(url=api, data=db_config)
        resp.raise_for_status()

    def sgw_update_sync_function(self, host: str, keyspace: str, new_sync: str):
        logger.info("Updating sync function")
        api = self._get_api_url(
            host=host,
            path=f"{keyspace}/_config/sync",
            plain_port=SGW_ADMIN_PORT,
            ssl_port=SGW_ADMIN_PORT,
        )
        resp = self.put(url=api, data=new_sync)
        resp.raise_for_status()

    def sgw_update_audit_logging(self, host: str, keyspace: str, config: dict):
        logger.info("Updating audit logging")
        api = self._get_api_url(
            host=host,
            path=f"{keyspace}/_config/audit",
            plain_port=SGW_ADMIN_PORT,
            ssl_port=SGW_ADMIN_PORT,
        )
        resp = self.put(url=api, data=json.dumps(config))
        resp.raise_for_status()

    def sgw_disable_audit_logging(self, host: str, keyspace: str):
        logger.info("Disabling audit logging")
        config = {"enabled": False}
        resp = self.sgw_update_audit_logging(host, keyspace, config)
        resp.raise_for_status()

    def sgw_get_audit_settings(
        self, host: str, db_name: str, filterable: bool = True, verbose: bool = False
    ) -> dict:
        api = self._get_api_url(
            host=host,
            path=(
                f"{db_name}/_config/audit?filterable={str(filterable).lower()}"
                f"&verbose={str(verbose).lower()}"
            ),
            plain_port=SGW_ADMIN_PORT,
            ssl_port=SGW_ADMIN_PORT,
        )
        resp = self.get(url=api)
        return resp.json()

    def sgw_set_db_offline(self, host: str, db: str):
        logger.info(f"Setting database {db} offline")
        api = self._get_api_url(
            host=host,
            path=f"{db}/_offline",
            plain_port=SGW_ADMIN_PORT,
            ssl_port=SGW_ADMIN_PORT,
        )
        resp = self.post(url=api)
        resp.raise_for_status()

    def sgw_set_db_online(self, host: str, db: str):
        logger.info(f"Setting database {db} online")
        api = self._get_api_url(
            host=host,
            path=f"{db}/_online",
            plain_port=SGW_ADMIN_PORT,
            ssl_port=SGW_ADMIN_PORT,
        )
        resp = self.post(url=api)
        resp.raise_for_status()

    def sgw_start_resync(self, host: str, db: str):
        logger.info(f"Starting resync for {db} on {host}")
        api = self._get_api_url(
            host=host,
            path=f"{db}/_resync",
            plain_port=SGW_ADMIN_PORT,
            ssl_port=SGW_ADMIN_PORT,
        )
        data = {"data": "start"}
        resp = self.post(url=api, json=data)
        resp.raise_for_status()

    def sgw_get_resync_status(self, host: str, db: str) -> dict:
        api = self._get_api_url(
            host=host,
            path=f"{db}/_resync",
            plain_port=SGW_ADMIN_PORT,
            ssl_port=SGW_ADMIN_PORT,
        )
        resp = self.get(url=api)
        return resp.json()

    def sgw_update_db_config(self, host: str, db: str, config: dict):
        logger.info(f"Updating db config for {db} on {host}: {config}")
        api = self._get_api_url(
            host=host,
            path=f"{db}/_config",
            plain_port=SGW_ADMIN_PORT,
            ssl_port=SGW_ADMIN_PORT,
        )
        resp = self.post(url=api, json=config)
        resp.raise_for_status()

    def sgw_get_metadata_migration_status(self, host: str, db: str) -> Optional[dict]:
        api = self._get_api_url(
            host=host,
            path=f"{db}/_metadata_migration",
            plain_port=SGW_ADMIN_PORT,
            ssl_port=SGW_ADMIN_PORT,
        )
        resp = self.get(url=api)
        if resp.status_code == 404:
            return None
        resp.raise_for_status()
        return resp.json()

    def get_kv_ops(self, host):
        url = self._get_api_url(host=host, path='pools/default/stats/range/kv_ops?start=-1')
        resp = self.get(url=url)
        return resp.json()

    def get_kv_range_stat(self, host: str, metric: str, bucket: str) -> dict:
        api = f"pools/default/stats/range/{metric}?bucket={bucket}&start=-1&step=1"
        return self.get(url=self._get_api_url(host=host, path=api)).json()

    def get_metering_stats(self, host, apply_functions=[]) -> dict:
        data = [
            {
                "metric": [
                    {"label": "name", "value": metric}
                ],
                "applyFunctions": apply_functions,
                "step": 1,
                "start": -1
            }
            for metric in ['meter_ru_total', 'meter_wu_total', 'meter_cu_total']
        ]

        url = self._get_api_url(host=host, path='pools/default/stats/range')
        resp = self.post(url=url, json=data)
        return resp.json()

    def get_rebalance_report(self, host: str) -> dict:
        resp = self.get(url=self._get_api_url(host=host, path='logs/rebalanceReport'))
        return resp.json()

    def fts_search_query(self, host: str, indexName: str,  data: dict) -> dict:
        url = self._get_api_url(host=host, path=f"api/index/{indexName}/query",
                                plain_port=FTS_PORT, ssl_port=FTS_PORT_SSL)
        resp = self.post(url=url, data= json.dumps(data))
        return resp.json()

    def is_persistence_active(self, host: str) -> str:
        url = self._get_api_url(host=host, path='isPersistanceActive', plain_port=INDEXING_PORT,
                                ssl_port=INDEXING_PORT_SSL)
        resp = self.get(url=url)
        return resp.text

    def get_orchestrator_node(self, host: str) -> str:
        """Return the address to the ns-server selected orchestrator node.

        If the call fails (Unauthorised, unknown pool), return host.
        """
        resp = self.get(url=self._get_api_url(host=host, path='pools/default/terseClusterInfo'))
        try:
            return resp.json().get('orchestrator').split('@')[-1]
        except Exception:
            return host

    def get_random_local_key(self, host: str, bucket: str,
                             scope: str = '_default', collection: str = '_default',
                             keys_count: int = 1) -> list[str]:
        """Get a list of random key(s) local to the vBuckets in this node."""
        keys = []
        path = (
            f"pools/default/buckets/{bucket}/scopes/{scope}/collections/{collection}/localRandomKey"
        )
        url = self._get_api_url(host=host,path=path)
        for _ in range(keys_count):
            resp = self.get(url=url)
            keys.append(resp.json().get('key'))
        return keys

    def enable_app_telemetry(self, host: str, settings: dict):
        """Enable app telemetry for the cluster."""
        url = self._get_api_url(host=host, path="settings/appTelemetry")
        resp = self.post(url=url, json=settings)
        resp.raise_for_status()

    def configure_continuous_backup(
        self,
        host: str,
        bucket: str,
        enable: str,
        backup_location: str,
        backup_interval: str,
        km_cred_id: Optional[str] = None,
        km_key_url: Optional[str] = None,
        retention_minutes: Optional[int] = None,
    ):
        logger.info(f"Set continuous_backup to {enable}")

        data = {
            "continuousBackupEnabled": enable,
            "continuousBackupLocation": backup_location,
            "continuousBackupInterval": backup_interval,
            "name": bucket,
        }
        if retention_minutes is not None:
            data["continuousBackupRetentionPeriod"] = retention_minutes
        if km_cred_id:
            data["continuousBackupKmCredId"] = km_cred_id
        if km_key_url:
            data["continuousBackupKmKeyUrl"] = km_key_url

        url = self._get_api_url(host=host, path=f"pools/default/buckets/{bucket}")
        self.post(url=url, data=data)

    def get_vbuckets_watched_stat(self, host: str, bucket: str) -> int:
        api = (f"pools/default/stats/range/contbk_vbuckets_watched?"
               f"nodesAggregation=sum&bucket={bucket}")
        url = self._get_api_url(host=host, path=api)
        resp = self.get(url=url).json()
        if data := resp["data"]:
            return int(data[0]["values"][-1][1])

        return 0

    def start_log_collection(self, host: str, nodes: list[str] = [], upload_host: str = ""):
        """Start log collection for the specified nodes, or all nodes if none are specified."""
        data = {
            "nodes": ",".join(f"ns_1@{n}" for n in nodes) or "*",
            "logRedactionLevel": "none",
        }

        if upload_host:
            data |= {
                "uploadHost": upload_host,
                "customer": "perf",
            }

        logger.info(
            f"Starting log collection on {host} with the following parameters: {pretty_dict(data)}"
        )

        url = self._get_api_url(host=host, path="controller/startLogsCollection")
        resp = self.post(url=url, data=data)
        resp.raise_for_status()

    def get_fusion_num_logs_mounted(self, host: str) -> dict:
        api = "pools/default/stats/range/kv_ep_fusion_num_logs_mounted?start=-1&step=1"
        return self.get(url=self._get_api_url(host=host, path=api)).json()

    def get_fusion_num_logs_migrated(self, host: str) -> dict:
        api = "pools/default/stats/range/kv_ep_fusion_logs_migrated?start=-1&step=1"
        return self.get(url=self._get_api_url(host=host, path=api)).json()


class KubernetesRestHelper(DefaultRestHelper):

    SERVICES_PERFRUNNER_TO_CAO = {
        "kv": "data",
        "cbas": "analytics",
        "n1ql": "query",
        "index": "index",
        "fts": "search",
        "eventing": "eventing",
    }

    def __init__(self, cluster_spec: ClusterSpec, use_tls: bool):
        super().__init__(cluster_spec=cluster_spec, use_tls=use_tls)
        self.remote = RemoteHelper(cluster_spec)
        self.ip_table, self.port_translation = self.remote.get_ip_port_mapping()

    def translate_host_and_port(self, host, port):
        trans_host = self.ip_table.get(host)
        trans_port = self.port_translation.get(trans_host).get(str(port))
        return trans_host, trans_port

    def _get_api_url(self, host: str, path: str,
                     plain_port: str = REST_PORT, ssl_port: str = REST_PORT_SSL) -> str:
        if self.use_tls:
            host, ssl_port = self.translate_host_and_port(host, ssl_port)
        else:
            host, plain_port = self.translate_host_and_port(host, plain_port)

        return super()._get_api_url(host, path, plain_port, ssl_port)

    # indexer endpoints not yet exposed by operator
    def get_index_status(self, host: str) -> dict:
        return {'status': [{'status': 'Ready'}]}

    # indexer endpoints not yet exposed by operator
    def get_gsi_stats(self, host: str) -> dict:
        return {'num_docs_queued': 0, 'num_docs_pending': 0}

    def get_active_nodes_by_role(self, master_node: str, role: str) -> list[str]:
        return self.remote.get_nodes_with_service(self.SERVICES_PERFRUNNER_TO_CAO.get(role, role))


class CapellaRestBase(DefaultRestHelper):
    def __init__(self, cluster_spec: ClusterSpec):
        super().__init__(cluster_spec=cluster_spec, use_tls=True)
        self.base_url = self.cluster_spec.controlplane_settings["public_api_url"]
        self.tenant_id = self.cluster_spec.controlplane_settings["org"]
        self.project_id = self.cluster_spec.controlplane_settings["project"]

        self.cluster_ids = self.cluster_spec.capella_cluster_ids

        access, secret = None, None
        if api_keys := ControlPlaneManager.get_api_keys():
            access, secret = api_keys

        self.dedicated_client = CapellaAPIDedicated(
            self.base_url, secret, access, self._cbc_user, self._cbc_pwd, self._cbc_token
        )

    def _set_auth(self, **kwargs) -> tuple[str, str]:
        hostname = urlparse(kwargs["url"]).netloc.split(":")[0]
        for (_, nodes), creds in zip(
            self.cluster_spec.clusters, self.cluster_spec.capella_admin_credentials
        ):
            if hostname in nodes:
                return creds

        # Backup is to use non-admin credentials
        return self.auth

    @property
    def _cbc_user(self):
        return os.getenv('CBC_USER')

    @property
    def _cbc_pwd(self):
        return os.getenv('CBC_PWD')

    @property
    def _cbc_token(self):
        return os.getenv('CBC_TOKEN_FOR_INTERNAL_SUPPORT')

    def get_cp_version(self) -> str:
        api = f"{self.dedicated_client.internal_url}/status"
        response = self.get(url=api)
        return response.json()["commit"]

    def is_balanced(self, host: str) -> bool:
        logger.info(f"Getting rebalance counters ({host})")
        counters = self.get_counters(host)
        logger.info(f"counters : {counters}")

        # Don't return balanced status based on counters, due to issues such as
        # AV-78172 and AV-79807
        logger.info(f"Checking if cluster is balanced without counters ({host})")
        return self.get(url=self._get_api_url(host=host, path="pools/default")).json()["balanced"]

    def _check_and_negate_duplicate_resource_error(
        self, resp: requests.Response, error_type: str, warning_message: str
    ) -> requests.Response:
        if resp.status_code == 422:
            try:
                error_data = resp.json()
                if error_data.get("errorType") == error_type:
                    logger.warning(f"{warning_message}, skipping: {error_data.get('message', '')}")
                    # Set status_code to 200 so @retry decorator doesn't retry
                    resp.status_code = 200
            except Exception:
                pass

        return resp

    def submit_script_execution(
        self, cluster_id: str, script: str, timeout_minutes: int = 5
    ) -> str:
        """Submit a bash script to be executed on the nodes of a Capella cluster.

        Uses the control plane internal-support script-execution API. Returns the
        execution id, which can be polled via `get_script_execution`.
        """
        base = self.dedicated_client.internal_url
        url = f"{base}/internal/support/clusters/{cluster_id}/executions"
        body = {"script": script, "executionTimeoutMinutes": timeout_minutes}
        resp = self.dedicated_client._urllib_request(
            url,
            "POST",
            params=json.dumps(body),
            headers=self.dedicated_client.cbc_api_request_headers,
        )
        logger.info(
            f"Capella node script execution payload for cluster {cluster_id}: {pretty_dict(body)}"
        )
        resp.raise_for_status()
        return resp.json()["id"]

    def get_script_execution(self, cluster_id: str, execution_id: str) -> dict:
        """Fetch the status of a script execution submitted via the CP internal support API."""
        base = self.dedicated_client.internal_url
        url = f"{base}/internal/support/clusters/{cluster_id}/executions/{execution_id}"
        resp = self.dedicated_client._urllib_request(
            url,
            "GET",
            headers=self.dedicated_client.cbc_api_request_headers,
        )
        resp.raise_for_status()
        return resp.json()


class CapellaProvisionedRestHelper(CapellaRestBase):
    def hostname_to_cluster_id(self, host: str):
        if len(self.cluster_ids) == 1:
            return self.cluster_ids[0]

        for i, (_, hostnames) in enumerate(self.cluster_spec.clusters):
            if host in hostnames:
                return self.cluster_ids[i]
        return None

    def submit_diag_eval_script(
        self,
        host: str,
        cmds: list[str],
        restart_services: list[str],
        restart_delay_secs: int = 5,
        restart_timeout_secs: int = 300,
    ) -> tuple[str, str, int]:
        """Run diag/eval payloads on a Capella cluster via the CP script API, then restart ports.

        The script runs on every node, but only the orchestrator runs the payloads. After
        `restart_delay_secs` it restarts the ns_server ports named in `restart_services` (e.g.
        `kv`) on every node. The ports are back up when this returns, but not necessarily warmed
        up yet.

        Returns (cluster_id, execution_id, timeout_secs).
        """
        cluster_id = self.hostname_to_cluster_id(host)
        # The control plane injects a `DP_ADMIN_CREDS` env var (of the form "<user>:<pwd>")
        # into the script environment for auth. A payload fails the script if it throws (HTTP
        # 500) or returns an `{error, ...}` tuple (HTTP 200).
        lines = [
            f"""set -e
diag_eval() {{
    local out code
    out=$(curl -sS -u "$DP_ADMIN_CREDS" -w '\\n%{{http_code}}' \\
        http://localhost:{REST_PORT}/diag/eval -d "$1")
    code=${{out##*$'\\n'}}
    out=${{out%$'\\n'*}}
    echo "$out"
    [[ $code == 200 && $out != "{{error"* ]]
}}

is_orchestrator=$(diag_eval 'node() =:= mb_master:master_node().')
[[ $is_orchestrator == true ]] || exit 0
"""
        ]
        lines += [f"diag_eval {shlex.quote(cmd)}" for cmd in cmds]
        if restart_services:
            restart_ports = (
                f"Svcs = [{', '.join(restart_services)}],\n"
                "{Res, Bad} = rpc:multicall(\n"
                "    ns_node_disco:nodes_wanted(), erlang, apply,\n"
                "    [fun () ->\n"
                "         [{S, ns_ports_manager:restart_port_by_name("
                "ns_server:get_babysitter_node(), S)}\n"
                "          || S <- Svcs]\n"
                "     end, []],\n"
                f"    {restart_timeout_secs * 1000}),\n"
                "Errors = [R || R <- Res, not is_list(R)],\n"
                "Restarted = [S || R <- Res, is_list(R), {S, {ok, P}} <- R, P =/= not_found],\n"
                "case {Bad, Errors, Svcs -- Restarted} of\n"
                "    {[], [], []} -> {restarted, Res};\n"
                "    Failed -> {error, {restart_failed, Failed}}\n"
                "end."
            )
            lines += [f"sleep {restart_delay_secs}", f"diag_eval {shlex.quote(restart_ports)}"]
        script = "\n".join(lines) + "\n"
        timeout_secs = restart_delay_secs + restart_timeout_secs + len(cmds) * 5
        timeout_mins = ((timeout_secs - 1) // 60) + 1
        execution_id = self.submit_script_execution(cluster_id, script, timeout_mins)
        logger.info(f"Submitted diag/eval script execution {execution_id} on cluster {cluster_id}")
        return cluster_id, execution_id, timeout_secs

    def get_active_nodes_by_role(self, master_node: str, role: str) -> list[str]:
        cluster_idx = self.cluster_ids.index(self.hostname_to_cluster_id(master_node))
        return self.cluster_spec.servers_by_cluster_and_role(role)[cluster_idx]

    def create_db_user_all_clusters(self, username: str, password: str):
        logger.info("Adding DB credentials")
        for cluster_id in self.cluster_ids:
            resp = self.create_db_user(cluster_id, username, password)
            logger.info(f"Cluster {cluster_id}, user: {resp.content}")

    @retry
    def create_db_user(self, cluster_id: str, username: str, password: str) -> requests.Response:
        resp = self.dedicated_client.create_db_user(
            self.tenant_id, self.project_id, cluster_id, username, password
        )
        resp = self._check_and_negate_duplicate_resource_error(
            resp,
            "ErrDataplaneUserNameExists",
            f"User '{username}' already exists on cluster {cluster_id}",
        )
        resp.raise_for_status()
        return resp

    def get_bucket_mem_available(self, host: str):
        cluster_id = self.hostname_to_cluster_id(host)
        resp = self.dedicated_client.get_buckets(self.tenant_id, self.project_id, cluster_id)
        return {
            'free': resp.json()['freeMemoryInMb'],
            'total': resp.json()['totalMemoryInMb']
        }

    @retry
    def create_bucket(
        self,
        host: str,
        name: str,
        ram_quota: int,
        replica_number: int = 1,
        conflict_resolution_type: str = "seqno",
        flush: bool = True,
        durability: str = "none",
        bucket_type: str = "couchbase",
        backend_storage: str = "couchstore",
        eviction_policy: str = "nruEviction",
        ttl_value: int = 0,
        ttl_unit: str = None,
        num_vbuckets: int = 1024,
        supports_vbuckets_update: bool = False,
    ):
        cluster_id = self.hostname_to_cluster_id(host)

        logger.info(f"Adding new bucket on cluster {cluster_id}: {name}")
        if bucket_type not in ("couchbase", "ephemeral"):
            bucket_type = "couchbase"

        data = {
            'name': name,
            'bucketConflictResolution': conflict_resolution_type,
            'memoryAllocationInMb': ram_quota,
            'flush': flush,
            'replicas': replica_number,
            'durabilityLevel': durability,
            'storageBackend': backend_storage,
            'timeToLive': {
                'unit': ttl_unit,
                'value': ttl_value
            },
            'type': bucket_type
        }
        if bucket_type == "ephemeral":
            data['storageBackend'] = None
            data['evictionPolicy'] = eviction_policy

        if supports_vbuckets_update and backend_storage == "magma":
            data['numVBuckets'] = num_vbuckets

        logger.info(f"Bucket configuration: {pretty_dict(data)}")

        resp = self.dedicated_client.create_bucket(
            self.tenant_id, self.project_id, cluster_id, data
        )
        resp = self._check_and_negate_duplicate_resource_error(
            resp,
            "BucketNameExists",
            f"Bucket '{name}' already exists on cluster {cluster_id}",
        )
        if not resp.ok:
            logger.warning(f"Bucket creation rejected ({resp.status_code}): {resp.text}")
        resp.raise_for_status()
        return resp

    def allow_my_ip_all_clusters(self):
        my_ip = my_public_ip()
        for cluster_id in self.cluster_ids:
            self.add_allowed_ips(cluster_id, [my_ip])

    def add_allowed_ips_all_clusters(self, ips: list[str]):
        for cluster_id in self.cluster_ids:
            self.add_allowed_ips(cluster_id, ips)

    @retry
    def add_allowed_ips(self, cluster_id: str, ips: list[str]) -> requests.Response:
        logger.info(f"Whitelisting IPs on cluster {cluster_id}: {ips}")
        resp = self.dedicated_client.add_allowed_ips(
            self.tenant_id, self.project_id, cluster_id, ips
        )
        resp = self._check_and_negate_duplicate_resource_error(
            resp,
            "ErrAllowListsCreateDuplicateCIDR",
            f"One or more IPs already allowlisted on cluster {cluster_id}",
        )
        resp.raise_for_status()
        return resp

    @retry
    def flush_bucket(self, host: str, bucket: str):
        cluster_id = self.hostname_to_cluster_id(host)
        bucket_id = base64.urlsafe_b64encode(bucket.encode()).decode()
        logger.info(f"Flushing bucket on cluster {cluster_id}: {bucket_id}")
        resp = self.dedicated_client.flush_bucket(
            self.tenant_id, self.project_id, cluster_id, bucket_id)
        return resp

    @retry
    def delete_bucket(self, host: str, bucket: str):
        cluster_id = self.hostname_to_cluster_id(host)
        logger.info(f"Deleting bucket on cluster {cluster_id}: {bucket}")
        resp = self.dedicated_client.delete_bucket(
            self.tenant_id, self.project_id, cluster_id, bucket)
        return resp

    @retry
    def update_cluster_configuration(self, host: str, new_cluster_config: dict):
        cluster_id = self.hostname_to_cluster_id(host)
        logger.info(
            f"Updating cluster config for cluster {cluster_id}. "
            f"New config: {pretty_dict(new_cluster_config)}"
        )
        resp = self.dedicated_client.update_specs(self.tenant_id, self.project_id, cluster_id,
                                                  new_cluster_config)
        return resp

    def create_replication(self, host: str, params: dict):
        logger.info(f"Creating XDCR replication with parameters: {pretty_dict(params)}")
        cluster_id = self.hostname_to_cluster_id(host)
        resp = self.dedicated_client.create_xdcr_replication(self.tenant_id, self.project_id,
                                                             cluster_id, params)
        logger.info('XDCR replication created.')
        return resp

    def get_all_cluster_nodes(self):
        cluster_nodes = {}
        for i, cluster_id in enumerate(self.cluster_ids):
            resp = self.dedicated_client.get_nodes(tenant_id=self.tenant_id,
                                                   project_id=self.project_id,
                                                   cluster_id=cluster_id)
            nodes = resp.json()['data']
            nodes = [node['data'] for node in nodes]
            services_per_node = {node['hostname']: node['services'] for node in nodes}

            kv_nodes = []
            non_kv_nodes = []
            for hostname, services in services_per_node.items():
                services_string = ','.join(SERVICES_CAPELLA_TO_PERFRUNNER[svc] for svc in services)
                if 'kv' in services_string:
                    kv_nodes.append(f"{hostname}:{services_string}")
                else:
                    non_kv_nodes.append(f"{hostname}:{services_string}")

            cluster_name = self.cluster_spec.config.options('clusters')[i]
            cluster_nodes[cluster_name] = kv_nodes + non_kv_nodes
        return cluster_nodes

    @retry
    def backup(self, host: str, bucket: str):
        cluster_id = self.hostname_to_cluster_id(host)
        logger.info('Triggering backup.')
        resp = self.dedicated_client.backup_now(self.tenant_id, self.project_id, cluster_id,
                                                bucket)
        return resp

    def wait_for_backup(self, host: str):
        cluster_id = self.hostname_to_cluster_id(host)
        while True:
            time.sleep(30)
            resp = self.dedicated_client.get_backups(self.tenant_id, self.project_id, cluster_id)
            if resp is not None:
                logger.info(str(resp.json()))

                if resp.json()['data']:
                    data = resp.json()['data'][0]['data']
                    if 'elapsedTimeInSeconds' in data:
                        if data['status'] != 'pending':
                            logger.info('Backup complete.')
                            return data['elapsedTimeInSeconds'], data['id']

    def get_backup_progress(self, host: str):
        cluster_id = self.hostname_to_cluster_id(host)
        resp = self.dedicated_client.get_backups(self.tenant_id, self.project_id, cluster_id)
        if resp is not None:
            if resp.json()['data']:
                data = resp.json()['data'][0]['data']
                if data['status'] != 'pending':
                    elapsed_time = data['elapsedTimeInSeconds']
                    logger.info(f'Backup complete and it took {elapsed_time} seconds.')
                    return data['status'], elapsed_time
                else:
                    logger.info('Backup still in progress.')
                    return data['status'], 0
        return None, None

    def create_backup_schedule(
        self, host: str, bucket: str, day_of_week: str, start_at: int, incremental_every: int
    ):
        if not (api_keys := ControlPlaneManager.get_api_keys()):
            logger.interrupt("No control plane API keys found to create a bucket backup schedule")
        token = base64.b64encode(":".join(api_keys).encode()).decode()

        cluster_id = self.hostname_to_cluster_id(host)
        bucket_id = base64.urlsafe_b64encode(bucket.encode()).decode()
        endpoint = (
            f"/v4/organizations/{self.tenant_id}/projects/{self.project_id}"
            f"/clusters/{cluster_id}/buckets/{bucket_id}/backup/schedules"
        )
        schedule = {
            "type": "weekly",
            "weeklySchedule": {
                "dayOfWeek": day_of_week,
                "startAt": start_at,
                "incrementalEvery": incremental_every,
                "retentionTime": "30days",
                "costOptimizedRetention": False,
            },
        }
        logger.info(f"Creating backup schedule for bucket {bucket}: {pretty_dict(schedule)}")
        resp = self.dedicated_client.api_post(
            endpoint,
            schedule,
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
        )
        resp.raise_for_status()

    def get_latest_backup(self, host: str) -> Optional[dict]:
        cluster_id = self.hostname_to_cluster_id(host)
        resp = self.dedicated_client.get_backups(self.tenant_id, self.project_id, cluster_id)
        if resp is not None and resp.json()['data']:
            return resp.json()['data'][0]['data']
        return None

    def restore(self, host: str, bucket: str):
        cluster_id = self.hostname_to_cluster_id(host)
        logger.info('Triggering restore.')
        self.dedicated_client.restore_from_backup(self.tenant_id, self.project_id, cluster_id,
                                                  bucket)

    def restore_with_backup_id(
        self, source_host: str, target_host: str, bucket: str, backup_id: str
    ):
        source_cluster_id = self.hostname_to_cluster_id(source_host)
        target_cluster_id = self.hostname_to_cluster_id(target_host)
        logger.info(f'Triggering restore with backup id: {backup_id}')
        self.dedicated_client.restore_from_backup_cross_cluster(
            self.tenant_id, self.project_id, source_cluster_id, target_cluster_id, bucket, backup_id
        )

    def wait_for_restore_initialize(self, host: str, bucket):
        cluster_id = self.hostname_to_cluster_id(host)
        while True:
            try:
                resp = self.dedicated_client.get_restores(self.tenant_id, self.project_id,
                                                          cluster_id, bucket)
                if resp.json()['status']:
                    break
            except JSONDecodeError:
                if resp.status_code == 204:
                    continue
                else:
                    logger.info(f"Restore trigger failed, error code: {resp.status_code}")

    def wait_for_restore(self, host: str, bucket):
        cluster_id = self.hostname_to_cluster_id(host)
        while True:
            resp = self.dedicated_client.get_restores(self.tenant_id, self.project_id, cluster_id,
                                                      bucket)
            if resp.json()['status'] == 'complete':
                break

    def get_cluster_info(self, cluster_id: Optional[str] = None) -> dict:
        """Get a Capella cluster information."""
        if not cluster_id:
            cluster_id = self.cluster_ids[0]
        resp = self.dedicated_client.get_cluster_internal(
            self.tenant_id, self.project_id, cluster_id
        )
        resp.raise_for_status()
        return resp.json().get("data", {})

    def sgw_get_app_service_info(self, sgw_cluster_id: Optional[str] = None) -> dict:
        """Get AppService information."""
        if not sgw_cluster_id:
            sgw_cluster_id = self.cluster_spec.capella_sgw_cluster_ids[0]

        return (
            self.dedicated_client.get_sgw_info(
                self.tenant_id, self.project_id, self.cluster_ids[0], sgw_cluster_id
            )
            .json()
            .get("data", {})
        )

    def sgw_get_app_service_dbs(self, sgw_cluster_id: Optional[str] = None) -> dict:
        """Get AppService associated databases information."""
        if not sgw_cluster_id:
            sgw_cluster_id = self.cluster_spec.capella_sgw_cluster_ids[0]

        return (
            self.dedicated_client.get_sgw_databases(
                self.tenant_id, self.project_id, self.cluster_ids[0], sgw_cluster_id
            )
            .json()
            .get("data", {})
        )

    def get_sgversion(self, host: str) -> str:
        logger.info(f"Getting SG Server version on server: {host}")
        cluster_id = self.cluster_ids[0]
        sgw_cluster_id = self.cluster_spec.capella_sgw_cluster_ids[0]
        build = \
            self.dedicated_client.get_sgw_info(self.tenant_id,
                                               self.project_id,
                                               cluster_id,
                                               sgw_cluster_id).json() \
                                                              .get('data') \
                                                              .get('config') \
                                                              .get('version') \
                                                              .get('sync_gateway_version')
        return build

    def sgw_update_sync_function(self, host: str, keyspace: str, new_sync: str):
        if "." not in keyspace:
            keyspace = f"{keyspace}._default._default"
        logger.info(f"Updating sync function for {keyspace}")
        resp = self.dedicated_client.update_sync_function_sgw(
            self.tenant_id,
            self.project_id,
            self.cluster_ids[0],
            self.cluster_spec.capella_sgw_cluster_ids[0],
            keyspace,
            new_sync,
        )
        resp.raise_for_status()

    def create_or_override_log_streaming_config(self, config: dict):
        logger.info(f"Creating log streaming: {config}")
        cluster_id = self.cluster_ids[0]
        sgw_cluster_id = self.cluster_spec.capella_sgw_cluster_ids[0]
        resp = self.dedicated_client \
            .create_or_override_log_streaming_config(self.tenant_id, self.project_id,
                                                     cluster_id, sgw_cluster_id, config)
        resp.raise_for_status()

    def enable_log_streaming(self):
        logger.info("Enabling log streaming")
        cluster_id = self.cluster_ids[0]
        sgw_cluster_id = self.cluster_spec.capella_sgw_cluster_ids[0]
        resp = self.dedicated_client.enable_sgw_logstreaming(self.tenant_id, self.project_id,
                                                             cluster_id, sgw_cluster_id)
        resp.raise_for_status()

    def disable_log_streaming(self):
        cluster_id = self.cluster_ids[0]
        sgw_cluster_id = self.cluster_spec.capella_sgw_cluster_ids[0]
        resp = self.dedicated_client.disable_sgw_logstreaming(self.tenant_id, self.project_id,
                                                              cluster_id, sgw_cluster_id)
        resp.raise_for_status()

    def create_log_streaming_config(self, config: dict):
        logger.info("Creating log streaming config")
        cluster_id = self.cluster_ids[0]
        sgw_cluster_id = self.cluster_spec.capella_sgw_cluster_ids[0]
        resp = self.dedicated_client.create_sgw_logstreaming_config(self.tenant_id, self.project_id,
                                                                    cluster_id, sgw_cluster_id,
                                                                    config)
        resp.raise_for_status()

    def get_log_streaming_config(self) -> dict:
        cluster_id = self.cluster_ids[0]
        sgw_cluster_id = self.cluster_spec.capella_sgw_cluster_ids[0]
        return self.dedicated_client.get_sgw_logstreaming_config(self.tenant_id,
                                                                 self.project_id,
                                                                 cluster_id,
                                                                 sgw_cluster_id).json()

    def get_log_streaming_options(self) -> dict:
        cluster_id = self.cluster_ids[0]
        sgw_cluster_id = self.cluster_spec.capella_sgw_cluster_ids[0]
        return self.dedicated_client.get_sgw_logstreaming_collector_options(self.tenant_id,
                                                                            self.project_id,
                                                                            cluster_id,
                                                                            sgw_cluster_id).json()

    def get_log_streaming_selected_options(self) -> dict:
        cluster_id = self.cluster_ids[0]
        sgw_cluster_id = self.cluster_spec.capella_sgw_cluster_ids[0]
        return self.dedicated_client \
            .get_sgw_logstreaming_collector_option_selected(self.tenant_id, self.project_id,
                                                            cluster_id, sgw_cluster_id).json()

    def get_logging_options(self) -> dict:
        cluster_id = self.cluster_ids[0]
        sgw_cluster_id = self.cluster_spec.capella_sgw_cluster_ids[0]
        return self.dedicated_client.get_logging_options(self.tenant_id,
                                                         self.project_id,
                                                         cluster_id,
                                                         sgw_cluster_id).json()

    def get_logging_config(self) -> dict:
        cluster_id = self.cluster_ids[0]
        sgw_cluster_id = self.cluster_spec.capella_sgw_cluster_ids[0]
        return self.dedicated_client.get_logging_config(self.tenant_id,
                                                        self.project_id,
                                                        cluster_id,
                                                        sgw_cluster_id,
                                                        "db-1").json()

    def update_logging_config(self, config: dict):
        logger.info("Updating logging config")
        cluster_id = self.cluster_ids[0]
        sgw_cluster_id = self.cluster_spec.capella_sgw_cluster_ids[0]
        resp = self.dedicated_client.update_logging_config(self.tenant_id, self.project_id,
                                                           cluster_id, sgw_cluster_id,
                                                           "db-1", config)
        resp.raise_for_status()

    def sgw_update_db(self, sgw_db_name: str, config: dict):
        logger.info(f'Updating db: {sgw_db_name}')
        cluster_id = self.cluster_ids[0]
        sgw_cluster_id = self.cluster_spec.capella_sgw_cluster_ids[0]
        resp = self.dedicated_client.update_sgw_database(self.tenant_id, self.project_id,
                                                         cluster_id, sgw_cluster_id,
                                                         sgw_db_name, config)
        logger.info(f'The resp is: {resp}')
        resp.raise_for_status()

    def sgw_enable_audit_logging(self):
        logger.info("Enabling Audit Logging")
        cluster_id = self.cluster_ids[0]
        sgw_cluster_id = self.cluster_spec.capella_sgw_cluster_ids[0]
        resp = self.dedicated_client.sgw_enable_audit_logging(self.tenant_id, self.project_id,
                                                              cluster_id, sgw_cluster_id)
        logger.info(f'The resp is: {resp}')
        resp.raise_for_status()

    def sgw_disable_audit_logging(self):
        logger.info("Disabling Audit Logging")
        cluster_id = self.cluster_ids[0]
        sgw_cluster_id = self.cluster_spec.capella_sgw_cluster_ids[0]
        resp = self.dedicated_client.sgw_disable_audit_logging(self.tenant_id, self.project_id,
                                                               cluster_id, sgw_cluster_id)
        logger.info(f'The resp is: {resp}')
        resp.raise_for_status()

    def sgw_get_audit_logging_state(self) -> dict:
        logger.info("Get Audit Logging State")
        cluster_id = self.cluster_ids[0]
        sgw_cluster_id = self.cluster_spec.capella_sgw_cluster_ids[0]
        return self.dedicated_client.sgw_get_audit_logging_state(self.tenant_id, self.project_id,
                                                                 cluster_id, sgw_cluster_id).json()

    def sgw_set_audit_logging_config(self, db_name, config: dict):
        logger.info("Setting Audit Logging Config")
        cluster_id = self.cluster_ids[0]
        sgw_cluster_id = self.cluster_spec.capella_sgw_cluster_ids[0]
        resp = self.dedicated_client.sgw_set_audit_logging_config(self.tenant_id, self.project_id,
                                                                  cluster_id, sgw_cluster_id,
                                                                  db_name, config)
        logger.info(f'The resp is: {resp}')
        resp.raise_for_status()

    def sgw_get_audit_logging_config(self, db_name) -> dict:
        logger.info("Get Audit Logging Config")
        cluster_id = self.cluster_ids[0]
        sgw_cluster_id = self.cluster_spec.capella_sgw_cluster_ids[0]
        resp = self.dedicated_client.sgw_get_audit_logging_config(self.tenant_id, self.project_id,
                                                                 cluster_id, sgw_cluster_id,
                                                                 db_name)
        logger.info(f'The resp is: {resp}')
        return resp

    def sgw_delete_backend(self):
        logger.info("Deleting Capella App Services cluster...")

        sgw_cluster_id = self.cluster_spec.capella_sgw_cluster_ids[0]
        resp = self.dedicated_client.delete_sgw_backend(
            self.tenant_id, self.project_id, self.cluster_ids[0], sgw_cluster_id
        )
        resp.raise_for_status()

    def sgw_add_allowed_ip(self, ips: list[str], include_mine: bool = True):
        sgw_cluster_id = self.cluster_spec.capella_sgw_cluster_ids[0]
        if include_mine:
            my_ip = my_public_ip()
            ips.append(my_ip)
        logger.info(f"Adding to allowed IPs: {ips}")
        for ip in ips:
            self.dedicated_client.add_allowed_ip_sgw(
                self.tenant_id, self.project_id, sgw_cluster_id, self.cluster_ids[0], ip
            )

    def list_cluster_backups(self, host: str) -> list[str]:
        cluster_id = self.hostname_to_cluster_id(host)
        resp = self.dedicated_client.list_cluster_backups(
            self.tenant_id, self.project_id, cluster_id
        )
        return resp.json().get("data", [])

    def start_ondemand_cluster_backup(self, host: str) -> str:
        """Start an on-demand cluster backup and return the backup id."""
        cluster_id = self.hostname_to_cluster_id(host)
        resp = self.dedicated_client.start_ondemand_cluster_backup(
            self.tenant_id, self.project_id, cluster_id
        )
        logger.info(f"Ondemand backup: {resp.json()}")
        return resp.json().get("id")

    def restore_cluster_backup(self, host: str, backup_id: str) -> str:
        cluster_id = self.hostname_to_cluster_id(host)
        resp = self.dedicated_client.restore_cluster_backup(
            self.tenant_id, self.project_id, cluster_id, backup_id
        )
        logger.info(f"Restoring {backup_id}: {resp}")
        return resp.json().get("restoreId")

    def get_job_status(self, host: str, job_type: str) -> tuple[bool, float]:
        """Return a job running status and its progress percentage."""
        cluster_id = self.hostname_to_cluster_id(host)
        # Cluster status should reach healthy for a complete deployment/rebalance tasks
        status = (
            self.dedicated_client.get_cluster_internal(self.tenant_id, self.project_id, cluster_id)
            .json()
            .get("data", {})
            .get("status", {})
            .get("state")
        )
        is_running = status != "healthy"
        if not is_running:
            return is_running, None  # No job will be there, no need to check for progress

        # The deployer will create task per each node that need to be rebalanced plus other pre
        # and post tasks. The cumulative progress of these tasks is tracked through a list of jobs.
        # For example, to swap rebalance two nodes, CP will create a rebalance task for each node,
        # plus auxiliary tasks to prepare rebalance and waiting for nodes to be ready afterwards.
        # Individual tasks will only monitor the progress of each task from 0% to 100%.
        current_step, progress = self.get_job_progress(host, job_type)
        if current_step:
            logger.info(f"Current step: {current_step}")
        return is_running, progress

    def get_job_progress(self, host: str, job_type: str) -> tuple[str, float]:
        """Get the progress and current step of the job type."""
        cluster_id = self.hostname_to_cluster_id(host)
        jobs = (
            self.dedicated_client.jobs(
                tenant_id=self.tenant_id, project_id=self.project_id, cluster_id=cluster_id
            )
            .json()
            .get("data", [])
        )
        for job in jobs:
            job_details = job.get("data", {})
            if job_details.get("jobType") == job_type:
                return job_details.get("currentStep"), job_details.get("completionPercentage")
        return None, None

    def create_workflow(self, host: str, payload: dict) -> str:
        """Create a workflow using the provided payload."""
        cluster_id = self.hostname_to_cluster_id(host)
        resp = self.dedicated_client.create_autovec_workflow(
            self.tenant_id, self.project_id, cluster_id, payload
        )

        logger.info(f"Workflow creation response: {resp.json()}")
        resp.raise_for_status()
        return resp.json().get("id")

    def delete_workflow(self, host: str, workflow_id: str):
        """Delete a specified workflow."""
        cluster_id = self.hostname_to_cluster_id(host)
        resp = self.dedicated_client.delete_autovec_workflow(
            self.tenant_id, self.project_id, cluster_id, workflow_id
        )
        resp.raise_for_status()

    def get_workflow_details(self, host: str, workflow_id: str) -> str:
        """Get the full details of an existing workflow."""
        cluster_id = self.hostname_to_cluster_id(host)
        resp = self.dedicated_client.get_autovec_workflow(
            self.tenant_id, self.project_id, cluster_id, workflow_id
        )
        return resp.json().get("data", {})

    def get_all_workflows(self, host: str) -> list[dict]:
        """Get all workflows for a given cluster."""
        cluster_id = self.hostname_to_cluster_id(host)
        resp = self.dedicated_client.list_autovec_workflows(self.tenant_id)
        # Filter workflows to only include those for the specified cluster
        all_workflows = resp.json().get("data", [])
        cluster_workflows = []
        for workflow in all_workflows:
            workflow_data = workflow.get("data", {})
            if workflow_data.get("clusterId") == cluster_id:
                cluster_workflows.append(workflow)

        return cluster_workflows

    def create_s3_integration(
        self,
        name: str,
        access_key: str,
        secret_key: str,
        bucket: str,
        region: str,
        folder_path: str,
    ) -> str:
        payload = {
            "name": name,
            "integrationType": "s3",
            "data": {
                "accessKeyId": access_key,
                "secretAccessKey": secret_key,
                "bucket": bucket,
                "awsRegion": region,
                "folderPath": folder_path,
            },
        }
        resp = self.dedicated_client.create_autovec_integration(self.tenant_id, payload)
        resp.raise_for_status()
        return resp.json().get("id")

    def create_openai_integration(self, name: str, access_key: str) -> str:
        payload = {
            "name": name,
            "integrationType": "openAI",
            "data": {
                "key": access_key,
            },
        }
        resp = self.dedicated_client.create_autovec_integration(self.tenant_id, payload)
        resp.raise_for_status()
        return resp.json().get("id")

    def create_bedrock_integration(self, name: str, api_key: str, region: str) -> str:
        # AutoVec workflows only support Bedrock integrations with a short-term API key auth
        payload = {
            "name": name,
            "integrationType": "bedrock",
            "data": {
                "apiKey": api_key,
                "region": region,
            },
        }
        resp = self.dedicated_client.create_autovec_integration(self.tenant_id, payload)
        if resp.status_code == 422 and "IntegrationAlreadyExists" in resp.text:
            # A rerun on the same cluster: delete the stale integration (its short-term
            # API key may be expired or of the wrong auth type) and recreate it. The
            # integration id format is not a stable contract, so resolve it by name
            logger.info(f"Bedrock integration '{name}' already exists. Recreating it.")
            if integration_id := self.find_integration_id(name, "bedrock"):
                self.delete_integration(integration_id)
            resp = self.dedicated_client.create_autovec_integration(self.tenant_id, payload)
        resp.raise_for_status()
        return resp.json().get("id")

    def find_integration_id(self, name: str, integration_type: str) -> Optional[str]:
        resp = self.dedicated_client.list_autovec_integrations(
            self.tenant_id, integration_type=integration_type, per_page=100
        )
        resp.raise_for_status()
        for integration in resp.json().get("data", []):
            data = integration.get("data", integration)
            if data.get("name") == name:
                return data.get("id")
        return None

    def delete_integration(self, integration_id: str):
        resp = self.dedicated_client.delete_autovec_integration(self.tenant_id, integration_id)
        resp.raise_for_status()

    def get_eventing_app_logs(self, host: str, bucket: str, scope: str = "_default") -> dict:
        eventing_functions = self.get_eventing_apps(host).get("apps", []) or []
        eventing_logs = {}
        for function in eventing_functions:
            function_name = function.get("name")
            if function.get("composite_status") != "deployed":
                continue
            logger.info(f"Getting logs for eventing function: {function_name}")
            function_logs = self.get(
                url=self._get_api_url(
                    host=host,
                    path=(
                        f"getAppLog?name={function_name}&aggregate=true"
                        f"&bucket={bucket}&scope={scope}"
                    ),
                    plain_port=EVENTING_PORT,
                    ssl_port=EVENTING_PORT_SSL,
                )
            )
            eventing_logs[function_name] = function_logs.text
        return eventing_logs

    def enable_fusion(self, host: str):
        cluster_id = self.hostname_to_cluster_id(host)
        resp = self.dedicated_client.enable_fusion(self.tenant_id, self.project_id, cluster_id)
        resp.raise_for_status()

    def disable_fusion(self, host: str):
        cluster_id = self.hostname_to_cluster_id(host)
        resp = self.dedicated_client.disable_fusion(self.tenant_id, self.project_id, cluster_id)
        resp.raise_for_status()

    def get_fusion_status(self, host: str) -> dict:
        resp = self.get(url=self._get_api_url(host, "fusion/status"))
        resp.raise_for_status()
        return resp.json()

    def create_ai_functions(self, host: str, payload: dict) -> dict:
        cluster_id = self.hostname_to_cluster_id(host)
        resp = self.dedicated_client.create_ai_functions(
            self.tenant_id, self.project_id, cluster_id, payload
        )
        resp.raise_for_status()
        return resp.json()

    def list_ai_functions(self, host: str) -> list[dict]:
        cluster_id = self.hostname_to_cluster_id(host)
        resp = self.dedicated_client.get_ai_functions(self.tenant_id, self.project_id, cluster_id)
        return resp.json().get("data", [])

    def refresh_cluster_allowlist(self, host: str):
        # Workaround for AV-110058
        # Delete all allowed IPs and add them back
        cluster_id = self.hostname_to_cluster_id(host)
        resp = self.dedicated_client.get_allowed_ips_list(
            self.tenant_id, self.project_id, cluster_id
        )
        data = resp.json().get("data", [])
        ips = []
        for ip in data:
            ip_data = ip.get("data", {})
            cidr = ip_data.get("cidr")
            logger.info(f"Refreshing allowlist for CIDR: {cidr}")
            self.dedicated_client.delete_allowed_ip(
                self.tenant_id, self.project_id, cluster_id, ip_data.get("id")
            )
            ips.append(cidr.split("/")[0])

        time.sleep(5)
        self.add_allowed_ips(cluster_id, ips)


class CapellaColumnarRestHelper(CapellaRestBase):
    def __init__(self, cluster_spec: ClusterSpec):
        super().__init__(cluster_spec=cluster_spec)
        self.columnar_client = CapellaAPIColumnar(
            self.base_url,
            self.dedicated_client.SECRET,
            self.dedicated_client.ACCESS,
            self._cbc_user,
            self._cbc_pwd,
            self._cbc_token,
        )
        self.instance_ids = self.cluster_spec.controlplane_settings["columnar_ids"].split()

    def get_instance_info(self, instance_id: str) -> dict:
        resp = self.columnar_client.get_specific_columnar_instance(
            self.tenant_id, self.project_id, instance_id
        )
        resp.raise_for_status()
        return resp.json()

    @retry
    def turn_on_instance(self, instance_id: str):
        logger.info(f"Turning on columnar instance {instance_id}")
        resp = self.columnar_client.turn_on_instance(self.tenant_id, self.project_id, instance_id)
        return resp

    def turn_off_instance(self, instance_id: str):
        logger.info(f"Turning off columnar instance {instance_id}")
        resp = self.columnar_client.turn_off_instance(self.tenant_id, self.project_id, instance_id)
        resp.raise_for_status()

    def get_instance_nodes(self, instance_id: str) -> list[str]:
        resp = self.columnar_client.get_columnar_nodes(instance_id)
        resp.raise_for_status()
        nodes = []
        for node in resp.json():
            services = ",".join(service["type"] for service in node["config"]["services"])
            nodes.append(f"{node['config']['hostname']}:{services}")
        return nodes

    def scale_instance(self, instance_id: str, nodes: int):
        # The update call needs the full definition, so name and description are sent back as-is.
        instance = self.get_instance_info(instance_id).get("data", {})
        logger.info(f"Scaling columnar instance {instance_id} to {nodes} nodes")
        resp = self.columnar_client.update_columnar_instance(
            self.tenant_id,
            self.project_id,
            instance_id,
            instance.get("name", ""),
            instance.get("description", ""),
            nodes,
        )
        resp.raise_for_status()

    def create_capella_remote_link(self, instance_id: str, link_name: str, prov_cluster_id: str):
        logger.info(
            f'Creating remote link "{link_name}" for instance {instance_id} '
            f"to cluster {prov_cluster_id}"
        )
        resp = self.columnar_client.create_link(
            self.tenant_id, self.project_id, instance_id, link_name, prov_cluster_id
        )
        resp.raise_for_status()


# For type hinting rest classes
RestType = Union[
    DefaultRestHelper,
    KubernetesRestHelper,
    CapellaProvisionedRestHelper,
    CapellaColumnarRestHelper,
]
