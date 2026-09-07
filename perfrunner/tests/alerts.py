"""Capella Alert Management performance tests."""

import json
import os
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

from capella.dedicated.CapellaAPI import CapellaAPI as CapellaAPIDedicated

from logger import logger
from perfrunner.helpers.capella_v4 import (
    CapellaV4Client,
    add_temp_api_keys,
    connect_v4_client,
    delete_temp_api_keys,
)
from perfrunner.tests.cloud import ControlPlaneAPITest
from perfrunner.tests.webhooks import WebhookTestBase

# Alert-fire test: the simulator drives CPU only, so only cpu_usage_high is supported.
CONFIG_KIND_MAP = {"cpu_usage_high": ["CPUUsageHighWarning", "CPUUsageHighCritical"]}
# Allowed (warning min, warning max, critical min, critical max) thresholds.
THRESHOLD_GUARDRAILS = {"cpu_usage_high": (80, 89, 90, 98)}

_V4_BELL_PER_PAGE = 100


def _firing_alerts_url(base: str, org: str, v4: bool) -> str:
    """Bell feed URL: firing alerts only (v4 is paged)."""
    if v4:
        return f"{base}/v4/organizations/{org}/alerts?status=firing&perPage={_V4_BELL_PER_PAGE}"
    return f"{base}/v2/organizations/{org}/alerts?filterBy=status:in:firing"


def _config_url(base: str, org: str, project: str, cluster_id: "str | None", scope: str,
                v4: bool) -> str:
    """alert-configs URL for the given scope."""
    if v4:
        root = f"{base}/v4/organizations/{org}"
        if scope == "tenant":
            return f"{root}/alertConfiguration"
        if scope == "project":
            return f"{root}/projects/{project}/alertConfiguration"
        if scope == "cluster":
            return f"{root}/projects/{project}/clusters/{cluster_id}/alertConfiguration"
        logger.interrupt(f"Scope '{scope}' has no v4 endpoint (use tenant/project/cluster)")
    if scope == "tenant":
        return f"{base}/v2/organizations/{org}/alert-configs"
    if scope == "project":
        return f"{base}/v2/organizations/{org}/projects/{project}/alert-configs"
    if scope == "cluster":
        return (f"{base}/v2/organizations/{org}/projects/{project}"
                f"/clusters/{cluster_id}/alert-configs")
    logger.interrupt(f"Unsupported config scope: {scope}")


def _config_read_endpoints(test, prefix: str) -> list[tuple[str, str]]:
    """(label, URL template) of each config scope, in the capella_endpoint format."""
    settings = test.test_config.capella_alert_settings
    v4 = _uses_v4(test)
    return [
        (f"{prefix}_{scope.upper()}{'_V4' if v4 else ''}",
         _config_url("{}", "{org_id}", "{project_id}", "{cluster_id}", scope, v4))
        for scope in settings.config_scopes or [settings.config_scope]
    ]


def _log_v4_pace(client: CapellaV4Client) -> None:
    """Say whether the v4 run kept the v2 pace (no waiting on the rate limit)."""
    logger.info(f"v4 responses in this run: {client.status_summary()}")
    if client.waited_s <= 0 and not client.status_counts.get(429):
        logger.info(f"v4 pace: never waited on the rate limit ({len(client.tokens)} keys), "
                    "so this run kept the same pace as v2")
    else:
        logger.warning(
            f"v4 pace: waited {client.waited_s:.0f}s on the rate limit and got "
            f"{client.status_counts.get(429, 0)} x 429 with {len(client.tokens)} keys, so "
            "this run was SLOWER than v2 between samples (timed steps are unaffected); "
            "raise [alerts] v4_extra_keys to match the v2 pace"
        )


def _uses_v4(test) -> bool:
    """Return True when [alerts] api = v4 (validated once, then cached)."""
    api = getattr(test, "_cached_alert_api", None)
    if api is None:
        api = test.test_config.capella_alert_settings.alert_api
        if api not in ("v2", "v4"):
            logger.interrupt(f"[alerts] api must be v2 or v4, not '{api}'")
        test._cached_alert_api = api
    return api == "v4"


def _v4_client_for(test) -> CapellaV4Client:
    """Return (and cache on the test) a v4 client with a token that works."""
    cached = getattr(test, "_cached_v4_client", None)
    if cached is not None:
        return cached
    cp = test.cluster_spec.controlplane_settings
    base = cp["public_api_url"].rstrip("/")
    probe = f"{base}/v4/organizations/{cp['org']}/alertConfiguration"
    rate = test.test_config.capella_alert_settings.v4_rate_per_min
    client, name, from_pool = connect_v4_client(base, probe, rate)
    if not from_pool:
        client = _add_v4_extra_keys(test, client, probe, rate)
    client.status_counts.clear()
    logger.info(f"v4 API: using {name} (probe GET {probe} -> 200); pacing to "
                f"{client.capacity} requests/min (90% of {rate}/min x "
                f"{len(client.tokens)} key(s))")
    test._cached_v4_client = client
    return client


def _add_v4_extra_keys(test, client: CapellaV4Client, probe: str, rate: int) -> CapellaV4Client:
    """Create v4_extra_keys temporary API keys; return a client using them all."""
    n = test.test_config.capella_alert_settings.v4_extra_keys
    if n <= 0:
        return client
    test._v4_key_admin = client
    test._v4_created_keys = getattr(test, "_v4_created_keys", {})
    return add_temp_api_keys(
        client, test.cluster_spec.controlplane_settings["org"], n, probe, rate,
        test._v4_created_keys, "perf-alerts-v4",
        "perfrunner alert v4 test, temporary (deleted at teardown)")


def _delete_v4_extra_keys(test) -> None:
    """Delete the temporary keys created for this run (called from tear_down)."""
    created = getattr(test, "_v4_created_keys", {})
    client = getattr(test, "_cached_v4_client", None) or getattr(test, "_v4_key_admin", None)
    if created and client is not None:
        delete_temp_api_keys(client, test.cluster_spec.controlplane_settings["org"], created)


def _success_rate_metric(metrics, total: int, successful: int, label: str,
                         name: str = "Success Rate (%)"):
    """Build the success-rate metric of one alert test result."""
    rate = round(successful / total * 100, 2) if total > 0 else 0
    return metrics._metric(
        rate, metric_id=f"success_rate_{label}".replace(".", ""),
        title=f"{name}, {metrics._title} - {label}", chirality=1)


class _V4KeyCleanupMixin:
    """Deletes this run's temporary v4 API keys at teardown (every v4 test class)."""

    def tear_down(self):
        try:
            _delete_v4_extra_keys(self)
        finally:
            super().tear_down()


def _log_payload_proof(endpoint: str, resp) -> None:
    """Log the shape of a read response body (once per run)."""
    try:
        body_len = len(resp.content or b"")
        try:
            data = resp.json()
        except Exception:
            logger.info(
                f"[PAYLOAD PROOF] {endpoint}: HTTP {resp.status_code}, "
                f"body_bytes={body_len} (non-JSON body)"
            )
            return
        if isinstance(data, dict):
            sizes = {k: len(v) for k, v in data.items() if isinstance(v, (list, dict))}
            logger.info(
                f"[PAYLOAD PROOF] {endpoint}: HTTP {resp.status_code}, "
                f"body_bytes={body_len}, keys={list(data.keys())}, sizes={sizes}"
            )
        elif isinstance(data, list):
            logger.info(
                f"[PAYLOAD PROOF] {endpoint}: HTTP {resp.status_code}, "
                f"body_bytes={body_len}, top_level_list_len={len(data)}"
            )
        else:
            logger.info(
                f"[PAYLOAD PROOF] {endpoint}: HTTP {resp.status_code}, body_bytes={body_len}"
            )
    except Exception as err:
        logger.info(f"[PAYLOAD PROOF] {endpoint}: unavailable ({err})")


def _log_payload_proof_once(test, endpoint: str, resp) -> None:
    """Log the payload proof for the first successful read of each endpoint."""
    proven = getattr(test, "_payload_proof_seen", None)
    if proven is None:
        proven = test._payload_proof_seen = set()
    if endpoint not in proven:
        proven.add(endpoint)
        _log_payload_proof(endpoint, resp)


def _disable_simulation_safely(test, client, cluster_id: str) -> None:
    """Stop the metric simulator on one cluster; log (never raise) so cleanup continues."""
    try:
        test._disable_alert_simulation(client, cluster_id)
    except Exception as err:
        logger.error(f"could not disable the alert simulation on cluster {cluster_id} "
                     f"({type(err).__name__}: {err}); disable it by hand")


def _read_client(test):
    """Client for the read tests: the v4 key pool, or the v2 session user."""
    if _uses_v4(test):
        return _v4_client_for(test)
    return CapellaAPIDedicated(
        test.cluster_spec.controlplane_settings["public_api_url"],
        None,
        None,
        os.getenv("CBC_USER", "team-performance@couchbase.com"),
        os.getenv("CBC_PWD"),
    )


class _PayloadProofMixin:
    """ControlPlaneAPITest hooks: v2/v4 client, per-sample log, payload proof, v4 pace."""

    def _cp_api_client(self):
        self._query_ok = 0
        self._query_success: list[bool] = []
        return _read_client(self)

    def _log_query_sample(self, i: int, samples: int, latency: float, success: bool):
        self._query_ok += 1 if success else 0
        self._query_success.append(success)
        status = "ok" if success else "FAIL"
        logger.info(f"  sample {i}/{samples}: {latency * 1000:.0f} ms ({status})")

    def query(self, endpoint, capella_client, url):
        resp = super().query(endpoint, capella_client, url)
        if resp.status_code in (200, 204):
            _log_payload_proof_once(self, endpoint, resp)
        return resp

    def _report_kpi(self, latencies, endpoint):
        logger.info(f"Collected {len(latencies)} samples for {endpoint}: "
                    f"{self._query_ok}/{len(latencies)} HTTP 2xx")
        if _uses_v4(self):
            _log_v4_pace(_v4_client_for(self))
        ok = [lat for lat, good in zip(latencies, self._query_success) if good]
        if not ok:
            logger.error(f"{endpoint}: no successful samples, so no latency is reported")
            return
        if len(ok) < len(latencies):
            logger.info(f"{endpoint}: latency percentiles use the {len(ok)} successful samples "
                        f"only ({len(latencies) - len(ok)} failed)")
        super()._report_kpi(ok, endpoint)


class AlertActiveReadLatencyTest(_V4KeyCleanupMixin, _PayloadProofMixin, ControlPlaneAPITest,
                                 WebhookTestBase):
    """Latency of reading the firing alerts shown in the notification bell."""

    def endpoints(self) -> list[tuple[str, str]]:
        v4 = _uses_v4(self)
        return [(f"ACTIVE_ALERTS_BELL{'_V4' if v4 else ''}",
                 _firing_alerts_url("{}", "{org_id}", v4))]

    def run(self):
        capella_client = self._get_capella_client()
        cluster_ids = list(self.cluster_spec.capella_cluster_ids) or [self._get_cluster_id()]
        settings = self.test_config.capella_alert_settings
        test_plan = self._load_test_plan(settings)
        if settings.test_plan and not test_plan:
            logger.interrupt(f"bell: dp_test_plan {settings.test_plan} not found "
                             "(paths are relative to the perfrunner root)")

        enabled_on: list[str] = []
        try:
            if test_plan:
                for cluster_id in cluster_ids:
                    if self._enable_alert_simulation(capella_client, cluster_id, test_plan):
                        enabled_on.append(cluster_id)
                if len(cluster_ids) > 1:
                    logger.info(f"bell: alert simulation enabled on {len(enabled_on)}/"
                                f"{len(cluster_ids)} clusters")
                if enabled_on:
                    logger.info(
                        f"Alert simulation enabled; warming up {settings.sim_warmup:g}s "
                        "for alerts to fire before measuring"
                    )
                    time.sleep(settings.sim_warmup)
                    if len(cluster_ids) > 1:
                        self._log_alerts_per_cluster(
                            _v4_client_for(self) if _uses_v4(self) else capella_client,
                            cluster_ids)
            else:
                logger.info("No dp_test_plan set; reading whatever active alerts exist")
            super().run()
        finally:
            for cluster_id in enabled_on:
                _disable_simulation_safely(self, capella_client, cluster_id)

    def _log_alerts_per_cluster(self, client, cluster_ids: list[str]) -> None:
        """Untimed, N > 1 only: how many active alerts the bell holds for each cluster."""
        try:
            org = self.cluster_spec.controlplane_settings["org"]
            url = _firing_alerts_url(client.internal_url, org, _uses_v4(self))
            data = client.do_internal_request(url, method="GET").json().get("data", [])
            counts = {cid: sum(1 for a in data if a.get("resourceId") == cid)
                      for cid in cluster_ids}
            logger.info(
                f"bell: active alerts in the bell before measuring: {len(data)} total; "
                + ", ".join(f"cluster{i + 1} {counts[cid]}"
                            for i, cid in enumerate(cluster_ids))
            )
        except Exception as err:
            logger.info(f"bell: could not count active alerts per cluster ({err})")


class AlertConfigReadLatencyTest(_V4KeyCleanupMixin, _PayloadProofMixin, ControlPlaneAPITest):
    """Latency of loading every alert config, as the config page does."""

    def endpoints(self) -> list[tuple[str, str]]:
        return _config_read_endpoints(self, "ALERT_CONFIGS")


class AlertConfigAvailabilityTest(_V4KeyCleanupMixin, ControlPlaneAPITest):
    """Availability of the alert-config read API under concurrent reads."""

    _OK = "ok"
    _THROTTLED = "throttled_429"
    _HTTP_ERROR = "http_error"
    _CONN_ERROR = "conn_error"

    def _availability_probe(self, capella_client, url: str, endpoint: str) -> str:
        """Run one probe; return its outcome category."""
        try:
            resp = capella_client.do_internal_request(url=url, method="GET")
        except Exception as err:
            logger.warning(f"Availability probe transport error: {err}")
            return self._CONN_ERROR
        if resp.status_code in (200, 204):
            _log_payload_proof_once(self, endpoint, resp)
            return self._OK
        if resp.status_code == 429:
            return self._THROTTLED
        logger.warning(f"Availability probe non-2xx: {resp.status_code}")
        return self._HTTP_ERROR

    def measure_availability(self, endpoint: str) -> tuple[int, int]:
        """Probe one endpoint N times and return (counted_total, successful)."""
        capella_client = _read_client(self)
        url = self._resolve_endpoint(endpoint, capella_client)

        settings = self.test_config.capella_alert_settings
        samples = settings.samples
        concurrency = max(1, settings.availability_concurrency)
        counts = {self._OK: 0, self._THROTTLED: 0, self._HTTP_ERROR: 0, self._CONN_ERROR: 0}
        lock = threading.Lock()

        def _probe(_ignored) -> str:
            outcome = self._availability_probe(capella_client, url, endpoint)
            with lock:
                counts[outcome] += 1
                done = sum(counts.values())
                snapshot = dict(counts)
            if done % 100 == 0 or done == samples:
                logger.info(
                    f"availability [{endpoint}]: {done}/{samples} "
                    f"(ok={snapshot[self._OK]}, 429={snapshot[self._THROTTLED]}, "
                    f"http_err={snapshot[self._HTTP_ERROR]}, "
                    f"conn_err={snapshot[self._CONN_ERROR]})"
                )
            return outcome

        logger.info(
            f"availability [{endpoint}]: {samples} calls at concurrency {concurrency}"
        )
        paced = isinstance(capella_client, CapellaV4Client)
        if concurrency == 1:
            for i in range(samples):
                if paced:
                    capella_client.wait_for_budget(1)
                _probe(i)
                time.sleep(settings.apply_verify_interval)
        elif paced:
            burst = min(concurrency, capella_client.capacity)
            logger.info(f"availability v4: bursts of {burst} concurrent reads "
                        "within the rate limit")
            with ThreadPoolExecutor(max_workers=concurrency) as executor:
                done = 0
                while done < samples:
                    k = min(burst, samples - done)
                    capella_client.wait_for_budget(k)
                    list(executor.map(_probe, range(done, done + k)))
                    done += k
        else:
            with ThreadPoolExecutor(max_workers=concurrency) as executor:
                list(executor.map(_probe, range(samples)))

        successful = counts[self._OK]
        throttled = counts[self._THROTTLED]
        total = samples - throttled
        rate = (100.0 * successful / total) if total else 0.0
        logger.info(
            f"availability [{endpoint}] complete: {successful}/{total} = {rate:.2f}% "
            f"(concurrency={concurrency}; excluded {throttled} x HTTP 429; "
            f"http_err={counts[self._HTTP_ERROR]}, conn_err={counts[self._CONN_ERROR]})"
        )
        if isinstance(capella_client, CapellaV4Client):
            _log_v4_pace(capella_client)
        return total, successful

    def _resolve_endpoint(self, endpoint: str, capella_client) -> str:
        cp = self.cluster_spec.controlplane_settings
        return (
            endpoint.replace("{}", capella_client.internal_url)
            .replace("{org_id}", cp["org"])
            .replace("{project_id}", cp["project"])
            .replace("{cluster_id}", self.cluster_spec.capella_cluster_ids[0])
        )

    def _report_kpi(self, total: int, successful: int, endpoint: str):
        label = f"alert_config_availability_{endpoint}"
        self.reporter.post(
            *_success_rate_metric(self.metrics, total, successful, label,
                                  "Read Success Rate (%)")
        )

    def endpoints(self) -> list[tuple[str, str]]:
        return _config_read_endpoints(self, "ALERT_CONFIGS_AVAIL")

    def run(self):
        self.load()
        self.wait_for_persistence()
        self.check_num_items()

        for endpoint_name, endpoint in self.endpoints():
            total, successful = self.measure_availability(endpoint)
            self.report_kpi(total, successful, endpoint_name)


class AlertTestBase(_V4KeyCleanupMixin, WebhookTestBase):
    """Shared helpers for alert write/propagation/concurrency tests."""

    def _alert_settings(self):
        if not hasattr(self, "_cached_alert_settings"):
            self._cached_alert_settings = self.test_config.capella_alert_settings
        return self._cached_alert_settings

    def _resolved_config_scopes(self) -> list[str]:
        """Return the scopes to exercise for the config tests."""
        settings = self._alert_settings()
        return settings.config_scopes if settings.config_scopes else [settings.config_scope]

    def _session_client(self):
        if not hasattr(self, "_cached_session_client"):
            self._cached_session_client = self._get_capella_client()
        return self._cached_session_client

    def _is_v4(self) -> bool:
        return _uses_v4(self)

    def _freq_key(self) -> str:
        """Return the frequency field: v2 "frequency" ("6h"), v4 "frequencyHours" (6)."""
        return "frequencyHours" if self._is_v4() else "frequency"

    def _freq(self, hours: int) -> "int | str":
        """Return a frequency in this API's format: v2 "6h", v4 6 (integer hours)."""
        return hours if self._is_v4() else f"{hours}h"

    _FREQ_HOURS = (6, 3)

    def _freq_values(self) -> "tuple[Any, Any]":
        """Return the two frequencies a frequency change alternates between."""
        return tuple(self._freq(h) for h in self._FREQ_HOURS)

    @staticmethod
    def _new_result(propagate: bool = True) -> dict[str, Any]:
        """Empty {latencies, success, total} result, with a nested propagate result."""
        res: dict[str, Any] = {"latencies": [], "success": 0, "total": 0}
        if propagate:
            res["propagate"] = {"latencies": [], "success": 0, "total": 0}
        return res

    @staticmethod
    def _entry_ci(mapping: "dict | None", name: str) -> dict[str, Any]:
        """Case-insensitive lookup of an alert entry ({} if missing)."""
        wanted = name.lower()
        return next((v for k, v in (mapping or {}).items() if k.lower() == wanted), None) or {}

    def _mute_end_key(self) -> str:
        """Return the end-of-timed-mute field: v2 "expiresAt", v4 "mutedUntil"."""
        return "mutedUntil" if self._is_v4() else "expiresAt"

    def _override_value(self, record: "dict | None", alert_kind: str, field: str) -> Any:
        """Return `field` of alert_kind from one Overrides record (None if not there)."""
        if not record or record.get("alertKind") != alert_kind:
            return None
        return (record.get("config") or {}).get(field)

    def _v4_base(self) -> str:
        return self.cluster_spec.controlplane_settings["public_api_url"].rstrip("/")

    def _client_for(self, url: str):
        """Return the v4 client for public /v4 URLs, else the /v2 session client."""
        if self._is_v4() and url.startswith(f"{self._v4_base()}/v4/"):
            return _v4_client_for(self)
        return self._session_client()

    def _v4_pace(self, n: int) -> None:
        """v4 only, UNTIMED: wait until the next `n` requests fit the rate limit."""
        if self._is_v4():
            _v4_client_for(self).wait_for_budget(n)

    _V4_SAMPLE_BUDGET_BASE = 20

    @property
    def _V4_SAMPLE_BUDGET(self) -> int:
        return self._V4_SAMPLE_BUDGET_BASE + 6 * (self._n_clusters() - 1)

    def _cluster_ids(self) -> list[str]:
        return list(self.cluster_spec.capella_cluster_ids)

    def _n_clusters(self) -> int:
        n = max(1, len(self._cluster_ids()))
        if n > 1 and not getattr(self, "_n_clusters_logged", False):
            self._n_clusters_logged = True
            logger.info(f"Alert tests on {n} clusters: "
                        + ", ".join(f"cluster{i + 1}={cid}"
                                    for i, cid in enumerate(self._cluster_ids())))
        return n

    def _use_cluster(self, idx: int) -> None:
        """Make cluster idx (0-based, mod N) the one cluster-level steps act on."""
        self._active_cluster = idx % self._n_clusters()

    def _active_cluster_id(self) -> str:
        ids = self._cluster_ids()
        return ids[getattr(self, "_active_cluster", 0) % len(ids)]

    def _rotate(self, level: str, i: int) -> None:
        """Cluster-level sample i (0-based) runs on cluster i mod N (no-op otherwise)."""
        if level == "cluster":
            self._use_cluster(i)

    def _each_cluster(self, level: str, fn: Callable[[], Any]) -> None:
        """Run a cleanup step on every cluster for cluster level (N > 1), else once."""
        if level != "cluster" or self._n_clusters() == 1:
            fn()
            return
        keep = getattr(self, "_active_cluster", 0)
        try:
            for i in range(self._n_clusters()):
                self._use_cluster(i)
                fn()
        finally:
            self._active_cluster = keep

    def _note_cluster(self, level: str, store: dict, latency: float, ok: bool = True) -> None:
        """Keep a successful cluster-level latency under its cluster (N > 1 only)."""
        if ok and level == "cluster" and self._n_clusters() > 1:
            store.setdefault(getattr(self, "_active_cluster", 0), []).append(latency)

    @staticmethod
    def _pct(values: list, p: float) -> float:
        vals = sorted(values)
        return vals[round(p / 100.0 * (len(vals) - 1))] if vals else 0.0

    def _log_cluster_breakdown(self, tag: str, store: dict) -> None:
        """Per-cluster p50 / p95 of the cluster-level samples (N > 1 only)."""
        if not store:
            return
        logger.info(
            f"{tag} per cluster (p50 / p95, samples): " + ", ".join(
                f"cluster{i + 1} {self._pct(v, 50) * 1000:.0f} / {self._pct(v, 95) * 1000:.0f}"
                f" ms ({len(v)})" for i, v in sorted(store.items()))
        )

    def _lower_targets(self, level: str) -> "list[tuple[str, str]]":
        """(label, alert-configs URL) of every level below `level`."""
        out = []
        n = self._n_clusters()
        for lv in self._lower_levels(level):
            if lv == "cluster" and n > 1:
                out += [(f"cluster{i + 1}", self._config_root("cluster", i)) for i in range(n)]
            else:
                out.append((lv, self._config_root(lv)))
        return out

    def report_kpi(self, *args, **kwargs):
        """v4 runs: suffix every metric label with _v4 (never overwrites v2 metrics)."""
        if self._is_v4():
            _log_v4_pace(_v4_client_for(self))
            if args and isinstance(args[0], dict):
                args = ({f"{k}_v4": v for k, v in args[0].items()},) + args[1:]
        super().report_kpi(*args, **kwargs)

    def _mute_entries(
        self, alert_names: list[str], action: str = "mute", timed: bool = True
    ) -> list[dict[str, Any]]:
        """Build the alert-configs PUT `alerts` array."""
        now = datetime.now(timezone.utc)
        expires = now + timedelta(seconds=self._alert_settings().mute_duration_secs)
        fmt = "%Y-%m-%dT%H:%M:%S.000Z"
        entries: list[dict[str, Any]] = []
        for name in alert_names:
            entry: dict[str, Any] = {"alertName": name, "action": action}
            if action == "mute" and timed:
                entry["mutedFrom"] = now.strftime(fmt)
                entry[self._mute_end_key()] = expires.strftime(fmt)
            entries.append(entry)
        return entries

    def _mute_put(
        self, level: str, alert_names: list[str], action: str, timed: bool = True
    ) -> "tuple[float, bool, int]":
        """Mute or unmute via PUT alert-configs; return (latency, accepted, HTTP status)."""
        url = self._config_root(level)
        body = {"configs": {}, "alerts": self._mute_entries(alert_names, action, timed)}
        t0 = time.time()
        resp = self._client_for(url).do_internal_request(
            url, method="PUT", params=json.dumps(body)
        )
        latency = time.time() - t0
        ok = resp.status_code in (200, 201, 202, 204)
        if not ok:
            logger.error(f"{action} PUT failed: {resp.status_code} "
                         f"{(getattr(resp, 'text', '') or '')[:300]}")
        return latency, ok, resp.status_code

    def _get_internal(self, url: str):
        return self._client_for(url).do_internal_request(url=url, method="GET")

    def _wait_for_condition(
        self, condition: Callable[[], bool], timeout_s: float, poll_interval_s: float
    ) -> bool:
        deadline = time.time() + timeout_s
        logged = False
        while True:
            if time.time() >= deadline:
                return False
            try:
                if condition():
                    return True
            except Exception as err:
                if not logged:
                    logged = True
                    logger.warning(f"read-back check failed ({type(err).__name__}: {err}); "
                                   "retrying until the timeout")
            remaining = deadline - time.time()
            sleep_time = min(poll_interval_s, max(0, remaining))
            if sleep_time > 0:
                time.sleep(sleep_time)

    _LEVEL_ORDER = ("tenant", "project", "cluster")
    _SCOPE_NAME = {"tenant": "org", "project": "project", "cluster": "cluster"}

    def _lower_levels(self, level: str) -> list[str]:
        """Return the levels under `level` (org -> project, cluster; cluster -> none)."""
        if level not in self._LEVEL_ORDER:
            return []
        return list(self._LEVEL_ORDER[self._LEVEL_ORDER.index(level) + 1:])

    @staticmethod
    def _resolved_mute_action(body: dict[str, Any], alert_name: str):
        """Return the effective mute action for an alert at a level (None if no entry)."""
        return AlertTestBase._entry_ci(body.get("resolvedMutedAlerts"), alert_name).get("action")

    def tear_down(self):
        pool = getattr(self, "_cached_poll_pool", None)
        if pool is not None:
            pool.shutdown(wait=False)
        super().tear_down()

    def _poll_pool(self) -> ThreadPoolExecutor:
        """Return a small thread pool for reading several levels at once (cached)."""
        if not hasattr(self, "_cached_poll_pool"):
            self._cached_poll_pool = ThreadPoolExecutor(
                max_workers=max(4, 2 + self._n_clusters()))
        return self._cached_poll_pool

    def _poll_own_and_below(
        self,
        level: str,
        own_cond: Callable[[], bool],
        lower_check: Callable[[dict[str, Any]], bool],
        t0: float,
    ) -> "tuple[bool, float, dict[str, Any] | None]":
        """After a save, poll this level AND every level below it in parallel."""
        settings = self._alert_settings()
        targets = self._lower_targets(level)
        lowers = [label for label, _ in targets]
        roots = dict(targets)
        pool = self._poll_pool()
        first_seen: dict[str, float] = {}
        errors: list[str] = []

        def _safe(fn):
            """Run one read; return (ok, the time THIS read finished)."""
            try:
                ok = bool(fn())
            except Exception as err:
                ok = False
                if not errors:
                    errors.append(type(err).__name__)
                    logger.warning(f"read-back failed ({type(err).__name__}: {err}); "
                                   "retrying until the timeout")
            return ok, time.time()

        def _lower_ok(lv):
            r = self._get_internal(roots[lv])
            return r.status_code == 200 and lower_check(r.json())

        own_at = low_at = None
        pending = lowers[0] if lowers else None
        deadline = time.time() + settings.apply_verify_timeout
        while True:
            futs = {}
            if own_at is None:
                futs["own"] = pool.submit(_safe, own_cond)
            if lowers and low_at is None:
                for lv in lowers:
                    futs[lv] = pool.submit(_safe, lambda lv=lv: _lower_ok(lv))
            res = {k: f.result() for k, f in futs.items()}
            now = time.time()
            if own_at is None and res.get("own", (False, 0))[0]:
                own_at = res["own"][1]
            if lowers and low_at is None:
                for lv in lowers:
                    if res.get(lv, (False, 0))[0] and lv not in first_seen:
                        first_seen[lv] = res[lv][1]
                behind = [lv for lv in lowers if not res.get(lv, (False, 0))[0]]
                if behind:
                    pending = behind[0]
                else:
                    low_at, pending = max(res[lv][1] for lv in lowers), None
            if own_at is not None and (not lowers or low_at is not None):
                break
            if now >= deadline:
                break
            time.sleep(min(settings.apply_verify_interval, max(0.0, deadline - now)))

        own_ok = own_at is not None
        own_latency = (own_at if own_ok else time.time()) - t0
        prop = None
        if lowers and own_ok:
            done = low_at is not None
            prop = {"latency": (max(own_at, low_at) if done else time.time()) - t0,
                    "ok": done, "pending": pending, "levels": lowers}
            if self._n_clusters() > 1 and first_seen:
                slow = max(first_seen, key=first_seen.get)
                prop["slowest"] = (slow, first_seen[slow] - t0)
        return own_ok, own_latency, prop

    @staticmethod
    def _prop_text(prop: "dict[str, Any] | None", saved_ok: bool = True) -> str:
        """Return the log text for one propagation result."""
        if not saved_ok:
            return "levels below not checked"
        if prop is None:
            return "no level below"
        levels = prop["levels"]
        clusters = [lv for lv in levels if lv.startswith("cluster") and lv != "cluster"]
        if clusters:
            where = " + ".join([lv for lv in levels if lv not in clusters]
                               + [f"{len(clusters)} clusters"])
        else:
            where = ",".join(levels)
        if prop["ok"]:
            slow = prop.get("slowest")
            extra = f" (slowest {slow[0]} {slow[1] * 1000:.0f} ms)" if slow else ""
            return f"reflected at {where} in {prop['latency'] * 1000:.0f} ms{extra}"
        return f"NOT reflected at {prop['pending']} within timeout"

    @staticmethod
    def _add_sample(res: "dict[str, Any] | None", sample: "dict[str, Any] | None"):
        """Count one sample; only successful samples add a latency (failures: success rate)."""
        if res is None or sample is None:
            return
        if sample["ok"]:
            res["latencies"].append(sample["latency"])
        res["total"] += 1
        res["success"] += 1 if sample["ok"] else 0

    def _report_kpi(self, out: dict[str, dict[str, Any]]):
        """Post p50/p95/p99 latency and the success rate of every result."""
        for label, results in out.items():
            latencies = results["latencies"]
            if latencies:
                for percentile in (50, 95, 99):
                    self.reporter.post(
                        *self.metrics.api_latency(label, latencies, percentile)
                    )
            self.reporter.post(
                *_success_rate_metric(
                    self.metrics, results["total"], results["success"], label
                )
            )

    def _mute_catalog_names(self, level: str) -> list[str]:
        """Return the alert names the mute test cycles through (the live catalog)."""
        for _ in range(3):
            self._v4_pace(1)
            r = self._get_internal(self._config_root(level))
            if r.status_code != 429:
                break
        names = sorted(r.json().get("resolvedConfigs", {})) if r.status_code == 200 else []
        if not names:
            logger.interrupt(
                f"mute: the {level} alert-config catalog is empty (GET HTTP "
                f"{r.status_code}). Seed the fleet alert defaults on this sandbox first."
            )
        return names

    def _config_root(self, scope: str, cluster_idx: "int | None" = None) -> str:
        """alert-configs URL for the given scope."""
        cp = self.cluster_spec.controlplane_settings
        v4 = self._is_v4()
        base = self._v4_base() if v4 else self._session_client().internal_url
        cluster_id = None
        if scope == "cluster":
            cluster_id = (self._cluster_ids()[cluster_idx] if cluster_idx is not None
                          else self._active_cluster_id())
        return _config_url(base, cp["org"], cp["project"], cluster_id, scope, v4)

    @staticmethod
    def _cluster_idx(lv: str) -> "int | None":
        return int(lv.split("@", 1)[1]) if lv.startswith("cluster@") else None

    def _root(self, lv: str) -> str:
        """alert-configs URL of a level; "cluster@i" is cluster i, no shared state used."""
        idx = self._cluster_idx(lv)
        return self._config_root("cluster", idx) if idx is not None else self._config_root(lv)

    def _overrides_url(self, page: int) -> str:
        """URL of one page of the Overrides feed (what the Overrides page reads)."""
        cp = self.cluster_spec.controlplane_settings
        per_page = self._alert_settings().overrides_per_page
        if self._is_v4():
            return (
                f"{self._v4_base()}/v4/organizations/{cp['org']}/alertConfiguration/overrides"
                f"?page={page}&perPage={per_page}"
            )
        internal_url = self._session_client().internal_url
        return (
            f"{internal_url}/v2/organizations/{cp['org']}/alert-configs/overrides"
            f"?page={page}&perPage={per_page}"
        )

    def _is_our_override(self, record: dict[str, Any], scope: str) -> bool:
        """Return True if an Overrides record belongs to OUR org / project / cluster."""
        cp = self.cluster_spec.controlplane_settings
        if self._is_v4():
            v4_scope = {"tenant": "organization"}.get(scope, scope)
            if record.get("scope") != v4_scope or record.get("organizationId") != cp["org"]:
                return False
        elif record.get("scopeType") != scope or record.get("tenantId") != cp["org"]:
            return False
        if scope == "tenant":
            return True
        if scope == "project":
            return record.get("projectId") == cp["project"]
        if scope == "cluster":
            cluster_id = self._active_cluster_id()
            return cluster_id in (record.get("resourceId"), record.get("clusterId"))
        return False

    def _find_override(self, scope: str, alert_kind: "str | None" = None) -> dict[str, Any]:
        """Page through the Overrides feed; return our record (or None) and paging info."""
        page, pages_read, status, total, seen = 1, 0, None, None, set()
        while True:
            r = self._get_internal(self._overrides_url(page))
            pages_read += 1
            status = r.status_code
            if status != 200:
                break
            body = r.json()
            info = body.get("cursor", {}).get("pages", {})
            total = info.get("totalItems", total)
            for record in body.get("data", []):
                seen.add(record.get("scopeType") or record.get("scope"))
                if alert_kind and record.get("alertKind", alert_kind) != alert_kind:
                    continue
                if self._is_our_override(record, scope):
                    return {"record": record, "pages": pages_read, "status": status,
                            "total": total, "seen": seen}
            last = info.get("last") or page
            if page >= last or page >= 100:
                break
            page += 1
        return {"record": None, "pages": pages_read, "status": status,
                "total": total, "seen": seen}

    def _active_alerts_url(self) -> str:
        """Return the bell feed URL: firing alerts only, from /v2 or the paged /v4 list."""
        base = self._v4_base() if self._is_v4() else self._session_client().internal_url
        return _firing_alerts_url(base, self.cluster_spec.controlplane_settings["org"],
                                  self._is_v4())

    def _bell_read(self, url: str):
        """GET the bell feed; return (response, all entries)."""
        r = self._get_internal(url)
        if r.status_code != 200:
            return r, []
        body = r.json()
        data = list(body.get("data", []))
        last = ((body.get("cursor") or {}).get("pages") or {}).get("last") or 1
        for page in range(2, min(int(last), 20) + 1):
            rp = self._get_internal(f"{url}&page={page}")
            if rp.status_code != 200:
                return rp, data
            data.extend(rp.json().get("data", []))
        return r, data

    def _put_config(self, scope: str, configs: dict[str, Any]):
        """PUT a configs change to alert-configs (scope may be "cluster@i")."""
        url = self._root(scope)
        return self._client_for(url).do_internal_request(
            url, method="PUT", params=json.dumps({"configs": configs})
        )

    @staticmethod
    def _pick_different(options: tuple[Any, Any], current: Any) -> Any:
        """Return whichever option differs from the current value (never a no-op)."""
        return options[1] if current == options[0] else options[0]

    def _effective_config(self, root: str, alert_kind: str) -> dict[str, Any]:
        """Return the EFFECTIVE config for alert_kind at this level (untimed prep read)."""
        r = self._get_internal(root)
        if r.status_code != 200:
            return {}
        body = r.json()
        return (
            body.get("resolvedConfigs", {}).get(alert_kind)
            or body.get("configs", {}).get(alert_kind)
            or {}
        )

    def _restore_tenant_config(self, alert_kind: str, original: dict[str, Any]) -> None:
        """Put the org-level values back after the run (the org outlives the test)."""
        values = {f: v for f, v in original.items() if v is not None}
        if not values:
            logger.warning(f"org-level {alert_kind} was not read before the run, so it is not "
                           "restored; check it in Alert Configuration")
            return
        try:
            status: "int | str" = self._put_config("tenant", {alert_kind: values}).status_code
        except Exception as err:
            status = f"error {type(err).__name__}"
        if status in (200, 201, 202, 204):
            logger.info(f"Restored org-level {alert_kind} -> {values}: PUT {status}")
        else:
            logger.error(f"could not restore org-level {alert_kind} -> {values} (PUT {status}); "
                         "set it by hand in Alert Configuration")


class AlertConfigApplyLatencyTest(AlertTestBase):
    """Latency of saving an alert change (enable/disable, frequency, threshold, mute)."""

    def _mute_action_once(
        self, level: str, alert_name: str, action: str, timed: bool
    ) -> dict[str, Any]:
        """Time one mute-type save: PUT the action, poll mutedAlerts until it shows."""
        root = self._config_root(level)
        last: dict[str, Any] = {"status": None, "action": None, "mute_end": None}

        def _visible() -> bool:
            r = self._get_internal(root)
            last["status"] = r.status_code
            if r.status_code != 200:
                return False
            entry = self._entry_ci(r.json().get("mutedAlerts", {}), alert_name)
            last["action"] = entry.get("action")
            last["mute_end"] = entry.get(self._mute_end_key())
            return entry.get("action") == action

        def _check(b):
            return (self._resolved_mute_action(b, alert_name) == "mute") == (action == "mute")

        t0 = time.time()
        _, put_ok, put_status = self._mute_put(level, [alert_name], action, timed)
        ok, latency, prop = False, None, None
        if put_ok:
            ok, latency, prop = self._poll_own_and_below(level, _visible, _check, t0)
        if latency is None:
            latency = time.time() - t0
        return {
            "latency": latency,
            "ok": ok,
            "put_status": put_status,
            "get_status": last["status"],
            "action": last["action"],
            "mute_end": last["mute_end"],
            "prop": prop,
        }

    def _unmute_each(self, level: str, catalog: list[str]) -> None:
        """Untimed: unmute every alert (on every cluster), clearing mutes left by earlier runs."""
        def _heal():
            for alert_name in catalog:
                self._v4_pace(1)
                self._mute_put(level, [alert_name], "unmute")

        self._each_cluster(level, _heal)

    def measure_disable_enable_latency(self, level: str) -> "tuple[dict, dict]":
        """Disable then re-enable each alert at one level, timing both saves."""
        settings = self._alert_settings()
        catalog = self._mute_catalog_names(level)
        n = settings.samples
        names = [catalog[i % len(catalog)] for i in range(n)]
        logger.info(
            f"enable/disable [{level}]: {n} disable+enable cycles over {len(catalog)} alerts, "
            f"read-back every {settings.apply_verify_interval:g}s: {catalog}"
        )

        self._unmute_each(level, catalog)

        disable, enable = self._new_result(), self._new_result()
        failed: dict[str, int] = {}
        per_cluster: dict = {"disable": {}, "enable": {}}
        for i, alert_name in enumerate(names, start=1):
            d = e = None
            self._rotate(level, i - 1)
            try:
                self._v4_pace(self._V4_SAMPLE_BUDGET)
                d = self._mute_action_once(level, alert_name, "mute", timed=False)
                self._v4_pace(self._V4_SAMPLE_BUDGET)
                e = self._mute_action_once(level, alert_name, "unmute", timed=True)
            finally:
                if e is None or not e["ok"]:
                    self._v4_pace(1)
                    self._mute_put(level, [alert_name], "unmute")
            for res, s in ((disable, d), (enable, e)):
                self._add_sample(res, s)
                self._add_sample(res["propagate"], s["prop"])
            self._note_cluster(level, per_cluster["disable"], d["latency"], d["ok"])
            self._note_cluster(level, per_cluster["enable"], e["latency"], e["ok"])
            if not (d["ok"] and e["ok"]):
                failed[alert_name] = failed.get(alert_name, 0) + 1
            logger.info(
                f"  [enable/disable {level} {i}/{n}] {alert_name} | disable PUT {d['put_status']} "
                f"read-back action={d['action']} {self._mute_end_key()}={d['mute_end']} "
                f"{'confirmed' if d['ok'] else 'NOT CONFIRMED'} {d['latency'] * 1000:.0f} ms"
                f" ({self._prop_text(d['prop'], d['ok'])})"
                f" | enable PUT {e['put_status']} read-back action={e['action']} "
                f"{'confirmed' if e['ok'] else 'NOT CONFIRMED'} {e['latency'] * 1000:.0f} ms"
                f" ({self._prop_text(e['prop'], e['ok'])})"
            )
        logger.info(
            f"enable/disable [{level}] complete: disable {disable['success']}/{n}, enable "
            f"{enable['success']}/{n} confirmed across {len(catalog)} alerts; "
            f"failures by alert: {failed or 'none'}; reflected below: disable "
            f"{disable['propagate']['success']}/{disable['propagate']['total']}, enable "
            f"{enable['propagate']['success']}/{enable['propagate']['total']}"
        )
        self._use_cluster(0)
        self._log_cluster_breakdown(f"enable/disable [{level}] disable", per_cluster["disable"])
        self._log_cluster_breakdown(f"enable/disable [{level}] enable", per_cluster["enable"])
        return disable, enable

    def measure_mute_apply_latency(self, level: str) -> dict[str, Any]:
        """Run `samples` sequential mutes over the catalog at one level."""
        settings = self._alert_settings()
        catalog = self._mute_catalog_names(level)
        n = settings.samples
        names = [catalog[i % len(catalog)] for i in range(n)]
        logger.info(
            f"mute [{level}]: {n} sequential mutes cycling {len(catalog)} alerts, "
            f"read-back every {settings.apply_verify_interval:g}s: {catalog}"
        )
        self._unmute_each(level, catalog)

        results = self._new_result()
        failed: dict[str, int] = {}
        per_cluster: dict = {}
        for i, alert_name in enumerate(names, start=1):
            self._rotate(level, i - 1)
            try:
                self._v4_pace(self._V4_SAMPLE_BUDGET)
                s = self._mute_action_once(level, alert_name, "mute", timed=True)
                self._note_cluster(level, per_cluster, s["latency"], s["ok"])
                self._add_sample(results, s)
                self._add_sample(results["propagate"], s["prop"])
            finally:
                self._v4_pace(1)
                self._mute_put(level, [alert_name], "unmute")
            if not s["ok"]:
                failed[alert_name] = failed.get(alert_name, 0) + 1
            logger.info(
                f"  [mute {level} {i}/{n}] {alert_name} | PUT {s['put_status']} | "
                f"read-back GET {s['get_status']} action={s['action']} "
                f"{'confirmed' if s['ok'] else 'NOT CONFIRMED'} | {s['latency'] * 1000:.0f} ms"
                f" | {self._prop_text(s['prop'], s['ok'])}"
            )
        prop = results["propagate"]
        logger.info(
            f"mute [{level}] complete: {results['success']}/{n} confirmed across "
            f"{len(catalog)} alerts; failures by alert: {failed or 'none'}; reflected "
            f"below: {prop['success']}/{prop['total']}"
        )
        self._use_cluster(0)
        self._log_cluster_breakdown(f"mute [{level}]", per_cluster)
        return results

    _CONFIG_CHANGES: dict[str, dict[str, tuple[Any, Any]]] = {
        "frequency": {},
        "threshold_warning": {"warningThreshold": (80, 85)},
        "threshold_critical": {"criticalThreshold": (90, 95)},
        "threshold_both": {"warningThreshold": (80, 85), "criticalThreshold": (90, 95)},
    }

    def _config_changes(self, change_type: str) -> dict[str, tuple[Any, Any]]:
        """Return the field(s) a change type saves and the two values it alternates."""
        if change_type == "frequency":
            return {self._freq_key(): self._freq_values()}
        return self._CONFIG_CHANGES[change_type]

    def _tracked_fields(self) -> "tuple[str, ...]":
        """Return every field any change type touches."""
        return (self._freq_key(), "warningThreshold", "criticalThreshold")

    def _untouched_view(self, own: dict[str, Any], alert_kind: str, fields) -> dict[str, Any]:
        """Return what a save must NOT change, from one level's own `configs`."""
        mine = own.get(alert_kind, {})
        return {
            "fields": {
                f: mine.get(f) for f in self._tracked_fields() if f not in fields
            },
            "other_alerts": {k: v for k, v in own.items() if k != alert_kind},
        }

    def _config_change_once(
        self, alert_kind: str, scope: str, fields: dict[str, tuple[Any, Any]]
    ) -> dict[str, Any]:
        """One config sample: read current (untimed), PUT the changed field(s), read back."""
        root = self._config_root(scope)

        r0 = self._get_internal(root)
        body0 = r0.json() if r0.status_code == 200 else {}
        own0 = body0.get("configs", {})
        before = (
            body0.get("resolvedConfigs", {}).get(alert_kind) or own0.get(alert_kind) or {}
        )
        target = {f: self._pick_different(opts, before.get(f)) for f, opts in fields.items()}
        untouched_before = self._untouched_view(own0, alert_kind, fields)
        last: dict[str, Any] = {"status": None, "body": None}

        t0 = time.time()
        resp = self._put_config(scope, {alert_kind: target})
        put_status = resp.status_code
        ok, latency, prop = False, None, None
        if put_status in (200, 201, 202, 204):
            def _live() -> bool:
                r = self._get_internal(root)
                last["status"] = r.status_code
                if r.status_code != 200:
                    return False
                body = r.json()
                last["body"] = body
                cfg = body.get("configs", {}).get(alert_kind, {})
                return all(cfg.get(f) == v for f, v in target.items())

            def _uses_target(b):
                eff = b.get("resolvedConfigs", {}).get(alert_kind, {})
                return all(eff.get(f) == v for f, v in target.items())

            ok, latency, prop = self._poll_own_and_below(scope, _live, _uses_target, t0)
        else:
            logger.error(f"config save failed: {put_status} "
                         f"{(getattr(resp, 'text', '') or '')[:300]}")
        if latency is None:
            latency = time.time() - t0

        seen: dict[str, Any] = {}
        untouched_after: dict[str, Any] = {}
        body = last["body"]
        if body is not None:
            cfg = body.get("configs", {}).get(alert_kind, {})
            seen = {f: cfg.get(f) for f in target}
            untouched_after = self._untouched_view(body.get("configs", {}), alert_kind, fields)
        return {
            "latency": latency,
            "ok": ok,
            "before": {f: before.get(f) for f in fields},
            "target": target,
            "put_status": put_status,
            "get_status": last["status"],
            "seen": seen,
            "untouched_before": untouched_before,
            "untouched_after": untouched_after,
            "untouched_ok": (untouched_after == untouched_before) if body is not None else None,
            "prop": prop,
        }

    def measure_config_save_latency(self, change_type: str, scope: str) -> dict[str, Any]:
        settings = self._alert_settings()
        key = settings.config_key
        fields = self._config_changes(change_type)
        n = settings.samples
        results = self._new_result()
        untouched_changed = 0
        per_cluster: dict = {}
        for i in range(1, n + 1):
            self._rotate(scope, i - 1)
            self._v4_pace(self._V4_SAMPLE_BUDGET)
            s = self._config_change_once(key, scope, fields)
            self._note_cluster(scope, per_cluster, s["latency"], s["ok"])
            self._add_sample(results, s)
            self._add_sample(results["propagate"], s["prop"])
            if s["untouched_ok"] is False:
                untouched_changed += 1
            change = ", ".join(f"{f} {s['before'][f]}->{s['target'][f]}" for f in fields)
            seen = ", ".join(f"{f}={s['seen'].get(f)}" for f in fields)
            if s["untouched_ok"] is None:
                untouched = "untouched n/a"
            elif s["untouched_ok"]:
                untouched = "untouched unchanged"
            else:
                ub, ua = s["untouched_before"], s["untouched_after"]
                diffs = [
                    f"{part}.{k}: {ub[part].get(k)} -> {ua[part].get(k)}"
                    for part in ("fields", "other_alerts")
                    for k in sorted(set(ub[part]) | set(ua[part]))
                    if ub[part].get(k) != ua[part].get(k)
                ]
                untouched = f"UNTOUCHED CHANGED {'; '.join(diffs)}"
            logger.info(
                f"  [save {change_type} {scope} {i}/{n}] {change} | PUT {s['put_status']} | "
                f"read-back GET {s['get_status']} {seen} "
                f"{'confirmed' if s['ok'] else 'NOT CONFIRMED'} | {untouched} | "
                f"{s['latency'] * 1000:.0f} ms | {self._prop_text(s['prop'], s['ok'])}"
            )
        prop = results["propagate"]
        logger.info(
            f"save {change_type} [{scope}] complete: {results['success']}/{n} confirmed; "
            f"untouched-field changes: {untouched_changed} (key={key}); reflected "
            f"below: {prop['success']}/{prop['total']}"
        )
        self._use_cluster(0)
        self._log_cluster_breakdown(f"save {change_type} [{scope}]", per_cluster)
        return results

    def run(self):
        types = self._alert_settings().save_change_types
        scopes = self._resolved_config_scopes()
        multi = len(scopes) > 1
        out = {}
        if "mute" in types:
            for level in scopes:
                label = f"alert_mute_save_{level}" if multi else "alert_mute_save"
                out[label] = self.measure_mute_apply_latency(level)
        if "disable" in types:
            for level in scopes:
                suffix = f"_{level}" if multi else ""
                disable, enable = self.measure_disable_enable_latency(level)
                out[f"alert_disable_save{suffix}"] = disable
                out[f"alert_enable_save{suffix}"] = enable
        config_types: list[str] = []
        for t in types:
            if t in self._CONFIG_CHANGES and t not in config_types:
                config_types.append(t)

        key = self._alert_settings().config_key
        original_tenant = None
        if config_types and "tenant" in scopes:
            eff = self._effective_config(self._config_root("tenant"), key)
            original_tenant = {f: eff.get(f) for f in self._tracked_fields()}
            logger.info(f"save original org-level {key}: {original_tenant}")
        try:
            for scope in scopes:
                suffix = f"_{scope}" if multi else ""
                for change_type in config_types:
                    out[f"alert_config_save_{change_type}{suffix}"] = (
                        self.measure_config_save_latency(change_type, scope)
                    )
        finally:
            if original_tenant:
                self._restore_tenant_config(key, original_tenant)
        if not out:
            logger.interrupt(
                "set [alerts] save_change_types to frequency, threshold_warning, "
                "threshold_critical, threshold_both, mute and/or disable"
            )
        for label in list(out):
            prop = out[label].pop("propagate", None)
            if prop and prop["total"]:
                out[label.replace("_save", "_propagate", 1)] = prop
        self.report_kpi(out)


class AlertBulkApplyLatencyTest(AlertTestBase):
    """Latency of a bulk mute of all alerts, at every level below."""

    def _bulk_once(self, level, names, action, timed) -> dict[str, Any]:
        """One bulk mute or unmute: PUT every name at once, poll until all show `action`."""
        root = self._config_root(level)
        wanted = [n.lower() for n in names]
        last: dict[str, Any] = {"status": None, "matched": 0}

        def _all_show() -> bool:
            r = self._get_internal(root)
            last["status"] = r.status_code
            if r.status_code != 200:
                return False
            acts = {k.lower(): (v or {}).get("action")
                    for k, v in r.json().get("mutedAlerts", {}).items()}
            last["matched"] = sum(1 for n in wanted if acts.get(n) == action)
            return last["matched"] == len(wanted)

        def _check(b):
            return all((self._resolved_mute_action(b, n) == "mute") == (action == "mute")
                       for n in names)

        t0 = time.time()
        _, put_ok, put_status = self._mute_put(level, names, action, timed)
        ok, latency, prop = False, None, None
        if put_ok:
            ok, latency, prop = self._poll_own_and_below(level, _all_show, _check, t0)
        if latency is None:
            latency = time.time() - t0
        return {"latency": latency, "ok": ok, "put_status": put_status,
                "get_status": last["status"], "matched": last["matched"], "prop": prop}

    def measure_bulk_latency(self, level: str) -> dict[str, Any]:
        """Run `samples` timed bulk mutes at one level, each undone untimed."""
        settings = self._alert_settings()
        names = self._mute_catalog_names(level)
        n = settings.samples
        logger.info(
            f"bulk [{level}]: {n} timed bulk mutes, each followed by an untimed unmute, "
            f"{len(names)} alerts per PUT, read-back every "
            f"{settings.apply_verify_interval:g}s: {names}"
        )
        res = self._new_result()
        per_cluster: dict = {}

        def _all_enabled():
            self._v4_pace(1)
            self._mute_put(level, names, "unmute")

        self._each_cluster(level, _all_enabled)
        try:
            for i in range(1, n + 1):
                self._rotate(level, i - 1)
                self._v4_pace(self._V4_SAMPLE_BUDGET)
                s = self._bulk_once(level, names, "mute", True)
                self._note_cluster(level, per_cluster, s["latency"], s["ok"])
                self._add_sample(res, s)
                self._add_sample(res["propagate"], s["prop"])
                self._v4_pace(self._V4_SAMPLE_BUDGET)
                undo = self._bulk_once(level, names, "unmute", False)
                logger.info(
                    f"  [bulk {level} {i}/{n}] mute PUT {s['put_status']} "
                    f"{s['matched']}/{len(names)} "
                    f"{'confirmed' if s['ok'] else 'NOT CONFIRMED'} {s['latency'] * 1000:.0f} ms "
                    f"({self._prop_text(s['prop'], s['ok'])}) | unmute (untimed) PUT "
                    f"{undo['put_status']} {'confirmed' if undo['ok'] else 'NOT CONFIRMED'}"
                )
                if not undo["ok"]:
                    self._v4_pace(1)
                    self._mute_put(level, names, "unmute")
        finally:
            self._use_cluster(0)
            self._each_cluster(level, _all_enabled)
        logger.info(
            f"bulk [{level}] complete: mute {res['success']}/{res['total']} (reflected below "
            f"{res['propagate']['success']}/{res['propagate']['total']})"
        )
        self._log_cluster_breakdown(f"bulk [{level}] mute", per_cluster)
        return res

    def run(self):
        levels = self._resolved_config_scopes()
        out = {}
        for level in levels:
            suffix = f"_{level}" if len(levels) > 1 else ""
            res = self.measure_bulk_latency(level)
            prop = res.pop("propagate")
            if res["total"]:
                out[f"alert_bulk_mute_save{suffix}"] = res
            if prop["total"]:
                out[f"alert_bulk_mute_propagate{suffix}"] = prop
        self.report_kpi(out)


class AlertConcurrencyTest(AlertTestBase):
    """Concurrent alert-config edits per level, in waves."""

    _MUTE_VALUES = ("mute", "unmute")

    _ALL_THRESHOLD_SLOTS = {
        ("cpu_usage_high", "warningThreshold"): (80, 85),
        ("cpu_usage_high", "criticalThreshold"): (90, 95),
        ("syncgateway_cpu_usage_high", "warningThreshold"): (85, 90),
        ("syncgateway_cpu_usage_high", "criticalThreshold"): (93, 95),
        ("syncgateway_mem_usage", "warningThreshold"): (80, 85),
        ("syncgateway_mem_usage", "criticalThreshold"): (90, 93),
        ("disk_usage_high", "warningThreshold"): (78, 80),
        ("disk_usage_high", "criticalThreshold"): (88, 90),
        ("disk_iops_usage", "warningThreshold"): (88, 90),
        ("disk_iops_usage", "criticalThreshold"): (93, 95),
        ("cb_high_disk_throughput_usage", "warningThreshold"): (88, 90),
        ("cb_high_disk_throughput_usage", "criticalThreshold"): (93, 95),
    }

    def _put_untimed(self, level: str, configs: dict[str, Any]) -> "int | str":
        """Run an untimed setup save and return the final status."""
        status: "int | str" = "not sent"
        for attempt in range(self._CLEANUP_TRIES):
            self._v4_pace(1)
            try:
                status = self._put_config(level, configs).status_code
            except Exception as err:
                status = f"error {type(err).__name__}"
            if isinstance(status, int) and status < 500 and status != 429:
                break
            if attempt < self._CLEANUP_TRIES - 1:
                time.sleep(min(60, 10 * 2 ** attempt))
        return status

    def _threshold_ok_slots(self, level: str, names: list[str]) -> list[dict[str, Any]]:
        """Keep each threshold whose two values the API accepts here."""
        slots, rejected = [], {}
        for (alert, field), values in self._ALL_THRESHOLD_SLOTS.items():
            if alert not in names:
                continue
            codes = [self._put_untimed(level, {alert: {field: v}}) for v in values]
            if all(c in (200, 201, 202, 204) for c in codes):
                slots.append({"kind": "config", "alert": alert, "field": field,
                              "values": values})
            else:
                rejected[f"{alert}.{field}"] = codes
        if rejected:
            logger.info(f"concurrency [{level}] threshold edits skipped for {rejected} (rejected)")
        return slots

    def _frequency_ok_alerts(self, level: str, names: list[str]) -> list[str]:
        """Untimed check: which alerts accept a frequency change at this level."""
        ok, rejected = [], {}
        for name in names:
            status = self._put_untimed(level, {name: {self._freq_key(): self._freq_values()[0]}})
            if status in (200, 201, 202, 204):
                ok.append(name)
            else:
                rejected[name] = status
        if rejected:
            logger.info(f"concurrency [{level}] frequency edits skipped for {rejected} (rejected)")
        return ok

    def _build_slots_safe(self, level: str) -> list[dict[str, Any]]:
        """Untimed setup: _build_slots, retried if the server drops the connection."""
        for attempt in range(self._CLEANUP_TRIES):
            try:
                return self._build_slots(level)
            except Exception as err:
                if attempt == self._CLEANUP_TRIES - 1:
                    raise
                logger.info(f"concurrency [{level}]: setup read failed ({type(err).__name__}); "
                            "retrying")
                time.sleep(min(60, 10 * 2 ** attempt))
        return []

    def _build_slots(self, level: str) -> list[dict[str, Any]]:
        """Build the settings to edit, limited to concurrency_edit_types."""
        types = self._alert_settings().concurrency_edit_types
        names = self._mute_catalog_names(level)
        slots = []
        if "mute" in types:
            slots += [{"kind": "mute", "alert": n} for n in names]
        if "frequency" in types:
            slots += [{"kind": "config", "alert": n, "field": self._freq_key(),
                       "values": self._freq_values()}
                      for n in self._frequency_ok_alerts(level, names)]
        if "threshold" in types:
            slots += self._threshold_ok_slots(level, names)
        if not slots:
            logger.interrupt(f"concurrency [{level}]: no settings to edit for types {types}")
        return slots

    @staticmethod
    def _slot_id(slot) -> str:
        return f"{slot['alert']}.{slot.get('field', 'mute')}"

    def _current_value(self, body: dict[str, Any], slot):
        if slot["kind"] == "mute":
            return self._entry_ci(body.get("mutedAlerts"), slot["alert"]).get("action")
        eff = (body.get("configs", {}).get(slot["alert"])
               or body.get("resolvedConfigs", {}).get(slot["alert"]) or {})
        return eff.get(slot["field"])

    @staticmethod
    def _request_id(resp) -> str:
        """Return the server's request id of a failed save, or ''."""
        headers = getattr(resp, "headers", {}) or {}
        return next((v for k, v in dict(headers).items() if "request-id" in k.lower()), "")

    def _label(self, lv: str) -> str:
        idx = self._cluster_idx(lv)
        return f"cluster{idx + 1}" if idx is not None else self._SCOPE_NAME.get(lv, lv)

    def _rank(self, lv: str) -> float:
        idx = self._cluster_idx(lv)
        return 2 + idx / 1000.0 if idx is not None else self._LEVEL_ORDER.index(lv)

    def _on(self, lv: str, fn: Callable[[str], Any]) -> Any:
        """Untimed setup / cleanup only: run fn(scope) with cluster@i as the active cluster."""
        idx = self._cluster_idx(lv)
        if idx is None:
            return fn(lv)
        keep = getattr(self, "_active_cluster", 0)
        self._use_cluster(idx)
        try:
            return fn("cluster")
        finally:
            self._active_cluster = keep

    def _send_edit(self, level, slot, target):
        """Send one save exactly as the UI does; return the HTTP response."""
        if slot["kind"] == "mute":
            body = {"configs": {}, "alerts": self._mute_entries([slot["alert"]], target)}
            url = self._root(level)
            return self._client_for(url).do_internal_request(
                url, method="PUT", params=json.dumps(body))
        return self._put_config(level, {slot["alert"]: {slot["field"]: target}})

    _RETRYABLE_STATUS = (409, 429, 503, 504)
    _RETRYABLE_ERRORS = ("Timeout", "ConnectionError")

    @classmethod
    def _is_retryable(cls, status) -> bool:
        if isinstance(status, int):
            return status in cls._RETRYABLE_STATUS
        return any(x in str(status) for x in cls._RETRYABLE_ERRORS)

    def _edit_once(self, level, slot, target, max_retries) -> dict[str, Any]:
        retry_all = self._alert_settings().concurrency_retry_retryable
        tries, resp, status, err = 0, None, None, ""
        retried: Counter = Counter()
        t0 = time.time()
        while True:
            tries += 1
            resp, err = None, ""
            try:
                resp = self._send_edit(level, slot, target)
                status = resp.status_code
            except Exception as e:
                status, err = f"error {type(e).__name__}", str(e)[:120]
            again = status == 429 or (retry_all and self._is_retryable(status))
            if not again or tries > max_retries:
                break
            retried[str(status)] += 1
            headers = (getattr(resp, "headers", {}) or {}) if resp is not None else {}
            try:
                wait = float(headers.get("Retry-After", 0)) or 0.5 * (2 ** (tries - 1))
            except (TypeError, ValueError):
                wait = 0.5 * (2 ** (tries - 1))
            time.sleep(min(wait, 5.0))
        ok = isinstance(status, int) and status in (200, 201, 202, 204)
        return {"latency": time.time() - t0, "status": status, "ok": ok,
                "retries": tries - 1, "retried": dict(retried),
                "what": f"{self._label(level)} {slot['kind']} {self._slot_id(slot)}",
                "request_id": "" if ok or resp is None else self._request_id(resp),
                "error": "" if ok else (err or (getattr(resp, "text", "") or "")[:120])}

    _SETTLE_SECS = 30
    _CLEANUP_TRIES = 5

    def _retry_save(self, send: Callable[[], Any]) -> "int | str":
        """Retry one untimed clean-up save (5xx / 409 / 429 / errors); return the last status."""
        status: "int | str" = "not sent"
        for attempt in range(self._CLEANUP_TRIES):
            self._v4_pace(1)
            try:
                resp = send()
                status = resp[2] if isinstance(resp, tuple) else resp.status_code
            except Exception as err:
                status = f"error {type(err).__name__}"
            if status in (200, 201, 202, 204):
                return status
            if isinstance(status, int) and status < 500 and status not in (409, 429):
                return status
            if attempt < self._CLEANUP_TRIES - 1:
                time.sleep(min(60, 10 * 2 ** attempt))
        return status

    def _cleanup(self, level: str, slots) -> None:
        """Re-enable every alert (never leave mutes behind), retrying failed saves."""
        failed = {}
        for s in slots:
            if s["kind"] == "mute":
                status = self._retry_save(lambda a=s["alert"]: self._on(
                    level, lambda sc: self._mute_put(sc, [a], "unmute")))
                if status not in (200, 201, 202, 204):
                    failed[s["alert"]] = status
        if failed:
            logger.error(f"concurrency [{self._label(level)}]: could not re-enable {failed} after "
                         f"{self._CLEANUP_TRIES} tries; enable them by hand")

    def _warn_if_over_v4_budget(self, n: int) -> None:
        """v4: say so when one wave is bigger than the per-minute budget of the key pool."""
        if self._is_v4():
            capacity = _v4_client_for(self).capacity
            if n > capacity:
                logger.warning(
                    f"concurrency v4: a wave of {n} requests is more than the {capacity} "
                    f"requests/min the key pool allows, so 429s are expected; raise "
                    f"[alerts] v4_extra_keys"
                )

    def _pick_targets(self, slots_by_level, bodies) -> dict[tuple[str, str], Any]:
        """Pick one target per (level, setting): a value that differs from the current one."""
        targets: dict[tuple[str, str], Any] = {}
        for lv in sorted(slots_by_level, key=self._rank):
            for slot in slots_by_level[lv]:
                values = self._MUTE_VALUES if slot["kind"] == "mute" else slot["values"]
                targets[(lv, self._slot_id(slot))] = self._pick_different(
                    values, self._current_value(bodies.get(lv, {}), slot))
        return targets

    def _read_levels(self, levels) -> dict[str, dict[str, Any]]:
        """Untimed: GET each level's alert-configs (paced on v4)."""
        bodies = {}
        for lv in levels:
            status: "int | str" = "not sent"
            for attempt in range(self._CLEANUP_TRIES):
                self._v4_pace(1)
                try:
                    r = self._get_internal(self._root(lv))
                    status = r.status_code
                    if status == 200:
                        bodies[lv] = r.json()
                        break
                except Exception as err:
                    status = f"error {type(err).__name__}"
                if attempt < self._CLEANUP_TRIES - 1:
                    time.sleep(min(60, 10 * 2 ** attempt))
            else:
                logger.error(f"concurrency: could not read {self._label(lv)} after "
                             f"{self._CLEANUP_TRIES} tries (last: {status}); its edits are "
                             "not verified in this wave")
        return bodies

    def _wave(self, part, slots_by_level, n, wave, max_retries) -> dict[str, Any]:
        """Release n edits together over slots_by_level, then measure them."""
        levels = sorted(slots_by_level, key=self._rank)
        bodies = self._read_levels(levels)
        targets = self._pick_targets(slots_by_level, bodies)
        self._v4_pace(n + 3 * len(levels))

        per_level = [[(lv, x) for x in slots_by_level[lv]] for lv in levels]
        pairs = [p for group in zip(*per_level) for p in group]
        for group in per_level:
            pairs += group[min(len(g) for g in per_level):]
        edits = [pairs[i % len(pairs)] for i in range(n)]

        barrier = threading.Barrier(n)
        lock = threading.Lock()
        started: list[float] = []

        def _worker(edit):
            lv, slot = edit
            barrier.wait()
            with lock:
                started.append(time.time())
            return self._edit_once(lv, slot, targets[(lv, self._slot_id(slot))], max_retries)

        with ThreadPoolExecutor(max_workers=n) as pool:
            futures = [pool.submit(_worker, e) for e in edits]
            results = []
            for f in futures:
                try:
                    results.append(f.result())
                except Exception as err:
                    results.append({"latency": 0.0, "status": f"error {type(err).__name__}",
                                    "ok": False, "what": "", "request_id": "",
                                    "error": str(err)[:120]})
        window = time.time() - min(started) if started else 0.0

        return self._wave_http_only(part, results, n, wave, window)

    def _wave_http_only(self, part, results, n, wave, window) -> dict[str, Any]:
        """Count a wave by the HTTP status of each save (values are not read back)."""
        s = self._alert_settings()
        failed = [r for r in results if not r["ok"]]
        success = len(results) - len(failed)
        f_retryable = sum(1 for r in failed if self._is_retryable(r["status"]))
        f_not = len(failed) - f_retryable
        after_retry = sum(1 for r in results if r["ok"] and r.get("retries", 0))
        codes: Counter = Counter(str(r["status"]) for r in failed)
        retried: Counter = Counter()
        for r in results:
            retried.update(r.get("retried", {}))
        problems = []
        if failed:
            problems.append(
                f"failed {len(failed)} (retryable {f_retryable}, not retryable {f_not}): "
                + ", ".join(f"HTTP {c} x{k}" for c, k in sorted(codes.items())))
        if retried:
            problems.append("retried: " + ", ".join(
                f"HTTP {c} x{k}" for c, k in sorted(retried.items())))
        logger.info(
            f"concurrency {part} | wave {wave}/{s.concurrency_waves} | window {window:.1f} s | "
            f"committed (HTTP 2xx) {success}/{n} ({100.0 * success / n:.1f}%)"
            + (f", {after_retry} after a retry" if after_retry else "")
            + (" | " + " | ".join(problems) if problems else "")
        )
        for code in sorted(codes):
            ex = next(r for r in failed if str(r["status"]) == code)
            logger.info(f"    e.g. HTTP {code} on {ex['what']}: request id "
                        f"{ex['request_id'] or '-'} {ex['error']}")
        return {"window": window, "latencies": [r["latency"] for r in results if r["ok"]],
                "success": success, "n": n, "f_retryable": f_retryable,
                "f_not_retryable": f_not}

    def _measure(self, part: str, slots_by_level) -> dict[str, Any]:
        """Run the waves; wave size n = number of settings; `part` has an {n} placeholder."""
        s = self._alert_settings()
        n = sum(len(v) for v in slots_by_level.values())
        part = part.format(n=n) + " (one per setting)"
        logger.info(f"concurrency {part}: {n} edits per wave, every one a different setting")
        self._warn_if_over_v4_budget(n + 3 * len(slots_by_level))
        waves = []
        try:
            for w in range(1, s.concurrency_waves + 1):
                waves.append(self._wave(part, slots_by_level, n, w, s.concurrency_max_retries))
        finally:
            time.sleep(self._SETTLE_SECS)
            for lv, slots in slots_by_level.items():
                self._cleanup(lv, slots)
        return {"waves": waves, "n": n, "part": part}

    def measure_level(self, level: str) -> dict[str, Any]:
        """Waves of edits at one level."""
        return self._measure(f"{self._SCOPE_NAME[level]} {{n}}",
                             {level: self._build_slots_safe(level)})

    def measure_cluster_spread(self) -> dict[str, Any]:
        """Waves of cluster-level edits spread over every cluster, released together."""
        levels = [f"cluster@{i}" for i in range(self._n_clusters())]
        return self._measure(f"cluster {{n}} over {self._n_clusters()} clusters",
                             {lv: self._on(lv, self._build_slots_safe) for lv in levels})

    def _log_result(self, results: dict[str, dict[str, Any]]) -> None:
        s = self._alert_settings()
        sla = s.concurrency_window_sla
        w = max([34] + [len(d["part"]) + 2 for d in results.values()])
        kpi = s.concurrency_success_kpi
        set_head = f"{'failed: retryable / not':<25}"
        lines = [
            "[concurrency] ============================ RESULT ============================",
            f"[concurrency] {'part':<{w}}{'wave window (<= ' + f'{sla:g}' + ' s)':<28}"
            f"{'success (>= ' + f'{kpi:g}' + '%)':<17}{set_head}{'edit p50 / p95':<17}KPI",
        ]
        for data in results.values():
            waves = data["waves"]
            if not waves:
                continue
            wins = [w["window"] for w in waves]
            within = sum(1 for x in wins if x <= sla)
            total = sum(w["n"] for w in waves)
            ok = sum(w["success"] for w in waves)
            lat = sorted(x for w in waves for x in w["latencies"])
            p50 = lat[int(0.50 * (len(lat) - 1))] if lat else 0.0
            p95 = lat[int(0.95 * (len(lat) - 1))] if lat else 0.0
            misses = []
            if within < len(wins):
                misses.append("window")
            if 100.0 * ok / total < kpi:
                misses.append("success")
            f_ret = sum(w.get("f_retryable", 0) for w in waves)
            f_not = sum(w.get("f_not_retryable", 0) for w in waves)
            if f_not:
                misses.append("not retryable")
            win_txt = ", ".join(f"{x:.1f}" for x in wins) + f" s ({within}/{len(wins)})"
            set_col = f"{f'{f_ret} / {f_not}':<25}"
            lines.append(
                f"[concurrency] {data['part']:<{w}}{win_txt:<28}{100.0 * ok / total:>5.1f}%"
                f"{'':<12}{set_col}{p50:.1f} / {p95:.1f} s{'':<5}"
                + ("PASS" if not misses else "MISS (" + ", ".join(misses) + ")")
            )
        retry_txt = ("429, 409, 503, 504 and no-reply errors" if s.concurrency_retry_retryable
                     else "429")
        lines.append("[concurrency] success = save committed (HTTP 2xx), per edit, "
                     f"after up to {s.concurrency_max_retries} retries of {retry_txt} "
                     "(values are not read back); edit p50 / p95 from committed saves only")
        lines.append(f"[concurrency] KPI per wave: <= {sla:g} s, >= {kpi:g}% committed, "
                     "and every failure retryable "
                     "(409 / 429 / 503 / 504 / no reply; HTTP 500 is not)")
        lines.append("[concurrency] " + "=" * 67)
        logger.info("\n".join(lines))

    def _report_kpi(self, results: dict[str, dict[str, Any]]):
        for label, data in results.items():
            waves = data["waves"]
            if not waves:
                continue
            self.reporter.post(*self.metrics.api_latency(
                f"alert_concurrency_{label}_window", [w["window"] for w in waves], 95))
            lat = [x for w in waves for x in w["latencies"]]
            for p in (50, 95, 99) if lat else ():
                self.reporter.post(*self.metrics.api_latency(
                    f"alert_concurrency_{label}_edit", lat, p))
            total = sum(w["n"] for w in waves)
            ok = sum(w["success"] for w in waves)
            self.reporter.post(*_success_rate_metric(
                self.metrics, total, ok, f"alert_concurrency_{label}", "Save Success Rate (%)"))

    def _snapshot_tenant(self) -> dict[str, dict[str, Any]]:
        """Untimed: the org's effective frequency / thresholds for every alert."""
        self._v4_pace(1)
        r = self._get_internal(self._config_root("tenant"))
        resolved = r.json().get("resolvedConfigs", {}) if r.status_code == 200 else {}
        fields = (self._freq_key(), "warningThreshold", "criticalThreshold")
        return {a: {f: c.get(f) for f in fields if c.get(f) is not None}
                for a, c in resolved.items()}

    _DEFAULT_FREQUENCY_HOURS = 24
    _ALL_DEFAULT_THRESHOLDS = {
        ("cpu_usage_high", "warningThreshold"): 85,
        ("cpu_usage_high", "criticalThreshold"): 90,
        ("syncgateway_cpu_usage_high", "warningThreshold"): 90,
        ("syncgateway_cpu_usage_high", "criticalThreshold"): 95,
        ("syncgateway_mem_usage", "warningThreshold"): 85,
        ("syncgateway_mem_usage", "criticalThreshold"): 90,
        ("disk_usage_high", "warningThreshold"): 80,
        ("disk_usage_high", "criticalThreshold"): 90,
        ("disk_iops_usage", "warningThreshold"): 90,
        ("disk_iops_usage", "criticalThreshold"): 95,
        ("cb_high_disk_throughput_usage", "warningThreshold"): 90,
        ("cb_high_disk_throughput_usage", "criticalThreshold"): 95,
    }

    def _restore_tenant(self, snapshot: dict[str, dict[str, Any]]) -> None:
        """Untimed, once after all parts: set the org-level frequency / thresholds to defaults."""
        restored, failed, changed = 0, {}, {}
        for alert, values in snapshot.items():
            keep = {self._freq_key(): self._freq(self._DEFAULT_FREQUENCY_HOURS)}
            keep.update({f: v for (a, f), v in self._ALL_DEFAULT_THRESHOLDS.items() if a == alert})
            before = {f: values.get(f) for f in keep if values.get(f) != keep[f]}
            if before:
                changed[alert] = before
            status = self._retry_save(lambda a=alert, k=keep: self._put_config("tenant", {a: k}))
            if status in (200, 201, 202, 204):
                restored += 1
            else:
                failed[alert] = (status, keep)
        if changed:
            logger.warning(f"concurrency: the org was NOT at its defaults when the run started "
                           f"(left by an earlier run?): {changed}; setting defaults now")
        logger.info(f"concurrency: set org-level defaults ({self._freq_key()} "
                    f"{self._freq(self._DEFAULT_FREQUENCY_HOURS)}, "
                    f"thresholds of {len({a for a, _ in self._ALL_DEFAULT_THRESHOLDS})} alerts) "
                    f"for {restored}/{len(snapshot)} alerts")
        if failed:
            logger.error(f"concurrency: could not set org defaults after {self._CLEANUP_TRIES} "
                         f"tries: {failed}; set these by hand in Alert Configuration")

    def run(self):
        s = self._alert_settings()
        snapshot = None
        if "tenant" in s.concurrency_plan:
            snapshot = self._snapshot_tenant()
        full = {"mute", "frequency", "threshold"}
        mix = "" if set(s.concurrency_edit_types) >= full else \
            "_" + "_".join(sorted(s.concurrency_edit_types))
        spread = s.concurrency_spread_clusters and self._n_clusters() > 1
        if s.concurrency_spread_clusters and not spread:
            logger.info("concurrency: concurrency_spread_clusters is set but the run has one "
                        "cluster, so it has no effect")
        tag = "_spread" if spread else ""
        parts = [f"cluster over {self._n_clusters()} clusters" if spread and lv == "cluster"
                 else self._SCOPE_NAME.get(lv, lv) for lv in s.concurrency_plan]
        logger.info(f"concurrency: {s.concurrency_waves} waves each of {', '.join(parts)}, one "
                    f"concurrent edit per setting ({', '.join(s.concurrency_edit_types)}; "
                    f"wave size = number of settings); KPI per wave: done within "
                    f"{s.concurrency_window_sla:g} s and {s.concurrency_success_kpi:g}% "
                    f"committed, failures retryable")
        results = {}
        try:
            def _part(label, fn):
                try:
                    results[label] = fn()
                except Exception as err:
                    logger.error(f"concurrency {label}: part skipped after retries "
                                 f"({type(err).__name__}: {err})")

            for level in s.concurrency_plan:
                if spread and level == "cluster":
                    _part(f"{level}_unique{tag}{mix}", self.measure_cluster_spread)
                else:
                    _part(f"{level}_unique{mix}", lambda lv=level: self.measure_level(lv))
        finally:
            if snapshot:
                self._restore_tenant(snapshot)
        self._log_result(results)
        self.report_kpi(results)


class AlertOverridesLatencyTest(AlertTestBase):
    """Time until a saved change shows on the Overrides page."""

    def measure_overrides_latency(self, scope: str) -> dict[str, Any]:
        settings = self._alert_settings()
        key = settings.config_key
        n = settings.samples
        results = self._new_result(propagate=False)
        missing = 0
        per_cluster: dict = {}
        read_counts: list[int] = []
        read_times: list[float] = []
        for i in range(1, n + 1):
            self._rotate(scope, i - 1)
            root = self._config_root(scope)
            self._v4_pace(self._V4_SAMPLE_BUDGET)
            fk = self._freq_key()
            before = self._effective_config(root, key).get(fk)
            new = self._pick_different(self._freq_values(), before)
            resp = self._put_config(scope, {key: {fk: new}})
            if resp.status_code not in (200, 201, 202, 204):
                results["total"] += 1
                missing += 1
                logger.error(
                    f"  [overrides {scope} {i}/{n}] frequency {before}->{new} | "
                    f"PUT {resp.status_code} FAILED | {(getattr(resp, 'text', '') or '')[:300]}"
                )
                continue

            last: dict[str, Any] = {}
            reads: list[tuple[float, str]] = []

            def _in_overrides() -> bool:
                r0 = time.time()
                found = self._find_override(scope, key)
                last.update(found)
                record = found["record"]
                seen = self._override_value(record, key, fk)
                reads.append((time.time() - r0,
                              "no record" if not record else ("new" if seen == new else "old")))
                return seen == new

            t0 = time.time()
            ok = self._wait_for_condition(
                _in_overrides, settings.apply_verify_timeout, settings.apply_verify_interval
            )
            latency = time.time() - t0

            self._note_cluster(scope, per_cluster, latency, ok)
            if ok:
                results["latencies"].append(latency)
            results["total"] += 1
            results["success"] += 1 if ok else 0
            if not ok:
                missing += 1
            record = last.get("record") or {}
            seen_val = self._override_value(record, key, fk)
            if record:
                where = "record found"
            else:
                where = f"NO record (scope types seen: {sorted(last.get('seen') or [])})"
            read_counts.append(len(reads))
            read_times += [d for d, _ in reads]
            reads_txt = (f"{len(reads)} read(s): " + ", ".join(
                f"{d * 1000:.0f} ms {what}" for d, what in reads[:4])
                + (" ..." if len(reads) > 4 else ""))
            logger.info(
                f"  [overrides {scope} {i}/{n}] frequency {before}->{new} | "
                f"PUT {resp.status_code} | "
                f"overrides GET {last.get('status')} pages={last.get('pages')} "
                f"records={last.get('total')} {where} frequency={seen_val} "
                f"{'confirmed' if ok else 'NOT CONFIRMED'} | {latency * 1000:.0f} ms | {reads_txt}"
            )
        logger.info(
            f"overrides [{scope}] complete: {results['success']}/{n} confirmed on the "
            f"Overrides page; not confirmed: {missing} (key={key})"
        )
        if read_counts:
            logger.info(
                f"overrides [{scope}] Overrides reads per sample: 1 read {read_counts.count(1)}, "
                f"2 reads {read_counts.count(2)}, 3+ reads "
                f"{sum(1 for c in read_counts if c >= 3)}; single read p50 / p95 "
                f"{self._pct(read_times, 50) * 1000:.0f} / "
                f"{self._pct(read_times, 95) * 1000:.0f} ms"
            )
        self._use_cluster(0)
        self._log_cluster_breakdown(f"overrides [{scope}]", per_cluster)
        return results

    _SEED_FREQUENCY_HOURS = 6

    def _project_config_url(self, project_id: str) -> str:
        cp = self.cluster_spec.controlplane_settings
        if self._is_v4():
            return (f"{self._v4_base()}/v4/organizations/{cp['org']}/projects/{project_id}"
                    "/alertConfiguration")
        internal_url = self._session_client().internal_url
        return f"{internal_url}/v2/organizations/{cp['org']}/projects/{project_id}/alert-configs"

    def _seed_create_project(self, name: str):
        cp = self.cluster_spec.controlplane_settings
        if self._is_v4():
            url = f"{self._v4_base()}/v4/organizations/{cp['org']}/projects"
            body = json.dumps({"name": name, "description": "perfrunner overrides seed"})
            return _v4_client_for(self).do_internal_request(url, method="POST", params=body)
        return self._session_client().create_project(cp["org"], name)

    def _seed_delete_project(self, project_id: str):
        cp = self.cluster_spec.controlplane_settings
        if self._is_v4():
            url = f"{self._v4_base()}/v4/organizations/{cp['org']}/projects/{project_id}"
            return _v4_client_for(self).do_internal_request(url, method="DELETE")
        return self._session_client().delete_project(cp["org"], project_id)

    def _seed_override_projects(self, count: int, alert_kind: str, created: list[str]) -> None:
        """Create `count` extra projects, each with one override; add their IDs to `created`."""
        if count <= 0:
            return
        stamp = int(time.time())
        body = json.dumps({"configs": {alert_kind: {
            self._freq_key(): self._freq(self._SEED_FREQUENCY_HOURS)}}})
        logger.info(
            f"overrides seeding {count} extra projects, each with one override on {alert_kind}, "
            "so the Overrides list is long enough to need paging"
        )

        def _abort(reason: str):
            logger.error(f"overrides seeding failed: {reason}. "
                         f"Deleting {len(created)} seed projects.")
            logger.interrupt(f"overrides: could not seed the Overrides list ({reason})")

        for i in range(1, count + 1):
            name = f"perf-overrides-seed-{stamp}-{i:02d}"
            self._v4_pace(5)
            resp = self._seed_create_project(name)
            if resp.status_code not in (200, 201, 202):
                _abort(
                    f"create project {name} returned HTTP {resp.status_code}: "
                    f"{(getattr(resp, 'text', '') or '')[:300]}"
                )
            project_id = resp.json()["id"]
            created.append(project_id)
            for _ in range(3):
                url = self._project_config_url(project_id)
                put = self._client_for(url).do_internal_request(url, method="PUT", params=body)
                if put.status_code in (200, 201, 202, 204):
                    break
                time.sleep(2)
            else:
                _abort(
                    f"override on project {project_id} returned HTTP {put.status_code}: "
                    f"{(getattr(put, 'text', '') or '')[:300]}"
                )
        found = self._find_override("tenant")
        logger.info(
            f"overrides seeded {count} projects: {created}. Overrides list now holds "
            f"{found['total']} records (page size {self._alert_settings().overrides_per_page})"
        )

    def _seed_cluster_overrides(self, alert_kind: str) -> None:
        """Give every cluster its own override when N > 1."""
        n = self._n_clusters()
        if n == 1:
            return
        ok = 0
        for i in range(n):
            self._use_cluster(i)
            self._v4_pace(1)
            resp = self._put_config(
                "cluster", {alert_kind: {self._freq_key(): self._freq(self._SEED_FREQUENCY_HOURS)}})
            ok += 1 if resp.status_code in (200, 201, 202, 204) else 0
        self._use_cluster(0)
        found = self._find_override("tenant")
        logger.info(f"overrides seeded a cluster-level override on {ok}/{n} clusters; Overrides "
                    f"list now holds {found['total']} records")

    def _delete_seed_projects(self, project_ids: list[str]) -> None:
        """Delete the seed projects."""
        if not project_ids:
            return
        deleted = 0
        for project_id in project_ids:
            try:
                self._v4_pace(1)
                resp = self._seed_delete_project(project_id)
                status = resp.status_code
            except Exception as err:
                status = f"error {err}"
            if status in (200, 202, 204):
                deleted += 1
            else:
                logger.warning(
                    f"overrides could not delete seed project {project_id} ({status}); "
                    "delete it manually"
                )
        logger.info(f"overrides deleted {deleted}/{len(project_ids)} seed projects")

    def run(self):
        settings = self._alert_settings()
        scopes = self._resolved_config_scopes()
        multi = len(scopes) > 1
        key = settings.config_key
        original = None
        if "tenant" in scopes:
            eff = self._effective_config(self._config_root("tenant"), key)
            original = {self._freq_key(): eff.get(self._freq_key())}
            logger.info(f"overrides original org-level {key}: {original}")
        out = {}
        seeds: list[str] = []
        try:
            self._seed_override_projects(settings.overrides_seed_projects, key, seeds)
            self._seed_cluster_overrides(key)
            for scope in scopes:
                suffix = f"_{scope}" if multi else ""
                out[f"alert_overrides{suffix}"] = self.measure_overrides_latency(scope)
        finally:
            try:
                if original:
                    self._restore_tenant_config(key, original)
            finally:
                self._delete_seed_projects(seeds)
        self.report_kpi(out)


class AlertEffectLatencyTest(AlertTestBase):
    """Time until a saved threshold makes the alert fire."""

    _LEVEL_FIELD = {"warning": "warningThreshold", "critical": "criticalThreshold"}

    _SIM_CPU_METRIC = "sys_cpu_host_seconds_total_sum_rate"

    def _sim_plan(self, cpu: float) -> list:
        """Build a CPU-only simulator plan: every node reports `cpu`% busy, flat, forever."""
        user = round(cpu * 10)

        def _entry(modes, value, name):
            return {
                "metric_name": self._SIM_CPU_METRIC,
                "metric_type": 0,
                "labels": {"mode": modes},
                "plays": [{"name": name, "kind": "static", "duration": 20,
                           "baseline": value}],
                "continuous": True,
            }

        return [
            _entry(["irq", "other", "stolen", "sys"], 0, "other CPU modes at 0"),
            _entry(["user"], user, f"simulated CPU {cpu:g}% (user)"),
            _entry(["idle"], 1000 - user, f"simulated CPU {cpu:g}% (idle)"),
        ]

    def _start_simulated_cpu(self, level: str) -> None:
        """(Re)start the simulator at this level's CPU value, then let the 5-min average fill."""
        s = self._alert_settings()
        cpu = s.effect_sim_cpu[level]
        client = self._session_client()
        self._stop_simulated_cpu()
        for cluster_id in self._cluster_ids():
            if not self._enable_alert_simulation(client, cluster_id, self._sim_plan(cpu)):
                logger.interrupt(
                    f"alert-fire: could not start the CPU simulator (enable-test-observer) on "
                    f"cluster {cluster_id}; check CBC_TOKEN_FOR_INTERNAL_SUPPORT")
            self._sim_on = True
        where = (f" of all {self._n_clusters()} clusters" if self._n_clusters() > 1 else "")
        logger.info(f"[alert-fire] ===== {level} | simulated CPU {cpu:g}% on every node{where} "
                    f"(flat, no spikes); waiting {s.effect_sim_warmup:.0f} s so the alert's "
                    f"5-min average is at {cpu:g}% =====")
        time.sleep(s.effect_sim_warmup)

    def _stop_simulated_cpu(self) -> None:
        if getattr(self, "_sim_on", False):
            for cluster_id in self._cluster_ids():
                _disable_simulation_safely(self, self._session_client(), cluster_id)
            self._sim_on = False

    def _hold_simulated(self, url, kind, label, level, high) -> bool:
        """Check `kind` stays clear for effect_hold s at simulated CPU (threshold above it)."""
        s = self._alert_settings()
        cpu = s.effect_sim_cpu[level]
        start = time.time()
        deadline = start + s.effect_settle_timeout
        hold_start = None
        warned = False
        while time.time() < deadline:
            time.sleep(s.effect_cpu_interval)
            firing = bool(self._firing(url, kind))
            if getattr(self, "_fire_changed", False):
                self._fire_changed = False
                self._checkpoint(f"{label}: firing changed during the hold", url, kind)
            if firing:
                if not warned:
                    warned = True
                    logger.error(
                        f"[alert-fire PROOF] {label}: {kind} FIRED at a flat simulated CPU of "
                        f"{cpu:g}% while the threshold in effect is {high} (above the CPU): "
                        f"the alert is not using the configured threshold"
                    )
                hold_start = None
                continue
            if hold_start is None:
                hold_start = time.time()
                logger.info(f"alert-fire {label}: {kind} clear at simulated {cpu:g}%; hold started")
            if time.time() - hold_start >= s.effect_hold:
                logger.info(f"alert-fire {label}: {kind} stayed clear for "
                            f"{time.time() - hold_start:.0f} s at simulated {cpu:g}% with the "
                            f"threshold at {high}, as expected")
                return True
        logger.error(f"[alert-fire PROOF] {label}: could not hold {kind} clear for "
                     f"{s.effect_hold:.0f} s within {s.effect_settle_timeout:.0f} s at a flat "
                     f"simulated {cpu:g}% with the threshold at {high}")
        return False

    def _thresholds_in_effect(self, key: str) -> str:
        """Return the warning / critical thresholds each level uses (resolvedConfigs)."""
        parts = []
        for level in self._LEVEL_ORDER:
            eff = self._effective_config(self._config_root(level), key)
            parts.append(f"{self._SCOPE_NAME[level]} {eff.get('warningThreshold')} / "
                         f"{eff.get('criticalThreshold')}")
        return " | ".join(parts)

    def _checkpoint(self, title: str, url: str, kind: str) -> None:
        """Log a short snapshot: thresholds in effect, simulated CPU and what fires."""
        key = self._alert_settings().config_key
        self._firing(url, kind)
        firing = getattr(self, "_last_ours_all", []) or []
        fired = ", ".join(f"{a['kind']} (since {a.get('startsAt')})" for a in firing) or "none"
        vals = self._alert_settings().effect_sim_cpu
        cpu_txt = (f"SIMULATED, flat on every node (warning phase {vals['warning']:g}%, "
                   f"critical phase {vals['critical']:g}%); real CPU is not used")
        levels = self._thresholds_in_effect(key)
        logger.info(
            f"[alert-fire] ---- {title} ----\n"
            f"[alert-fire]   thresholds in effect, warning / critical: {levels}\n"
            f"[alert-fire]   CPU, last 5 min (the alert uses a 5-min average): {cpu_txt}\n"
            f"[alert-fire]   firing on this cluster: {fired}"
        )

    def _watched(self) -> list[str]:
        """Return the clusters whose firing counts (default: the first cluster)."""
        return getattr(self, "_watch", None) or [self._cluster_ids()[0]]

    def _set_watch(self, scope: str) -> None:
        if scope in ("tenant", "project") and self._n_clusters() > 1:
            self._watch = self._cluster_ids()
        elif scope == "cluster":
            self._watch = [self._active_cluster_id()]
        else:
            self._watch = [self._cluster_ids()[0]]

    def _cluster_name(self, cluster_id: str) -> str:
        ids = self._cluster_ids()
        return f"cluster{ids.index(cluster_id) + 1}" if cluster_id in ids else cluster_id

    def _firing(self, url: str, kind: str):
        """Return the watched clusters' firing entries of `kind`, or None if the read failed."""
        r, entries = self._bell_read(url)
        if r.status_code != 200:
            now = time.time()
            if now - getattr(self, "_bell_fail_logged", 0.0) >= 300:
                self._bell_fail_logged = now
                logger.error(f"[alert-fire] bell read failed: GET firing alerts -> HTTP "
                             f"{r.status_code} {(getattr(r, 'text', '') or '')[:300]}")
            self._bell_last_status = r.status_code
            return None
        self._bell_fail_logged = 0.0
        self._bell_last_status = 200
        watched = set(self._watched())
        same_kind = [
            a for a in entries
            if a.get("kind") == kind and a.get("status") == "firing"
        ]
        self._last_same_kind = same_kind
        self._last_ours_all = [
            {k: a.get(k) for k in ("kind", "severity", "status", "startsAt")}
            for a in entries
            if a.get("resourceId") in watched and a.get("status") == "firing"
        ]
        kinds = sorted({a["kind"] for a in self._last_ours_all})
        prev = getattr(self, "_prev_kinds", None)
        if prev is not None and kinds != prev:
            logger.info(f"[alert-fire] firing on this cluster changed: now {kinds or 'none'} "
                        f"(was {prev or 'none'})")
            self._fire_changed = True
        self._prev_kinds = kinds
        return [a for a in same_kind if a.get("resourceId") in watched]

    def _wait_firing_state(self, url, kind, want_firing, timeout, interval):
        """Poll until `kind` fires on EVERY watched cluster (want_firing) or clears on all."""
        last: dict[str, Any] = {"entries": None}
        watched = set(self._watched())
        start = time.time()
        self._fire_first = {}

        def _cond() -> bool:
            entries = self._firing(url, kind)
            if entries is None:
                return False
            last["entries"] = entries
            if not want_firing:
                return not entries
            now = time.time()
            for a in entries:
                self._fire_first.setdefault(a.get("resourceId"), now - start)
            return watched <= {a.get("resourceId") for a in entries}

        ok = self._wait_for_condition(_cond, timeout, interval)
        return ok, last["entries"]

    def _per_cluster_fire_text(self) -> str:
        """'cluster1 41 s, cluster2 43 s, ...' when several clusters are watched, else ''."""
        if len(self._watched()) < 2:
            return ""
        first = getattr(self, "_fire_first", {})
        return "; per cluster: " + ", ".join(
            f"{self._cluster_name(c)} " + (f"{first[c]:.0f} s" if c in first else "not fired")
            for c in self._watched())

    @staticmethod
    def _starts_at_text(entries, t0: float) -> str:
        """Return the server's own startsAt for the firing, as seconds after the save."""
        stamps = []
        for e in entries or []:
            try:
                ts = datetime.strptime(e.get("startsAt", ""), "%Y-%m-%dT%H:%M:%SZ")
                stamps.append(ts.replace(tzinfo=timezone.utc).timestamp())
            except (TypeError, ValueError):
                continue
        if not stamps:
            return "server startsAt not readable"
        return f"server startsAt {min(stamps) - t0:.0f}s after the save"

    def _set_threshold(self, scope: str, key: str, field: str, value: int) -> bool:
        """Partial PUT of one threshold field (same shape the UI sends)."""
        resp = self._put_config(scope, {key: {field: value}})
        ok = resp.status_code in (200, 201, 202, 204)
        if not ok:
            logger.error(
                f"[alert-fire] PUT {field}={value} rejected: HTTP {resp.status_code} "
                f"{(getattr(resp, 'text', '') or '')[:300]}"
            )
        return ok

    def _measure_level(self, scope, key, level, url):
        """Run effect_samples fire/clear cycles for one level."""
        s = self._alert_settings()
        field = self._LEVEL_FIELD[level]
        kind = CONFIG_KIND_MAP[key][0 if level == "warning" else 1]
        high, low = s.effect_high[level], s.effect_low[level]
        fires: list[float] = []
        clears: list[float] = []
        logger.info(
            f"alert-fire {level}: kind={kind}, {field} {high} (not firing) -> {low} (firing), "
            f"simulated CPU {s.effect_sim_cpu[level]:g}%, samples={s.effect_samples}"
        )

        if not self._set_threshold(scope, key, field, high):
            return fires, clears, s.effect_samples
        ok, entries = self._wait_firing_state(
            url, kind, False, s.effect_clear_timeout, s.effect_poll_interval
        )
        if not ok and entries is None:
            logger.error(
                f"[alert-fire] {level}: could not read the bell "
                "(GET firing alerts, last HTTP "
                f"{getattr(self, '_bell_last_status', '?')}) for {s.effect_clear_timeout:.0f} s "
                "before sample 1 - cannot start; not a threshold result")
            return fires, clears, s.effect_samples
        if not ok:
            logger.error(
                f"[alert-fire PROOF] {level}: {kind} still firing on {len(entries or [])} "
                f"entries {s.effect_clear_timeout:.0f}s after setting {field}={high} "
                f"(before sample 1) - cannot start. Entries: {json.dumps(entries)[:1500]}"
            )
            logger.error(
                f"[alert-fire PROOF] {level}: CPU is a FLAT simulated "
                f"{s.effect_sim_cpu[level]:g}%, below the {field} of {high} in effect, so "
                f"{kind} should not fire: the alert is not using the configured threshold"
            )
            self._checkpoint(f"{level}: firing before the hold", url, kind)
            return fires, clears, s.effect_samples

        where = self._SCOPE_NAME.get(scope, scope)

        def _banner(text: str) -> None:
            logger.info(f"[alert-fire] ===== {where} {level} | {text} =====")

        for i in range(1, s.effect_samples + 1):
            tag = f"{where} {level} sample {i}/{s.effect_samples}"
            _banner(f"sample {i}/{s.effect_samples} | STEP 1/4 hold: {field} = {high} "
                    f"(above CPU), alert must stay clear for {s.effect_hold:.0f} s")
            held = self._hold_simulated(url, kind, tag, level, high)
            if not held:
                break

            cpu_before = s.effect_sim_cpu[level]
            self._checkpoint(f"{tag}: just before the change", url, kind)
            _banner(f"sample {i}/{s.effect_samples} | STEP 2/4 change {field} {high} -> "
                    f"{low} (below CPU): clock starts, waiting for {kind}")
            t0 = time.time()
            if not self._set_threshold(scope, key, field, low):
                break
            fired, entries = self._wait_firing_state(
                url, kind, True, s.effect_timeout, s.effect_poll_interval
            )
            fire_s = time.time() - t0
            if not fired:
                hint = " (a repeat firing did not appear)" if i > 1 else ""
                others = getattr(self, "_last_same_kind", [])
                logger.error(
                    f"[alert-fire PROOF] {tag}: {kind} did NOT fire for this cluster within "
                    f"{s.effect_timeout:.0f} s after {field}={low} (CPU ~{cpu_before}% at the "
                    f"change){hint}{self._per_cluster_fire_text()}. {kind} on OTHER "
                    f"clusters: {json.dumps(others)[:600]}"
                )
                self._checkpoint(f"{tag}: timed out", url, kind)
                break
            fires.append(fire_s)
            _banner(f"sample {i}/{s.effect_samples} | STEP 3/4 {kind} FIRED "
                    f"{fire_s:.1f} s after the change ({self._starts_at_text(entries, t0)})"
                    f"{self._per_cluster_fire_text()}")
            self._checkpoint(f"{tag}: when {kind} fired", url, kind)

            _banner(f"sample {i}/{s.effect_samples} | STEP 4/4 change {field} {low} -> "
                    f"{high}: waiting for {kind} to clear")
            t1 = time.time()
            if not self._set_threshold(scope, key, field, high):
                break
            cleared, entries = self._wait_firing_state(
                url, kind, False, s.effect_clear_timeout, s.effect_poll_interval
            )
            clear_s = time.time() - t1
            if not cleared:
                logger.error(
                    f"[alert-fire PROOF] {tag}: {kind} did NOT clear within "
                    f"{s.effect_clear_timeout:.0f} s after {field}={high}"
                )
                self._checkpoint(f"{tag}: clear timed out", url, kind)
                break
            clears.append(clear_s)
            _banner(f"sample {i}/{s.effect_samples} | done: {kind} cleared {clear_s:.1f} s "
                    f"after the change back")
        return fires, clears, s.effect_samples

    def run(self):
        s = self._alert_settings()
        if self._is_v4():
            logger.info("alert-fire on v4: threshold changes and the alert firing both via the v4 "
                        "API (firing read from /v4 alerts?status=firing)")
        key = s.config_key
        scope = s.config_scope
        if key not in CONFIG_KIND_MAP:
            logger.interrupt(f"alert-fire supports config_key = cpu_usage_high only, "
                             f"not {key} (the simulator drives CPU)")
        w_min, w_max, c_min, c_max = THRESHOLD_GUARDRAILS[key]
        legal = {"warning": (w_min, w_max), "critical": (c_min, c_max)}
        for level in s.effect_levels:
            if level not in self._LEVEL_FIELD:
                logger.interrupt(f"alert-fire: unknown level '{level}' (use warning,critical)")
            lo_b, hi_b = legal[level]
            low, high = s.effect_low[level], s.effect_high[level]
            sim = s.effect_sim_cpu[level]
            if not (lo_b <= low < sim < high <= hi_b):
                logger.interrupt(
                    f"alert-fire {level}: need {lo_b} <= low({low}) < simulated CPU({sim:g}) < "
                    f"high({high}) <= {hi_b}. Fix the effect_* settings in [alerts]."
                )

        url = self._active_alerts_url()
        root = self._config_root(scope)
        original = self._effective_config(root, key)
        logger.info(f"alert-fire: {scope} {key} before the run: {original}")
        restore_fields = list(self._LEVEL_FIELD.values())

        logger.info("alert-fire: CPU is SIMULATED (flat value per level via the dp-observer "
                    "simulator); no data load or query load is used")
        if s.config_scopes:
            scopes = [lv for lv in self._LEVEL_ORDER if lv in s.config_scopes]
        else:
            scopes = [scope]
        multi = len(scopes) > 1
        tenant_original = (self._effective_config(self._config_root("tenant"), key)
                           if "tenant" in scopes else None)
        if multi:
            logger.info(f"alert-fire: changing the threshold at {len(scopes)} levels in this run, "
                        f"in order: {', '.join(self._SCOPE_NAME[sc] for sc in scopes)}")
        results = {}
        meta: dict[str, tuple[str, str]] = {}
        try:
            for sc in scopes:
                for level in s.effect_levels:
                    label = f"{level}_{self._SCOPE_NAME[sc]}" if multi else level
                    meta[label] = (level, sc)
                    self._run_level(sc, key, level, url, results, label,
                                    original, c_max, restore=not multi)
        finally:
            try:
                self._stop_simulated_cpu()
            finally:
                if tenant_original is not None:
                    self._restore_tenant_config(
                        key, {f: tenant_original.get(f) for f in restore_fields})

        lines = [
            "[alert-fire] ============================ RESULT ============================",
            f"[alert-fire] {'changed at':<12}{'level':<9}{'threshold change':<18}"
            f"{'fired after':<14}"
            f"{'cleared after':<15}KPI (fire <= {s.effect_sla:g} s)",
        ]
        for label, (fires, clears, n) in results.items():
            level, sc = meta[label]
            within = sum(1 for f in fires if f <= s.effect_sla)
            change = f"{s.effect_high[level]} -> {s.effect_low[level]}"
            fired = ", ".join(f"{f:.0f} s" for f in fires) or "did not fire"
            cleared = ", ".join(f"{c:.0f} s" for c in clears) or "-"
            verdict = (f"PASS ({within}/{n})" if fires and within == n
                       else f"MISS ({within}/{n} within {s.effect_sla:g} s)")
            lines.append(f"[alert-fire] {self._SCOPE_NAME[sc]:<12}{level:<9}{change:<18}"
                         f"{fired:<14}{cleared:<15}{verdict}")
        lines.append("[alert-fire] " + "=" * 67)
        logger.info("\n".join(lines))
        self.report_kpi(results)

    def _run_level(self, scope, key, level, url, results, label, original, c_max, restore):
        """Set up and measure one (scope, level): park critical, threshold high, measure."""
        s = self._alert_settings()
        name = self._SCOPE_NAME.get(scope, scope)
        self._set_watch(scope)
        if level == "warning":
            parked = self._set_threshold(scope, key, "criticalThreshold", c_max)
            logger.info(f"alert-fire {name} warning: criticalThreshold parked at {c_max} "
                        f"({'ok' if parked else 'FAILED'}) so critical cannot fire")
            self._checkpoint(f"{name}: after setting criticalThreshold to {c_max}", url,
                             CONFIG_KIND_MAP[key][0])
        self._set_threshold(scope, key, self._LEVEL_FIELD[level], s.effect_high[level])
        if getattr(self, "_sim_level", None) != level:
            self._start_simulated_cpu(level)
            self._sim_level = level
        results[label] = self._measure_level(scope, key, level, url)
        if restore:
            field = self._LEVEL_FIELD[level]
            if original.get(field) is not None:
                self._set_threshold(scope, key, field, original[field])

    def _report_kpi(self, results):
        for level, (fires, _clears, _n) in results.items():
            if fires:
                self.reporter.post(
                    *self.metrics.api_latency(f"alert_effect_save_to_fire_{level}", fires, 95)
                )
