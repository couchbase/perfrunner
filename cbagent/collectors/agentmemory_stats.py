from typing import Optional

import requests
import urllib3

from cbagent.collectors.collector import Collector
from cbagent.promstore import AGENTMEMORY_METRICS_PREFIX
from cbagent.settings import CbAgentSettings
from logger import logger

REQUEST_TIMEOUT = 10


def _num(value) -> Optional[float]:
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, (int, float)):
        return value
    return None


class AgentMemoryStats(Collector):
    """Sample the managed AMS health endpoints and push them to the snapshot."""

    COLLECTOR = "agentmemory_stats"
    COLLECTOR_FLAG = "agentmemory_stats"

    PROMETHEUS_CUSTOM = True
    REQUIRES_CAPELLA = True

    METRICS_PREFIX = AGENTMEMORY_METRICS_PREFIX

    # /health/async-batch-processor-stats field -> stored name (after the prefix)
    STATS_FIELDS = {
        ("queue", "size"): "async_batch_queue_size",
        ("queue", "processing"): "async_batch_queue_processing",
        ("queue", "max_size"): "config_queue_max_size",
        ("rate_budget", "available_requests"): "rate_budget_available_requests",
        ("rate_budget", "available_tokens"): "rate_budget_available_tokens",
        ("rate_budget", "max_requests_per_minute"): "rate_budget_max_requests",
        ("rate_budget", "max_tokens_per_minute"): "rate_budget_max_tokens",
        ("statistics", "active_tasks"): "async_batch_active_tasks",
        ("statistics", "queue_full"): "async_batch_queue_full_total",
        ("statistics", "queue_duplicates"): "async_batch_queue_duplicates_total",
        ("statistics", "queue_oversized"): "async_batch_queue_oversized_total",
        ("statistics", "recovery_duplicates"): "async_batch_recovery_duplicates_total",
        ("statistics", "total_enqueued"): "async_batch_enqueued",
        ("statistics", "total_recovered"): "async_batch_recovered",
        ("statistics", "total_dispatched"): "async_batch_dispatched",
        ("statistics", "total_completed"): "async_batch_completed",
        ("statistics", "total_failed"): "async_batch_failed",
        ("statistics", "loop_running"): "async_batch_loop_running",
        ("statistics", "dispatcher_alive"): "async_batch_dispatcher_alive",
    }

    @classmethod
    def create_instances(cls, test, cluster_map: dict) -> list:
        # One deployment, one collector, whatever the number of clusters
        settings = CbAgentSettings(test)
        settings.cluster = next(iter(cluster_map), f"{test.cluster_spec.name}_agentmemory")
        settings.master_node = None
        return [cls(settings, test)]

    def __init__(self, settings: CbAgentSettings, test=None):
        super().__init__(settings, test)
        self.cluster = settings.cluster
        self.endpoint = test.ams_endpoint.rstrip("/")
        self.ams_id = test.ams_id
        self.verify = test.ams_tls_verify
        self.session = requests.Session()
        self.session.headers["Authorization"] = f"Bearer {test.ams_stats_token}"
        if not self.verify:
            urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

    def _get(self, path: str) -> dict:
        try:
            resp = self.session.get(
                f"{self.endpoint}{path}", timeout=REQUEST_TIMEOUT, verify=self.verify
            )
            resp.raise_for_status()
            return resp.json()
        except Exception as e:
            logger.warning(f"{self.COLLECTOR}: GET {path} failed: {e}")
            return {}

    def sample(self):
        data = {}

        stats = self._get("/health/async-batch-processor-stats")
        for (section, field), name in self.STATS_FIELDS.items():
            if (value := _num((stats.get(section) or {}).get(field))) is not None:
                data[name] = value

        memory = self._get("/health/memory")
        if (value := _num(memory.get("usage_percent"))) is not None:
            data["memory_usage_percent"] = value
        if (value := _num(memory.get("threshold_percent"))) is not None:
            data["memory_threshold_percent"] = value
        if "accepting_requests" in memory:
            # Same meaning as the exporter's gauge: 1 = accepting, 0 = shedding writes
            data["memory_pressure_status"] = int(bool(memory["accepting_requests"]))

        components = {"batch_processor": stats.get("status")}
        models = self._get("/health/models")
        for kind in ("embedding", "llm"):
            components[f"model_{kind}"] = (models.get(kind) or {}).get("status")
        components["couchbase"] = self._get("/health/couchbase").get("status")
        for component, status in components.items():
            if status is not None:
                data[f"health_{component}"] = int(status == "healthy")
        if statuses := [s for s in components.values() if s is not None]:
            # Rolled up with min(), as the exporter's per-component gauge is on its dashboard
            data["health_check_status"] = int(all(s == "healthy" for s in statuses))

        if data:
            self.store.append(
                data=data, cluster=self.cluster, server=self.ams_id, collector=self.COLLECTOR
            )
