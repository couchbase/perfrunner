import re
from collections.abc import Iterable
from typing import Optional

import aiohttp
import requests

from logger import logger
from perfrunner.settings import CONFIG_MANAGER_HOST

# Ensure our custom metrics do not conflict with server and sgw metrics
PERF_METRICS_PREFIX = "perf_"

# Namespace for metrics read from a provider's control plane rather than measured here.
CAPELLA_METRICS_PREFIX = "capella_"

# A managed Agent Memory Server's own namespace, so its stats are pushed under the names
# the exporter would have used.
AGENTMEMORY_METRICS_PREFIX = "agentmemory_"

# Any character outside the Prometheus metric-name charset gets replaced with `_`.
# Prometheus metric names must match [a-zA-Z_:][a-zA-Z0-9_:]*.
_INVALID_METRIC_NAME_CHAR = re.compile(r"[^a-zA-Z0-9_:]")

# Label names must match [a-zA-Z_][a-zA-Z0-9_]*; a leading "__" is reserved.
_LABEL_NAME = re.compile(r"^(?!__)[a-zA-Z_][a-zA-Z0-9_]*$")


class PromStore:
    """Store that pushes cbagent collector samples in Prometheus exposition format.

    Exposes ``append`` and ``append_async`` for collectors to record dimensional
    samples, the only entry points cbagent collectors use today. Samples are
    POSTed as Prometheus text exposition to ``/api/v1/import/prometheus``; the
    receiver must support push-based ingestion in that format. A ``snapshot_id``
    is added as the ``job`` label on every sample so they correlate with the
    current test snapshot. Metric names are namespaced by ``metrics_prefix``
    (``perf_`` by default).

    Note: this class is *not* a drop-in PerfStore replacement. The legacy
    ``push(db, data, ts)`` shape encodes location info in an opaque ``db``
    string; Prometheus uses labels instead, so anyone needing PerfStore-style
    addressing should call ``append`` with explicit ``cluster/server/bucket/
    index/collector`` kwargs.

    Usage:
    ```
        store = PromStore(snapshot_id="abc123")
        store.append(
            data={"xdcr_lag": 12.5, "latency_get": 3.2},
            bucket="bucket-1",
            collector="xdcr_lag",
        )
    ```
    POSTs:
        ```
        perf_xdcr_lag{job="abc123",bucket="bucket-1",collector="xdcr_lag"} 12.5
        perf_latency_get{job="abc123",bucket="bucket-1",collector="xdcr_lag"} 3.2
        ```
    """

    def __init__(self, snapshot_id: str, metrics_prefix: str = PERF_METRICS_PREFIX):
        self.snapshot_id = snapshot_id
        self.metrics_prefix = metrics_prefix
        self.import_url = f"http://{CONFIG_MANAGER_HOST}/vmagent/api/v1/import/prometheus"
        self.session = requests.Session()
        self.async_session: Optional[aiohttp.ClientSession] = None

    @staticmethod
    def _sanitise_metric_name(name: str, prefix: str = PERF_METRICS_PREFIX) -> str:
        """Sanitise metric name to be Prometheus-compatible.

        Prometheus metric names must match [a-zA-Z_:][a-zA-Z0-9_:]*.
        Any character outside that charset is replaced with `_`, and a leading
        digit is prefixed with `_`.
        """
        sanitised = _INVALID_METRIC_NAME_CHAR.sub("_", name)
        # Prefix with underscore if starts with a digit
        if sanitised and sanitised[0].isdigit():
            sanitised = f"_{sanitised}"
        return f"{prefix}{sanitised}"

    def metric_name(self, name: str) -> str:
        """Return the name ``name`` is stored under by this store."""
        return self._sanitise_metric_name(name, self.metrics_prefix)

    @staticmethod
    def _sanitise_label_value(value: str) -> str:
        """Escape special characters in Prometheus label values."""
        return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")

    def _build_labels(
        self,
        cluster: Optional[str] = None,
        server: Optional[str] = None,
        bucket: Optional[str] = None,
        index: Optional[str] = None,
        collector: Optional[str] = None,
        extra: Optional[dict] = None,
    ) -> str:
        """Build Prometheus label string from optional dimensions.

        ``extra`` adds a source's own dimensions (an endpoint, a model). They never
        replace the fixed ones, and a name Prometheus would reject is dropped.
        """
        labels = {"job": self.snapshot_id}
        if cluster:  # Disambiguates same-named buckets/nodes across clusters (e.g. XDCR)
            labels["cluster"] = cluster
        if server:
            labels["instance"] = server  # Match the label used in other Prometheus metrics
        if bucket:
            labels["bucket"] = bucket
        if index:
            labels["index"] = index
        if collector:  # Intended for cross referencing with the legacy collectors only
            labels["collector"] = collector
        for name, value in (extra or {}).items():
            if name not in labels and _LABEL_NAME.match(name) and value is not None:
                labels[name] = str(value)

        label_parts = [f'{k}="{self._sanitise_label_value(v)}"' for k, v in labels.items()]
        return "{" + ",".join(label_parts) + "}"

    def _format_metrics(
        self,
        data: dict,
        labels_str: str,
        timestamp_ms: Optional[int] = None,
    ) -> str:
        """Format metrics dict into Prometheus exposition text.

        Each key-value pair in data becomes a line: metric_name{labels} value [timestamp_ms]
        """
        lines = []
        for metric_name, value in data.items():
            sanitised_name = self.metric_name(metric_name)
            if timestamp_ms is not None:
                lines.append(f"{sanitised_name}{labels_str} {value} {timestamp_ms}")
            else:
                lines.append(f"{sanitised_name}{labels_str} {value}")
        return "\n".join(lines) + "\n"

    def _build_body(
        self,
        data: dict,
        cluster: Optional[str] = None,
        server: Optional[str] = None,
        bucket: Optional[str] = None,
        index: Optional[str] = None,
        collector: Optional[str] = None,
        timestamp: Optional[int] = None,
        labels: Optional[dict] = None,
    ) -> str:
        """Build the Prometheus exposition body for a set of samples.

        ``timestamp`` is epoch milliseconds and passed through unchanged; None lets
        the import endpoint stamp ingestion time.
        """
        labels_str = self._build_labels(cluster, server, bucket, index, collector, labels)
        timestamp_ms = int(timestamp) if timestamp is not None else None
        return self._format_metrics(data, labels_str, timestamp_ms)

    def append(
        self,
        data: dict,
        cluster: Optional[str] = None,
        server: Optional[str] = None,
        bucket: Optional[str] = None,
        index: Optional[str] = None,
        collector: Optional[str] = None,
        timestamp: Optional[int] = None,
        labels: Optional[dict] = None,
    ):
        """Push metrics to Prometheus via import endpoint.

        Args:
            data: Dict of metric_name -> value.
            cluster: Cluster name label (disambiguates clusters within one snapshot).
            server: Server hostname label.
            bucket: Bucket name label.
            index: Index name label.
            collector: Collector name label.
            timestamp: Epoch milliseconds (the unit collectors record and the
                import endpoint expects). If None, Prometheus uses current time.
            labels: Extra label name -> value pairs, e.g. a source's own dimensions.
        """
        self._post(
            self._build_body(data, cluster, server, bucket, index, collector, timestamp, labels)
        )

    def append_batch(self, rows: Iterable[dict]):
        """Push many samples in a single request.

        Each row takes the same keyword arguments as ``append``; the exposition format
        is line-based, so they share one body.
        """
        body = "".join(self._build_body(**row) for row in rows)
        if body:
            self._post(body)

    def _post(self, body: str):
        """POST an exposition-format body to the import endpoint."""
        try:
            resp = self.session.post(
                self.import_url,
                data=body,
                headers={"Content-Type": "text/plain"},
            )
            if resp.status_code not in (200, 204):
                logger.warning(
                    f"PromStore: push failed (HTTP {resp.status_code}): {resp.text[:200]}"
                )
        except requests.ConnectionError as e:
            logger.warning(f"PromStore: connection error pushing metrics: {e}")
        except Exception as e:
            logger.warning(f"PromStore: unexpected error pushing metrics: {e}")

    async def append_async(
        self,
        data: dict,
        cluster: Optional[str] = None,
        server: Optional[str] = None,
        bucket: Optional[str] = None,
        index: Optional[str] = None,
        collector: Optional[str] = None,
        timestamp: Optional[int] = None,
        labels: Optional[dict] = None,
    ):
        """Async version of append(). ``timestamp`` is epoch milliseconds."""
        body = self._build_body(data, cluster, server, bucket, index, collector, timestamp, labels)

        try:
            async with self.async_session.post(
                self.import_url,
                data=body,
                headers={"Content-Type": "text/plain"},
            ) as resp:
                if resp.status not in (200, 204):
                    text = await resp.text()
                    logger.warning(
                        f"PromStore: async push failed (HTTP {resp.status}): {text[:200]}"
                    )
        except Exception as e:
            logger.warning(f"PromStore: async push error: {e}")

    @staticmethod
    def build_dbname(
        cluster: Optional[str] = None,
        server: Optional[str] = None,
        bucket: Optional[str] = None,
        index: Optional[str] = None,
        collector: Optional[str] = None,
    ) -> str:
        """Compatibility method. Returns empty string as Prometheus uses labels, not db names."""
        return ""
