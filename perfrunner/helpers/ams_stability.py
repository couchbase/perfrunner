"""Stability KPIs from k6's per-sample CSV output, as the Agent Memory PRD defines them.

Latency stability: the P99 of every 5-minute window stays within 2x the P99 of the
trailing hour, evaluated only when the short window holds at least 20 requests.

Reliability: the error rate of every 5-minute window stays at or under 2%, evaluated
only when the window holds at least 10 failed requests.
"""

import csv
import gzip
import math
from bisect import bisect_right
from collections.abc import Iterable, Iterator
from urllib.parse import parse_qs

SHORT_WINDOW_SECS = 300
LONG_WINDOW_SECS = 3600
MIN_SAMPLES = 20
MAX_RATIO = 2.0
MIN_FAILURES = 10
MAX_ERROR_RATE = 0.02


def read_samples(path: str, op: str) -> Iterator[tuple[float, float]]:
    """Yield (timestamp, milliseconds) for the successful requests tagged ``op``."""
    opener = gzip.open if path.endswith(".gz") else open
    with opener(path, "rt", newline="") as file:
        for row in csv.DictReader(file):
            if row["metric_name"] != "http_req_duration":
                continue
            if row.get("expected_response") != "true":
                continue
            tags = parse_qs(row.get("extra_tags") or "")
            if tags.get("op", [None])[0] != op:
                continue
            yield float(row["timestamp"]), float(row["metric_value"])


def read_outcomes(path: str) -> Iterator[tuple[float, bool]]:
    """Yield (timestamp, failed) for every request, all operations."""
    opener = gzip.open if path.endswith(".gz") else open
    with opener(path, "rt", newline="") as file:
        for row in csv.DictReader(file):
            if row["metric_name"] == "http_req_failed":
                yield float(row["timestamp"]), float(row["metric_value"]) > 0


def p99(values: list[float]) -> float:
    """Nearest-rank 99th percentile of ``values`` (sorted in place)."""
    values.sort()
    return values[max(0, math.ceil(0.99 * len(values)) - 1)]


def stability(
    samples: Iterable[tuple[float, float]],
    short_secs: int = SHORT_WINDOW_SECS,
    long_secs: int = LONG_WINDOW_SECS,
    step_secs: int = 60,
    min_samples: int = MIN_SAMPLES,
    max_ratio: float = MAX_RATIO,
) -> dict:
    """Grade short-window P99 against the trailing long-window P99, every ``step_secs``.

    The trailing window is the ``long_secs`` before the short one, not overlapping it:
    counted in, a sustained short spike lifts its own baseline and can never breach.
    Evaluation starts once a full trailing window exists, so a run needs more than
    ``long_secs + short_secs`` of steady load to produce a result.
    """
    points = sorted(samples)
    result = {"evaluations": 0, "skipped": 0, "max_ratio": None, "worst_at": None, "passed": None}
    if not points:
        return result
    times = [t for t, _ in points]
    start, end = times[0], times[-1]

    def window(lo: float, hi: float) -> list[float]:
        return [ms for _, ms in points[bisect_right(times, lo) : bisect_right(times, hi)]]

    t = start + long_secs + short_secs
    while t <= end:
        short = window(t - short_secs, t)
        baseline = window(t - short_secs - long_secs, t - short_secs)
        if len(short) < min_samples or not baseline:
            result["skipped"] += 1
        else:
            ratio = p99(short) / p99(baseline)
            result["evaluations"] += 1
            if result["max_ratio"] is None or ratio > result["max_ratio"]:
                result["max_ratio"], result["worst_at"] = ratio, t
        t += step_secs

    if result["evaluations"]:
        result["passed"] = result["max_ratio"] <= max_ratio
    return result


def reliability(
    outcomes: Iterable[tuple[float, bool]],
    window_secs: int = SHORT_WINDOW_SECS,
    step_secs: int = 60,
    min_failures: int = MIN_FAILURES,
    max_error_rate: float = MAX_ERROR_RATE,
) -> dict:
    """Grade the error rate of every ``window_secs`` window, every ``step_secs``.

    A window with fewer than ``min_failures`` failed requests passes regardless of its
    rate, as the PRD gates on the count; ``passed`` is None only when no full window fits.
    """
    points = sorted(outcomes)
    result = {"windows": 0, "gated": 0, "worst_rate": None, "worst_at": None, "passed": None}
    if not points:
        return result
    times = [t for t, _ in points]
    failed_prefix = [0]
    for _, failed in points:
        failed_prefix.append(failed_prefix[-1] + int(failed))

    t = times[0] + window_secs
    breached = False
    while t <= times[-1]:
        lo, hi = bisect_right(times, t - window_secs), bisect_right(times, t)
        total, failed = hi - lo, failed_prefix[hi] - failed_prefix[lo]
        if total:
            result["windows"] += 1
            rate = failed / total
            if result["worst_rate"] is None or rate > result["worst_rate"]:
                result["worst_rate"], result["worst_at"] = rate, t
            if failed >= min_failures:
                result["gated"] += 1
                breached = breached or rate > max_error_rate
        t += step_secs

    if result["windows"]:
        result["passed"] = not breached
    return result
