"""Pure helpers for reading perf-mcp's RPS ladder (levels.jsonl)."""

from __future__ import annotations

# Breach reasons meaning the server failed or fell behind. shed_rate is the
# driver's own ceiling (no free VU / stdio backlog cap), not the server's.
SERVER_BREACH_REASONS = frozenset({"error_rate", "accepted_shortfall", "offered_shortfall"})

CAPACITY = "capacity"
CLOSED_LOOP = "closed_loop"
LADDER_EXHAUSTED = "ladder_exhausted"
NO_CAPACITY = "no_capacity"


def _is_server_breach(level: dict) -> bool:
    return not level.get("clean", True) and level.get("breach_reason") in SERVER_BREACH_REASONS


def ladder_capacity(levels: list[dict]) -> dict | None:
    """Return peak accepted rps and where the ladder first broke.

    The peak skips rungs the server failed on (see SERVER_BREACH_REASONS): a rung where a third of
    calls error is not capacity even if its accepted rps is highest. Shed-only rungs still count,
    since accepted traffic there is real server work.
    """
    if not levels:
        return None
    eligible = [lv for lv in levels if not _is_server_breach(lv)]
    peak = max(eligible, key=lambda lv: lv["summary"].get("accepted_rps", 0.0), default=None)
    breach = next((lv for lv in levels if not lv.get("clean", True)), None)
    server_breach = next((lv for lv in levels if _is_server_breach(lv)), None)
    return {
        "peak_rps": peak["summary"].get("accepted_rps", 0.0) if peak else 0.0,
        "capacity_rung": peak["summary"].get("target_rps", 0.0) if peak else 0.0,
        "capacity_summary": peak["summary"] if peak else None,
        "breach_rung": breach["summary"].get("target_rps", 0.0) if breach else 0.0,
        "breach_reason": breach.get("breach_reason") if breach else None,
        "breach_summary": breach["summary"] if breach else None,
        "server_breach_rung": (
            server_breach["summary"].get("target_rps", 0.0) if server_breach else 0.0
        ),
    }


def classify_ladder(capacity: dict, elastic: bool = False) -> str:
    """Say what the peak means: capacity, closed-loop ceiling, ladder too short, or no peak.

    An elastic pool only sheds once every VU is busy (k6's MAX_VUS), i.e. server latency x pool size
    fell below the offered rate. That is server saturation, so any breach counts as capacity.
    """
    if capacity["capacity_summary"] is None:
        return NO_CAPACITY
    if capacity["server_breach_rung"] or (elastic and capacity["breach_rung"]):
        return CAPACITY
    if capacity["breach_rung"]:
        return CLOSED_LOOP
    return LADDER_EXHAUSTED


def combine_ladders(ladders: list[list[dict]]) -> list[dict]:
    """Merge instances driven side by side into one ladder, rung by rung.

    Instances step through the same rps_levels at the same time, so rung N of each ran
    concurrently: throughput and counts sum, latency takes the worst instance, and a rung is
    clean only if every instance was. A ladder stops early after a breach, so only the rungs
    every instance reached are kept. ``target_rps`` stays the per-instance rung.
    """
    combined = []
    for rung in zip(*ladders):
        summaries = [lv["summary"] for lv in rung]
        reasons = [lv.get("breach_reason") for lv in rung if not lv.get("clean", True)]
        server_reasons = [r for r in reasons if r in SERVER_BREACH_REASONS]
        summary = {
            "target_rps": summaries[0].get("target_rps", 0.0),
            "accepted_rps": sum(s.get("accepted_rps", 0.0) for s in summaries),
            "latency_ms": {
                key: max(s["latency_ms"][key] for s in summaries) for key in ("p50", "p95", "p99")
            },
        }
        for key in ("offered", "success", "shed"):
            summary[key] = sum(int(s.get(key, 0)) for s in summaries)
        summary["admitted"] = sum(
            int(s.get("admitted", int(s.get("offered", 0)) - int(s.get("shed", 0))))
            for s in summaries
        )
        combined.append({
            "summary": summary,
            "clean": not reasons,
            "breach_reason": (server_reasons or reasons or [None])[0],
        })
    return combined


def ladder_totals(levels: list[dict]) -> dict:
    """Return offered/admitted/success/shed summed over the whole ladder.

    ``offered`` already includes ``shed`` on both transports: stdio counts every tick,
    k6 reports started + dropped iterations.
    """
    totals = {"offered": 0, "admitted": 0, "success": 0, "shed": 0}
    for lv in levels:
        s = lv["summary"]
        offered = int(s.get("offered", 0))
        shed = int(s.get("shed", 0))
        totals["offered"] += offered
        totals["admitted"] += int(s.get("admitted", offered - shed))
        totals["success"] += int(s.get("success", 0))
        totals["shed"] += shed
    return totals
