from perfrunner.helpers.local import run_mcp
from perfrunner.settings import MCPTargetSettings, MCPWorkloadSettings


def mcp_run_id(run_tag: str, host: str, scale: int, concurrency: int) -> str:
    """Return the results key for one target, scale and concurrency in one test run.

    Celery may run a target on any client and results are fetched from all of them, so the key
    carries a per-run tag: a client's results from an earlier run can never match.
    """
    return f"{run_tag}_{host.replace('.', '_')}_s{scale}_c{concurrency}"


def run_mcp_http_task(settings: MCPWorkloadSettings, target: MCPTargetSettings, *args):
    target_url = f"http://{target.node}:{target.port}/mcp"
    options = [
        "--protocol http",
        "--role driver",
        f"--mix {settings.mix}",
    ]
    # workers 0 = elastic k6 VU pool (capacity run): leave run.sh's default.
    if settings.workers:
        options.append(f"--concurrency {settings.workers}")
    run_mcp(
        " ".join(options),
        target_url,
        cb_bucket=target.bucket,
        rps_levels=" ".join(str(r) for r in settings.rps_levels),
        step_duration=settings.time,
        run_id=mcp_run_id(settings.run_tag, target.node, settings.scale, settings.workers),
        oauth_enabled=getattr(settings, "oauth_enabled", True),
        prom_rw_url=getattr(settings, "prom_rw_url", None),
        prom_rw_job=getattr(settings, "prom_rw_job", None),
        n_seed_docs=settings.n_seed_docs,
    )
