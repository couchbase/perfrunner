from perfrunner.helpers.local import run_perf_agentmemory
from perfrunner.settings import AgentMemoryTargetSettings, PerfAgentMemorySettings


def run_perf_agentmemory_task(
    settings: PerfAgentMemorySettings, target: AgentMemoryTargetSettings, *args
):
    env = {
        # The managed endpoint is path-routed (https://<host>/ams/<id>/); the driver
        # appends its own paths, so strip the trailing slash
        "SERVER_URL": target.ams_endpoint.rstrip("/"),
        "AUTH_TOKEN": target.auth_token,
        "TLS_SKIP_VERIFY": "true" if settings.tls_skip_verify else "false",
    }
    if target.auth_token_admin:
        env["AUTH_TOKEN_ADMIN"] = target.auth_token_admin
    if settings.prom_rw_url and settings.prom_rw_job:
        env["K6_PROM_RW_URL"] = settings.prom_rw_url
        env["K6_PROM_RW_JOB"] = settings.prom_rw_job
    env.update(settings.driver_env)

    flags = " ".join(
        flag
        for flag, enabled in (("--smoke", settings.smoke), ("--reseed", settings.reseed))
        if enabled
    )
    run_perf_agentmemory(settings.driver_dir, settings.scenario, flags, env)
