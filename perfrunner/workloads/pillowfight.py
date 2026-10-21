import math
from typing import Optional

from logger import logger
from perfrunner.helpers.local import run_cbc_pillowfight
from perfrunner.settings import PhaseSettings, TargetSettings


def _host(target: TargetSettings) -> str:
    if target.cloud:
        return target.cloud.get("cluster_svc", target.node)
    return target.node


def _random_seed(workload_settings: PhaseSettings, instance: int) -> Optional[int]:
    # From 1, as glibc treats seed 0 as 1, which would give instances 0 and 1 the same keys
    if workload_settings.pillowfight_rand_space_per_thread:
        return instance + 1
    return None


def load_key_range(workload_settings: PhaseSettings, instance: int) -> tuple[int, int]:
    instances = workload_settings.workload_instances
    start_at = workload_settings.items * instance // instances
    end = workload_settings.items * (instance + 1) // instances
    return start_at, end - start_at


def access_num_items(workload_settings: PhaseSettings) -> int:
    if workload_settings.working_set >= 100:
        return workload_settings.items
    if workload_settings.working_set_access != 100:
        logger.warning(
            "cbc-pillowfight sends every operation to the working set; "
            f"ignoring working_set_access={workload_settings.working_set_access}"
        )
    return int(workload_settings.items * workload_settings.working_set / 100)


def access_rate_limit(workload_settings: PhaseSettings) -> int:
    if math.isinf(workload_settings.throughput):
        return 0
    if workload_settings.workers > 1 and not workload_settings.custom_pillowfight:
        logger.info(
            "cbc-pillowfight's --rate-limit is approximate with multiple threads; compare the "
            f"{workload_settings.throughput:.0f} ops/sec target with the mean achieved"
        )
    return max(1, int(workload_settings.throughput // workload_settings.workload_instances))


def pillowfight_data_load(workload_settings: PhaseSettings,
                          target: TargetSettings,
                          timer: Optional[int] = None,
                          instance: int = 0):
    start_at, num_items = load_key_range(workload_settings, instance)
    if num_items % workload_settings.workers:
        logger.warning(
            f"{num_items} items do not split evenly across {workload_settings.workers} "
            f"threads; the last {num_items % workload_settings.workers} will not be loaded"
        )

    run_cbc_pillowfight(host=_host(target),
                        bucket=target.bucket,
                        password=target.password,
                        username=target.username,
                        num_items=num_items,
                        num_threads=workload_settings.workers,
                        num_cycles=workload_settings.iterations,
                        size=workload_settings.size,
                        batch_size=workload_settings.batch_size,
                        writes=workload_settings.creates,
                        persist_to=workload_settings.persist_to,
                        replicate_to=workload_settings.replicate_to,
                        connstr_params=workload_settings.connstr_params,
                        durability=workload_settings.durability,
                        doc_gen=workload_settings.doc_gen,
                        ssl_mode=workload_settings.ssl_mode,
                        populate=True,
                        collections=workload_settings.collections,
                        custom_pillowfight=workload_settings.custom_pillowfight,
                        start_at=start_at,
                        random_body=workload_settings.pillowfight_random_body)


def pillowfight_workload(workload_settings: PhaseSettings,
                         target: TargetSettings,
                         timer: Optional[int] = None,
                         instance: int = 0):
    run_cbc_pillowfight(host=_host(target),
                        bucket=target.bucket,
                        password=target.password,
                        username=target.username,
                        num_items=access_num_items(workload_settings),
                        num_threads=workload_settings.workers,
                        num_cycles=workload_settings.iterations,
                        size=workload_settings.size,
                        batch_size=workload_settings.batch_size,
                        writes=workload_settings.updates,
                        persist_to=workload_settings.persist_to,
                        replicate_to=workload_settings.replicate_to,
                        durability=workload_settings.durability,
                        connstr_params=workload_settings.connstr_params,
                        doc_gen=workload_settings.doc_gen,
                        ssl_mode=workload_settings.ssl_mode,
                        time=workload_settings.time,
                        collections=workload_settings.collections,
                        custom_pillowfight=workload_settings.custom_pillowfight,
                        rate_limit=access_rate_limit(workload_settings),
                        random_body=workload_settings.pillowfight_random_body,
                        random_seed=_random_seed(workload_settings, instance))
