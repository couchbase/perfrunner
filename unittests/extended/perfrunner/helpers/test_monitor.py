"""Item counting in Monitor.get_num_items() and Monitor.monitor_num_items()."""

from unittest import TestCase
from unittest.mock import patch

from perfrunner.helpers.monitor import Monitor


class FakeRest:
    REPLICA_NUMBER = 1

    def __init__(self, active_items: dict[str, int], collection_items: dict[tuple, int]):
        # Every item, ignored ones included, has REPLICA_NUMBER replicas
        self.active_items = active_items
        self.collection_items = collection_items

    def get_bucket_stats(self, host: str, bucket: str) -> dict:
        active = self.active_items[bucket]
        samples = {"curr_items": [active], "curr_items_tot": [active * (1 + self.REPLICA_NUMBER)]}
        return {"op": {"samples": samples}}

    def get_scope_and_collection_items(self, host: str, bucket: str, scope: str, coll=None):
        items = self.collection_items.get((bucket, scope))
        return {"data": [{"values": [[0, str(items)]]}] if items else []}

    def get_bucket_info(self, host: str, bucket: str) -> dict:
        return {"replicaNumber": self.REPLICA_NUMBER}


class GetNumItemsTest(TestCase):
    """Items in `_system` and the query AWR scope are not counted, and only in their own bucket."""

    def setUp(self):
        self.monitor = Monitor.__new__(Monitor)
        self.monitor.awr_bucket = "bucket-1"
        self.monitor.awr_scope = "scope-awr"
        self.monitor.rest = FakeRest(
            active_items={"bucket-1": 1001, "bucket-2": 1003},
            collection_items={("bucket-1", "scope-awr"): 1, ("bucket-2", "_system"): 3},
        )

    def test_awr_items_are_ignored(self):
        self.assertEqual(self.monitor.get_num_items("host", "bucket-1"), 2000)
        self.assertEqual(self.monitor.get_num_items("host", "bucket-1", False), 1000)

    def test_system_items_are_ignored(self):
        self.assertEqual(self.monitor.get_num_items("host", "bucket-2"), 2000)
        self.assertEqual(self.monitor.get_num_items("host", "bucket-2", False), 1000)

    def test_awr_items_are_not_ignored_in_other_buckets(self):
        self.monitor.rest.active_items["bucket-2"] = 1000
        self.monitor.rest.collection_items.pop(("bucket-2", "_system"))
        self.assertEqual(self.monitor.get_num_items("host", "bucket-2"), 2000)


@patch("perfrunner.helpers.monitor.time.sleep")
class MonitorNumItemsTest(TestCase):
    """Polling stops once the count is within tolerance, and fails after max_retry polls."""

    def setUp(self):
        self.monitor = Monitor.__new__(Monitor)
        self.counts = []
        # The count stays at its last value once the list runs out
        self.monitor.get_num_items = lambda host, bucket: (
            self.counts.pop(0) if len(self.counts) > 1 else self.counts[0]
        )

    def test_waits_for_exact_count_without_tolerance(self, sleep):
        self.counts = [990, 999, 1000]
        self.monitor.monitor_num_items("host", "bucket-1", 1000)
        self.assertEqual(sleep.call_count, 2)

    def test_stops_at_once_within_tolerance(self, sleep):
        self.counts = [995]
        self.monitor.monitor_num_items("host", "bucket-1", 1000, tolerance_percent=1)
        sleep.assert_not_called()

    def test_fails_outside_tolerance(self, sleep):
        self.counts = [980, 985, 989]
        with self.assertRaisesRegex(Exception, "Mismatch in the number of items: 989"):
            self.monitor.monitor_num_items("host", "bucket-1", 1000, 1, max_retry=3)


class FakeClock:
    def __init__(self):
        self.now = 0.0

    def time(self) -> float:
        return self.now

    def sleep(self, seconds: float):
        self.now += seconds


class FakeStatsRest:
    """Serves one per-node data compaction count per poll; the last one repeats."""

    def __init__(self, polls: list[dict[str, int]]):
        self.polls = polls

    def get_kv_range_stat(self, host: str, metric: str, bucket: str) -> dict:
        if metric == "kv_ep_magma_seqindex_data_compactions":
            values = self.polls.pop(0) if len(self.polls) > 1 else self.polls[0]
        else:
            values = {node: 0.475 for node in self.polls[0]}
        return {
            "data": [
                {"metric": {"nodes": [f"{node}:8091"]}, "values": [[0, str(value)]]}
                for node, value in values.items()
            ]
        }


class WaitForMagmaDataCompactionsTest(TestCase):
    """The wait ends once every node has data compactions and none has finished for a while."""

    def setUp(self):
        self.clock = FakeClock()
        patcher = patch("perfrunner.helpers.monitor.time", self.clock)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.monitor = Monitor.__new__(Monitor)

    def test_returns_once_every_node_is_quiet(self):
        self.monitor.rest = FakeStatsRest([{"a": 0, "b": 0}, {"a": 3, "b": 0}, {"a": 5, "b": 2}])
        self.monitor.wait_for_magma_data_compactions("host", "bucket-1")
        # The counts last changed on the third poll, 60 s in
        self.assertEqual(self.clock.now, 60 + Monitor.MAGMA_COMPACTION_QUIET_SECS)

    def test_fails_when_a_node_has_none(self):
        self.monitor.rest = FakeStatsRest([{"a": 5, "b": 0}])
        with self.assertRaises(SystemExit):
            self.monitor.wait_for_magma_data_compactions("host", "bucket-1")
        self.assertGreaterEqual(self.clock.now, Monitor.MAGMA_COMPACTION_TIMEOUT_SECS)
