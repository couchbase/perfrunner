"""Delta sync replication results, and where `SGWriteReplicatePull`'s pullers start."""

import os
from types import SimpleNamespace
from unittest import TestCase, mock

from perfrunner.settings import SyncgatewaySettings

# Importing perfrunner.tests configures celery, which needs a worker type
os.environ.setdefault("WORKER_TYPE", "local")

from perfrunner.tests import syncgateway  # noqa: E402


class DeltaSyncTest(TestCase):
    def test_replicate_times_sgw_cpu_and_fails_unless_every_doc_replicated(self):
        test = syncgateway.DeltaSync.__new__(syncgateway.DeltaSync)
        sgs = SyncgatewaySettings(
            {"documents": "1000", "nodes": "2", "replication_type": "PULL", "mem_cpu_stats": "true"}
        )
        test.test_config = SimpleNamespace(syncgateway_settings=sgs)
        test.cluster_spec = SimpleNamespace(sgw_servers=["sgw-1", "sgw-2", "sgw-3"])
        test.sgw_master_node, test.public_port, test.capella_infra = "sgw-1", 4984, False
        test.remote = mock.Mock()
        # The CPU seconds of the test's 2 SGW nodes before the replication, then after it
        test.remote.get_process_cpu_seconds.side_effect = [10.0, 20.0, 13.0, 21.0]
        test.remote.replicate_cblite_once.side_effect = lambda _, __, dbs: {
            db: f"{db}.log" for db in dbs
        }
        test.remote.read_files.return_value = {
            "db0.log": "Completed 1000 docs in 2.5 secs; 400 docs/sec",
            "db1.log": "Completed 1000 docs in 3.5 secs; 285 docs/sec",
        }

        with mock.patch.object(syncgateway, "time", side_effect=[100.0, 102.0]):
            self.assertEqual(test.replicate(["db0", "db1"]), [(2.5, 1000), (3.5, 1000)])

        test.remote.replicate_cblite_once.assert_called_once_with(
            "PULL", "ws://sgw-1:4984/db-1", ["db0", "db1"]
        )
        self.assertEqual(test.sgw_vcpus, 2.0)  # 4 CPU seconds in 2 s
        # Timed around the replication alone, not the log reads after it
        self.assertEqual([c[0] for c in test.remote.mock_calls], [
            "get_process_cpu_seconds", "get_process_cpu_seconds", "replicate_cblite_once",
            "get_process_cpu_seconds", "get_process_cpu_seconds", "read_files",
        ])

        # The old parsing crashed on the first, and passed the job on the second
        sgs.mem_cpu_stats = False
        for output, error in (("Error: can't connect", "replication of db0 failed"),
                              ("Completed 999 docs in 2.5 secs;", "Partial replication of db0")):
            test.remote.read_files.return_value = {"db0.log": output}
            with self.assertRaisesRegex(Exception, error):
                test.replicate(["db0"])


class PullerStartSeqTest(TestCase):
    def test_pullers_start_after_the_highest_stable_sequence(self):
        test = syncgateway.SGWriteReplicatePull.__new__(syncgateway.SGWriteReplicatePull)
        test.settings = SimpleNamespace(syncgateway_settings=SyncgatewaySettings({"nodes": "2"}))
        test.cluster_spec = SimpleNamespace(sgw_servers=["sgw-1", "sgw-2"])
        test.rest = mock.Mock()
        seqs = {"sgw-1": 999000, "sgw-2": 1001042}
        test.rest.get_sg_stats.side_effect = lambda host: (
            f'sgw_cache_high_seq_stable{{database="db-1"}} {seqs[host]}\n'
            'sgw_cache_high_seq_stable{database="db-2"} 5\n'
        )

        test.set_puller_start_seq()

        self.assertEqual(test.settings.syncgateway_settings.sg_blackholepuller_since, 1001042)
        seqs.update({"sgw-1": 0, "sgw-2": 0})
        with self.assertRaisesRegex(Exception, "No sgw_cache_high_seq_stable for db-1"):
            test.set_puller_start_seq()
