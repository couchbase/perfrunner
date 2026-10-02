"""FusionService state tracking, run against mocked services."""

import os
from unittest import TestCase
from unittest.mock import Mock

# perfrunner.tests imports perfrunner.helpers.worker, which refuses to load unless it knows which
# kind of worker it is configuring. Importing it does not connect to a broker or start anything.
os.environ.setdefault("WORKER_TYPE", "local")

from perfrunner.tests.fusion import FusionService  # noqa: E402


class FusionServiceTest(TestCase):
    def test_enabling_fusion_mid_run_turns_on_background_migration_waits(self):
        test_config = Mock()
        test_config.cluster.enable_fusion = False
        cluster_spec = Mock(masters=["node1"])
        monitor = Mock()
        service = FusionService(test_config, cluster_spec, Mock(), Mock(), monitor)

        service.wait_for_background_migration()
        monitor.wait_for_fusion_background_migration.assert_not_called()

        service.enable_fusion()
        service.wait_for_background_migration()
        monitor.wait_for_fusion_background_migration.assert_called_once()
