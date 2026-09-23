"""Agent Memory Server teardown on Capella."""

from types import SimpleNamespace
from unittest import TestCase

from perfrunner.utils import terraform


class DestroyAgentMemoryTest(TestCase):
    def deployer(self, delete_status: int = 200, **ams_spec):
        """Return a deployer recording the DELETE calls it sends, built without logging in."""
        self.deleted = []

        def request(url, method, *args):
            self.deleted.append(url.rsplit("/", 2)[-2])
            return SimpleNamespace(status_code=delete_status, ok=delete_status < 400)

        deployer = object.__new__(terraform.CapellaAgentMemoryDeployer)
        deployer.ams_spec = ams_spec
        deployer.infra_spec = SimpleNamespace(capella_cluster_ids=["cluster-a"])
        deployer.provisioned_api = SimpleNamespace(
            internal_url="https://cp", do_internal_request=request
        )
        deployer.tenant_id = "tenant"
        deployer.project_id = "project"
        return deployer

    def test_created_integration_is_deleted_with_the_ams(self):
        deployer = self.deployer(
            delete_status=404, ams_id="ams-1", integration_id="int-1", integration_created="true"
        )

        deployer.destroy_agent_memory()

        self.assertEqual(self.deleted, ["agentmemoryservers", "integrations"])

    def test_reused_integration_is_kept(self):
        deployer = self.deployer(delete_status=404, ams_id="ams-1", integration_id="int-1")

        deployer.destroy_agent_memory()

        self.assertEqual(self.deleted, ["agentmemoryservers"])

    def test_created_integration_is_deleted_when_no_ams_was_recorded(self):
        deployer = self.deployer(integration_id="int-1", integration_created="true")

        deployer.destroy_agent_memory()

        self.assertEqual(self.deleted, ["integrations"])

    def test_created_integration_is_deleted_when_the_ams_is_shared(self):
        deployer = self.deployer(
            ams_id="ams-1", can_delete="false", integration_id="int-1", integration_created="true"
        )

        deployer.destroy_agent_memory()

        self.assertEqual(self.deleted, ["integrations"])
