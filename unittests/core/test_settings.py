"""Settings parsing, plus the corpus validators over every .test config and cluster spec."""

import glob
import os
import shutil
import tempfile
from pathlib import Path
from unittest import TestCase
from unittest.mock import Mock

from perfrunner.settings import CBProduct, ClusterSpec, TestConfig


class SettingsTest(TestCase):
    def test_stale_update_after(self):
        test_config = TestConfig()
        test_config.parse("tests/query_lat_20M_basic.test")
        query_params = test_config.access_settings.query_params
        self.assertEqual(query_params, {"stale": "false"})

    def test_rebalance_enable_kv_fbr(self):
        test_config = TestConfig()
        test_config.parse("tests/query_lat_20M_basic.test")
        self.assertIs(test_config.rebalance_settings.enable_kv_fbr, True)

        test_config.config.add_section("rebalance")
        test_config.config.set("rebalance", "enable_kv_fbr", "false")
        self.assertIs(test_config.rebalance_settings.enable_kv_fbr, False)

    def test_rebalance_enable_cache_transfer(self):
        test_config = TestConfig()
        test_config.parse("tests/query_lat_20M_basic.test")
        self.assertIs(test_config.rebalance_settings.enable_cache_transfer, True)

        test_config.config.add_section("rebalance")
        test_config.config.set("rebalance", "enable_cache_transfer", "false")
        self.assertIs(test_config.rebalance_settings.enable_cache_transfer, False)

    def test_cluster_specs(self):
        for file_name in glob.glob("clusters/*.spec") + glob.glob(
            "cloud/infrastructure/**/*.spec", recursive=True
        ):
            cluster_spec = ClusterSpec()
            cluster_spec.parse(file_name, override=None)

    def test_override_rejoins_quoted_values_split_by_shell(self):
        for override, expected in (
            (['access.opt."a', "b", 'c"'], "a b c"),
            (["access.opt.\"don't", 'stop"'], "don't stop"),
        ):
            with self.subTest(override=override):
                test_config = TestConfig()
                test_config.parse(
                    "tests/query_lat_20M_basic.test",
                    override=[*override, "cluster.mem_quota.5555"],
                )
                self.assertEqual(test_config.config.get("access", "opt"), expected)
                self.assertEqual(test_config.cluster.mem_quota, 5555)

    def test_override_unbalanced_quote_interrupts(self):
        # Used to silently drop the unterminated override and every override after it.
        for override in (
            ["sysctl_server.a.b'c"],
            ["cluster.mem_quota.5555", "sysctl_server.a.b'c", "bucket.replica_number.2"],
        ):
            with self.subTest(override=override), self.assertRaises(SystemExit):
                TestConfig().parse("tests/query_lat_20M_basic.test", override=override)

    def test_soe_backup_repo(self):
        for file_name in glob.glob("tests/soe/*.test"):
            test_config = TestConfig()
            test_config.parse(file_name)
            self.assertNotEqual(test_config.restore_settings.backup_repo, "")

    def test_moving_working_set_settings(self):
        for file_name in glob.glob("tests/gsi/plasma/*.test"):
            test_config = TestConfig()
            test_config.parse(file_name)
            if test_config.access_settings.working_set_move_time:
                self.assertNotEqual(test_config.access_settings.working_set, 100)
                self.assertEqual(test_config.access_settings.working_set_access, 100)

    def test_every_test_config_parses(self):
        """No .test file may fail to parse; 13 did before this and could never run."""
        failures = []
        for file_name in sorted(glob.glob("tests/**/*.test", recursive=True)):
            try:
                test_config = TestConfig()
                test_config.parse(file_name)
                # Interpolation errors (e.g. a bare %) only surface when values are read
                for section in test_config.config.sections():
                    test_config.config.items(section)
            except Exception as e:
                failures.append(f"{file_name}: {type(e).__name__}: {e}")
        self.assertEqual(failures, [], f"{len(failures)} config(s) failed to parse")

    def test_fts_configs(self):
        for file in glob.glob("tests/fts/enduser/tests_dgm/*latency*.test"):
            test_config = TestConfig()
            test_config.parse(file)
            self.assertEqual(test_config.showfast.category, "end_user_dgm")
            self.assertEqual(test_config.showfast.sub_category, "Latency")

        for file in glob.glob("tests/fts/enduser/tests_dgm/*throughput*.test"):
            test_config = TestConfig()
            test_config.parse(file)
            self.assertEqual(test_config.showfast.category, "end_user_dgm")
            self.assertEqual(test_config.showfast.sub_category, "Throughput")

        for file in glob.glob("tests/fts/enduser/tests_dgm/*index*.test"):
            test_config = TestConfig()
            test_config.parse(file)
            self.assertEqual(test_config.showfast.category, "end_user_dgm")
            self.assertEqual(test_config.showfast.sub_category, "Index")

        for file in glob.glob("tests/fts/enduser/tests_nodgm/*latency*.test"):
            test_config = TestConfig()
            test_config.parse(file)
            self.assertEqual(test_config.showfast.category, "end_user_non_dgm")
            self.assertEqual(test_config.showfast.sub_category, "Latency")

        for file in glob.glob("tests/fts/enduser/tests_nodgm/*throughput*.test"):
            test_config = TestConfig()
            test_config.parse(file)
            self.assertEqual(test_config.showfast.category, "end_user_non_dgm")
            self.assertEqual(test_config.showfast.sub_category, "Throughput")

        for file in glob.glob("tests/fts/enduser/tests_nodgm/*index*.test"):
            test_config = TestConfig()
            test_config.parse(file)
            self.assertEqual(test_config.showfast.category, "end_user_non_dgm")
            self.assertEqual(test_config.showfast.sub_category, "Index")

        for file in glob.glob("tests/fts/multi_node/*latency*.test"):
            test_config = TestConfig()
            test_config.parse(file)
            self.assertEqual(test_config.showfast.category, "benchmark_3_nodes")
            self.assertEqual(test_config.showfast.sub_category, "Latency")

        for file in glob.glob("tests/fts/multi_node/*throughput*.test"):
            test_config = TestConfig()
            test_config.parse(file)
            self.assertEqual(test_config.showfast.category, "benchmark_3_nodes")
            self.assertEqual(test_config.showfast.sub_category, "Throughput")

        for file in glob.glob("tests/fts/multi_node/*index*.test"):
            test_config = TestConfig()
            test_config.parse(file)
            self.assertEqual(test_config.showfast.category, "benchmark_3_nodes")
            self.assertEqual(test_config.showfast.sub_category, "Index")

        for file in glob.glob("tests/fts/rebalance/*.test"):
            test_config = TestConfig()
            test_config.parse(file)
            self.assertEqual(test_config.showfast.category, "benchmark")
            self.assertEqual(test_config.showfast.sub_category, "Rebalance")

        for file in glob.glob("tests/fts/single_node/*latency*.test"):
            test_config = TestConfig()
            test_config.parse(file)
            self.assertEqual(test_config.showfast.category, "benchmark")
            self.assertEqual(test_config.showfast.sub_category, "Latency")

        for file in glob.glob("tests/fts/single_node/*throughput*.test"):
            test_config = TestConfig()
            test_config.parse(file)
            self.assertEqual(test_config.showfast.category, "benchmark")
            self.assertEqual(test_config.showfast.sub_category, "Throughput")

        for file in glob.glob("tests/fts/single_node/*index*.test"):
            test_config = TestConfig()
            test_config.parse(file)
            self.assertEqual(test_config.showfast.category, "benchmark")
            self.assertEqual(test_config.showfast.sub_category, "Index")

        for file in glob.glob("tests/fts/single_node_kv/*latency*.test"):
            test_config = TestConfig()
            test_config.parse(file)
            self.assertEqual(test_config.showfast.category, "benchmark_kv")
            self.assertEqual(test_config.showfast.sub_category, "Latency")

        for file in glob.glob("tests/fts/single_node_kv/*throughput*.test"):
            test_config = TestConfig()
            test_config.parse(file)
            self.assertEqual(test_config.showfast.category, "benchmark_kv")
            self.assertEqual(test_config.showfast.sub_category, "Throughput")


class ProductsByServerTest(TestCase):
    """Core tier: `products_by_server` is the sole input to `get_product()`/`get_install_dir()`.

    Those decide the install prefix in ~25 places and the systemd unit name in
    `restart`/`stop_server`/`start_server`, so breaking `products_by_server` breaks every
    columnar run at once -- the settings-parsing category the core-tier rules name explicitly.
    Pure (tempfile + ConfigParser, no subprocess/socket/SSH/sleep) and deterministic.
    """

    def _spec(self, content: str) -> ClusterSpec:
        tmp = tempfile.NamedTemporaryFile(
            mode="w", suffix=".spec", delete=False, encoding="utf-8"
        )
        tmp.write(content)
        tmp.close()
        self.addCleanup(lambda: Path(tmp.name).unlink(missing_ok=True))

        cluster_spec = ClusterSpec()
        cluster_spec.parse(tmp.name, override=None)
        return cluster_spec

    SINGLE_CLUSTER_COLUMNAR = """\
[infrastructure]
provider = aws
type = ec2
service = columnar
{columnar_product_line}

[clusters]
goldfish =
        192.168.1.1:kv,cbas
        192.168.1.2:kv,cbas
"""

    TWO_CLUSTER_COLUMNAR = """\
[infrastructure]
provider = aws
type = ec2
service = columnar
{columnar_product_line}

[clusters]
datasource =
        192.168.1.1:kv
goldfish =
        192.168.2.1:kv,cbas
"""

    def test_single_cluster_columnar_no_key_defaults_to_enterprise_analytics(self):
        """Backward compat: specs written before Operational Insights existed stay EA."""
        cluster_spec = self._spec(self.SINGLE_CLUSTER_COLUMNAR.format(columnar_product_line=""))
        products = cluster_spec.products_by_server
        self.assertEqual(
            products,
            {
                "192.168.1.1": CBProduct.ENTERPRISE_ANALYTICS,
                "192.168.1.2": CBProduct.ENTERPRISE_ANALYTICS,
            },
        )

    def test_single_cluster_columnar_with_key_is_operational_insights(self):
        cluster_spec = self._spec(
            self.SINGLE_CLUSTER_COLUMNAR.format(
                columnar_product_line="columnar_product = operational-insights"
            )
        )
        products = cluster_spec.products_by_server
        self.assertEqual(
            products,
            {
                "192.168.1.1": CBProduct.OPERATIONAL_INSIGHTS,
                "192.168.1.2": CBProduct.OPERATIONAL_INSIGHTS,
            },
        )

    def test_two_cluster_columnar_no_key(self):
        cluster_spec = self._spec(self.TWO_CLUSTER_COLUMNAR.format(columnar_product_line=""))
        products = cluster_spec.products_by_server
        self.assertEqual(products["192.168.1.1"], CBProduct.COUCHBASE_SERVER)
        self.assertEqual(products["192.168.2.1"], CBProduct.ENTERPRISE_ANALYTICS)

    def test_two_cluster_columnar_with_key(self):
        cluster_spec = self._spec(
            self.TWO_CLUSTER_COLUMNAR.format(
                columnar_product_line="columnar_product = operational-insights"
            )
        )
        products = cluster_spec.products_by_server
        self.assertEqual(products["192.168.1.1"], CBProduct.COUCHBASE_SERVER)
        self.assertEqual(products["192.168.2.1"], CBProduct.OPERATIONAL_INSIGHTS)

    def test_non_columnar_spec_with_key_present_is_couchbase_server(self):
        """A stray `columnar_product` key on a non-columnar spec must not leak through."""
        cluster_spec = self._spec(
            """\
[infrastructure]
provider = aws
type = ec2
columnar_product = operational-insights

[clusters]
cluster1 =
        192.168.1.1:kv
"""
        )
        self.assertFalse(cluster_spec.columnar_infrastructure)
        products = cluster_spec.products_by_server
        self.assertEqual(products, {"192.168.1.1": CBProduct.COUCHBASE_SERVER})

    def test_capella_columnar_is_couchbase_server(self):
        cluster_spec = self._spec(
            """\
[infrastructure]
provider = capella
backend = aws
service = columnar

[clusters]
provisioned =
        10.0.0.1:kv
goldfish =
        10.0.0.2:kv,cbas
"""
        )
        self.assertTrue(cluster_spec.capella_infrastructure)
        products = cluster_spec.products_by_server
        self.assertEqual(
            products,
            {
                "10.0.0.1": CBProduct.COUCHBASE_SERVER,
                "10.0.0.2": CBProduct.COUCHBASE_SERVER,
            },
        )

    def test_inactive_cluster_hosts_still_resolve(self):
        """`RemoteLinux.get_product`'s dict index must not raise for an inactive cluster's hosts."""
        cluster_spec = self._spec(self.TWO_CLUSTER_COLUMNAR.format(columnar_product_line=""))
        cluster_spec.set_active_clusters_by_name(["goldfish"])

        products = cluster_spec.products_by_server
        self.assertIn("192.168.1.1", products)
        self.assertIn("192.168.2.1", products)

    def test_unknown_columnar_product_value_defaults_to_enterprise_analytics(self):
        cluster_spec = self._spec(
            self.SINGLE_CLUSTER_COLUMNAR.format(
                columnar_product_line="columnar_product = some-future-product"
            )
        )
        self.assertEqual(cluster_spec.columnar_product, CBProduct.ENTERPRISE_ANALYTICS)
        products = cluster_spec.products_by_server
        self.assertEqual(products["192.168.1.1"], CBProduct.ENTERPRISE_ANALYTICS)

    def test_maybe_set_columnar_product_invalidates_cache_on_same_instance(self):
        cluster_spec = self._spec(self.SINGLE_CLUSTER_COLUMNAR.format(columnar_product_line=""))
        # Populate the cached_property as Enterprise Analytics before overriding it.
        self.assertEqual(
            cluster_spec.products_by_server["192.168.1.1"], CBProduct.ENTERPRISE_ANALYTICS
        )

        cluster_spec.maybe_set_columnar_product(CBProduct.OPERATIONAL_INSIGHTS)

        self.assertEqual(
            cluster_spec.products_by_server["192.168.1.1"], CBProduct.OPERATIONAL_INSIGHTS
        )

    def test_maybe_set_columnar_product_persists_to_a_freshly_parsed_spec(self):
        cluster_spec = self._spec(self.SINGLE_CLUSTER_COLUMNAR.format(columnar_product_line=""))
        cluster_spec.maybe_set_columnar_product(CBProduct.OPERATIONAL_INSIGHTS)

        reparsed = ClusterSpec()
        reparsed.parse(cluster_spec.fname, override=None)

        self.assertEqual(
            reparsed.products_by_server["192.168.1.1"], CBProduct.OPERATIONAL_INSIGHTS
        )

    def test_maybe_set_columnar_product_on_prem_spec_stays_on_prem(self):
        """Setting the key on an on-prem spec must not create an `[infrastructure]` section."""
        cluster_spec = self._spec(
            """\
[clusters]
cluster1 =
        192.168.1.1:kv
"""
        )
        self.assertFalse(cluster_spec.cloud_infrastructure)

        cluster_spec.maybe_set_columnar_product(CBProduct.OPERATIONAL_INSIGHTS)

        self.assertFalse(cluster_spec.cloud_infrastructure)

    def test_maybe_set_columnar_product_couchbase_server_leaves_recorded_product_intact(self):
        """A `couchbase-server` install must never overwrite the recorded columnar product.

        That package goes on the datasource cluster of a two-cluster columnar spec and says
        nothing about the columnar cluster. The cost is that reinstalling plain Couchbase Server
        over a single-cluster columnar spec leaves the key stale, and `get_install_dir()` keeps
        returning the columnar prefix -- a shape no test uses today.
        """
        cluster_spec = self._spec(
            self.SINGLE_CLUSTER_COLUMNAR.format(
                columnar_product_line="columnar_product = operational-insights"
            )
        )

        cluster_spec.maybe_set_columnar_product(CBProduct.COUCHBASE_SERVER)

        self.assertEqual(
            cluster_spec.infrastructure_settings.get("columnar_product"), "operational-insights"
        )
        self.assertEqual(
            cluster_spec.products_by_server["192.168.1.1"], CBProduct.OPERATIONAL_INSIGHTS
        )

    def test_columnar_datasource_cluster_is_always_listed_first(self):
        """Corpus validator for the shape `cluster_product` hardcodes.

        A multi-cluster columnar spec pairs a Couchbase Server datasource with the columnar
        cluster, and `cluster_product` reads that off the cluster index alone. A new spec
        listing the columnar cluster first would hand its nodes CBProduct.COUCHBASE_SERVER, so
        `get_install_dir()` and the systemd unit in `restart`/`stop_server`/`start_server`
        would be wrong for the whole run.
        """
        checked, offenders = [], []
        for file_name in glob.glob("clusters/*.spec") + glob.glob(
            "cloud/infrastructure/**/*.spec", recursive=True
        ):
            cluster_spec = ClusterSpec()
            cluster_spec.parse(file_name, override=None)
            # Capella takes the early return in `cluster_product`, so its order is irrelevant.
            if not cluster_spec.columnar_infrastructure or cluster_spec.capella_infrastructure:
                continue
            if len(clusters := list(cluster_spec.infrastructure_clusters.values())) < 2:
                continue

            checked.append(file_name)
            if any("cbas" in node.partition(":")[2].split(",") for node in clusters[0].split()):
                offenders.append(file_name)

        self.assertEqual(
            offenders, [], "columnar cluster listed first; the datasource cluster must be"
        )
        self.assertTrue(checked, "No multi-cluster columnar specs left; this test is now vacuous")


class ScenarioConfigTest(TestCase):
    def test_scenario_colon_sections(self):
        config_data = """
[cluster]
initial_nodes = 12

[access]
creates = 0
reads = 80
updates = 20
deletes = 0
items = 750000000
workers = 96

[access:bg_8k]
throughput = 8000

[access:bg_16k]
throughput = 16000
time = 3600

[rebalance]
rebalance_timeout = 100

[rebalance:down_to_3]
nodes_after = 3
rebalance_timeout = 18000

[rebalance:up_to_6:sub]
nodes_after = 7

[rebalance:up_to_6]
nodes_after = 6
rebalance_timeout = 18000

[scenario]
phases =
  setup, start_8k, scale_up_6, switch_16k

[scenario:setup]
type = noop

[scenario:start_8k]
type = access_bg
workload = bg_8k
stats = true
stats_label = bg_8k_scale_up

[scenario:scale_up_6]
type = rebalance
rebalance = up_to_6
stats = true
stats_label = bg_8k_scale_up

[scenario:switch_16k]
type = access
workload = bg_16k
stats = true
stats_label = bg_16k

[scenario_kpis]
reporters = rebalance_time, kv_latency

[kpi:rebalance_time]
type = rebalance_time
segments = bg_8k_scale_up

[kpi:kv_latency]
type = kv_latency
segments = bg_8k_scale_up, bg_16k
"""

        with tempfile.NamedTemporaryFile("w", suffix=".test", delete=False) as temp_file:
            temp_file.write(config_data)
            temp_path = temp_file.name

        self.addCleanup(lambda: os.remove(temp_path) if os.path.exists(temp_path) else None)

        test_config = TestConfig()
        test_config.parse(temp_path)

        self.assertEqual(test_config.scenario_settings.phases[0], "setup")
        access = test_config.named_sections("access", base="access")
        self.assertEqual(sorted(access), ["bg_16k", "bg_8k"])
        self.assertEqual(access["bg_16k"]["throughput"], "16000")
        self.assertEqual(access["bg_16k"]["reads"], "80")  # merged over [access]
        self.assertEqual(access["bg_8k"]["throughput"], "8000")

        # [rebalance] is merged into [rebalance:*] as the base, and [rebalance:up_to_6:sub] is a
        # child of up_to_6, not a rebalance of its own.
        rebalances = test_config.named_sections("rebalance", base="rebalance")
        self.assertEqual(sorted(rebalances), ["down_to_3", "up_to_6"])
        self.assertEqual(rebalances["up_to_6"], {"nodes_after": "6", "rebalance_timeout": "18000"})
        self.assertEqual(
            test_config.named_sections("rebalance")["up_to_6"],
            {"nodes_after": "6", "rebalance_timeout": "18000"},
        )
        self.assertEqual(
            test_config.named_sections("rebalance:up_to_6"), {"sub": {"nodes_after": "7"}}
        )
        self.assertEqual(
            test_config.scenario_kpis_settings.reporters, ["rebalance_time", "kv_latency"]
        )

    def test_scenario_runner_executes_registered_commands(self):
        previous_worker_type = os.environ.get("WORKER_TYPE")
        os.environ["WORKER_TYPE"] = "local"
        self.addCleanup(
            lambda: (
                os.environ.pop("WORKER_TYPE", None)
                if previous_worker_type is None
                else os.environ.update({"WORKER_TYPE": previous_worker_type})
            )
        )

        from perfrunner.tests.scenario import PhaseCommand, ScenarioRunner, build_plan

        config_data = """
[cluster]
initial_nodes = 1

[scenario]
phases = phase_a, phase_b, final

[scenario:phase_a]
type = alpha

[scenario:phase_b]
type = beta

[scenario:final]
type = noop
"""

        with tempfile.NamedTemporaryFile("w", suffix=".test", delete=False) as temp_file:
            temp_file.write(config_data)
            temp_path = temp_file.name

        self.addCleanup(lambda: os.remove(temp_path) if os.path.exists(temp_path) else None)

        test_config = TestConfig()
        test_config.parse(temp_path)
        executed_phases = []

        class RecordCommand(PhaseCommand):
            def execute(self, services, state, record):
                executed_phases.append((record.name, record.type))

        plan, diagnostics = build_plan(
            test_config,
            commands={"alpha": RecordCommand, "beta": RecordCommand, "noop": RecordCommand},
        )
        diagnostics.check()
        runner = ScenarioRunner(plan, services=Mock())

        runner.run()

        self.assertEqual(
            executed_phases,
            [("phase_a", "alpha"), ("phase_b", "beta"), ("final", "noop")],
        )

    def parse_with_scenario_file(self, test_text, scenario_text, override=None):
        directory = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, directory, ignore_errors=True)
        scenario_path = directory / "base.scenario"
        scenario_path.write_text(scenario_text)
        test_path = directory / "case.test"
        test_path.write_text(test_text.format(scenario=scenario_path))

        test_config = TestConfig()
        test_config.parse(str(test_path), override=override)
        return test_config

    SCENARIO_FILE = """
[test_case]
test = perfrunner.tests.scenario.ScenarioDebugTest

[scenario]
phases = a, b

[scenario:a]
type = noop
time = 10

[scenario:b]
type = noop

[scenario_kpis]
reporters = rebalance_time

[kpi:rebalance_time]
type = rebalance_time
"""

    TEST_FILE = """
[test_case]
scenario = {scenario}
use_workers = 0
mode = fast

[scenario:a]
time = 20
"""

    def test_scenario_file_is_merged_per_option_and_the_test_config_wins(self):
        test_config = self.parse_with_scenario_file(self.TEST_FILE, self.SCENARIO_FILE)

        phases = test_config.named_sections("scenario")
        self.assertEqual(phases["a"], {"type": "noop", "time": "20"})
        self.assertEqual(phases["b"], {"type": "noop"})
        self.assertEqual(test_config.scenario_settings.phases, ["a", "b"])
        self.assertEqual(test_config.scenario_kpis_settings.reporters, ["rebalance_time"])
        kpis = test_config.named_sections("kpi")
        self.assertEqual(kpis, {"rebalance_time": {"type": "rebalance_time"}})
        self.assertEqual(test_config.local_sections, {"test_case", "scenario:a"})

    def test_test_class_comes_from_the_scenario_file(self):
        test_case = self.parse_with_scenario_file(self.TEST_FILE, self.SCENARIO_FILE).test_case

        self.assertEqual(test_case.test_class, "ScenarioDebugTest")
        self.assertEqual(test_case.use_workers, 0)
        self.assertEqual(test_case.options, {"mode": "fast"})  # no `scenario`

    def test_an_override_can_change_the_scenario_reference(self):
        other = self.SCENARIO_FILE.replace("phases = a, b", "phases = b")
        other_path = Path(tempfile.mkdtemp()) / "other.scenario"
        self.addCleanup(shutil.rmtree, other_path.parent, ignore_errors=True)
        other_path.write_text(other)

        test_config = self.parse_with_scenario_file(
            self.TEST_FILE, self.SCENARIO_FILE, override=[f'test_case.scenario."{other_path}"']
        )

        self.assertEqual(test_config.scenario_settings.phases, ["b"])

    def test_skip_is_set_by_override_and_turns_off_posting(self):
        test_text = self.TEST_FILE + "\n[stats]\npost_to_sf = 1\n"
        test_config = self.parse_with_scenario_file(
            test_text, self.SCENARIO_FILE, override=["scenario.skip.a"]
        )

        self.assertEqual(test_config.scenario_settings.skip, ["a"])
        self.assertEqual(test_config.stats_settings.post_to_sf, 0)

        # Without `skip`, [stats] is left alone.
        plain = self.parse_with_scenario_file(test_text, self.SCENARIO_FILE)
        self.assertEqual(plain.scenario_settings.skip, [])
        self.assertEqual(plain.stats_settings.post_to_sf, 1)

    def test_skip_creates_the_stats_section_if_the_config_has_none(self):
        test_config = self.parse_with_scenario_file(
            self.TEST_FILE, self.SCENARIO_FILE, override=["scenario.skip.b"]
        )

        self.assertEqual(test_config.stats_settings.post_to_sf, 0)

    def test_invalid_scenario_files_and_configs_are_rejected(self):
        broken = {
            "a disallowed section": self.SCENARIO_FILE + "\n[cluster]\ninitial_nodes = 1\n",
            "another [test_case] option": self.SCENARIO_FILE.replace(
                "test = perfrunner.tests.scenario.ScenarioDebugTest",
                "test = perfrunner.tests.scenario.ScenarioDebugTest\nuse_workers = 0",
            ),
            "no test": self.SCENARIO_FILE.replace(
                "test = perfrunner.tests.scenario.ScenarioDebugTest", ""
            ),
            "skip": self.SCENARIO_FILE.replace("phases = a, b", "phases = a, b\nskip = a"),
        }
        for name, scenario_text in broken.items():
            with self.subTest(name), self.assertRaises(SystemExit):
                self.parse_with_scenario_file(self.TEST_FILE, scenario_text)

        with self.subTest("test set in both files"), self.assertRaises(SystemExit):
            self.parse_with_scenario_file(
                self.TEST_FILE.replace("use_workers", "test = x.Y\nuse_workers"),
                self.SCENARIO_FILE,
            )
        with self.subTest("skip in the test config"), self.assertRaises(SystemExit):
            self.parse_with_scenario_file(
                self.TEST_FILE + "\n[scenario]\nskip = a\n", self.SCENARIO_FILE
            )
        with self.subTest("missing file"), self.assertRaises(SystemExit):
            self.parse_with_scenario_file(
                self.TEST_FILE,
                self.SCENARIO_FILE,
                override=['test_case.scenario."nowhere.scenario"'],
            )
