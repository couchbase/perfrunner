import threading
from unittest import TestCase, mock

from perfrunner.remote import api, linux
from perfrunner.settings import CBProduct


class SecretsTest(TestCase):
    def test_secrets_never_appear_in_a_logged_command(self):
        class Output(str):
            return_code = 0

        commands = []

        def fake_run(command, **kwargs):
            commands.append((command, dict(api._env_vars.get())))
            return Output("/opt/couchbase/var/x.sock" if command.startswith("ls") else "HTTP 200")

        remote = mock.Mock(UDF_LIBRARY_SOCKETS=linux.RemoteLinux.UDF_LIBRARY_SOCKETS)
        remote.get_product.return_value = CBProduct.OPERATIONAL_INSIGHTS
        with mock.patch.object(linux, "run", fake_run), mock.patch.object(linux, "put"):
            linux.RemoteLinux.docker_registry_login.__wrapped__(remote, "ghcr.io", "u", "tok3n")
            linux.RemoteLinux.upload_analytics_python_library(
                remote, "n1", "pylib.pyz", "Default", "pylib", ("Administrator", "pa55word")
            )

        for command, _ in commands:
            self.assertNotIn("tok3n", command)
            self.assertNotIn("pa55word", command)
        self.assertIn("tok3n", commands[0][1].values())
        self.assertIn("pa55word", commands[-2][1].values())


class RestoreWatchdogTest(TestCase):
    """The watchdog that diagnoses and stops a hung cbbackupmgr restore."""

    def setUp(self):
        self.commands = []
        self.quit_sent = threading.Event()

        class Output(str):
            return_code = 0

        def fake_run(command, **kwargs):
            self.commands.append(command)
            if command.startswith("kill -ABRT"):
                self.quit_sent.set()
            return Output("1234\n5678" if command.startswith("pgrep") else "")

        patcher = mock.patch.object(linux, "run", fake_run)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.remote = linux.RemoteLinux.__new__(linux.RemoteLinux)

    def test_off_by_default(self):
        with mock.patch.object(linux.threading, "Timer") as timer:
            with self.remote._restore_watchdog(0, "/stage"):
                pass
        timer.assert_not_called()

    def test_a_restore_that_finishes_in_time_is_left_alone(self):
        with self.remote._restore_watchdog(60, "/stage"):
            pass
        self.assertEqual(self.commands, [])

    def test_a_hung_restore_is_diagnosed_then_sent_sigabrt(self):
        with self.remote._restore_watchdog(0.01, "/stage"):
            # Stands in for the blocked run(): returns once cbbackupmgr is signalled
            self.assertTrue(self.quit_sent.wait(timeout=10))

        joined = "\n".join(self.commands)
        self.assertIn("ss -tnpoi | grep -E -A1 'pid=(1234|5678),'", joined)
        self.assertIn("cat /proc/1234/io /proc/5678/io", joined)
        self.assertIn("df -h /stage", joined)
        self.assertIn("kill -ABRT 1234 5678", joined)
        self.assertTrue(self.commands[-1].endswith("kill -KILL 1234 5678"))

    def test_diagnostics_never_print_the_command_line(self):
        # cbbackupmgr's arguments include the cluster password
        self.remote._diagnose_hung_restore(1800, "/stage")
        for command in self.commands:
            self.assertNotIn("pgrep -a", command)
            self.assertNotRegex(command, r"ps .*\b(args|cmd|command)\b")
            self.assertNotIn("/cmdline", command)

    def test_no_process_means_no_signal(self):
        commands = []

        def fake_run(command, **kwargs):
            commands.append(command)
            return ""

        with mock.patch.object(linux, "run", fake_run):
            self.remote._diagnose_hung_restore(1800, "/stage")
        self.assertEqual(commands, ["pgrep -x cbbackupmgr"])


class ReleaseS3ArchiveLocksTest(TestCase):
    """A killed cbbackupmgr's archive lock is deleted, and no other client's is."""

    ARCHIVE = "s3://bucket"
    LOCKS = {
        "lock-ours.lk": '{"hostname":"ip-10-1-0-115","pid":10768}',
        "lock-other-pid.lk": '{"hostname":"ip-10-1-0-115","pid":999}',
        "lock-other-host.lk": '{"hostname":"ip-10-1-0-7","pid":10768}',
        "lock-garbled.lk": "not json",
    }

    def setUp(self):
        self.commands = []

        class Output(str):
            return_code = 0
            succeeded = True

        def fake_run(command, **kwargs):
            self.commands.append(command)
            if command == "hostname":
                return Output("ip-10-1-0-115\n")
            if " s3 ls " in command:
                rows = [f"2026-12-03 16:21:28         40 {name}" for name in self.LOCKS]
                rows += ["                           PRE logs/", "2026-12-03 02:53:11  144 .backup"]
                return Output("\n".join(rows))
            if " s3 cp " in command:
                return Output(self.LOCKS[self.url(command).rsplit("/", 1)[-1]])
            return Output("")

        patcher = mock.patch.object(linux, "run", fake_run)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.remote = linux.RemoteLinux.__new__(linux.RemoteLinux)

    @staticmethod
    def url(command):
        return next(word for word in command.split() if word.startswith("s3://"))

    def removed(self):
        return [self.url(c) for c in self.commands if " s3 rm " in c]

    def test_only_the_lock_of_a_stopped_process_on_this_client_is_deleted(self):
        self.remote._release_s3_archive_locks(self.ARCHIVE, "us-east-1", ["10768"])
        self.assertEqual(self.removed(), ["s3://bucket/lock-ours.lk"])

    def test_nothing_is_deleted_when_no_lock_names_a_stopped_process(self):
        self.remote._release_s3_archive_locks(self.ARCHIVE, "us-east-1", ["4242"])
        self.assertEqual(self.removed(), [])

    def test_a_non_s3_archive_is_left_alone(self):
        self.remote._release_s3_archive_locks("/data/archive", None, ["10768"])
        self.assertEqual(self.commands, [])

    def test_the_watchdog_releases_the_lock_after_stopping_cbbackupmgr(self):
        with mock.patch.object(
            self.remote, "_diagnose_hung_restore", return_value=["10768"]
        ), mock.patch.object(self.remote, "_release_s3_archive_locks") as release:
            with self.remote._restore_watchdog(0.01, "/stage", self.ARCHIVE, "us-east-1"):
                threading.Event().wait(0.5)
        release.assert_called_once_with(self.ARCHIVE, "us-east-1", ["10768"])
