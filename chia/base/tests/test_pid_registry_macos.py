"""macOS liveness must permit SIGKILL escalation for stubborn subprocesses."""
import signal
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from chia.base import pid_registry
import psutil


class TestMacOSPidChecks(unittest.TestCase):
    def test_single_process_liveness(self):
        cases = [
            (psutil.STATUS_RUNNING, True),
            (psutil.STATUS_ZOMBIE, False),
            (psutil.NoSuchProcess(42), False),
            (psutil.AccessDenied(42), False),
        ]
        with patch.object(pid_registry.sys, "platform", "darwin"):
            for status, expected in cases:
                with self.subTest(status=status):
                    process = Mock()
                    if isinstance(status, Exception):
                        process.status.side_effect = status
                    else:
                        process.status.return_value = status
                    with patch.object(psutil, "Process", return_value=process):
                        self.assertEqual(pid_registry._is_running(42, False), expected)

    def test_group_survives_its_leader_and_process_enumeration_races(self):
        # The leader is gone; ignore a zombie and a disappearing unrelated
        # process, then find the live child still belonging to the group.
        processes = [SimpleNamespace(pid=pid, info={"status": status}) for pid, status in [
            (1, psutil.STATUS_ZOMBIE), (2, psutil.STATUS_RUNNING),
            (3, psutil.STATUS_RUNNING), (4, psutil.STATUS_RUNNING),
        ]]
        with patch.object(pid_registry.sys, "platform", "darwin"), \
                patch.object(psutil, "process_iter", return_value=processes), \
                patch.object(pid_registry.os, "getpgid", side_effect=[999, ProcessLookupError(), 42]):
            self.assertTrue(pid_registry._is_running(42, True))

    def test_empty_group_is_dead(self):
        with patch.object(pid_registry.sys, "platform", "darwin"), \
                patch.object(psutil, "process_iter", return_value=[]):
            self.assertFalse(pid_registry._is_running(42, True))

    def test_ignoring_sigterm_reaches_sigkill(self):
        process = Mock()
        process.status.return_value = psutil.STATUS_RUNNING
        with patch.object(pid_registry.sys, "platform", "darwin"), \
                patch.object(psutil, "Process", return_value=process), \
                patch.object(pid_registry.os, "kill") as kill:
            pid_registry._kill_pid(42, False, grace=0)
        self.assertEqual(kill.call_args_list, [unittest.mock.call(42, signal.SIGTERM),
                                               unittest.mock.call(42, signal.SIGKILL)])

    def test_live_child_causes_group_sigkill(self):
        child = SimpleNamespace(pid=43, info={"status": psutil.STATUS_RUNNING})
        with patch.object(pid_registry.sys, "platform", "darwin"), \
                patch.object(psutil, "process_iter", return_value=[child]), \
                patch.object(pid_registry.os, "getpgid", return_value=42), \
                patch.object(pid_registry.os, "killpg") as kill:
            pid_registry._kill_pid(42, True, grace=0)
        self.assertEqual(kill.call_args_list, [unittest.mock.call(42, signal.SIGTERM),
                                               unittest.mock.call(42, signal.SIGKILL)])

    def test_linux_keeps_proc_checks(self):
        with patch.object(pid_registry.sys, "platform", "linux"), \
                patch.object(pid_registry, "_proc_state_and_pgrp", return_value=("S", 42)) as proc, \
                patch.object(psutil, "Process") as process:
            self.assertTrue(pid_registry._is_running(43, False))
            proc.assert_called_once_with(43)
            process.assert_not_called()


if __name__ == "__main__":
    unittest.main()
