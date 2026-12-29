# Copyright 2026 Curvine Contributors
# SPDX-License-Identifier: Apache-2.0

import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from bootstrap import Trial
from restart import check_recovered, refusal, report_count, tail
from runner import Sandbox


class RestartTests(unittest.TestCase):
    def test_current_report_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "worker.log"
            log.write_text("full block report, batch=0, blocks=7, msg_bytes=1\n")
            offset = log.stat().st_size
            with log.open("a") as out:
                print("full block report, batch=0, blocks=0, msg_bytes=1", file=out)
            self.assertEqual(report_count(tail(log, offset)), 0)
            with log.open("a") as out:
                print("full block report, batch=0, blocks=1, msg_bytes=1", file=out)
            self.assertEqual(report_count(tail(log, offset)), 1)

    def test_listener_alone_does_not_prove_registration(self):
        trial = Mock()
        trial.source.events = []
        trial.expected = {f"/root/restart-{i}": (None, None) for i in (0, 1)}
        trial.call.side_effect = [["absent"], ["read", "65537", "0"], ["absent"],
                                  ["absent"], ["read", "65537", "65537"]]
        with patch("bootstrap.single") as single, patch("bootstrap.time.sleep"):
            path, _, _ = Trial.proxy_canary(trial, "restart", float("inf"))
        self.assertEqual(path, "/root/restart-1")
        self.assertEqual([c.args[1] for c in single.call_args_list], ["sdk", "worker"])
        trial.wait_visible_complete.assert_called_once_with(path, 65537, float("inf"))

    def test_recovery_requires_original_location(self):
        expected = ["complete", "1", "2", "65537", "3"]
        check_recovered(expected, expected.copy())
        for wrong in (None, ["absent"], expected[:-1]):
            with self.assertRaises(AssertionError):
                check_recovered(expected, wrong)
        for index in range(1, len(expected)):
            with self.assertRaises(AssertionError):
                check_recovered(expected, expected[:index] + ["4"] + expected[index + 1:])

    def test_expiry_and_disconnect_are_not_restart_evidence(self):
        for bad in ("refused claim 30000 0", "refused binding 30001 0", "refused eof 17 0",
                    "refused timeout 18 0", "refused claim 12 1", "refused busy 23 0", ""):
            with self.subTest(bad=bad), self.assertRaises(AssertionError):
                refusal(bad.split(), False)
        for reason in ("claim", "binding"):
            self.assertEqual(refusal(["refused", reason, "29999", "0"], False), (reason, 29999))
        self.assertEqual(refusal("refused claim 30100 0".split(), True), ("claim", 30100))
        with self.assertRaises(AssertionError):
            refusal("refused claim 100 0".split(), True)

    def test_forced_exit_is_not_clean(self):
        for result in (-9, subprocess.TimeoutExpired("worker", 30)):
            proc = Mock()
            proc.poll.return_value = None
            proc.wait.side_effect = [result]
            box = Sandbox.__new__(Sandbox)
            box.children = {"worker": proc}
            with self.assertRaises((AssertionError, subprocess.TimeoutExpired)):
                box.stop_clean("worker")
            self.assertIn("worker", box.children)
