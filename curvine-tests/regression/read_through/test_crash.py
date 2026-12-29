# Copyright 2026 Curvine Contributors
# SPDX-License-Identifier: Apache-2.0

import signal
import unittest
from unittest.mock import Mock, patch

from crash import POINTS, cut, evidence, gauge, one_commit


class CrashEvidence(unittest.TestCase):
    def test_one_confirmed_hit_from_expected_process(self):
        point = POINTS["worker"]
        rule = dict(point=point, action=dict(type="delay", duration_ms=10000),
                    trigger=dict(max_hits=1), evaluations=0, matches=0, executions=0)
        self.assertIsNone(evidence(rule, point, 12))
        rule.update(evaluations=1, matches=1, executions=1,
                    last_context=dict(pid=12, block_id=123))
        self.assertEqual(evidence(rule, point, 12), 123)
        for invalid in (dict(evaluations=2), dict(matches=0), dict(executions=0),
                        dict(executions=2), dict(point="other"), dict(trigger=dict(max_hits=2)),
                        dict(last_context=dict(pid=13, block_id=123)),
                        dict(last_context=dict(pid=12, block_id=0))):
            with self.subTest(invalid=invalid), self.assertRaises(AssertionError):
                evidence(rule | invalid, point, 12)

    def test_kill_only_current_live_child_within_deadline(self):
        box, proc = Mock(), Mock()
        box.children = {"worker": proc}
        proc.poll.return_value = None
        with patch("crash.time.monotonic", return_value=10):
            for target, start in ((Mock(), 9), (proc, 0)):
                with self.assertRaises(AssertionError):
                    cut(box, "worker", target, start, 10)
                target.kill.assert_not_called()
            proc.wait.return_value = 0
            with self.assertRaises(AssertionError):
                cut(box, "worker", proc, 9, 10)
            box.stop.assert_not_called()
            proc.wait.return_value = -signal.SIGKILL
            self.assertEqual(cut(box, "worker", proc, 9, 10), 1)
            box.stop.assert_called_once_with("worker")

    def test_missing_and_ambiguous_gauges_are_unknown(self):
        sample = 'master_scheduled_bytes{worker_addr="worker"} 0\n'
        self.assertEqual(gauge(sample, "scheduled_bytes"), 0)
        self.assertIsNone(gauge(sample * 2, "scheduled_bytes"))
        self.assertIsNone(gauge(sample, "fs_used"))

    def test_only_one_commit_before_reply_loss(self):
        line = "read-through commit received for block 123\n"
        one_commit(line, 123)
        for bad in ("", line * 2, line.replace("123", "456")):
            with self.assertRaises(AssertionError):
                one_commit(bad, 123)

    def test_late_exit_cannot_count_as_reply_loss(self):
        box, proc = Mock(), Mock()
        box.children = {"master": proc}
        proc.poll.return_value = None
        proc.wait.return_value = -signal.SIGKILL
        with patch("crash.time.monotonic", side_effect=[2.99, 3.0]):
            with self.assertRaises(AssertionError):
                cut(box, "master", proc, 0, 3)
