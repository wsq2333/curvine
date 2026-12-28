# Copyright 2026 Curvine Contributors
# SPDX-License-Identifier: Apache-2.0

import http.client
import os
import sys
import unittest
from unittest.mock import Mock, patch

from bootstrap import Trial
from origin import Object, Origin, single
from runner import Sandbox, wait_for


class Isolation(unittest.TestCase):
    def test_paths_and_ports(self):
        with Sandbox() as box, Origin(box) as source:
            with self.assertRaises(AssertionError):
                box.path("../shared")
            with self.assertRaises(OSError):
                box.port(source.server_port)
            with self.assertRaises(AssertionError):
                box.port(box.port())

    def test_timeout(self):
        with self.assertRaises(TimeoutError), Sandbox() as box:
            child = box.start("client", [sys.executable, "-c", "import time; time.sleep(30)"])
            wait_for(lambda: False, 0.05, "expired")
        self.assertIsNotNone(child.poll())

    def test_mount_progress_requires_flush_and_apply(self):
        trial = Trial.__new__(Trial)
        trial.journal = Mock(side_effect=[(1, 1, 0), (1, 1, 0), (1, 2, 1), (1, 2, 1),
                                          (2, 2, 1), (3, 3, 2), (3, 3, 2)])
        with patch("runner.time.sleep"):
            trial.wait_mount_progress((1, 1, 0))
        self.assertEqual(trial.journal.call_count, 7)

    def test_visibility_is_not_repolled_after_success(self):
        trial = Trial.__new__(Trial)
        trial.worker = 5
        expected = ["complete", "2", "3", "42", "5"]
        for changed in (["absent"], ["complete", "4", "3", "42", "5"],
                        ["complete", "2", "6", "42", "5"]):
            trial.call = Mock(side_effect=[changed, expected])
            with self.assertRaises(AssertionError):
                trial.unchanged("/root/a", 42, expected)
            trial.call.assert_called_once()

    def test_exact_object(self):
        obj = Object.make("/bucket/a", 65539)
        other = Object.make("/bucket/b", len(obj.data))
        changed = Object.make(obj.path, len(obj.data), 2)
        for alt in (other, changed):
            self.assertNotEqual(obj.data, alt.data)
            self.assertNotEqual(obj.tag, alt.tag)
        self.assertNotEqual(obj.data[:251], obj.data[251:502])
        first = dict(path=obj.path, version=1, tag=obj.tag, actor="worker", method="GET",
                     start=0, end=100, code=206, pinned=True)
        last = dict(first, start=100, end=len(obj.data))
        self.assertEqual(single([last, first], "worker", obj), 2)
        for wrong in (dict(path=other.path), dict(version=2), dict(tag=changed.tag),
                      dict(start=99), dict(start=101), dict(actor="sdk"), dict(pinned=False)):
            with self.subTest(wrong=wrong), self.assertRaises(AssertionError):
                single([first, dict(last, **wrong)], "worker", obj)
        with self.assertRaises(AssertionError):
            single([first, last, first], "worker", obj)

    def test_source(self):
        with Sandbox() as box, Origin(box) as source:
            path = "/bucket/root/test"
            obj = source.register(path, 12)
            with patch.dict(box.children, {"client": Mock(pid=os.getpid(), poll=Mock(return_value=None))}):
                conn = http.client.HTTPConnection(*source.server_address, timeout=3)
                self.addCleanup(conn.close)

                def fetch(method="GET", interval="bytes=2-5"):
                    conn.request(method, path, headers={"Range": interval, "If-Match": obj.tag})
                    response = conn.getresponse()
                    return response.status, response.read()

                self.assertEqual(fetch(), (206, obj.data[2:6]))
                self.assertEqual(source.events[-1]["actor"], "client")
                self.assertEqual(fetch(interval="bytes=12-")[0], 416)
                source.deny = True
                self.assertEqual(fetch()[0], 403)
                source.deny = False
                source.replace_after_head = path
                self.assertEqual(fetch("HEAD")[0], 206)
                self.assertEqual(fetch()[0], 412)
                conn.close()


if __name__ == "__main__":
    unittest.main()
