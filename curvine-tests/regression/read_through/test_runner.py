# Copyright 2026 Curvine Contributors
# SPDX-License-Identifier: Apache-2.0

import http.client
import os
import sys
import unittest
from unittest.mock import Mock, patch

from origin import Origin, payload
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

    def test_source(self):
        with Sandbox() as box, Origin(box) as source:
            path = "/bucket/root/test"
            source.objects[path] = 12
            with patch.dict(box.children, {"client": Mock(pid=os.getpid(), poll=Mock(return_value=None))}):
                conn = http.client.HTTPConnection(*source.server_address, timeout=3)
                self.addCleanup(conn.close)

                def fetch(method="GET", interval="bytes=2-5"):
                    conn.request(method, path, headers={"Range": interval, "If-Match": '"v1"'})
                    response = conn.getresponse()
                    return response.status, response.read()

                self.assertEqual(fetch(), (206, payload(12)[2:6]))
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
