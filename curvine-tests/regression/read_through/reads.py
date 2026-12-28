# Copyright 2026 Curvine Contributors
# SPDX-License-Identifier: Apache-2.0

"""Linux process acceptance: python3 reads.py /path/to/curvine-server /path/to/rt_probe."""
import http.client
import json
import re
import signal
import socketserver
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from bootstrap import Trial, terminate
from origin import Origin, single
from runner import HOST, Sandbox, check

B = 16 << 20


class Attempt(socketserver.BaseRequestHandler):
    def handle(self):
        # Count first bytes, without accepting jobs or storing any RPC contents.
        self.request.settimeout(2)
        if self.request.recv(1):
            self.server.attempts += 1


def worker_bytes(port):
    conn = http.client.HTTPConnection(HOST, port, timeout=3)
    try:
        conn.request("GET", "/metrics")
        reply = conn.getresponse()
        check(reply.status == 200, "worker metrics unavailable")
        text = reply.read().decode()
        # Match WorkerMetrics::read_bytes, not client/UFS/process counters.
        names = re.findall(r"^# HELP (\w+) worker read total bytes\s*$", text, re.M)
        check(len(names) == 1, f"missing Worker counter: {names}")
        values = re.findall(rf"^{names[0]}(?:\{{.*?\}})?\s+([\d.e+]+)", text, re.M)
        check(len(values) == 1, f"expected a single Worker byte counter, got {values}")
        return int(float(values[0]))
    finally:
        conn.close()


class Acceptance(Trial):
    def report(self, case, **details):
        row = json.dumps(dict(case=case, **details))
        print(row, flush=True)
        with self.box.path("results.jsonl").open("a") as out:
            print(row, file=out)

    def fresh(self, path, size):
        self.register(path, size)
        self.absent(path)

    def absent(self, path):
        check(self.call("stat", path, role="observer") == ["absent"],
              "unexpected visible target " + path)

    def observed(self, path, size, enabled=True, batch=False, positive=False):
        attempts = self.sink.attempts
        response = self.call("observe", path, size, enabled, batch)
        delta = self.sink.attempts - attempts
        check((delta > 0) == positive, f"{path} Transfer attempts {delta}")
        return response, delta

    def hot(self, path, size, expected):
        mark = len(self.source.events)
        before = worker_bytes(self.ports["metrics"])
        self.source.deny = True
        try:
            result, _ = self.observed(path, size, batch=True)
        finally:
            self.source.deny = False
        events = self.source.events[mark:]
        delta = worker_bytes(self.ports["metrics"]) - before
        check(result == ["read", str(size), "0"] and delta >= size, f"false hit {result} {delta}")
        check(not any(e["method"] == "GET" for e in events), "hot read touched source data")
        self.unchanged(path, size, expected)
        self.report(path, phase="hot", worker_bytes=delta, heads=len(events), gets=0)

    def boundary(self, size):
        path = f"/root/size-{size}"
        self.fresh(path, size)
        mark = len(self.source.events)
        eligible = 0 < size <= B
        seen = None
        launch = time.monotonic()
        visible_ms = None
        with ThreadPoolExecutor(1) as pool:
            future = pool.submit(self.observed, path, size, True, size % 2 == 0)
            for _ in range(8):
                if future.done():
                    break
                info = self.visible_complete(path, size)
                if info is not None:
                    check(eligible and (seen is None or seen == info), "unstable visible file")
                    if seen is None:
                        visible_ms = round((time.monotonic() - launch) * 1000)
                    seen = info
                check(not seen or seen == info, "visible file disappeared")
                time.sleep(0.05)
            result, _ = future.result()
        check(result == ["read", str(size), str(size if eligible else 0)], f"cold read {result}")
        if eligible:
            if seen is not None:
                self.unchanged(path, size, seen)
                info = seen
            else:
                info = self.wait_visible_complete(path, size)
            if visible_ms is None:
                visible_ms = round((time.monotonic() - launch) * 1000)
            check(visible_ms <= 45000, "visibility exceeded 45 s")
            check(not seen or seen == info, "replaced target")
        else:
            self.absent(path)
            info = None
        events = self.source.events[mark:]
        n = single(events, "worker" if eligible else "sdk", self.expected[path][0])
        heads = [e["actor"] for e in events if e["method"] == "HEAD"]
        check(heads == (["sdk", "worker"] if eligible else ["sdk"]), f"HEAD {heads}")
        self.report(path, phase="cold", heads=heads, gets=n, size=size, visible=info,
                    observed_complete_by_ms=visible_ms)
        if eligible:
            self.hot(path, size, info)

    def negative(self):
        for cause in ("denied-get", "changed", "identity", "unavailable"):
            path = "/root/" + cause
            size = 32779
            self.fresh(path, size)
            mark = len(self.source.events)
            key = self.box.path("client/client-master")
            original = key.read_bytes()
            control = self.ports["control"]
            try:
                if cause == "denied-get":
                    self.source.deny = True
                elif cause == "changed":
                    self.source.replace_after_head = "/bucket" + path
                elif cause == "identity":
                    key.write_bytes(bytes(32))
                else:
                    self.ports["control"] = self.box.port()
                result, _ = self.observed(path, size)
            finally:
                key.write_bytes(original)
                self.ports["control"] = control
                self.source.deny = False
                self.source.replace_after_head = None
            events = self.source.events[mark:]
            gets = [e for e in events if e["method"] == "GET"]
            if cause == "unavailable":
                check(result == ["read", str(size), "0"], "expected direct bypass")
                single(events, "sdk", self.expected[path][0])
            else:
                check(result == ["rejected"], f"unexpected success {cause}")
                if cause == "denied-get":
                    check(gets and all(e["code"] == 403 for e in gets), "denial not exercised")
                else:
                    check(not gets, "unauthorized or mixed data")
                    if cause == "changed":
                        check([e["version"] for e in events] == [1, 2], "no version transition")
            self.absent(path)
            self.report(path, outcome=result, gets=len(gets))

    def controls(self):
        for batch in (False, True):
            for enabled, root in [(False, "root"), (True, "control")]:
                path = f"/{root}/legacy-{int(batch)}"
                self.fresh(path, 4096)
                response, count = self.observed(path, 4096, enabled, batch, positive=True)
                check(response == ["read", "4096", "0"], "legacy path failed")
                self.absent(path)
                self.report(path, batch=batch, enabled=enabled, attempts=count)

    def back_to_back(self):
        # In a burst the second proxy can deliver all bytes without a writer.
        # Record coverage separately. Never treat an abandoned fill as a hit.
        size = 65539
        first, second = "/root/first", "/root/following"
        self.fresh(first, size)
        self.fresh(second, size)
        attempts = self.sink.attempts
        for path in (first, second):
            mark = len(self.source.events)
            result = self.call("read", path, size, True)
            check(result == ["read", str(size), str(size)], "incomplete proxy")
            single(self.source.events[mark:], "worker", self.expected[path][0])
            if path == first:
                info = self.wait_visible_complete(first, size)
        self.hot(first, size, info)
        snapshot = self.call("stat", second)
        self.report(second, after_first_visible=snapshot)
        if snapshot == ["absent"]:
            # A later miss must be able to fill the skipped file.
            mark = len(self.source.events)
            result, _ = self.observed(second, size)
            single(self.source.events[mark:], "worker", self.expected[second][0])
            check(result == ["read", str(size), str(size)], "next miss did not proxy")
        visible = self.wait_visible_complete(second, size)
        self.hot(second, size, visible)
        check(self.sink.attempts == attempts, "unexpected burst hint")

    def race(self, index):
        path, size = f"/root/race-{index}", 1048601
        self.fresh(path, size)
        mark = len(self.source.events)
        start = self.sink.attempts
        roles = ["racer1", "racer2"]
        # Both clients must observe the miss before either can request a ticket.
        self.source.barrier = threading.Barrier(2)
        for batch in (True, False):
            self.config("client", True, batch)
        try:
            with ThreadPoolExecutor(2) as pool:
                tasks = [pool.submit(self.call, "observe", path, size, True, bool(i), role)
                         for i, role in enumerate(roles)]
                results = [task.result() for task in tasks]
        finally:
            self.source.barrier = None
        check(self.sink.attempts == start, "racing hint")
        check(sorted(results) == [["read", str(size), "0"], ["read", str(size), str(size)]],
              f"expected one proxy and one bypass {results}")
        visible = self.wait_visible_complete(path, size)
        events = self.source.events[mark:]
        actors = ("worker", roles[results.index(["read", str(size), "0"])])
        check(all(e["actor"] in actors for e in events if e["method"] == "GET"), "unexpected reader")
        for actor in actors:
            single([e for e in events if e["actor"] == actor], actor, self.expected[path][0])
        check(sum(e["end"] - e["start"] for e in events if e["method"] == "GET") == size * 2,
              "extra fill traffic")
        self.unchanged(path, size, visible)
        self.report(path, visible=visible, stable_samples=True, proxy_bytes=size,
                    direct_bytes=size, confirmations=None, writer_released=None, recovered=None)

    def run(self, index=None):
        with socketserver.TCPServer((HOST, self.ports["transfer"]), Attempt) as sink:
            self.sink = sink
            sink.attempts = 0
            thread = threading.Thread(target=sink.serve_forever)
            thread.start()
            try:
                # Visibility can precede the canary writer's final Status.
                # Validate a fresh hit and finish the hint observation window
                # before testing an otherwise idle writer. Test bursts separately.
                self.hot(*self.bootstrap())
                check(not sink.attempts, "unexpected startup Transfer RPC")
                if index is not None:
                    self.race(index)
                    return
                for size in (0, 1, B - 1, B, B + 1):
                    self.boundary(size)
                self.negative()
                self.controls()
                self.back_to_back()
            finally:
                sink.shutdown()
                thread.join()


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, terminate)
    for case in (None, *range(5)):
        with Sandbox() as scratch, Origin(scratch) as origin:
            Acceptance(scratch, origin, *sys.argv[1:]).run(case)
    print("PASS: boundaries, hot reads, failures, controls and five independent races")
