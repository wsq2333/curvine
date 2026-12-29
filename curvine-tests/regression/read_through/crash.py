# Copyright 2026 Curvine Contributors
# SPDX-License-Identifier: Apache-2.0

"""Crash one private service process on a confirmed, one-shot async delay."""
import argparse
import http.client
import json
import re
import secrets
import signal
import time

from bootstrap import terminate
from origin import Origin, single
from reads import Acceptance
from restart import report_count, tail
from runner import HOST, Sandbox, check, wait_for

TARGET = "/root/crash"
SIZE = 131101
WINDOW = 45
POINTS = {"worker": "worker.read_through.before_commit",
          "master": "master.read_through.before_published_reply"}


def fetch(port, path, token=None, body=None):
    conn = http.client.HTTPConnection(HOST, port, timeout=1)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    try:
        if body is None:
            conn.request("GET", path, headers=headers)
        else:
            headers["Content-Type"] = "application/json"
            conn.request("PUT", path, json.dumps(body), headers)
        reply = conn.getresponse()
        check(reply.status == 200, f"{path} returned {reply.status}")
        return reply.read().decode()
    finally:
        conn.close()


def gauge(text, name):
    values = re.findall(rf"^(?:\w+_)?{name}(?:\{{[^}}]*\}})?\s+([\d.e+]+)$", text, re.M)
    return int(float(values[0])) if len(values) == 1 else None


def evidence(rule, point, pid, delay=10000):
    check(rule["point"] == point and rule["action"] == {"type": "delay", "duration_ms": delay}
          and rule["trigger"]["max_hits"] == 1, "wrong delay rule")
    counts = (rule["evaluations"], rule["matches"], rule["executions"])
    if counts == (0, 0, 0):
        return None
    check(counts == (1, 1, 1), "ambiguous fault hit")
    context = rule["last_context"]
    check(context["pid"] == pid and context["block_id"] > 0, "wrong target")
    return context["block_id"]


def cut(box, role, proc, start, limit):
    check(box.children.get(role) is proc and proc.poll() is None, "wrong process")
    check(time.monotonic() - start < limit, "missed crash window")
    proc.kill()
    check(proc.wait(timeout=5) == -signal.SIGKILL, "unconfirmed kill")
    elapsed = time.monotonic() - start
    check(elapsed < limit, "late exit")
    box.stop(role)
    return elapsed


class Crash(Acceptance):
    limit = 10

    def start(self, enabled, roles=("master", "worker"), deadline=None):
        if enabled:
            self.box.env["RT_TEST_AUTH"] = self.token
        try:
            return super().start(enabled, roles, deadline)
        finally:
            self.box.env.pop("RT_TEST_AUTH", None)

    def config(self, role, enabled, batch=False):
        path = super().config(role, enabled, batch)
        if role == "master":
            # Bound the fixture's observation interval without changing any
            # sweeper, heartbeat or reservation logic.
            section = f'[master]\nworker_lost_interval = "{WINDOW}s"'
            path.write_text(path.read_text().replace("[master]", section))
        if enabled and role == self.role:
            with path.open("a") as config:
                config.write('\n[fault_injection]\nenabled = true\nauth_token_env = "RT_TEST_AUTH"\n')
        return path

    def fault(self, body=None):
        port = self.ports["metrics" if self.role == "worker" else "web"]
        return json.loads(fetch(port, "/api/v1/debug/faults/rules/crash", self.token, body))

    def snapshot(self, phase):
        # Inventory is independent of namespace visibility and heartbeat lag.
        blocks = {str(p.relative_to(self.box.root)): p.stat().st_size
                  for p in self.box.path("data").rglob("blk_*") if p.is_file()}
        worker = fetch(self.ports["metrics"], "/metrics")
        master = fetch(self.ports["web"], "/metrics")
        self.report(TARGET, phase=phase, at=time.monotonic(), blocks=blocks,
                    worker_used=gauge(worker, "fs_used"), scheduled=gauge(master, "scheduled_bytes"))
        return blocks

    def trigger(self):
        self.fresh(TARGET, SIZE)
        proc = self.box.children[self.role]
        point = POINTS[self.role]
        rule = self.fault({"point": point, "matcher": {"pid": proc.pid},
                           "trigger": {"max_hits": 1},
                           "action": {"type": "delay", "duration_ms": 10000}})
        check(evidence(rule, point, proc.pid) is None, "rule not fresh")
        self.before = self.snapshot("baseline")
        mark = len(self.source.events)
        start = time.monotonic()
        result = self.call("read", TARGET, SIZE, True)
        check(result == ["read", str(SIZE), str(SIZE)], "incomplete foreground proxy")
        block = wait_for(lambda: evidence(self.fault(), point, proc.pid),
                         self.limit - (time.monotonic() - start), "missing fault hit")
        hit = time.monotonic()
        self.check_target(block)
        blocks = self.snapshot("before_kill")
        disk = f"blk_{block}"
        added = [name for name in blocks if name not in self.before]
        check(len(added) == 1 and added[0].endswith("/" + disk)
              and blocks[added[0]] == SIZE, "missing or unexpected closed block")
        self.disk = added[0]
        check(self.box.path(self.disk).read_bytes() == self.expected[TARGET][0].data,
              "wrong closed block contents")
        check(evidence(self.fault(), point, proc.pid) == block, "fault changed")
        gets = single(self.source.events[mark:], "worker", self.expected[TARGET][0])
        elapsed = cut(self.box, self.role, proc, start, self.limit)
        self.report(TARGET, phase="killed", role=self.role, pid=proc.pid, point=point,
                    executions=1, start=start, hit=hit, exit_ms=round(elapsed * 1000, 2),
                    block=block, gets=gets, foreground_bytes=SIZE)
        return block

    def check_target(self, block):
        self.absent(TARGET)

    def recover(self, block):
        log = self.box.path("logs/worker.log")
        offset = log.stat().st_size
        check(self.start(True, ("worker",)) == self.worker, "worker changed")
        wait_for(lambda: report_count(tail(log, offset)), 30, "missing new block report")
        self.absent(TARGET)
        self.snapshot("worker_restarted")
        self.hot(*self.original)
        # The pre-crash master still owns the attempt. Force a separate
        # authorized direct read without allowing another Acquire.
        control = self.ports["control"]
        try:
            self.ports["control"] = self.box.port()
            self.fallback(TARGET, SIZE)
        finally:
            self.ports["control"] = control
        self.settle(block)
        self.snapshot("worker_settled")

        log = self.box.path("logs/master.log")
        offset = log.stat().st_size
        self.box.stop_clean("master")
        check(self.start(True, ("master",)) == self.worker, "registration lost")
        wait_for(lambda: "read-through startup blocked by nonempty staging directory"
                 in tail(log, offset), 15, "BLOCKED: no staging evidence")
        check("read-through disabled:" in tail(log, offset) and not self.listen("control"),
              "staging did not fence new fills")
        self.absent(TARGET)
        self.snapshot("master_restarted")
        self.hot(*self.original)
        self.fallback(TARGET, SIZE)
        self.settle(block)
        self.fresh("/root/after", 32779)
        self.fallback("/root/after", 32779)
        self.absent(TARGET)
        check(not self.listen("control"), "fill service unexpectedly resumed")
        blocks = self.snapshot("settled")
        check(all(blocks.get(k) == n for k, n in self.before.items()), "original disk changed")
        check(all(k in self.before or k == self.disk for k in blocks), "extra disk allocation")
        self.report(TARGET, phase="isolated", block=block, staging_at_restart="nonempty",
                    physical_block_retained=self.disk in blocks)

    def fallback(self, path, size):
        mark = len(self.source.events)
        result, _ = self.observed(path, size)
        check(result == ["read", str(size), "0"], "direct fallback failed")
        gets = single(self.source.events[mark:], "sdk", self.expected[path][0])
        self.report(path, phase="direct", gets=gets, size=size)
        self.absent(path)

    def settle(self, block):
        # Allow a full lost-worker interval and two heartbeat periods.
        end = time.monotonic() + WINDOW + 6
        while time.monotonic() < end:
            self.check_target(block)
            time.sleep(min(2, max(0, end - time.monotonic())))
        self.hot(*self.original)

    def exercise(self, role):
        self.role = role
        self.token = secrets.token_hex(32)
        with self.monitor() as sink:
            self.original = self.bootstrap()
            self.hot(*self.original)
            block = self.trigger()
            self.recover(block)
            check(not sink.attempts, "unexpected Transfer attempt")


def one_commit(log, block):
    commits = re.findall(r"read-through commit received for block (\d+)", log)
    check(commits == [str(block)], "BLOCKED: missing, unrelated or repeated Commit")


class Published(Crash):
    # The control RPC has a 3 s idle timeout even though the delay is 10 s.
    limit = 3

    def trigger(self):
        self.visible = None
        self.log = self.box.path("logs/master.log")
        self.offset = self.log.stat().st_size
        block = super().trigger()
        # Only read the failed process's log segment, before starting a new PID.
        one_commit(tail(self.log, self.offset), block)
        return block

    def check_target(self, block):
        visible = self.visible_complete(TARGET, SIZE)
        check(visible is not None and visible[2] == str(block), "wrong publication")
        if self.visible is None:
            self.visible = visible
            self.report(TARGET, phase="published", visible=visible, journal=self.journal())
        check(visible == self.visible, "published identity changed")

    def recover(self, block):
        worker = self.box.children["worker"]
        check(self.start(True, ("master",)) == self.worker, "worker changed")
        wait_for(lambda: self.call("identity", enabled=True, optional=True), 30,
                 "private registration unavailable")
        self.check_target(block)
        self.snapshot("master_restarted")
        self.hot(TARGET, SIZE, self.visible)
        self.settle(block)
        self.hot(TARGET, SIZE, self.visible)
        blocks = self.snapshot("settled")
        check(blocks == {**self.before, self.disk: SIZE}, "unexpected recovery inventory")
        check(self.box.children["worker"] is worker and worker.poll() is None,
              "surviving worker replaced")
        self.boundary(65539)
        self.check_target(block)
        self.hot(TARGET, SIZE, self.visible)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, terminate)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("server")
    parser.add_argument("probe")
    parser.add_argument("role", choices=POINTS)
    args = parser.parse_args()
    with Sandbox() as box, Origin(box) as origin:
        trial = Published if args.role == "master" else Crash
        trial(box, origin, args.server, args.probe).exercise(args.role)
    print("PASS crash", args.role)
