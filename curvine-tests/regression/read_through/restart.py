# Copyright 2026 Curvine Contributors
# SPDX-License-Identifier: Apache-2.0

"""One isolated restart per invocation. Repeat for master, worker and both."""
import argparse
import re
import signal
import time

from bootstrap import terminate
from origin import Origin, single
from reads import Acceptance
from runner import Sandbox, check, wait_for


def tail(log, offset):
    with log.open("rb") as stream:
        stream.seek(offset)
        return stream.read().decode(errors="replace")


def report_count(text):
    # The isolated fixture has one block and a single report batch. A master
    # restart causes re-registration, not another Worker startup banner.
    found = re.findall(r"full block report, batch=0, blocks=([0-9]+),", text)
    return max(map(int, found), default=0)


def check_recovered(expected, actual):
    check(actual == expected and expected[0] == "complete",
          "original inode, block, length or worker changed")


def refusal(tokens, expired):
    check(len(tokens) == 4 and tokens[0] == "refused" and tokens[3] == "0",
          "missing rejection or unexpected delivery")
    check(tokens[1] in (("claim",) if expired else ("binding", "claim")),
          "no authenticated rejection")
    age = int(tokens[2])
    check(age >= 0 and (age >= 30000) == expired, "BLOCKED: wrong ticket lifetime")
    return tokens[1], age


class Restart(Acceptance):
    def restart(self, mode, original, identity):
        roles = ("master", "worker") if mode == "both" else (mode,)
        logs = {role: self.box.path(f"logs/{role}.log") for role in ("master", "worker")}
        offsets = {role: log.stat().st_size for role, log in logs.items()}
        old = {role: proc.pid for role, proc in self.box.children.items() if role in logs}
        for role in reversed(roles):
            self.box.stop_clean(role)
            check(f"Received SIGTERM, shutting down rt-process-{role} gracefully" in
                  tail(logs[role], offsets[role]), f"missing {role} shutdown evidence")

        deadline = time.monotonic() + 90
        check(self.start(True, roles, deadline) == self.worker, "worker ID changed")
        new = {role: self.box.children[role].pid for role in logs}
        for role in logs:
            check((old[role] != new[role]) == (role in roles), "wrong process restarted")

        def remaining():
            left = deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError("restart deadline")
            return left

        def reported():
            return report_count(tail(logs["worker"], offsets["worker"]))

        # A surviving Worker can resume its heartbeat without sending a new
        # full inventory. Never attribute a previous report to this recovery.
        if "worker" in roles:
            wait_for(reported, remaining(), "BLOCKED: missing fresh nonempty block report")
        current = wait_for(lambda: self.call("identity", enabled=True, optional=True,
                                             timeout=min(12, remaining())),
                           remaining(), "private scope unavailable")
        check(current == identity, "mount changed")
        wait_for(lambda: self.listen("data"), remaining(), "worker data endpoint")
        path, size, expected = original
        # Wait out registration above, then verify the first independent location
        # sample strictly. Never retry a changed identity into a passing result.
        visible = self.visible_complete(path, size, timeout=min(12, remaining()))
        check_recovered(expected, visible)
        # A listening socket and an available snapshot can precede Worker
        # registration. A direct fallback on a readiness key is never a pass.
        canary, _, fresh = self.proxy_canary("restart", deadline)
        remaining()
        self.report(path, phase="restarted", canary=canary, fresh=fresh,
                    mode=mode, before=old, after=new,
                    full_report_blocks=reported() or None, visible=visible, journal=self.journal())

    def replay(self, mode, original, identity, expired):
        path, size = "/root/unclaimed", 32779
        self.fresh(path, size)
        mark = len(self.source.events)
        action = "expiry" if expired else "hold"
        proc = self.box.start("holder", [self.probe, self.config("client", True),
                                        action, path], capture=True)

        def ready():
            check(proc.poll() is None, "grant acquisition failed, see holder.log")
            return self.box.path("grant.ready").exists()

        try:
            wait_for(ready, 8, "no held grant")
            acquired = time.monotonic()
            if not expired:
                self.restart(mode, original, identity)
            self.box.path("grant.resume").touch(exist_ok=False)
            output, _ = proc.communicate(timeout=37 if expired else 31)
            check(proc.returncode == 0, "grant probe failed, see holder.log")
            lines = [line[3:].split() for line in output.decode().splitlines()
                     if line.startswith("RT ")]
            check(len(lines) == 1, "missing or ambiguous grant evidence")
            reason, age = refusal(lines[0], expired)
        finally:
            self.box.stop("holder")

        self.absent(path)
        events = [e for e in self.source.events[mark:] if e["path"] == "/bucket" + path]
        check([(e["method"], e["actor"]) for e in events] == [("HEAD", "holder")],
              "unexpected origin access for held key")
        self.report(path, phase=action, reason=reason, age_ms=age, gets=0, delivered=0)

        # With the original Master a never-claimed ticket may reserve its
        # path until expiry. Verify progress on another key before waiting.
        self.hot(*original)
        self.boundary(65539)
        if mode == "worker" and not expired:
            time.sleep(max(0, acquired + 30 - time.monotonic()))
        self.absent(path)
        mark = len(self.source.events)
        result, _ = self.observed(path, size)
        check(result == ["read", str(size), str(size)], "fresh grant did not proxy")
        single(self.source.events[mark:], "worker", self.expected[path][0])
        self.hot(path, size, self.wait_visible_complete(path, size))

    def exercise(self, mode, hold=False):
        with self.monitor() as sink:
            original = self.bootstrap()
            self.hot(*original)
            identity = self.call("identity", enabled=True)
            path, _, visible = original
            obj = self.expected[path][0]
            self.report(path, phase="baseline", visible=visible, version=obj.version,
                        etag=obj.tag, journal=self.journal())
            if hold or mode == "expiry":
                self.replay(mode, original, identity, mode == "expiry")
            else:
                self.restart(mode, original, identity)
                self.hot(*original)
                self.boundary(65539)
            check(not sink.attempts, "unexpected Transfer attempts")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, terminate)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("server")
    parser.add_argument("probe")
    parser.add_argument("mode", choices=("master", "worker", "both", "expiry"))
    parser.add_argument("--hold", action="store_true", help="hold a real grant across restart")
    args = parser.parse_args()
    with Sandbox() as box, Origin(box) as origin:
        Restart(box, origin, args.server, args.probe).exercise(args.mode, args.hold)
    print("PASS", args.mode, "grant" if args.hold or args.mode == "expiry" else "restart")
