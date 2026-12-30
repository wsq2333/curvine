# Copyright 2026 Curvine Contributors
# SPDX-License-Identifier: Apache-2.0

"""Private loopback regression. No Kubernetes access required."""
import json
import signal
from pathlib import Path
import sys
import time

from bootstrap import terminate
from crash import fetch
from failover import Failover, POINTS, SIZE
from multi_worker import MASTERS, WORKERS
from origin import Origin, single
from runner import Sandbox, check, wait_for
from tune import EXAMPLE, Pending, applied, change, state, healthy_leader, topology, validate


class Tuned(Failover):
    def config(self, role, enabled, batch=False):
        path = super().config(role, enabled, batch)
        if enabled and role in MASTERS + WORKERS:
            text = path.read_text().replace("[read_through_poc]\n",
                f"[read_through_poc]\ntuning_file = {json.dumps(str(self.settings))}\n")
            path.write_text(text)
        return path

    def metrics(self, name):
        return fetch(self.nodes[name]["web"], "/metrics")

    def replace(self, text):
        tmp = self.settings.with_suffix(".new")
        tmp.write_text(text)
        tmp.replace(self.settings)

    def update(self, text):
        self.replace(text)
        wait_for(lambda: all(applied(self.metrics(role), text) for role in MASTERS + WORKERS),
                 6, "incomplete reload")
        print("applied", state(self.metrics("m1"))["revision"], flush=True)

    def direct(self, key):
        self.fresh(key, SIZE)
        mark = len(self.source.events)
        result = self.call("read", key, SIZE, True)
        check(result == ["read", str(SIZE), "0"], f"unexpected proxy {result}")
        single(self.source.events[mark:], "sdk", self.expected[key][0])
        self.absent(key)

    def run(self):
        self.settings = self.box.path("tuning.toml")
        self.boot()
        identity = self.leader()
        pids = {n: self.box.children[n].pid for n in MASTERS + WORKERS}
        self.direct("/root/unconfigured")
        text = EXAMPLE.read_text().replace("local-rt", "rt-process").replace(
            "mount_id = 9", f"mount_id = {self.mount}")
        self.update(text)
        invalid = change(text, ["worker_reads=16"]).replace("grant_ttl_s = 30", "grant_ttl_s = 5")
        self.replace(invalid)
        wait_for(lambda: all(state(self.metrics(n)).get("config_error") == 1
                             for n in pids), 6, "short deadline accepted")
        check(all(state(self.metrics(n))["revision"] == 1 for n in pids), "partial deadline reload")
        text = change(text, ["grant_ttl_s=30"])
        self.update(text)
        self.replace(text.replace("worker_reads = 32", "worker_reads = 0"))
        wait_for(lambda: all(state(self.metrics(n)).get("config_error") == 1
                             for n in pids), 6, "bad update not rejected")
        check(all(state(self.metrics(n))["revision"] == 2 for n in pids), "partial reload")
        self.replace(text.replace("pause_new = false", "pause_new = true"))
        time.sleep(2.4)
        check(all(state(self.metrics(n))["pause_new"] == 0 for n in pids), "same version changed")
        self.update(text)
        delay = 10500
        hits = {w: self.arm(w, POINTS["close"], delay) for w in WORKERS}
        held = {}
        start = time.monotonic()
        for i in range(4):
            path = f"/root/held-{i}"
            self.fresh(path, SIZE)
            mark = len(self.source.events)
            check(self.call("read", path, SIZE, True) == ["read", str(SIZE), str(SIZE)], "bypass")
            calls = self.source.events[mark:]
            actor = next(e["actor"] for e in calls if e["method"] == "GET")
            single(calls, actor, self.expected[path][0])
            check(actor not in held, "worker selection")
            held[actor] = path, wait_for(hits[actor], 3, "no held writer"), calls
        key = "/root/other-lane"
        actor, evidence = self.cold(key, SIZE)
        check(actor in held, "no second writer")
        self.hit(key, SIZE, actor, evidence)
        text = change(text, ["global_writers=1", "worker_writers=1", "worker_reads=1",
                             "fill_mib=1", "queue_frames=1", "pause_new=true"])
        self.update(text)
        self.direct("/root/paused")
        for path, _, _ in held.values():
            self.absent(path)
        check(time.monotonic() - start < delay / 1000, "missed overlap")
        for actor, (path, block, events) in held.items():
            self.worker = self.ids[actor]
            seen = wait_for(lambda: self.visible_complete(path, SIZE), 22, "writer failed to drain")
            check(int(seen[2]) == block, "block substitution")
            self.placement(path, SIZE, actor, seen, events)
            self.hit(path, SIZE, actor, seen)
        wait_for(lambda: all(state(self.metrics(w)).get("worker_active_writers") == 0 and
                             state(self.metrics(w)).get("worker_fill_bytes") == 0 for w in WORKERS),
                 6, "leaked capacity")
        text = change(text, ["pause_new=false", "worker_writers=2", "global_writers=8"])
        self.update(text)
        owner, seen = self.cold("/root/resumed", SIZE)
        self.worker = self.ids[owner]

        # Exercise the actual ordinary RPC sampler without generating load.
        # Change only the trip threshold and issue low-frequency read-only probes.
        def tripped(expected):
            self.unchanged("/root/resumed", SIZE, seen)
            gauges = state(self.metrics(identity[1]))
            if (gauges.get("overloaded") == expected and gauges.get("rpc_sample_valid") == 1
                    and gauges.get("rpc_window_revision") == validate(text)["revision"]
                    and gauges.get("rpc_window_term") == identity[0]):
                return True
            time.sleep(0.35)
            return False

        urls = [f"http://127.0.0.1:{self.nodes[n]['web']}/metrics" for n in MASTERS + WORKERS]
        members = topology(self.config("client", True), text)
        wait_for(lambda: tripped(0), 18, "no initial health window")
        aliases = urls[:3] + [f"{urls[3]}?alias={i}" for i in range(4)]
        try:
            healthy_leader(aliases, text, members)
        except ValueError as error:
            check("duplicate" in str(error), str(error))
        else:
            raise AssertionError("accepted duplicate worker")
        healthy_leader(urls, text, members)
        text = change(text, ["rpc_baseline_us=1", "trip_windows=1", "recover_windows=1"])
        self.update(text)
        try:
            healthy_leader(urls, text, members)
        except Pending:
            pass
        else:
            raise AssertionError("accepted previous revision's RPC window")
        wait_for(lambda: tripped(1), 18, "missing RPC pressure trip")
        try:
            healthy_leader(urls, text, members)
        except ValueError as error:
            check("healthy leader" in str(error), str(error))
        else:
            raise AssertionError("unsafe increase during pressure")
        self.direct("/root/pressure")
        self.hit("/root/resumed", SIZE, owner, seen)
        text = change(text, ["rpc_baseline_us=1000000"])
        self.update(text)
        wait_for(lambda: tripped(0), 18, "missing recovery")
        check(MASTERS[healthy_leader(urls, text, members)[0] - 1] == identity[1], "wrong monitoring endpoint")
        hot = self.cold("/root/recovered", SIZE)
        # An expired writer remains fenced even after a valid new revision.
        hits = {w: self.arm(w, POINTS["disk"], 32000) for w in WORKERS}
        path = "/root/expired"
        self.fresh(path, SIZE)
        mark = len(self.source.events)
        check(self.call("read", path, SIZE, True) == ["read", str(SIZE), str(SIZE)], "bypass")
        actor = next(e["actor"] for e in self.source.events[mark:] if e["method"] == "GET")
        wait_for(hits[actor], 5, "disk fault missed")
        def halted():
            g = state(self.metrics(identity[1]))
            return g.get("fill_halted") == 1 and g.get("fill_halt_reason") == 1
        wait_for(halted, 40, "missing writer safety stop")
        self.update(change(text, ["worker_reads=2"]))
        check(halted(), "reload cleared safety stop")
        self.check_paused(identity, path)
        self.hit("/root/recovered", SIZE, *hot)
        print("peak RSS KiB", {n: int(next(line.split()[1] for line in
              Path(f"/proc/{pid}/status").read_text().splitlines()
              if line.startswith("VmHWM:"))) for n, pid in pids.items()}, flush=True)
        check(self.leader() == identity and not self.sink.attempts, "unexpected failover or Transfer")
        check(all(self.box.children[n].pid == pid and self.box.children[n].poll() is None
                  for n, pid in pids.items()), "restart")
        print("PASS tuning, concurrent publication and drain", flush=True)


class TunedFailover(Tuned):
    """Run the four-writer failover fixture with RPC sampling enabled."""

    def boot(self):
        self.settings = self.box.path("tuning.toml")
        super().boot()
        text = EXAMPLE.read_text().replace("local-rt", "rt-process").replace(
            "mount_id = 9", f"mount_id = {self.mount}")
        self.update(text)

    def check_paused(self, identity, path, key="/root/after-pause"):
        super().check_paused(identity, path, key)
        gauges = state(self.metrics(identity[1]))
        check(gauges.get("fill_halted") == 1 and gauges.get("fill_halt_reason") == 3,
              "new leader did not report failed activation")
        if gauges.get("rpc_sample_valid"):
            check(gauges["rpc_window_term"] == identity[0], "old leader window reused")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, terminate)
    with Sandbox() as box, Origin(box) as source:
        mixed = sys.argv[3:] == ["mixed"]
        t = (TunedFailover if mixed else Tuned)(box, source, *sys.argv[1:3])
        with t.monitor():
            if mixed:
                t.mixed()
                print("PASS tuned mixed failover", flush=True)
            else:
                t.run()
