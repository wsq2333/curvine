# Copyright 2026 Curvine Contributors
# SPDX-License-Identifier: Apache-2.0

"""D4. Loopback only. python3 multi_worker.py CURVINE_SERVER RT_PROBE"""
import json
import os
import re
import secrets
import signal
import socket
import sys
import time
import threading
from concurrent.futures import ThreadPoolExecutor
from collections import Counter

from bootstrap import terminate
from origin import Origin, single
from reads import Acceptance, B, worker_bytes, hot_volume, rejection
from runner import HOST, Sandbox, check, wait_for

MASTERS = ("m1", "m2", "m3")
WORKERS = ("w1", "w2", "w3", "w4")


class Cluster(Acceptance):
    def __init__(self, *args):
        super().__init__(*args)
        # Give concurrently running fixtures disjoint, non-ephemeral ports.
        base = int(os.environ.get("D4_TEST_PORT_BASE", "0"))
        check(not base or 1024 <= base <= 32700, "invalid port range")
        ports = iter(range(base, base + 28)) if base else iter([0] * 28)
        self.nodes = {n: {k: self.box.port(next(ports)) for k in ("rpc", "web", "private", "log")}
                      for n in MASTERS + WORKERS}
        self.ids = {}
        self.token = secrets.token_hex(24)

    def config(self, role, enabled, batch=False):
        template = super().config("client", False, batch).read_text()
        index = self.nodes.get(role, self.nodes["m1"])
        master = index if role in MASTERS else self.nodes["m1"]
        worker = index if role in WORKERS else self.nodes["w1"]
        client, journal, masters, workers = [], [], [], []
        for i, name in enumerate(MASTERS, 1):
            node = self.nodes[name]
            client.append(f'{{hostname="{HOST}",port={node["rpc"]}}}')
            journal.append(f'{{id={i},hostname="{HOST}",port={node["log"]}}}')
            masters.append(f'{{id={i},addr="{HOST}:{node["private"]}"}}')
        for name, wid in self.ids.items():
            node = self.nodes[name]
            workers.append(f'{{id={wid},rpc="{HOST}:{node["rpc"]}",addr="{HOST}:{node["private"]}"}}')
        ports = dict(master=master["rpc"], web=master["web"], journal=master["log"],
                     worker=worker["rpc"], metrics=worker["web"])
        for k, port in ports.items():
            template = template.replace(f"port = {self.ports[k]}\n", f"port = {port}\n")
        template = re.sub(r"journal_addrs = .*", f'journal_addrs = [{",".join(journal)}]', template)
        template = template.replace("[client]", f'[client]\nmaster_addrs = [{",".join(client)}]')
        for k in ("meta", "journal"):
            template = template.replace(f'"{k}"', f'"{role}-{k}"')
        template = template.replace("1GB]data", f"1GB]{role}-data")
        if role != "client":
            template += '\n[master.log]\nlog_dir = "stdout"\n[worker.log]\nlog_dir = "stdout"\n'
        if enabled and role in MASTERS and getattr(self, "ignore_errors", False):
            template = template.replace("[journal]", "[journal]\nignore_reply_error = true")
        if enabled:
            template += f"""
[read_through_poc]
mount_id = {self.mount}
root = "/root"
immutable = true
direct_ufs = true
key_dir = {json.dumps(str(self.box.path(role)))}
[read_through_poc.topology]
cluster = "rt-process"
masters = [{",".join(masters)}]
workers = [{",".join(workers)}]
"""
            if role != "client":
                template += '[fault_injection]\nenabled = true\nauth_token_env = "RT_TEST_AUTH"\n'
        path = self.box.path(f"d4-{role}-{enabled}-{batch}.toml")
        if not path.exists() or path.read_text() != template:
            path.write_text(template)
        return path

    def keys(self, pair, wid, roles):
        secret = os.urandom(32)
        for role in roles:
            key = self.box.path(f"{role}/{wid}/{pair}")
            key.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            self.box.keys.append(key)
            key.write_bytes(secret)
            key.chmod(0o600)

    def launch(self, role, enabled=True):
        kind = "master" if role in MASTERS else "worker"
        self.box.env["RT_TEST_AUTH"] = self.token
        try:
            return self.box.start(role, [self.server, "--service", kind,
                                         "--conf", self.config(role, enabled)])
        finally:
            self.box.env.pop("RT_TEST_AUTH")

    def logs(self, role):
        return self.box.path(role + ".log").read_text(errors="replace")

    def members(self):
        reply = self.call("members", optional=True)
        if not reply or len(reply) != 5:
            return None
        ports = dict(tuple(map(int, x.split(":"))) for x in reply[1:])
        return {w: ports[self.nodes[w]["rpc"]] for w in WORKERS}

    def boot(self, ignore_errors=False):
        for n in MASTERS:
            self.launch(n, False)
        wait_for(lambda: self.call("members", optional=True), 60, "initial election")
        for w in WORKERS:
            self.launch(w, False)
        self.ids = wait_for(self.members, 60, "initial heartbeat")
        print("ids", self.ids, flush=True)
        self.call("mount", "/root", self.source.endpoint.removeprefix("http://"))
        self.call("mount", "/control", self.source.endpoint.removeprefix("http://"))
        identity = self.call("identity")
        self.mount = int(identity[1])
        time.sleep(1)
        for name in WORKERS + MASTERS:
            self.box.stop(name)
        self.keys("client-master", 0, MASTERS + ("client",))
        for name, wid in self.ids.items():
            self.keys("client-worker", wid, ("client", name))
            self.keys("worker-master", wid, MASTERS + (name,))
        self.ignore_errors = ignore_errors
        for name in MASTERS:
            self.launch(name)
        wait_for(lambda: self.call("members", optional=True), 60, "second election")
        for name in WORKERS:
            self.launch(name)
        check(wait_for(self.members, 60, "heartbeat") == self.ids, "worker identity changed")
        check(self.call("identity") == identity, "changed mount identity")
        if ignore_errors:
            wait_for(lambda: all("requires journal.ignore_reply_error=false" in self.logs(m)
                                 for m in MASTERS), 10, "missing configuration rejection")
            for m in MASTERS:
                with socket.socket() as sock:
                    check(sock.connect_ex((HOST, self.nodes[m]["private"])) != 0, "private listener active")
            return
        wait_for(lambda: any("read-through serving" in self.logs(m) for m in MASTERS),
                 20, "missing leader")
        def registered():
            for role, proc in self.box.children.items():
                check(proc.poll() is None, f"{role} exited during startup")
            return any(all(f"D4 registered worker={wid} " in self.logs(m) for wid in self.ids.values())
                       for m in MASTERS)

        wait_for(registered, 20, "private registration")
        print("ready", flush=True)

    def cold(self, path, size):
        self.fresh(path, size)
        mark = len(self.source.events)
        result = self.call("read", path, size, True)
        check(result == ["read", str(size), str(size)], f"not a full proxy read {result}")
        events = self.source.events[mark:]
        actor = next(e["actor"] for e in events if e["method"] == "GET")
        check(actor in self.ids, "non-worker GET")
        single(events, actor, self.expected[path][0])
        self.worker = self.ids[actor]
        seen = self.wait_visible_complete(path, size)
        self.placement(path, size, actor, seen, events)
        return actor, seen

    def placement(self, path, size, actor, seen, events):
        inode, block, wid = seen[1], seen[2], seen[-1]
        check(str(self.ids[actor]) == wid, "mismatched worker")
        receipt = f"D4 receipt worker={wid} block={block}"
        published = f"D4 published worker={wid} block={block}"
        wait_for(lambda: published in self.logs(actor), 6, "writer not released")
        check(receipt in self.logs(actor), "missing receipt")
        copies = [(w, file.stat().st_size) for w in WORKERS
                  for file in self.box.path(w + "-data").rglob("blk_" + block)]
        check(copies == [(actor, size)], f"wrong physical placement {copies}")
        all_logs = "\n".join(self.logs(n) for n in MASTERS)
        ready = re.findall(rf"D4 ready request=(\d+) term=(\d+) worker={wid} inode={inode} block={block}\b", all_logs)
        check(len(ready) == 1, "missing or ambiguous allocation")
        req, term = ready[0]
        check(f"D4 granted request={req} term={term} worker={wid}" in all_logs, "grant mismatch")
        applied = re.findall(rf"D4 applied term={term} op=(\d+) index=(\d+) worker={wid} block={block}\b", all_logs)
        check(len(applied) == 1, "unconfirmed block")
        self.report(path, request=req, term=term, worker=wid, inode=inode, block=block,
                    applied=applied, heads=sum(e["method"] == "HEAD" for e in events))

    def hit(self, path, size, actor, seen, workers=WORKERS):
        self.worker = self.ids[actor]
        self.unchanged(path, size, seen)
        check(actor in workers, "expected worker unavailable")
        before = {w: worker_bytes(self.nodes[w]["web"]) for w in workers}
        self.source.deny = True
        mark = len(self.source.events)
        try:
            result = self.call("read", path, size, True)
        finally:
            self.source.deny = False
        check(result == ["read", str(size), "0"], "false hit")
        check(not any(e["method"] == "GET" for e in self.source.events[mark:]), "hot GET")
        for w, old in before.items():
            new = worker_bytes(self.nodes[w]["web"])
            if w == actor:
                hot_volume(old, new, size)
            else:
                check(new == old, "hot read on another worker")
        self.unchanged(path, size, seen)


    def boundaries(self):
        for size in (0, B + 1):
            path = f"/root/direct-{size}"
            self.fresh(path, size)
            mark = len(self.source.events)
            result, _ = self.observed(path, size, batch=True)
            check(result == ["read", str(size), "0"], "unexpected proxy")
            single(self.source.events[mark:], "sdk", self.expected[path][0])
            self.absent(path)
        for size in (1, B):
            path = f"/root/limit-{size}"
            evidence = self.cold(path, size)
            self.hit(path, size, *evidence)
        for cause in ("denied-get", "changed", "identity"):
            path = f"/root/{cause}"
            self.fresh(path, 65539)
            key = self.box.path("client/0/client-master")
            original = key.read_bytes()
            mark = len(self.source.events)
            try:
                if cause == "changed":
                    self.source.replace_after_head = "/bucket" + path
                elif cause == "denied-get":
                    self.source.deny = True
                else:
                    key.write_bytes(bytes(32))
                result, _ = self.observed(path, 65539)
            finally:
                key.write_bytes(original)
                self.source.deny = False
                self.source.replace_after_head = None
            events = [dict(e, actor="worker" if e["actor"] in WORKERS else e["actor"])
                      for e in self.source.events[mark:]]
            rejection(cause, result, events, self.expected[path][0])
            self.absent(path)
        for action in ("offset", "partial"):
            path = "/root/" + action
            self.fresh(path, B)
            outcome = self.call(action, path, self.expected[path][1], True)
            check(outcome == ["prefix", action], "short read failed")
            time.sleep(0.5)
            self.absent(path)

    def contention(self, shared):
        paths = ["/root/race" if shared else f"/root/parallel-{i}" for i in range(8)]
        size = 524301
        for path in set(paths):
            self.fresh(path, size)
        self.config("client", True)
        mark = len(self.source.events)
        self.source.barrier = threading.Barrier(8)
        try:
            with ThreadPoolExecutor(8) as pool:
                tasks = [pool.submit(self.call, "observe", p, size, True, False, f"racer{i}")
                         for i, p in enumerate(paths)]
                results = [task.result() for task in tasks]
        finally:
            self.source.barrier = None
        events = self.source.events[mark:]
        for idx, result in enumerate(results):
            check(result in (["read", str(size), "0"], ["read", str(size), str(size)]),
                  "corrupt or incomplete foreground read")
            actor = f"racer{idx}"
            if result[-1] == "0":
                single([e for e in events if e["actor"] == actor], actor, self.expected[paths[idx]][0])
        for path in set(paths):
            obj = self.expected[path][0]
            gets = [e for e in events if e["path"] == obj.path and e["actor"] in WORKERS]
            if gets:
                single(gets, gets[0]["actor"], obj)
            if shared:
                check(gets and sum(x[-1] != "0" for x in results) == 1, "duplicate proxy")
                self.worker = self.ids[gets[0]["actor"]]
                seen = self.wait_visible_complete(path, size)
                self.hit(path, size, gets[0]["actor"], seen)
        self.report("contention", shared=shared, results=results)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, terminate)
    with Sandbox() as box, Origin(box) as source:
        t = Cluster(box, source, *sys.argv[1:3])
        with t.monitor() as sink:
            t.boot()
            count = int(sys.argv[3]) if len(sys.argv) == 4 else 40
            cold = {}
            for i in range(count):
                key = f"/root/file-{i}"
                cold[key] = t.cold(key, 131101)
            if count == 40:
                t.boundaries()
                t.contention(True)
                t.contention(False)
            for key, evidence in cold.items():
                t.hit(key, 131101, *evidence)
            totals = Counter(a for a, _ in cold.values())
            if count == 40:
                check(set(totals.values()) == {10} and len(totals) == 4, "unfair rotation")
            check(not sink.attempts, "Transfer attempted")
            if count == 40:
                t.controls()
            print("PASS", totals)
