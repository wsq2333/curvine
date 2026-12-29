# Copyright 2026 Curvine Contributors
# SPDX-License-Identifier: Apache-2.0

"""One fresh 3M/4W cluster per leader failure. Kill only the owned child on confirmed hit."""
import json
import re
import signal
import select
import socket
import socketserver
import threading
from contextlib import ExitStack
import sys
import time
from concurrent.futures import ThreadPoolExecutor

from bootstrap import terminate
from crash import cut as kill_at_fault, evidence, fetch
from multi_worker import Cluster, MASTERS, WORKERS
from origin import Origin, single
from runner import HOST, Sandbox, check, wait_for

POINTS = {"grant": "master.read_through.after_grant",
          "apply": "master.read_through.before_add_apply",
          "ready": "master.read_through.after_add",
          "disk": "worker.read_through.disk_open",
          "close": "worker.read_through.before_commit",
          "seal": "master.read_through.after_seal",
          "published": "master.read_through.before_published_reply"}
SIZE = 131101


class Link(socketserver.BaseRequestHandler):
    """Bidirectional loopback relay for private fixture connections."""
    def handle(self):
        blocked = self.server.blocked
        if blocked.is_set():
            return
        try:
            with socket.create_connection((HOST, self.server.target), timeout=1) as peer:
                dest = {self.request: peer, peer: self.request}
                while not blocked.is_set():
                    readable, _, _ = select.select(list(dest), [], [], 0.05)
                    for src in readable:
                        chunk = src.recv(65536)
                        if not chunk or blocked.is_set():
                            return
                        dest[src].sendall(chunk)
        except OSError:
            return


class Failover(Cluster):
    links = None
    discovery = None

    def config(self, role, enabled, batch=False):
        path = super().config(role, enabled, batch)
        if role in MASTERS and self.links:
            text = path.read_text()
            for (src, dst), link in self.links.items():
                if src == role:
                    text = text.replace(f'port={self.nodes[dst]["log"]}}}',
                                        f'port={link.server_address[1]}}}')
            path.write_text(text)
        if role in WORKERS and enabled and self.discovery:
            text = path.read_text()
            for name, link in self.discovery.items():
                text = text.replace(f'{HOST}:{self.nodes[name]["private"]}"',
                                    f'{HOST}:{link.server_address[1]}"')
            path.write_text(text)
        return path

    def partition(self, stack):
        self.links = {}
        for src in MASTERS:
            for dst in MASTERS:
                if src == dst:
                    continue
                link = stack.enter_context(socketserver.ThreadingTCPServer((HOST, 0), Link))
                link.daemon_threads = True
                link.target = self.nodes[dst]["log"]
                link.blocked = threading.Event()
                self.links[src, dst] = link
                threading.Thread(target=link.serve_forever, args=(0.1,), daemon=True).start()
                stack.callback(link.shutdown)
        self.boot()
        original = self.leader()[1]
        for i in range(8):
            term, old = self.leader()
            for edge, link in self.links.items():
                if old in edge:
                    link.blocked.set()
            wait_for(lambda: self.leader()[0] > term, 30, "no majority election")
            newterm, new = self.leader()
            check(new != old, "isolated node elected")
            wait_for(lambda: f"read-through serving term={newterm}" in self.logs(new),
                     12, "standby did not activate")
            for link in self.links.values():
                link.blocked.clear()
            wait_for(lambda: self.members() == self.ids, 15, "membership after healing")
            wait_for(lambda: all(f"D4 registered worker={wid} term={newterm}" in self.logs(new)
                                 for wid in self.ids.values()), 14, "missing new registrations")
            key = f"/root/reentry-{i}"
            evidence = self.cold(key, SIZE)
            self.hit(key, SIZE, *evidence)
            self.report("partition", old=old, new=new, term=term, newterm=newterm)
            if original == new:
                check(not self.sink.attempts, "Transfer attempted")
                return
            time.sleep(2)
        raise AssertionError("BLOCKED: original peer never re-elected")

    def leader(self):
        terms = [(int(term), name) for name in MASTERS if name in self.box.children
                 for term in re.findall(r"became leader at term (\d+)", self.logs(name))]
        return max(terms, default=(0, ""))

    def arm(self, node, point, delay=10000, rule_id="crash"):
        pid = self.box.children[node].pid

        def rule(body=None):
            return json.loads(fetch(self.nodes[node]["web"], f"/api/v1/debug/faults/rules/{rule_id}",
                                    self.token, body))

        setup = {"point": point, "matcher": {"pid": pid}, "trigger": {"max_hits": 1},
                 "action": {"type": "delay", "duration_ms": delay}}
        check(evidence(rule(setup), point, pid, delay) is None, "stale fault")
        return lambda: evidence(rule(), point, pid, delay)

    def reconnect(self, stack):
        self.discovery = {}

        class Interrupt(Link):
            def handle(self):
                if self.server.once:
                    self.server.once = False
                    self.server.hit.set()
                    return
                if self.server.blocked.is_set():
                    self.request.settimeout(2)
                    if self.request.recv(37):
                        self.request.sendall(bytes(8))
                        self.server.hit.set()
                    return
                super().handle()

        for name in MASTERS:
            link = stack.enter_context(socketserver.ThreadingTCPServer((HOST, 0), Interrupt))
            link.target = self.nodes[name]["private"]
            link.daemon_threads = True
            link.once = True
            link.blocked = threading.Event()
            link.hit = threading.Event()
            self.discovery[name] = link
            threading.Thread(target=link.serve_forever, args=(0.1,), daemon=True).start()
            stack.callback(link.shutdown)
        self.boot()
        identity = self.leader()
        check(all(link.hit.is_set() for link in self.discovery.values()), "startup fault missed")
        for link in self.discovery.values():
            link.hit.clear()
            link.blocked.set()
        wait_for(lambda: all(link.hit.is_set() for link in self.discovery.values()),
                 10, "no interrupted refresh")
        start = time.monotonic()
        old = len(self.logs(identity[1]))
        for link in self.discovery.values():
            link.blocked.clear()
        wait_for(lambda: all(f"D4 registered worker={wid} " in self.logs(identity[1])[old:]
                             for wid in self.ids.values()), 15, "registration did not recover")
        self.report("registration", seconds=time.monotonic() - start)
        for n in range(4):
            path = f"/root/reconnect-{n}"
            self.hit(path, SIZE, *self.cold(path, SIZE))
        check(self.leader() == identity and not self.sink.attempts, "unexpected failover")

    def journal_pause(self):
        self.boot()
        identity = self.leader()
        hit = self.arm(identity[1], POINTS["apply"], 45000)
        path = "/root/slow-apply"
        self.fresh(path, SIZE)
        check(self.call("read", path, SIZE, True) == ["read", str(SIZE), str(SIZE)],
              "foreground stalled")
        block = wait_for(hit, 5, "no pending allocation")
        wait_for(lambda: "read-through paused: journal deadline" in self.logs(identity[1]),
                 37, "fill not paused")
        self.check_paused(identity, path)
        self.report("journal-pause", block=block)

    def session_pause(self):
        self.boot()
        identity = self.leader()
        actor = min(self.ids, key=self.ids.get)
        hit = self.arm(actor, POINTS["disk"], 32000)
        path = "/root/expired-writer"
        self.fresh(path, SIZE)
        check(self.call("read", path, SIZE, True) == ["read", str(SIZE), str(SIZE)],
              "foreground stalled")
        block = wait_for(hit, 5, "disk fault missed")
        reason = "read-through paused: writable grant without writer exit proof"
        wait_for(lambda: reason in self.logs(identity[1]), 40, "missing writer deadline pause")
        self.box.stop(actor)
        self.launch(actor)
        self.check_paused(identity, path)
        self.report("session-pause", block=block)

    def parallel(self, crash=False):
        self.boot()
        identity = self.leader()
        delay = 18000 if crash else 7000
        hits = {w: self.arm(w, POINTS["disk"], delay) for w in WORKERS}
        paths = [f"/root/overlap-{i}" for i in range(4)]
        for path in paths:
            self.fresh(path, SIZE)
        self.config("client", True)
        mark = len(self.source.events)
        start = time.monotonic()
        # Stagger admission: simultaneous Acquire may legitimately bypass
        # on try_lock contention. Each prior disk writer must still be open.
        blocks = {}
        opened = {}
        for i, path in enumerate(paths):
            result = self.call("read", path, SIZE, True, False, f"racer{i}")
            check(result == ["read", str(SIZE), str(SIZE)], "stalled foreground or bypass")
            actor = next(e["actor"] for e in self.source.events[mark:]
                         if e["path"] == self.expected[path][0].path and e["method"] == "GET")
            check(actor in hits and actor not in blocks, "wrong writer")
            blocks[actor] = wait_for(hits[actor], 3, "no open block on " + actor)
            opened[actor] = time.monotonic() - start
        check(len(set(blocks.values())) == 4, "shared block identity")
        foreground = time.monotonic() - start
        events = self.source.events[mark:]
        actors = {}
        for path in paths:
            self.absent(path)
            obj = self.expected[path][0]
            calls = [e for e in events if e["path"] == obj.path]
            actor = next(e["actor"] for e in calls if e["method"] == "GET")
            single(calls, actor, obj)
            actors[path] = actor
        check(set(actors.values()) == set(WORKERS), "not four distinct writers")
        # Even the earliest possible hit cannot have returned from disk_open.
        overlap = delay / 1000 - (time.monotonic() - start)
        check(overlap > 0 and all(self.box.children[w].poll() is None for w in WORKERS),
              "no proven four-way overlap")
        self.report("disk-open", observed=opened, blocks=blocks, actors=actors,
                    foreground=foreground, minimum_overlap=overlap)
        if crash:
            actor = WORKERS[0]
            proc = self.box.children[actor]
            proc.kill()
            check(proc.wait(4) == -signal.SIGKILL, "writer kill not confirmed")
            self.box.stop(actor)
            self.launch(actor)
            reason = "read-through paused: writable grant without writer exit proof"
            wait_for(lambda: reason in self.logs(identity[1]), 14, "unproven exit not fenced")
            check(time.monotonic() - start < delay / 1000, "late pause")
            self.check_paused(identity, paths[0])
            time.sleep(max(0, delay / 1000 + max(opened.values()) + 3 - (time.monotonic() - start)))
            for path in paths:
                self.absent(path)
            self.check_paused(identity, paths[1])
            check("D4 rename applied" not in self.logs(identity[1]), "publication during pause")
            self.report("crashed-writer", worker=actor, block=blocks[actor])
        else:
            for path, actor in actors.items():
                self.worker = self.ids[actor]
                seen = self.wait_visible_complete(path, SIZE)
                check(int(seen[2]) == blocks[actor], "published a different block")
                self.placement(path, SIZE, actor, seen, [e for e in events if e["path"] == self.expected[path][0].path])
                self.hit(path, SIZE, actor, seen)
                self.report("verified-hot", worker=actor, block=blocks[actor],
                            elapsed=time.monotonic() - start)
        check(self.leader() == identity and not self.sink.attempts, "election or Transfer attempt")

    def mixed(self):
        """R36: published, sealed, disk-open and awaiting AddBlock in one term."""
        self.boot()
        term, old = self.leader()
        proc = self.box.children[old]
        hot, sealed, writing, pending = ["/root/mixed-" + k for k in "abcd"]
        a, seen = self.cold(hot, SIZE)
        self.hit(hot, SIZE, a, seen)
        order = sorted(self.ids, key=self.ids.get)
        pos = order.index(a)
        b, c, d = order[pos + 1:] + order[:pos]
        for path in (sealed, writing, pending):
            self.fresh(path, SIZE)

        def reservations(node):
            # Sampled gauges are diagnostic only. A missing series is not a refund.
            text = fetch(self.nodes[node]["web"], "/metrics")
            rows = re.findall(r'^(\w*scheduled_bytes)\{worker_addr="([^"]+)"\}\s+([\d.e+]+)$',
                              text, re.M)
            values = {addr: int(float(value)) for _, addr, value in rows}
            return {w: values.get(f'{HOST}:{self.nodes[w]["rpc"]}') for w in WORKERS}

        before = reservations(old)

        def proxy(path, actor, hit):
            mark = len(self.source.events)
            result = self.call("read", path, SIZE, True)
            check(result == ["read", str(SIZE), str(SIZE)], "not a full proxy read")
            single(self.source.events[mark:], actor, self.expected[path][0])
            return wait_for(hit, 3, "missed fault for " + path)

        # Sealing holds the control lock. Keep B on its Worker until both
        # C and D have been admitted. Only D can hit the new apply rule.
        hold, window = 5, 16
        close = self.arm(b, POINTS["close"], hold * 1000)
        disk = self.arm(c, POINTS["disk"], window * 1000)
        seal = self.arm(old, POINTS["seal"], window * 1000, "mixed-seal")
        start = time.monotonic()
        bb = proxy(sealed, b, close)
        bc = proxy(writing, c, disk)
        add = self.arm(old, POINTS["apply"], window * 1000)
        bd = proxy(pending, d, add)
        check(time.monotonic() - start < hold, "B may have committed before D")
        check(wait_for(seal, hold + 2, "seal missed") == bb, "wrong sealed block")
        blocks = {a: int(seen[2]), b: bb, c: bc, d: bd}
        check(len(set(blocks.values())) == 4, "shared block")
        check(self.leader() == (term, old), "leader changed before cut")
        log = self.logs(old)
        for actor, block in blocks.items():
            wid = self.ids[actor]
            check(len(re.findall(rf"D4 granted request=\d+ term={term} worker={wid}\b", log)) == 1,
                  "unexpected grant for " + actor)
            expected = [] if actor == d else [str(block)]
            for stage in ("applied", "ready"):
                pattern = rf"D4 {stage} .*?term={term} .*?worker={wid} .*?block=(\d+)"
                check(re.findall(pattern, log) == expected, f"wrong {stage} for {actor}")
        check(log.count("D4 rename applied") == 1, "unexpected rename before cut")
        elapsed = kill_at_fault(self.box, old, proc, start, window)
        self.report("mixed-cut", term=term, old=old, workers=[a, b, c, d], blocks=blocks,
                    seconds=elapsed, scheduled_before=before)

        wait_for(lambda: self.leader()[0] > term, 25, "no election")
        identity = self.leader()
        newterm, new = identity
        pause = f"read-through paused: unverified mount or unresolved staging term={newterm}"
        wait_for(lambda: pause in self.logs(new), 12, "dirty takeover not paused")
        check("startup blocked by nonempty staging directory" in self.logs(new), "wrong pause cause")
        check(wait_for(self.members, 15, "heartbeat missing") == self.ids, "membership changed")

        def verify(key):
            self.check_paused(identity, sealed, key)
            self.absent(writing)
            self.absent(pending)
            self.hit(hot, SIZE, a, seen)
            check(not self.sink.attempts, "Transfer attempted")

        verify("/root/after-election")
        cursor = len(self.logs(old))
        self.launch(old)
        wait_for(lambda: f"became follower at term {newterm}," in self.logs(old)[cursor:],
                 12, "old master did not rejoin as follower")
        receipt = f"D4 receipt worker={self.ids[c]} block={bc}"
        wait_for(lambda: receipt in self.logs(c), window + 3, "C never finished local write")
        # Include late retries through the original 30s grant lifetime.
        time.sleep(max(0, start + hold + 31 - time.monotonic()))
        verify("/root/after-restart")
        check(all(self.box.children[n].poll() is None for n in MASTERS + WORKERS), "child exited")
        logs = "\n".join(self.logs(m) for m in MASTERS)
        check(logs.count("D4 granted") == 4 and logs.count("D4 ready") == 3, "unexpected grant or ready")
        check(logs.count("D4 rename applied") == 1, "unexpected rename")
        for actor in (b, c, d):
            check("D4 published" not in self.logs(actor), "old writer published")
        copies = {}
        for actor, block in blocks.items():
            found = [(w, p.stat().st_size) for w in WORKERS
                     for p in self.box.path(w + "-data").rglob(f"blk_{block}")]
            # Unpublished local files may remain for reconciliation.
            if found:
                check(actor != d and found == [(actor, SIZE)], "wrong replica or duplicate")
            copies[actor] = found
        check(copies[a], "lost published block")
        self.report("mixed-recovered", new=new, term=newterm, hot=seen, paused=True,
                    copies=copies, scheduled_after=reservations(new))

    def check_paused(self, identity, path, key="/root/after-pause"):
        self.fresh(key, SIZE)
        marker = len(self.logs(identity[1]))
        mark = len(self.source.events)
        check(self.call("read", key, SIZE, True) == ["read", str(SIZE), "0"],
              "paused read failed")
        single(self.source.events[mark:], "sdk", self.expected[key][0])
        check(self.leader() == identity, "unexpected election")
        check("D4 granted" not in self.logs(identity[1])[marker:], "grant during pause")
        check(not self.sink.attempts, "Transfer attempted")
        self.absent(key)
        self.absent(path)

    def lost_writer(self):
        self.boot()
        leader = self.leader()
        actor = min(self.ids, key=self.ids.get)
        hit = self.arm(actor, "worker.read_through.before_status")
        path = "/root/no-status"
        self.fresh(path, SIZE)
        mark = len(self.source.events)
        check(self.call("read", path, SIZE, True) == ["read", str(SIZE), str(SIZE)],
              "foreground stalled")
        block = wait_for(hit, 6, "Commit not completed")
        single(self.source.events[mark:], actor, self.expected[path][0])
        self.worker = self.ids[actor]
        self.wait_visible_complete(path, SIZE)
        wait_for(lambda: "D4 rename applied term=" in self.logs(leader[1]), 3, "not applied")
        proc = self.box.children[actor]
        proc.kill()
        check(proc.wait(4) == -signal.SIGKILL, "worker kill not confirmed")
        self.box.stop(actor)
        started = time.monotonic()
        retired = f"D4 retired worker={self.worker} block={block} outcome=RtPublished"
        wait_for(lambda: retired in self.logs(leader[1]), 6, "writer leaked")
        check(self.logs(leader[1]).count(retired) == 1, "duplicate retirement")
        healthy = [w for w in WORKERS if w != actor]
        wait_for(lambda: self.recovered(started, healthy), 15, "new key not cached")
        check(time.monotonic() - started <= 15, "slow recovery")
        check(not self.sink.attempts, "Transfer attempted")
        check(self.worker != self.ids[actor] and self.leader() == leader, "unexpected handoff")
        self.report("lost-writer", block=block, seconds=time.monotonic() - started)

    def scenario(self, cut):
        self.boot()
        term, old = self.leader()
        check(term > 0 and f"read-through serving term={term}" in self.logs(old), "wrong leader")
        target = min(self.ids, key=self.ids.get) if cut in ("disk", "close") else old
        check_hit = self.arm(target, POINTS[cut])
        path = "/root/fault"
        self.fresh(path, SIZE)
        mark = len(self.source.events)
        with ThreadPoolExecutor(1) as pool:
            start = time.monotonic()
            read = pool.submit(self.call, "read", path, SIZE, True)
            block = wait_for(check_hit, 6, "fault not reached")
            if cut != "grant":
                result = read.result(timeout=2)
                check(result == ["read", str(SIZE), str(SIZE)], "foreground stalled")
            proc = self.box.children[old]
            check(proc.poll() is None and time.monotonic() - start < 9, "fault window missed")
            proc.kill()
            check(proc.wait(4) == -signal.SIGKILL, "leader kill not confirmed")
            self.box.stop(old)
            result = read.result(timeout=6)
            actor = "sdk" if cut == "grant" else min(self.ids, key=self.ids.get)
            single(self.source.events[mark:], actor, self.expected[path][0])
        wait_for(lambda: self.leader()[0] > term, 25, "no election")
        newterm, new = self.leader()
        dirty = cut not in ("grant", "published")
        signal_text = "read-through paused:" if dirty else f"read-through serving term={newterm}"
        wait_for(lambda: signal_text in self.logs(new), 12, "unexpected admission state")
        check(wait_for(self.members, 15, "heartbeat missing") == self.ids, "membership changed")
        start = time.monotonic()
        if cut == "published":
            self.worker = self.ids[actor]
            seen = self.wait_visible_complete(path, SIZE)
            check(int(seen[2]) == block, "new block on takeover")
            self.hit(path, SIZE, actor, seen)
        else:
            self.absent(path)
        if dirty:
            key = "/root/paused"
            self.fresh(key, SIZE)
            mark = len(self.source.events)
            result = self.call("read", key, SIZE, True)
            check(result == ["read", str(SIZE), "0"], "dirty mount accepted write")
            single(self.source.events[mark:], "sdk", self.expected[key][0])
            self.absent(key)
        else:
            # Do not reuse a bypassed target as proof of a successful new fill.
            wait_for(lambda: self.recovered(start), 15, "new fill failed")
        elapsed = time.monotonic() - start
        check(dirty or elapsed < 15, "slow clean recovery")
        cursor = len(self.logs(old))
        self.launch(old)
        wait_for(lambda: "start master actor" in self.logs(old)[cursor:].lower()
                 or "master_actor.rs" in self.logs(old)[cursor:], 12, "old master restart")
        time.sleep(max(3, 12 - (time.monotonic() - start)))
        check(self.box.children[old].poll() is None, "old master exited")
        if cut == "published":
            self.worker = self.ids[actor]
            self.unchanged(path, SIZE, seen)
        else:
            self.absent(path)
        check(not self.sink.attempts, "Transfer attempted")
        self.report(cut, old=old, new=new, term=term, newterm=newterm, fault_id=block,
                    paused=dirty, seconds=round(elapsed, 3))

    def recovered(self, start, workers=WORKERS):
        path = f"/root/recover-{time.monotonic_ns()}"
        self.fresh(path, SIZE)
        mark = len(self.source.events)
        res = self.call("read", path, SIZE, True)
        if res == ["read", str(SIZE), "0"]:
            single(self.source.events[mark:], "sdk", self.expected[path][0])
            self.absent(path)
            time.sleep(0.25)
            return False
        check(res == ["read", str(SIZE), str(SIZE)], "partial read")
        actor = next(e["actor"] for e in self.source.events[mark:] if e["method"] == "GET")
        single(self.source.events[mark:], actor, self.expected[path][0])
        self.worker = self.ids[actor]
        # A previous writer may still own its local permit after losing a reply.
        # Count this as a missed fill. Only a verified new publication is recovery.
        limit = min(time.monotonic() + 1, start + 15)
        seen = self.visible_complete(path, SIZE)
        while not seen and time.monotonic() < limit:
            time.sleep(0.1)
            seen = self.visible_complete(path, SIZE)
        if not seen:
            self.report("missed-fill", actor=actor)
            return False
        self.hit(path, SIZE, actor, seen, workers)
        return True


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, terminate)
    with Sandbox() as box, Origin(box) as source:
        t = Failover(box, source, *sys.argv[1:3])
        with t.monitor():
            if sys.argv[3] in ("parallel", "exit"):
                t.parallel(sys.argv[3] == "exit")
            elif sys.argv[3] == "mixed":
                t.mixed()
            elif sys.argv[3] == "session":
                t.session_pause()
            elif sys.argv[3] == "pause":
                t.journal_pause()
            elif sys.argv[3] == "ignore":
                t.boot(ignore_errors=True)
            elif sys.argv[3] == "reconnect":
                with ExitStack() as links:
                    t.reconnect(links)
            elif sys.argv[3] == "lost-writer":
                t.lost_writer()
            elif sys.argv[3] == "partition":
                with ExitStack() as links:
                    t.partition(links)
            else:
                t.scenario(sys.argv[3])
            print("PASS", sys.argv[3], flush=True)
