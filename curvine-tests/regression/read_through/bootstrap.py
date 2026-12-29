# Copyright 2026 Curvine Contributors
# SPDX-License-Identifier: Apache-2.0

"""Run on Linux: python3 bootstrap.py /path/to/curvine-server /path/to/rt_probe."""
import hashlib
import http.client
import json
import os
import signal
import socket
import sys
import time
from pathlib import Path

from origin import Origin, single
from runner import HOST, Sandbox, check, wait_for


def terminate(*_):
    raise SystemExit(143)


class Trial:
    def __init__(self, box, source, server, probe):
        self.expected = {}
        self.box, self.source = box, source
        self.server, self.probe = Path(server).resolve(), Path(probe).resolve()
        print("scratch", box.root, flush=True)
        print("preflight", box.preflight())
        for binary in (self.server, self.probe):
            with binary.open("rb") as stream:
                print(binary.name, hashlib.file_digest(stream, "sha256").hexdigest())
        self.ports = {name: box.port() for name in
                      ("master", "web", "worker", "metrics", "journal", "control", "data", "transfer")}
        box.env.update(ORPC_BIND_HOSTNAME=HOST, RUST_MIN_STACK=str(8 << 20))
        for pair in ("client-master", "client-worker", "worker-master"):
            for role in pair.split("-"):
                key = box.path(role + "/" + pair)
                key.parent.mkdir(mode=0o700, exist_ok=True)
                box.keys.append(key)
            secret = os.urandom(32)
            for key in box.keys[-2:]:
                key.write_bytes(secret)
                key.chmod(0o600)
        self.worker = self.mount = None

    def config(self, role, enabled, batch=False):
        p = self.ports
        conf = f"""
format_master = false
format_worker = false
cluster_id = "rt-process"
[master]
hostname = "{HOST}"
rpc_port = {p['master']}
web_port = {p['web']}
meta_dir = "meta"
io_threads = 2
worker_threads = 4
actor_threads = 2
executor_threads = 2
[journal]
hostname = "{HOST}"
rpc_port = {p['journal']}
journal_addrs = [{{id=1,hostname="{HOST}",port={p['journal']}}}]
journal_dir = "journal"
io_threads = 2
worker_threads = 2
[worker]
hostname = "{HOST}"
rpc_port = {p['worker']}
web_port = {p['metrics']}
data_dir = ["[SSD:1GB]data"]
dir_reserved = "0"
io_threads = 2
worker_threads = 4
transfer_io_threads = 2
executor_threads = 2
scheduler_threads = 2
[client]
hostname = "{HOST}"
enable_unified_fs = true
enable_rust_read_ufs = true
read_parallel = 1
short_circuit = false
io_threads = 2
worker_threads = 2
conn_retry_max_duration_ms = 500
rpc_retry_max_duration_ms = 1000
rpc_timeout_ms = 2000
[transfer]
mode = "standalone"
endpoints = ["{HOST}:{p['transfer']}"]
enable_batch_load = {str(batch).lower()}
"""
        if enabled:
            conf += f"""
[read_through_poc]
mount_id = {self.mount}
root = "/root"
immutable = true
direct_ufs = true
worker_id = {self.worker}
master_addr = "{HOST}:{p['control']}"
worker_addr = "{HOST}:{p['data']}"
key_dir = {json.dumps(str(self.box.path(role)))}
"""
        path = self.box.path(f"{role}-{int(enabled)}-{int(batch)}.toml")
        if not path.exists() or path.read_text() != conf:
            path.write_text(conf)
        return path

    def register(self, path, size):
        obj = self.source.register("/bucket" + path, size)
        expected = self.box.path("expected-" + obj.tag.strip('"'))
        expected.write_bytes(obj.data)
        expected.chmod(0o400)
        self.expected[path] = obj, expected

    def call(self, action, path="/root", arg="", enabled=False, batch=False,
             role="sdk", optional=False, timeout=12):
        conf = self.config("client", enabled, batch)
        args = [self.probe, conf, action, path, str(arg)]
        if action in ("read", "observe"):
            args.append(self.expected[path][1])
        proc = self.box.start(role, args, capture=True)
        try:
            output, _ = proc.communicate(timeout=timeout)
            if optional and proc.returncode:
                return None
            check(proc.returncode == 0, f"{action} exited {proc.returncode}, see {role}.log")
            lines = [line[3:].split() for line in output.decode().splitlines() if line.startswith("RT ")]
            check(len(lines) == 1, "missing or ambiguous probe evidence")
            return lines[0]
        finally:
            self.box.stop(role)

    def listen(self, name):
        with socket.socket() as sock:
            sock.settimeout(0.2)
            return sock.connect_ex((HOST, self.ports[name])) == 0

    def start(self, enabled, roles=("master", "worker"), deadline=None):
        if deadline is None:
            deadline = time.monotonic() + 90
        for role in roles:
            proc = self.box.start(role, [self.server, "--service", role,
                                         "--conf", self.config(role, enabled)])

            def ready():
                check(proc.poll() is None, f"{role} exited")
                return self.listen(role)

            wait_for(ready, deadline - time.monotonic(), f"{role} not listening")
        online = wait_for(lambda: self.call("online", optional=True,
                                            timeout=min(12, deadline - time.monotonic())),
                          deadline - time.monotonic(), "registration")
        return int(online[1])

    def stop(self):
        for name in ("worker", "master"):
            self.box.stop(name)

    def visible_complete(self, path, length, timeout=12):
        result = self.call("stat", path, role="observer", timeout=timeout)
        if result == ["absent"]:
            return None
        check(result[0] == "complete" and result[3:] == [str(length), str(self.worker)],
              f"bad visible file {result}")
        return result

    def wait_visible_complete(self, path, length, deadline=float("inf")):
        end = min(time.monotonic() + 45, deadline)
        return wait_for(lambda: self.visible_complete(path, length, min(12, end - time.monotonic())),
                        end - time.monotonic(), f"visibility timeout for {path}")

    def unchanged(self, path, length, expected):
        check(expected is not None and self.visible_complete(path, length) == expected,
              f"visible file disappeared or changed: {path}")

    def journal(self):
        conn = http.client.HTTPConnection(HOST, self.ports["web"], timeout=3)
        try:
            conn.request("GET", "/metrics")
            reply = conn.getresponse()
            check(reply.status == 200, "journal metrics unavailable")
            names = ("journal_applied", "journal_committed", "journal_flush_count")
            values = {}
            for line in reply.read().decode().splitlines():
                fields = line.split()
                if fields and fields[0] in names:
                    check(fields[0] not in values, "ambiguous journal metrics")
                    values[fields[0]] = int(fields[1])
            check(len(values) == len(names), "missing journal metrics")
            return tuple(values[name] for name in names)
        finally:
            conn.close()

    def wait_mount_progress(self, before):
        # A mount RPC can return before the sender proposes its batch. This is
        # only a drain signal. Check both mount identities again after restart.
        previous = None

        def caught_up():
            nonlocal previous
            current = self.journal()
            stable = previous == current
            previous = current
            applied, committed, flushed = current
            return stable and applied == committed > before[1] and flushed > before[2]

        wait_for(caught_up, 10, "fixture journal did not advance and settle")

    def bootstrap(self, negative=False):
        self.worker = self.start(False)
        identities = {}
        for root in ("/root", "/control"):
            before = self.journal()
            self.call("mount", root, self.source.endpoint.removeprefix("http://"))
            identities[root] = self.call("identity", root)
            self.wait_mount_progress(before)
        identity = identities["/root"]
        self.mount = int(identity[1])
        self.stop()
        if negative:
            self.mount = (int(identity[1]) % 4294967295) + 1
            check(self.start(True) == self.worker, "worker changed")
            deadline = time.monotonic() + 8
            while time.monotonic() < deadline:
                check(not self.listen("control") and not self.listen("data"),
                      "unknown mount enabled")
                check(all(self.box.children[name].poll() is None for name in ("master", "worker")),
                      "service exited during startup")
                time.sleep(0.05)
            for root, original in identities.items():
                check(self.call("identity", root) == original, "mount missing or changed")
            print("Unknown mount: no private listener observed in 8 s, ordinary RPC online")
            self.stop()
            self.mount = int(identity[1])
        check(self.start(True) == self.worker, "worker changed")
        wait_for(lambda: self.listen("data"), 8, "worker endpoint")
        check(self.call("identity", enabled=True) == identity, "mount changed")
        check(self.call("identity", "/control") == identities["/control"], "control mount changed")
        return self.proxy_canary("ready", time.monotonic() + 8)

    def proxy_canary(self, prefix, deadline):
        size = 65537
        for i in range(9):
            path = f"/root/{prefix}-{i}"
            self.register(path, size)
            check(time.monotonic() < deadline, "registration deadline")
            check(self.call("stat", path, timeout=min(12, deadline - time.monotonic())) == ["absent"],
                  "unexpected target")
            mark = len(self.source.events)
            result = self.call("read", path, size, True, timeout=min(12, deadline - time.monotonic()))
            single(self.source.events[mark:], "worker" if result[-1] != "0" else "sdk",
                   self.expected[path][0])
            if result == ["read", str(size), str(size)]:
                check(time.monotonic() < deadline, "registration window exceeded")
                visible = self.wait_visible_complete(path, size, deadline)
                print("READY", visible, flush=True)
                return path, size, visible
            # The ordinary heartbeat may precede the first private registration.
            check(result == ["read", str(size), "0"], "partial proxy")
            check(self.call("stat", path, timeout=min(12, deadline - time.monotonic())) == ["absent"],
                  "bypass published a file")
            print("registration pending, direct canary", path, flush=True)
            time.sleep(0.5)
        raise TimeoutError("readiness requires proxied bytes")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, terminate)
    with Sandbox() as scratch, Origin(scratch) as origin:
        Trial(scratch, origin, *sys.argv[1:]).bootstrap(negative=True)
