# Copyright 2026 Curvine Contributors
# SPDX-License-Identifier: Apache-2.0

"""Run on Linux: python3 bootstrap.py /path/to/curvine-server /path/to/rt_probe."""
import hashlib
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

    def start(self, enabled):
        deadline = time.monotonic() + 90
        for role in ("master", "worker"):
            proc = self.box.start(role, [self.server, "--service", role,
                                         "--conf", self.config(role, enabled)])

            def ready():
                check(proc.poll() is None, f"{role} exited")
                return self.listen(role)

            wait_for(ready, deadline - time.monotonic(), f"{role} not listening")
        online = wait_for(lambda: self.call("online", optional=True),
                          deadline - time.monotonic(), "registration")
        return int(online[1])

    def stop(self):
        for name in ("worker", "master"):
            self.box.stop(name)

    def published(self, path, length):
        def complete():
            result = self.call("stat", path, role="observer")
            if result == ["absent"]:
                return None
            check(result[0] == "complete" and result[3:] == [str(length), str(self.worker)],
                  f"bad publication {result}")
            return result

        return wait_for(complete, 45, f"publication timeout for {path}")

    def bootstrap(self, negative=False):
        self.worker = self.start(False)
        for root in ("/root", "/control"):
            self.call("mount", root, self.source.endpoint.removeprefix("http://"))
        identity = self.call("identity")
        self.mount = int(identity[1])
        self.stop()
        if negative:
            self.mount = (int(identity[1]) % 4294967295) + 1
            check(self.start(True) == self.worker, "worker changed")
            check(self.call("identity") == identity and not self.listen("control")
                  and not self.listen("data"),
                  "unknown mount enabled")
            print("Unknown mount rejected, ordinary RPC online")
            self.stop()
            self.mount = int(identity[1])
        check(self.start(True) == self.worker, "worker changed")
        wait_for(lambda: self.listen("data"), 8, "worker endpoint")
        check(self.call("identity", enabled=True) == identity, "mount changed")
        size = 65537
        start = time.monotonic()
        for i in range(9):
            path = f"/root/ready-{i}"
            self.register(path, size)
            check(self.call("stat", path) == ["absent"], "unexpected target")
            mark = len(self.source.events)
            result = self.call("read", path, size, True)
            single(self.source.events[mark:], "worker" if result[-1] != "0" else "sdk",
                   self.expected[path][0])
            if result == ["read", str(size), str(size)]:
                check(time.monotonic() - start < 8, "registration window exceeded")
                published = self.published(path, size)
                print("READY", published, flush=True)
                return path, size, published
            # The ordinary heartbeat may precede the first private registration.
            check(result == ["read", str(size), "0"], "partial proxy")
            print("registration pending, direct canary", i, flush=True)
            time.sleep(0.5)
        raise TimeoutError("readiness requires proxied bytes")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, terminate)
    with Sandbox() as scratch, Origin(scratch) as origin:
        Trial(scratch, origin, *sys.argv[1:]).bootstrap(negative=True)
