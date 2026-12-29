# Copyright 2026 Curvine Contributors
# SPDX-License-Identifier: Apache-2.0

"""Private, loopback-only process fixtures. Never load the user's cluster config."""
import os
import socket
import subprocess
import tempfile
import time
from pathlib import Path

HOST = "127.0.0.1"


def check(condition, reason):
    if not condition:
        raise AssertionError(reason)


def wait_for(predicate, seconds, message):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        result = predicate()
        if result:
            return result
        time.sleep(0.05)
    raise TimeoutError(message)


def socket_owner(peer, local, processes):
    """Resolve the reverse loopback connection while the request is still live."""
    def addr(endpoint):
        check(endpoint[0] == HOST, "non-loopback connection")
        return f"0100007F:{endpoint[1]:04X}"

    pair = [addr(peer), addr(local)]
    sockets = set()
    with open("/proc/net/tcp") as table:
        for line in table:
            fields = line.split()
            if fields[1:3] == pair and fields[3] == "01":
                sockets.add(f"socket:[{fields[9]}]")
    for role, proc in tuple(processes.items()):
        if proc.poll() is not None:
            continue
        try:
            for fd in Path(f"/proc/{proc.pid}/fd").iterdir():
                try:
                    if os.readlink(fd) in sockets:
                        return role
                except FileNotFoundError:
                    continue
        except FileNotFoundError:
            continue
    return "unknown"


class Sandbox:
    def __init__(self):
        self.root = Path(tempfile.mkdtemp(prefix="rt-process-")).resolve()
        self.children = {}
        self.ports = set()
        self.keys = []
        self.env = {"HOME": str(self.root), "TMPDIR": str(self.root),
                    "PATH": os.defpath, "NO_PROXY": HOST, "RUST_BACKTRACE": "1",
                    "AWS_EC2_METADATA_DISABLED": "true"}
        if os.getenv("LD_LIBRARY_PATH"):
            self.env["LD_LIBRARY_PATH"] = os.environ["LD_LIBRARY_PATH"]

    def path(self, name):
        path = (self.root / name).resolve()
        check(path.is_relative_to(self.root), "outside scratch")
        return path

    def port(self, requested=0):
        with socket.socket() as sock:
            sock.bind((HOST, requested))
            port = sock.getsockname()[1]
        if port in self.ports:
            check(not requested, "port already reserved")
            return self.port()
        self.ports.add(port)
        return port

    def start(self, role, args, capture=False):
        check(role not in self.children, "duplicate child")
        with self.path(role + ".log").open("ab") as log:
            process = subprocess.Popen(
                args, cwd=self.root, env=self.env, stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE if capture else log, stderr=log)
        self.children[role] = process
        return process

    def stop_clean(self, role):
        # Leave timed-out processes registered for Sandbox teardown. A kill
        # during teardown must never count as a successful clean stop.
        proc = self.children[role]
        check(proc.poll() is None, f"{role} exited before SIGTERM")
        proc.terminate()
        code = proc.wait(timeout=30)
        check(code == 0, f"{role} exited with status {code}")
        self.stop(role)
        return proc.pid

    def stop(self, role):
        proc = self.children[role]
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
        if proc.stdout:
            proc.stdout.close()
        del self.children[role]

    def __enter__(self):
        return self

    def __exit__(self, *_):
        try:
            for role in reversed(list(self.children)):
                self.stop(role)
        finally:
            for key in self.keys:
                key.unlink(missing_ok=True)

    @staticmethod
    def preflight():
        return {"fuse_device": os.access("/dev/fuse", os.R_OK | os.W_OK),
                "mount_namespace": Path("/proc/self/ns/mnt").exists()}
