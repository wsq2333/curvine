# Copyright 2026 Curvine Contributors
# SPDX-License-Identifier: Apache-2.0

"""Tiny S3 read-only fixture. Evidence contains no request headers or secrets."""
import hashlib
import json
from dataclasses import dataclass
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

from runner import HOST, check, socket_owner


@dataclass(frozen=True)
class Object:
    path: str
    version: int
    data: bytes
    tag: str

    @classmethod
    def make(cls, path, size, version=1):
        seed = json.dumps([path, size, version]).encode()
        data = hashlib.shake_256(seed).digest(size)
        tag = hashlib.sha256(seed + data).hexdigest()
        return cls(path, version, data, f'"{tag}"')


def single(events, actor, obj):
    size = len(obj.data)
    gets = [e for e in events if e["method"] == "GET"]
    offset = 0
    for e in sorted(gets, key=lambda item: item["start"]):
        check((e["path"], e["version"], e["tag"]) == (obj.path, obj.version, obj.tag),
              "wrong object or version")
        check(e["actor"] == actor and e["pinned"] and e["code"] in (200, 206),
              f"unexpected GET {e}")
        check(e["start"] == offset < e["end"], "gap or duplicate source range")
        offset = e["end"]
    check(offset == size, f"source bytes {offset} != {size}")
    return len(gets)


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def do_HEAD(self):
        self.do_GET()

    def do_GET(self):
        server = self.server
        path = urlsplit(self.path).path
        actor = socket_owner(self.client_address, self.connection.getsockname(),
                             server.sandbox.children)
        head = self.command == "HEAD"
        if head and actor.startswith("racer") and server.barrier:
            server.barrier.wait(timeout=5)
        with server.lock:
            obj = server.objects.get(path)
            size, version, tag = (len(obj.data), obj.version, obj.tag) if obj else (0, 0, '""')
            start, end = 0, size
            status = 200
            condition = self.headers.get("If-Match")
            if path not in server.objects:
                status = 404
            elif not head and server.deny:
                status = 403
            elif condition and condition != tag:
                status = 412
            elif "Range" in self.headers:
                match = re.fullmatch(r"bytes=(\d+)-(\d*)", self.headers["Range"])
                if match:
                    start = int(match[1])
                    if match[2]:
                        end = min(size, int(match[2]) + 1)
                status = 206 if match and start < end else 416
            if head and path == server.replace_after_head:
                server.objects[path] = Object.make(path, size, version + 1)
                server.replace_after_head = None
            event = dict(path=path, method=self.command, actor=actor, code=status,
                         start=start, end=end, version=version, tag=tag, pinned=condition == tag)
            server.events.append(event)
            with server.sandbox.path("origin.jsonl").open("a") as log:
                print(json.dumps(event), file=log)
        self.send_response(status)
        self.send_header("Content-Length", str(end - start if status < 300 else 0))
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("Last-Modified", "Wed, 01 Jan 2025 00:00:00 GMT")
        self.send_header("ETag", tag)
        if status == 206:
            self.send_header("Content-Range", f"bytes {start}-{end-1}/{size}")
        self.end_headers()
        if not head and status < 300:
            self.wfile.write(obj.data[start:end])


class Origin(ThreadingHTTPServer):
    def __init__(self, sandbox):
        super().__init__((HOST, 0), Handler)
        self.endpoint = f"http://{HOST}:{self.server_port}"
        self.sandbox = sandbox
        self.objects = {}
        self.events = []
        self.barrier = None
        self.lock = threading.Lock()
        self.deny = False
        self.replace_after_head = None
        self.thread = threading.Thread(target=self.serve_forever, daemon=True)

    def register(self, key, size):
        obj = Object.make(key, size)
        self.objects[key] = obj
        return obj

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.shutdown()
        self.thread.join()
        self.server_close()
