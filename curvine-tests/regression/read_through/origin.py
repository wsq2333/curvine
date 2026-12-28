# Copyright 2026 Curvine Contributors
# SPDX-License-Identifier: Apache-2.0

"""Tiny S3 read-only fixture. Evidence contains no request headers or secrets."""
import json
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

from runner import HOST, socket_owner


def payload(size, version=1):
    pattern = bytes((i + version) % 251 for i in range(251))
    return (pattern * (size // len(pattern) + 1))[:size]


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
            size = server.objects.get(path, 0)
            version = server.versions.get(path, 1)
            tag = f'"v{version}"'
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
                server.versions[path] = version + 1
                server.replace_after_head = None
            event = dict(path=path, method=self.command, actor=actor, code=status,
                         start=start, end=end, version=version, pinned=condition == tag)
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
            self.wfile.write(payload(size, version)[start:end])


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
        self.versions = {}
        self.replace_after_head = None
        self.thread = threading.Thread(target=self.serve_forever, daemon=True)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.shutdown()
        self.thread.join()
        self.server_close()
