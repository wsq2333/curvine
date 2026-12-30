# Copyright 2026 Curvine Contributors
# SPDX-License-Identifier: Apache-2.0

"""Review a complete tuning ConfigMap diff by default. --apply is explicit."""
import argparse
import difflib
import json
from pathlib import Path
import re
import subprocess
import time
import tomllib
import urllib.request
from urllib.parse import urljoin

EXAMPLE = Path(__file__).with_name("tuning.toml")
RANGES = {
    "grants": (256, 131072),
    "grant_ttl_s": (30, 30),
    "grant_mib": (8, 512),
    "fill_replays": (256, 131072),
    "done_records": (256, 131072),
    "grants_per_s": (1, 5000),
    "fills_per_s": (1, 5000),
    "global_writers": (1, 128),
    "worker_writers": (1, 32),
    "worker_reads": (1, 128),
    "read_mib": (1, 256),
    "fill_mib": (1, 256),
    "queue_frames": (1, 16),
    "worker_connections": (8, 256),
    "master_connections": (32, 256),
    "rpc_baseline_us": (1, 60000000),
    "rpc_factor_pct": (110, 500),
    "raft_lag_entries": (1, 10000),
    "trip_windows": (1, 30),
    "recover_windows": (1, 30),
    "revision": (1, 2**32-1),
    "mount_id": (1, 2**32-1),
}


def validate(text):
    cfg = tomllib.loads(text)
    if len(text.encode()) > 16384 or set(cfg) != set(RANGES) | {"cluster", "pause_new"}:
        raise ValueError("complete tuning document required")
    if type(cfg["pause_new"]) is not bool or not isinstance(cfg["cluster"], str) or not cfg["cluster"]:
        raise ValueError("invalid pause or cluster")
    for name, (lo, hi) in RANGES.items():
        if type(cfg[name]) is not int or not lo <= cfg[name] <= hi:
            raise ValueError(f"{name} must be an integer in {lo}..{hi}")
    if cfg["worker_connections"] < cfg["worker_reads"] or cfg["done_records"] < cfg["global_writers"]:
        raise ValueError("incompatible limits")
    return cfg


def checksum(text):
    value = 2166136261
    for b in text.encode():
        value = ((value ^ b) * 16777619) & 0xffffffff
    return value


def state(metrics):
    return {k: int(float(v)) for k, v in re.findall(
        r'^read_through_state\{item="([a-z0-9_]+)"\} (\S+)', metrics, re.M)}


def applied(metrics, text):
    values = state(metrics)
    cfg = validate(text)
    return (values.get("config_error") == 0 and values.get("config_checksum") == checksum(text)
            and all(values.get(k) == v for k, v in cfg.items() if k not in ("cluster", "mount_id")))


def change(old, edits):
    cfg = validate(old)
    for item in edits:
        key, value = item.split("=", 1)
        if key not in RANGES.keys() - {"mount_id", "revision"} | {"pause_new"}:
            raise ValueError("immutable or unknown field")
        parsed = tomllib.loads("value=" + value)
        cfg[key] = parsed["value"]
    cfg["revision"] += 1
    text = "".join(f"{k} = {json.dumps(v, ensure_ascii=False)}\n" for k, v in cfg.items())
    validate(text)
    return text


def increasing(old, new):
    before, after = validate(old), validate(new)
    return not after["pause_new"] and (before["pause_new"] or any(
        after[k] > before[k] for k in RANGES.keys() - {"revision", "recover_windows"}
    ) or after["recover_windows"] < before["recover_windows"])


def read(url):
    with urllib.request.urlopen(url, timeout=2) as response:
        return response.read().decode()


class Pending(ValueError):
    """Insufficient evidence. Never authorize a load increase on this result."""

    def __init__(self, reason, leader):
        super().__init__(reason)
        self.leader = leader


def sample(urls, text, expected=None):
    roles = [json.loads(read(urljoin(u, "/api/overview")))["master_state"] for u in urls[:3]]
    if sorted(roles) != ["Active", "Standby", "Standby"]:
        raise ValueError("unstable leadership")
    metrics = [read(url) for url in urls]
    index = roles.index("Active")
    g = state(metrics[index])
    terms = re.findall(r"^journal_term\s+([0-9]+)$", metrics[index], re.M)
    if len(terms) != 1 or int(terms[0]) == 0:
        raise ValueError("missing leader term")
    leader = (index, int(terms[0]))
    if expected is not None and leader != expected:
        raise ValueError("leader or term changed")
    if g.get("overloaded") != 0 or g.get("fill_halted") != 0 or g.get("fill_halt_reason") != 0:
        raise ValueError("need a healthy leader before increasing load")
    if not all(applied(m, text) for m in metrics):
        raise Pending("mixed revisions or config error", leader)
    cfg = validate(text)
    end = g.get("rpc_window_end_unix_s", 0)
    samples = g.get("rpc_samples", 0)
    above = g.get("rpc_above_threshold", -1)
    if (g.get("rpc_sample_valid") != 1 or g.get("rpc_window_revision") != cfg["revision"]
            or g.get("rpc_window_term") != leader[1] or not 0 <= time.time() - end <= 10
            or samples <= 0 or not 0 <= above <= samples):
        raise Pending("need a fresh complete leader RPC window", leader)
    lag = g.get("lag_entries", float("inf"))
    if lag >= cfg["raft_lag_entries"] or above * 100 > samples:
        raise ValueError("need a healthy leader RPC window before increasing load")
    return leader, end, samples, above, lag


def healthy_leader(urls, text, expected=None):
    first = sample(urls, text, expected)
    if first != sample(urls, text, first[0]):
        raise Pending("RPC window changed during verification", first[0])
    return first[0]


def wait_ready(urls, text, increase, expected=None):
    deadline = time.monotonic() + 120
    reason = "not converged"
    while time.monotonic() < deadline:
        try:
            if increase:
                return healthy_leader(urls, text, expected)
            if all(applied(read(url), text) for url in urls):
                return None
        except Pending as error:
            expected = error.leader
            reason = str(error)
        except OSError as error:
            reason = str(error)
        time.sleep(1)
    raise ValueError(f"could not verify rollout: {reason}")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--context", required=True)
    p.add_argument("--namespace", required=True)
    p.add_argument("--configmap", required=True)
    p.add_argument("--apply", action="store_true")
    p.add_argument("--metrics", action="append", default=[], help="one URL per endpoint, masters first")
    p.add_argument("settings", nargs="+")
    args = p.parse_args()
    base = ["kubectl", "--context", args.context, "-n", args.namespace]
    doc = json.loads(subprocess.check_output(base + ["get", "configmap", args.configmap, "-o", "json"]))
    old = doc["data"]["tuning.toml"]
    text = change(old, args.settings)
    print("".join(difflib.unified_diff(old.splitlines(True), text.splitlines(True))))
    if not args.apply:
        return
    if len(set(args.metrics)) != 7 or len(args.metrics) != 7:
        p.error("need distinct URLs for 3 Masters and 4 Workers")
    increase = increasing(old, text)
    leader = wait_ready(args.metrics, old, True) if increase else None
    patch = [{"op": "test", "path": "/metadata/resourceVersion",
              "value": doc["metadata"]["resourceVersion"]},
             {"op": "replace", "path": "/data/tuning.toml", "value": text}]
    subprocess.run(base + ["patch", "configmap", args.configmap, "--type=json", "-p", json.dumps(patch)],
                   check=True)
    try:
        wait_ready(args.metrics, text, increase, leader)
    except ValueError as error:
        raise SystemExit(f"ConfigMap updated but unconfirmed: {error}. Stop increasing load.") from error
    print("All seven endpoints applied revision", validate(text)["revision"])
    if increase:
        print("Verified current leader RPC window")


if __name__ == "__main__":
    main()
