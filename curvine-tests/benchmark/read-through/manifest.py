"""Freeze a single immutable mount's unique targets without recording their names.

Run: python3 manifest.py lengths.json BLOCK_BYTES > frozen.json
The input object maps canonical target names to byte lengths. An optional
--ready JSON object uses the same format for independently verified readable
targets of the same version. Missing, unknown and partial files never count.
"""
import argparse
import hashlib
import json


def unique(pairs):
    files = {}
    for key, size in pairs:
        if not isinstance(key, str) or not key:
            raise ValueError("missing target")
        if type(size) is not int or size < 0:
            raise ValueError("invalid length")
        if files.setdefault(key, size) != size:
            raise ValueError("conflicting lengths for an immutable target")
    return files


def load(path):
    with open(path, encoding="utf8") as handle:
        files = json.load(handle, object_pairs_hook=unique)
    if not isinstance(files, dict):
        raise ValueError("expected an object of canonical targets and lengths")
    return files


def freeze(files, block, ready=None):
    if type(block) is not int or block <= 0 or not files:
        raise ValueError("positive block size and nonempty input required")
    groups = {name: [] for name in ("empty", "single", "multi", "all")}
    for key, size in sorted(files.items()):
        group = "empty" if not size else "single" if size <= block else "multi"
        groups[group].append((key, size))
        groups["all"].append((key, size))

    def summarize(rows):
        digest = hashlib.sha256()
        for row in rows:
            digest.update(json.dumps(row, separators=(",", ":")).encode() + b"\n")
        result = dict(files=len(rows), bytes=sum(n for _, n in rows),
                      sha256=digest.hexdigest())
        if ready is not None:
            lengths = [n for key, n in rows if ready.get(key) == n]
            result.update(ready_files=len(lengths), ready_bytes=sum(lengths))
        return result

    return dict(block_bytes=block, **{k: summarize(v) for k, v in groups.items()})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("lengths")
    parser.add_argument("block", type=int)
    parser.add_argument("--ready")
    args = parser.parse_args()
    verified = load(args.ready) if args.ready else None
    print(json.dumps(freeze(load(args.lengths), args.block, verified), sort_keys=True))
