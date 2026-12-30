# Copyright 2026 Curvine Contributors
# SPDX-License-Identifier: Apache-2.0
import json
import subprocess
import unittest
from unittest.mock import Mock
from unittest.mock import patch

from tune import (EXAMPLE, Pending, applied, change, checksum, healthy_leader, identities,
                  increasing, main, topology, validate, wait_ready)


MEMBERS = {"master": {1, 2, 2**63 + 1}, "worker": {1, 2, 3, 4}}


def node(index):
    role = "master" if index < 3 else "worker"
    node_id = [2, 1, 2**63 + 1, 2, 1, 4, 3][index]
    return f'read_through_node_info{{role="{role}",node_id="{node_id}"}} 1\n'



class Document(unittest.TestCase):
    def setUp(self):
        self.text = EXAMPLE.read_text()

    def test_invalid_edits(self):
        for setting in ("unknown=true", "revision=0", "mount_id=8", "cluster=1",
                        "grants=0", "worker_reads=128", "pause_new=0", "grant_ttl_s=5",
                        "grant_ttl_s=29", "grant_ttl_s=31", "grant_ttl_s=true"):
            with self.assertRaises(ValueError):
                change(self.text, [setting])

    def test_fixed_grant_lifetime(self):
        self.assertEqual(validate(self.text)["grant_ttl_s"], 30)
        with self.assertRaises(ValueError):
            validate(self.text.replace("grant_ttl_s = 30", ""))

    def test_effective_snapshot_and_rollback(self):
        updated = change(self.text, ["global_writers=1", "pause_new=true"])
        restored = change(updated, ["global_writers=32", "pause_new=false"])
        cfg = validate(restored)
        self.assertEqual(cfg["revision"], 3)
        cfg.update(config_checksum=checksum(restored), config_error=0)
        metrics = "\n".join(f'read_through_state{{item="{k}"}} {int(v)}'
                            for k, v in cfg.items() if isinstance(v, int))
        self.assertTrue(applied(metrics, restored))
        self.assertFalse(applied(metrics, self.text))
        self.assertFalse(applied(metrics.replace('item="grants"', 'item="other"'), restored))

    def test_pressure_and_mixed_revision_block_increase_only(self):
        self.assertTrue(increasing(self.text, change(self.text, ["global_writers=64"])))
        self.assertFalse(increasing(self.text, change(self.text, ["pause_new=true"])))
        self.assertFalse(increasing(self.text, change(self.text, ["global_writers=16"])))
        urls = [f"http://node{i}/metrics" for i in range(7)]
        cfg = validate(self.text)
        cfg.update(config_checksum=checksum(self.text), config_error=0, rpc_sample_valid=1,
                   fill_halted=0, fill_halt_reason=0, rpc_window_revision=1,
                   rpc_window_term=7, rpc_window_end_unix_s=100,
                   overloaded=0, rpc_above_threshold=0, rpc_samples=1, lag_entries=0)
        def fetch(url):
            if url.endswith("/overview"):
                return '{"master_state":"Active"}' if "node1" in url else '{"master_state":"Standby"}'
            return node(urls.index(url)) + "journal_term 7\n" + "\n".join(f'read_through_state{{item="{k}"}} {int(v)}'
                             for k, v in cfg.items() if isinstance(v, int))
        with patch("tune.read", side_effect=fetch), patch("tune.time.time", return_value=105):
            self.assertEqual(healthy_leader(urls, self.text, MEMBERS), (1, 7))
            with self.assertRaisesRegex(ValueError, "term changed"):
                healthy_leader(urls, self.text, MEMBERS, (1, 6))
            for key, value in (("revision", 2), ("rpc_sample_valid", 0), ("overloaded", 1),
                               ("fill_halted", 1), ("rpc_window_revision", 2),
                               ("rpc_window_term", 6), ("rpc_samples", 0),
                               ("rpc_window_end_unix_s", 94), ("rpc_window_end_unix_s", 106)):
                old, cfg[key] = cfg[key], value
                with self.assertRaises(ValueError):
                    healthy_leader(urls, self.text, MEMBERS)
                cfg[key] = old

    def test_window_must_be_stable_and_keep_term_while_waiting(self):
        first = ((1, 7), 100, 19, 0, 0)
        second = ((1, 7), 105, 21, 0, 0)
        with patch("tune.sample", side_effect=[first, second, second, second]) as sample, \
                patch("tune.time.sleep"):
            self.assertEqual(wait_ready([], self.text, MEMBERS, True), (1, 7))
            self.assertEqual(sample.call_args_list[2].args[-1], (1, 7))
        with patch("tune.sample", side_effect=[Pending("old", (1, 7)),
                                              ValueError("term changed")]), patch("tune.time.sleep"):
            with self.assertRaisesRegex(ValueError, "term changed"):
                wait_ready([], self.text, MEMBERS, True)

    def test_scoped_members(self):
        path = Mock()
        spec = """[read_through_poc]
mount_id = 9
[read_through_poc.topology]
cluster = "local-rt"
masters = [{id=1},{id=2},{id=9223372036854775809}]
workers = [{id=1},{id=2},{id=3},{id=4}]
"""
        path.read_text.return_value = spec
        self.assertEqual(topology(path, self.text), MEMBERS)
        for old, new in (("9\n", "8\n"), ("local-rt", "other"), ("id=4", "id=1"),
                         ("id=4", "id=0"), ("id=4", "id=true"), (",{id=4}", "")):
            path.read_text.return_value = spec.replace(old, new)
            with self.assertRaises(ValueError):
                topology(path, self.text)

    def test_exact_members_in_either_order(self):
        rows = list(map(node, range(7)))
        self.assertEqual(identities(rows, MEMBERS), [2, 1, 2**63 + 1, 2, 1, 4, 3])
        for wrong in ("", rows[3], rows[6] * 2, rows[0], rows[6].replace('"3"', '"8"')):
            with self.assertRaises(ValueError):
                identities(rows[:6] + [wrong], MEMBERS)

    def test_apply_guard_and_emergency_pause(self):
        urls = [f"http://node{i}/metrics" for i in range(7)]
        args = ["tune", "--context", "test", "--namespace", "test", "--configmap", "test",
                "--apply", "--topology", "fixture.toml"]
        for url in urls:
            args.extend(["--metrics", url])
        def alias(url):
            if url.endswith("/overview"):
                return '{"master_state":"Active"}' if "node1" in url else '{"master_state":"Standby"}'
            return node(min(urls.index(url), 3))
        doc = {"data": {"tuning.toml": self.text}, "metadata": {"resourceVersion": "17"}}
        with (patch("tune.subprocess.check_output", return_value=json.dumps(doc)),
              patch("tune.topology", return_value=MEMBERS), patch("tune.subprocess.run") as run,
              patch("tune.read", side_effect=alias), patch("builtins.print")):
            for edit in ("global_writers=64", "grant_ttl_s=5"):
                with patch("sys.argv", args + [edit]), self.assertRaises((SystemExit, ValueError)):
                    main()
                run.assert_not_called()
            with (patch("sys.argv", args + ["pause_new=true"]), patch("tune.read", side_effect=OSError),
                  patch("tune.time.monotonic", side_effect=[0, 1, 121]), patch("tune.time.sleep"),
                  self.assertRaisesRegex(SystemExit, "unconfirmed.*unreachable")):
                main()
            run.assert_called_once()
            ops = json.loads(run.call_args.args[0][-1])
            self.assertEqual(ops[0], {"op": "test", "path": "/metadata/resourceVersion", "value": "17"})
            run.side_effect = subprocess.CalledProcessError(1, "kubectl")
            with patch("sys.argv", args + ["global_writers=16"]), self.assertRaises(subprocess.CalledProcessError):
                main()
            self.assertEqual(run.call_count, 2)

    def test_pause_must_not_hide_looser_limits(self):
        paused = change(self.text, ["pause_new=true"])
        self.assertTrue(increasing(paused, change(paused, ["pause_new=false"])))
        self.assertTrue(increasing(self.text, change(self.text, ["pause_new=true", "global_writers=64"])))
