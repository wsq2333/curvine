# Copyright 2026 Curvine Contributors
# SPDX-License-Identifier: Apache-2.0
import unittest
from unittest.mock import patch

from tune import Pending, wait_ready, EXAMPLE, applied, change, checksum, validate, healthy_leader, increasing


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
            return "journal_term 7\n" + "\n".join(f'read_through_state{{item="{k}"}} {int(v)}'
                             for k, v in cfg.items() if isinstance(v, int))
        with patch("tune.read", side_effect=fetch), patch("tune.time.time", return_value=105):
            self.assertEqual(healthy_leader(urls, self.text), (1, 7))
            with self.assertRaisesRegex(ValueError, "term changed"):
                healthy_leader(urls, self.text, (1, 6))
            for key, value in (("revision", 2), ("rpc_sample_valid", 0), ("overloaded", 1),
                               ("fill_halted", 1), ("rpc_window_revision", 2),
                               ("rpc_window_term", 6), ("rpc_samples", 0),
                               ("rpc_window_end_unix_s", 94), ("rpc_window_end_unix_s", 106)):
                old, cfg[key] = cfg[key], value
                with self.assertRaises(ValueError):
                    healthy_leader(urls, self.text)
                cfg[key] = old

    def test_window_must_be_stable_and_keep_term_while_waiting(self):
        first = ((1, 7), 100, 19, 0, 0)
        second = ((1, 7), 105, 21, 0, 0)
        with patch("tune.sample", side_effect=[first, second, second, second]) as sample, \
                patch("tune.time.sleep"):
            self.assertEqual(wait_ready([], self.text, True), (1, 7))
            self.assertEqual(sample.call_args_list[2].args[-1], (1, 7))
        with patch("tune.sample", side_effect=[Pending("old", (1, 7)),
                                              ValueError("term changed")]), patch("tune.time.sleep"):
            with self.assertRaisesRegex(ValueError, "term changed"):
                wait_ready([], self.text, True)
