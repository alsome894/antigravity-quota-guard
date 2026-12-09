"""Comprehensive tests for Dual-Source Fusion Engine, TranscriptLedger, and LocalProxyGate."""

from __future__ import annotations

import json
import socket
import tempfile
import threading
import unittest
from datetime import datetime, timezone
from pathlib import Path

from core.config import ConfigStore, make_default_account
from core.enforcer import ExternalEnforcer
from core.engine import (
    QuotaEngine,
    compute_personal_cap_pct,
    evaluate_group_dual_source,
)
from core.proxy_gate import LocalProxyGate
from core.quota_provider import parse_agy_usage_json
from core.transcript_ledger import (
    GEMINI_GROUP,
    THIRD_PARTY_GROUP,
    TranscriptLedger,
    classify_model_group,
    estimate_turn_cost_usd,
)

SAMPLE_AGY_JSON = {
    "conversation_id": "",
    "status": "SUCCESS",
    "command": {
        "name": "usage",
        "data": {
            "groups": [
                {
                    "name": "Gemini Models",
                    "buckets": [
                        {
                            "id": "gemini-weekly",
                            "name": "Weekly Limit Remaining",
                            "window": "weekly",
                            "remaining_fraction": 0.80,
                            "reset_time": "2026-12-15T12:15:17Z",
                        },
                        {
                            "id": "gemini-5h",
                            "name": "Five Hour Limit Remaining",
                            "window": "5h",
                            "remaining_fraction": 0.0,  # 5h exhausted must NOT restrict weekly!
                            "reset_time": "2026-12-08T22:15:17Z",
                        },
                    ],
                },
                {
                    "name": "Claude and GPT models",
                    "buckets": [
                        {
                            "id": "3p-weekly",
                            "name": "Weekly Limit Remaining",
                            "window": "weekly",
                            "remaining_fraction": 1.0,
                            "reset_time": "1970-01-01T00:00:00Z",
                        }
                    ],
                },
            ]
        },
    },
}


def _write_transcript_lines(home: Path, conv_id: str, entries: list[dict], append: bool = False) -> Path:
    p = home / ".gemini" / "antigravity" / "brain" / conv_id / ".system_generated" / "logs" / "transcript_full.jsonl"
    p.parent.mkdir(parents=True, exist_ok=True)
    mode = "a" if append else "w"
    with p.open(mode, encoding="utf-8") as f:
        for e in entries:
            f.write(json.dumps(e) + "\n")
    return p


class TestDualSourceQuotaGuard(unittest.TestCase):
    def test_fair_share_1_to_6_members(self) -> None:
        self.assertAlmostEqual(compute_personal_cap_pct(1, 5.0), 95.0)
        self.assertAlmostEqual(compute_personal_cap_pct(5, 5.0), 19.0)
        self.assertAlmostEqual(compute_personal_cap_pct(6, 4.0), 16.0)

    def test_transcript_ledger_incremental_scan_and_pricing(self) -> None:
        self.assertEqual(classify_model_group("gemini-4-neon-xhigh"), GEMINI_GROUP)
        self.assertEqual(classify_model_group("claude-opus-5-5-high"), THIRD_PARTY_GROUP)
        # 1M input ($3) + 0 output + 0 cache on gemini-4-neon = $3.00
        self.assertAlmostEqual(estimate_turn_cost_usd("gemini-4-neon-xhigh", 1_000_000, 0, 0), 3.0, places=4)

        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            t1 = "2026-12-09T01:00:00Z"
            t2 = "2026-12-09T02:00:00Z"
            _write_transcript_lines(
                home,
                "conv-1",
                [
                    {"step_index": 1, "created_at": t1, "model": "gemini-4-neon-xhigh", "input_tokens": 1_000_000, "output_tokens": 0, "cache_read_tokens": 0},
                    # Duplicate step_index must be ignored
                    {"step_index": 1, "created_at": t1, "model": "gemini-4-neon-xhigh", "input_tokens": 1_000_000, "output_tokens": 0, "cache_read_tokens": 0},
                ],
            )
            tl = TranscriptLedger(user_home=home)
            self.assertEqual(tl.scan_incremental(), 1)

            # Append a second turn (Claude + Gemini)
            _write_transcript_lines(
                home,
                "conv-1",
                [
                    {"step_index": 2, "created_at": t2, "model": "gemini-4-neon-xhigh", "input_tokens": 2_000_000, "output_tokens": 0, "cache_read_tokens": 0},
                    {"step_index": 3, "created_at": t2, "model": "claude-opus-5-5-high", "input_tokens": 1_000_000, "output_tokens": 0, "cache_read_tokens": 0},
                ],
                append=True,
            )
            self.assertEqual(tl.scan_incremental(), 2)

            s_gem = tl.summarize(group_name=GEMINI_GROUP, windows=[(0.0, None)])
            self.assertEqual(s_gem["requests"], 2)
            self.assertAlmostEqual(s_gem["cost_usd"], 9.0, places=3)  # $3 + $6

            s_3p = tl.summarize(group_name=THIRD_PARTY_GROUP, windows=[(0.0, None)])
            self.assertEqual(s_3p["requests"], 1)
            self.assertAlmostEqual(s_3p["cost_usd"], 5.0, places=3)

    def test_dual_source_zero_drift_official_sync_and_offline_catchup(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            # Simulate offline usage BEFORE monitor started: $18 USD = 10% of $180 C_week
            _write_transcript_lines(
                home,
                "conv-offline",
                [
                    {
                        "step_index": 1,
                        "created_at": "2026-12-09T01:00:00Z",
                        "model": "gemini-4-neon-xhigh",
                        "input_tokens": 6_000_000,  # $18.00 -> 10.0% of $180
                        "output_tokens": 0,
                        "cache_read_tokens": 0,
                    }
                ],
            )
            tl = TranscriptLedger(user_home=home)
            tl.scan_incremental()

            acct = make_default_account()
            acct["member_count"] = 5
            acct["reserve_buffer_pct"] = 5.0   # 19% personal cap
            acct["weekly_capacity_usd"] = 180.0
            acct["sprint_hours"] = 24.0
            now_ts = datetime(2026, 12, 9, 4, 0, 0, tzinfo=timezone.utc).timestamp()

            def grp(w_pct: float, h5_pct: float = 0.0, reset: str = "2026-12-15T12:15:17Z"):
                return {
                    "name": GEMINI_GROUP,
                    "buckets": [
                        {"window": "weekly", "remaining_pct": w_pct, "reset_time": reset},
                        {"window": "5h", "remaining_pct": h5_pct, "reset_time": "2026-12-09T08:00:00Z"},
                    ],
                }

            # 1. Monitor opens after offline work -> catches all $18 (10.0%), while others used 20% (total account remaining = 70%)
            # Also 5h = 0% must NOT trigger any restriction!
            led, m, _ = evaluate_group_dual_source(
                account=acct, group_dict=grp(70.0, 0.0), ledger=None, transcript_ledger=tl, is_active_account=True, now_ts=now_ts
            )
            self.assertAlmostEqual(m["my_used_pct"], 10.0, places=2)
            self.assertAlmostEqual(m["others_used_pct"], 20.0, places=2)
            self.assertAlmostEqual(m["weekly_remaining_pct"], 70.0, places=2)
            self.assertAlmostEqual(m["local_available_pct"], (9.0 / 19.0) * 100.0, places=1)
            self.assertEqual(m["status"], "normal")

            # 2. Simulate 40 official backend shard oscillations (69.4% <-> 70.6%) while THIS PC does nothing:
            #    - my_used_pct MUST stay strictly 10.00% (ZERO phantom drift!)
            #    - displayed weekly_remaining_pct MUST follow official reading directly (100% synced, never frozen!)
            for i in range(40):
                w = 69.4 if i % 2 == 0 else 70.6
                led, m, _ = evaluate_group_dual_source(
                    account=acct, group_dict=grp(w, 85.0), ledger=led, transcript_ledger=tl, is_active_account=True, now_ts=now_ts + i * 30
                )
            self.assertAlmostEqual(m["my_used_pct"], 10.0, places=3)
            self.assertAlmostEqual(m["weekly_remaining_pct"], 70.6, places=2)

            # 3. THIS PC sends a new $16.20 turn (+9.0% -> total 19.0% = personal cap exhausted!)
            _write_transcript_lines(
                home,
                "conv-offline",
                [
                    {
                        "step_index": 2,
                        "created_at": "2026-12-09T05:00:00Z",
                        "model": "gemini-4-neon-xhigh",
                        "input_tokens": 5_400_000,  # $16.20 -> +9.0%
                        "output_tokens": 0,
                        "cache_read_tokens": 0,
                    }
                ],
                append=True,
            )
            tl.scan_incremental()
            led, m, _ = evaluate_group_dual_source(
                account=acct, group_dict=grp(61.0, 70.0), ledger=led, transcript_ledger=tl, is_active_account=True, now_ts=now_ts + 4000
            )
            self.assertAlmostEqual(m["my_used_pct"], 19.0, places=2)
            self.assertAlmostEqual(m["local_available_pct"], 0.0, places=2)
            self.assertEqual(m["status"], "exhausted")

            # 4. Enter Sprint window (12h before 2026-12-15T12:15:17Z) -> unrestricted!
            t_sprint = datetime(2026, 12, 15, 0, 15, 17, tzinfo=timezone.utc).timestamp()
            led, m, _ = evaluate_group_dual_source(
                account=acct, group_dict=grp(61.0, 70.0), ledger=led, transcript_ledger=tl, is_active_account=True, now_ts=t_sprint
            )
            self.assertTrue(m["is_sprint"])
            self.assertEqual(m["status"], "sprint")
            self.assertAlmostEqual(m["local_available_pct"], 61.0, places=2)

            # 5. Next week's cycle rollover (reset jumps +7d to Dec 22) -> automatically resets to 0% used / 100% avail!
            t_next = datetime(2026, 12, 15, 14, 0, 0, tzinfo=timezone.utc).timestamp()
            led, m, rolled = evaluate_group_dual_source(
                account=acct,
                group_dict=grp(100.0, 100.0, reset="2026-12-22T12:15:17Z"),
                ledger=led,
                transcript_ledger=tl,
                is_active_account=True,
                now_ts=t_next,
            )
            self.assertTrue(rolled)
            self.assertAlmostEqual(m["my_used_pct"], 0.0, places=2)
            self.assertAlmostEqual(m["local_available_pct"], 100.0, places=2)

    def test_first_init_sanity_prevents_cross_account_log_contamination(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            # Earlier on Account 1, this PC spent $27 (15% of $180)
            _write_transcript_lines(
                home,
                "conv-old-acct",
                [
                    {
                        "step_index": 1,
                        "created_at": "2026-12-08T15:00:00Z",
                        "model": "gemini-4-neon-xhigh",
                        "input_tokens": 9_000_000,  # $27.00 -> 15%
                        "output_tokens": 0,
                        "cache_read_tokens": 0,
                    }
                ],
            )
            tl = TranscriptLedger(user_home=home)
            tl.scan_incremental()

            # Now user switches to Account 2 whose official remaining is 95% (only 5% total account drop!)
            acct = make_default_account()
            acct["member_count"] = 5
            acct["weekly_capacity_usd"] = 180.0
            now_ts = datetime(2026, 12, 9, 4, 0, 0, tzinfo=timezone.utc).timestamp()
            g = {
                "name": GEMINI_GROUP,
                "buckets": [{"window": "weekly", "remaining_pct": 95.0, "reset_time": "2026-12-15T12:15:17Z"}],
            }
            _, m, _ = evaluate_group_dual_source(
                account=acct, group_dict=g, ledger=None, transcript_ledger=tl, is_active_account=True, now_ts=now_ts
            )
            # Sanity guard sees 15% > 5% + 2.5%, so it starts clean from now_ts -> 0.0% instead of dumping Account 1's $27!
            self.assertAlmostEqual(m["my_used_pct"], 0.0, places=2)

    def test_solo_mode_reads_official_directly(self) -> None:
        acct = make_default_account()
        acct["member_count"] = 1
        acct["reserve_buffer_pct"] = 5.0  # cap = 95%
        g = {"name": GEMINI_GROUP, "buckets": [{"window": "weekly", "remaining_pct": 60.0, "reset_time": "2026-12-15T12:15:17Z"}]}
        _, m, _ = evaluate_group_dual_source(
            account=acct, group_dict=g, ledger=None, transcript_ledger=None, is_active_account=True, now_ts=1796790000.0
        )
        self.assertAlmostEqual(m["my_used_pct"], 40.0, places=2)
        self.assertAlmostEqual(m["local_available_pct"], (55.0 / 95.0) * 100.0, places=1)

    def test_proxy_gate_blocks_external_allows_loopback_and_enforcer_sync(self) -> None:
        echo_srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        echo_srv.bind(("127.0.0.1", 0))
        echo_port = echo_srv.getsockname()[1]
        echo_srv.listen(5)

        def _echo():
            while True:
                try:
                    c, _ = echo_srv.accept()
                except OSError:
                    break
                try:
                    d = c.recv(1024)
                    if d:
                        c.sendall(b"ECHO:" + d)
                finally:
                    c.close()

        threading.Thread(target=_echo, daemon=True).start()
        gate = LocalProxyGate(upstream_resolver=lambda: None, preferred_port=0)
        gate_port = gate.start()
        enforcer = ExternalEnforcer(proxy_gate=gate)

        try:
            enforcer.sync_gate_from_state(
                {
                    "active_account": {
                        "name": "家庭主账号",
                        "enforcement_mode": "interrupt",
                        "primary": {"group_name": GEMINI_GROUP, "status": "exhausted", "is_sprint": False},
                    }
                }
            )
            self.assertTrue(gate.is_blocked())
            with socket.create_connection(("127.0.0.1", gate_port), timeout=5) as s:
                s.sendall(b"CONNECT generativelanguage.googleapis.com:443 HTTP/1.1\r\nHost: generativelanguage.googleapis.com:443\r\n\r\n")
                resp = s.recv(1024)
            self.assertIn(b"503 Service Unavailable", resp)

            # Loopback stays open even when blocked
            with socket.create_connection(("127.0.0.1", gate_port), timeout=5) as s:
                s.sendall(f"CONNECT 127.0.0.1:{echo_port} HTTP/1.1\r\nHost: 127.0.0.1:{echo_port}\r\n\r\n".encode("ascii"))
                self.assertIn(b"200 Connection Established", s.recv(1024))
                s.sendall(b"ok")
                self.assertEqual(s.recv(1024), b"ECHO:ok")

            # Unblocks on sprint or remind mode
            enforcer.sync_gate_from_state(
                {
                    "active_account": {
                        "name": "家庭主账号",
                        "enforcement_mode": "remind",
                        "primary": {"group_name": GEMINI_GROUP, "status": "exhausted", "is_sprint": False},
                    }
                }
            )
            self.assertFalse(gate.is_blocked())
        finally:
            gate.stop()
            echo_srv.close()

    def test_engine_calibration_and_reset(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            p = Path(td)
            snap_file = p / "acct2.json"
            snap_file.write_text(json.dumps(SAMPLE_AGY_JSON), encoding="utf-8")

            store = ConfigStore(data_dir=p / "data")
            acct2 = make_default_account(name="账号2", provider_type="snapshot_file", account_id="acct-2")
            acct2["provider_config"]["snapshot_path"] = str(snap_file)
            acct2["member_count"] = 5
            acct2["reserve_buffer_pct"] = 5.0

            def _add(c):
                c["accounts"][0]["enabled"] = False
                c["accounts"].append(acct2)
                c["active_account_id"] = "acct-2"

            store.update_config(_add)
            engine = QuotaEngine(store, user_home=p)
            st = engine.trigger_refresh(account_id="acct-2")
            self.assertEqual(st["active_account"]["last_error"], "")

            st2 = engine.calibrate_usage("acct-2", GEMINI_GROUP, 9.5)
            self.assertAlmostEqual(st2["active_account"]["primary"]["my_used_pct"], 9.5, places=2)
            self.assertAlmostEqual(st2["active_account"]["primary"]["local_available_pct"], 50.0, places=1)

            st3 = engine.reset_local_ledger("acct-2", GEMINI_GROUP)
            self.assertAlmostEqual(st3["active_account"]["primary"]["my_used_pct"], 0.0, places=2)
            self.assertAlmostEqual(st3["active_account"]["primary"]["local_available_pct"], 100.0, places=1)


if __name__ == "__main__":
    unittest.main()
