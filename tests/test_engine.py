"""Comprehensive unit & integration tests for v2.1 Hybrid Auto-Calibrating Engine,
Multi-Account Cache & Resume, Targeted AI Proxy Gate, and Lightweight TranscriptLedger.
"""

from __future__ import annotations

import io
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import unittest
import zipfile
from datetime import datetime, timezone
from pathlib import Path

from core.config import ConfigStore, make_default_account
from core.diagnostics import DiagnosticLogger, sanitize_config, sanitize_text
from core.enforcer import ExternalEnforcer
from core.engine import (
    QuotaEngine,
    compute_personal_cap_pct,
    evaluate_group_dual_source,
)
from core.proxy_gate import LocalProxyGate, is_ai_upstream_host
from core.quota_provider import _attach_single_process_job, _close_win_job, parse_agy_usage_json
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
                            "remaining_fraction": 0.0,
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


class TestHybridQuotaGuardV21(unittest.TestCase):
    def test_fair_share_1_to_6_members(self) -> None:
        self.assertAlmostEqual(compute_personal_cap_pct(1, 5.0), 95.0)
        self.assertAlmostEqual(compute_personal_cap_pct(5, 5.0), 19.0)
        self.assertAlmostEqual(compute_personal_cap_pct(6, 4.0), 16.0)

    def test_transcript_ledger_incremental_and_retention(self) -> None:
        self.assertEqual(classify_model_group("gemini-4-neon-xhigh"), GEMINI_GROUP)
        self.assertEqual(classify_model_group("claude-opus-5-5-high"), THIRD_PARTY_GROUP)
        self.assertAlmostEqual(estimate_turn_cost_usd("gemini-4-neon-xhigh", 1_000_000, 0, 0), 1.5, places=4)

        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            now_ts = datetime(2026, 12, 9, 10, 0, 0, tzinfo=timezone.utc).timestamp()
            _write_transcript_lines(
                home,
                "conv-1",
                [
                    # 20 days old event should be pruned by 14-day retention!
                    {"step_index": 0, "created_at": "2026-11-10T01:00:00Z", "model": "gemini-4-neon-xhigh", "input_tokens": 5_000_000, "output_tokens": 0, "cache_read_tokens": 0},
                    {"step_index": 1, "created_at": "2026-12-09T01:00:00Z", "model": "gemini-4-neon-xhigh", "input_tokens": 1_000_000, "output_tokens": 0, "cache_read_tokens": 0},
                    {"step_index": 1, "created_at": "2026-12-09T01:00:00Z", "model": "gemini-4-neon-xhigh", "input_tokens": 1_000_000, "output_tokens": 0, "cache_read_tokens": 0},
                ],
            )
            tl = TranscriptLedger(user_home=home)
            self.assertEqual(tl.scan_incremental(now_ts=now_ts), 1)
            s = tl.summarize(group_name=GEMINI_GROUP, windows=[(0.0, None)])
            self.assertEqual(s["requests"], 1)
            self.assertAlmostEqual(s["cost_usd"], 1.5, places=3)

    def test_first_install_mid_cycle_does_not_swallow_others_initial_usage(self) -> None:
        """Reproduces real shared-group install: others already used 5% & PC has prior logs -> MUST NOT charge prior logs to user!"""
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            tl = TranscriptLedger(user_home=home)
            t_install = datetime(2026, 12, 9, 10, 0, 0, tzinfo=timezone.utc).timestamp()

            # Earlier in the week (before install / on another account), this PC logged $15.0 (10M neon input)
            _write_transcript_lines(
                home, "conv-pre-install",
                [{"step_index": 1, "created_at": "2026-12-09T02:00:00Z", "model": "gemini-4-neon-xhigh", "input_tokens": 10_000_000, "output_tokens": 0, "cache_read_tokens": 0}],
            )
            tl.scan_incremental(now_ts=t_install)

            acct = make_default_account()  # N=5, B=5%, cap=$480 auto
            grp_init = {
                "name": GEMINI_GROUP,
                "buckets": [{"window": "weekly", "remaining_pct": 95.0, "reset_time": "2026-12-15T12:15:17Z"}],
            }
            led, m1, _ = evaluate_group_dual_source(
                account=acct, group_dict=grp_init, ledger=None, transcript_ledger=tl,
                is_active_account=True, now_ts=t_install, record_official_sample=True,
            )
            self.assertTrue(m1["started_mid_cycle"])
            self.assertAlmostEqual(m1["my_used_pct"], 0.0, places=2)
            self.assertAlmostEqual(m1["others_used_pct"], 5.0, places=2)

            # After install: user spends $9.6 (= 2.0% of $480), while other family members ALSO spend 3.0%
            # Official drops 95.0% -> 90.0% (total used = 10.0%: 2.0% me + 8.0% others)
            _write_transcript_lines(
                home, "conv-after-install",
                [{"step_index": 1, "created_at": "2026-12-09T11:00:00Z", "model": "gemini-4-neon-xhigh", "input_tokens": 6_400_000, "output_tokens": 0, "cache_read_tokens": 0}],
            )
            tl.scan_incremental(now_ts=t_install + 3600)
            grp_later = {
                "name": GEMINI_GROUP,
                "buckets": [{"window": "weekly", "remaining_pct": 90.0, "reset_time": "2026-12-15T12:15:17Z"}],
            }
            led, m2, _ = evaluate_group_dual_source(
                account=acct, group_dict=grp_later, ledger=led, transcript_ledger=tl,
                is_active_account=True, now_ts=t_install + 3600, record_official_sample=True,
            )
            self.assertAlmostEqual(m2["my_used_pct"], 2.0, places=2)
            self.assertAlmostEqual(m2["others_used_pct"], 8.0, places=2)
            self.assertAlmostEqual(m2["weekly_remaining_pct"], 90.0, places=2)
            self.assertAlmostEqual(m2["effective_capacity_usd"], 480.0, places=1)

    def test_physical_conservation_auto_calibration_fixes_underestimated_capacity(self) -> None:
        """Reproduces today's real scenario: $180 initial prior, user spends $22.5 while official only drops 4.8%."""
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            tl = TranscriptLedger(user_home=home)

            acct = make_default_account()
            acct["member_count"] = 5
            acct["reserve_buffer_pct"] = 5.0
            acct["capacity_mode"] = "auto"
            acct["weekly_capacity_usd"] = 180.0  # Intentionally underestimated prior!
            t0 = datetime(2026, 12, 9, 4, 0, 0, tzinfo=timezone.utc).timestamp()

            def grp(w_pct: float):
                return {
                    "name": GEMINI_GROUP,
                    "buckets": [{"window": "weekly", "remaining_pct": w_pct, "reset_time": "2026-12-15T12:15:17Z"}],
                }

            # Anchor at 94.8%
            led, m, _ = evaluate_group_dual_source(
                account=acct, group_dict=grp(94.8), ledger=None, transcript_ledger=tl,
                is_active_account=True, now_ts=t0, record_official_sample=True,
            )
            self.assertAlmostEqual(m["effective_capacity_usd"], 180.0)

            # User spends $22.50 locally (15M neon input @ $1.50/M), while official only drops 94.8% -> 90.0% (-4.8%)
            _write_transcript_lines(
                home,
                "conv-real",
                [
                    {"step_index": 1, "created_at": "2026-12-09T06:00:00Z", "model": "gemini-4-neon-xhigh", "input_tokens": 15_000_000, "output_tokens": 0, "cache_read_tokens": 0},
                ],
            )
            tl.scan_incremental(now_ts=t0 + 7200)

            # Stale 5-second local recompute (record_official_sample=False) MUST NOT falsely spike capacity!
            led_stale, m_stale, _ = evaluate_group_dual_source(
                account=acct, group_dict=grp(94.8), ledger=led, transcript_ledger=tl,
                is_active_account=True, now_ts=t0 + 7100, record_official_sample=False,
            )
            self.assertAlmostEqual(m_stale["effective_capacity_usd"], 180.0)

            # Feed 3 official readings around 90.0% (with ±0.6% shard jitter)
            for w in (89.5, 90.5, 90.0):
                led, m, _ = evaluate_group_dual_source(
                    account=acct, group_dict=grp(w), ledger=led, transcript_ledger=tl,
                    is_active_account=True, now_ts=t0 + 7200, record_official_sample=True,
                )

            # With SHARD_TOLERANCE_PCT=1.2%, proven lower bound raises $180 -> ~$375–$410 (safely below real ~$480)
            self.assertGreaterEqual(m["effective_capacity_usd"], 370.0)
            self.assertLessEqual(m["effective_capacity_usd"], 480.0)
            # So my_used_pct is ~5.5%–6.1% instead of bogus 12.5%!
            self.assertLessEqual(m["my_used_pct"], 6.2)

    def test_legacy_migrated_ledger_resyncs_anchor_without_spiking(self) -> None:
        """Migrating a v2.0 ledger with historical local spend + stale anchor must resync instead of spiking capacity."""
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            tl = TranscriptLedger(user_home=home)
            t0 = datetime(2026, 12, 9, 4, 0, 0, tzinfo=timezone.utc).timestamp()
            _write_transcript_lines(
                home, "conv-old",
                [{"step_index": 1, "created_at": "2026-12-09T05:00:00Z", "model": "gemini-4-neon-xhigh", "input_tokens": 10_000_000, "output_tokens": 0, "cache_read_tokens": 0}],
            )
            tl.scan_incremental(now_ts=t0 + 7200)

            acct = make_default_account()
            acct["member_count"] = 5
            acct["capacity_mode"] = "auto"
            acct["weekly_capacity_usd"] = 480.0
            legacy_ledger = {
                "cycle_reset_time": "2026-12-15T12:15:17Z",
                "cycle_start_ts": t0 - 86400,
                "tracking_windows": [[t0, None]],
                "calibration_offset_pct": 0.0,
                "cal_anchor_official_rem": 89.5,
                "cal_anchor_local_usd": 0.0,  # Mismatched v2.0 anchor!
                "auto_capacity_usd": 480.0,
                "recent_official_rems": [89.5],
                "last_official_weekly_pct": 89.5,
                "last_update_ts": t0 + 7000,
            }
            grp = {
                "name": GEMINI_GROUP,
                "buckets": [{"window": "weekly", "remaining_pct": 89.9, "reset_time": "2026-12-15T12:15:17Z"}],
            }
            new_led, m, _ = evaluate_group_dual_source(
                account=acct, group_dict=grp, ledger=legacy_ledger, transcript_ledger=tl,
                is_active_account=True, now_ts=t0 + 7200, record_official_sample=True,
            )
            self.assertTrue(new_led.get("cal_anchor_synced"))
            self.assertAlmostEqual(new_led["cal_anchor_local_usd"], 15.0, places=2)
            # Capacity MUST stay at 480.0 instead of spiking to $1000+!
            self.assertAlmostEqual(m["effective_capacity_usd"], 480.0, places=1)

    def test_multi_account_switch_caches_old_and_resumes_on_return(self) -> None:
        """Switching Account A -> Account B -> Account A preserves & reuses Account A's exact prior record!"""
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            store = ConfigStore(data_dir=home / "data")
            eng = QuotaEngine(store, user_home=home)

            t0 = datetime(2026, 12, 9, 4, 0, 0, tzinfo=timezone.utc).timestamp()
            # Helper to inject simulated official poll for active account
            def fake_poll(weekly_pct: float, reset_str: str, now_ts: float):
                snap_dict = {
                    "fetched_ts": now_ts,
                    "source": "agy_cli",
                    "groups": [
                        {
                            "name": GEMINI_GROUP,
                            "buckets": [{"window": "weekly", "remaining_pct": weekly_pct, "reset_time": reset_str}],
                        }
                    ],
                }
                eng.default_transcript.scan_incremental(now_ts=now_ts)
                def _apply(cfg):
                    aid = cfg["active_account_id"]
                    acct = next(a for a in cfg["accounts"] if a["id"] == aid)
                    target = eng._handle_detected_account_switch(cfg, acct, snap_dict, now_ts)
                    target["last_snapshot"] = snap_dict
                    ledgers = target.setdefault("ledgers", {})
                    for g in snap_dict["groups"]:
                        nl, _, _ = evaluate_group_dual_source(
                            account=target, group_dict=g, ledger=ledgers.get(g["name"]),
                            transcript_ledger=eng.default_transcript, is_active_account=True,
                            now_ts=now_ts, allow_mutate_windows=True, record_official_sample=True,
                        )
                        ledgers[g["name"]] = nl
                store.update_config(_apply)
                eng._recompute_from_cache()
                return eng.get_dashboard_state()["active_account"]["primary"]

            # 1. Start on Account A (reset Dec 15), spend $9.6 (= 2.0% of $480 -> 6.4M neon input @ $1.5/M)
            p_a1 = fake_poll(95.0, "2026-12-15T12:15:17Z", t0)
            self.assertAlmostEqual(p_a1["my_used_pct"], 0.0, places=2)

            _write_transcript_lines(
                home, "conv-a",
                [{"step_index": 1, "created_at": "2026-12-09T04:10:00Z", "model": "gemini-4-neon-xhigh", "input_tokens": 6_400_000, "output_tokens": 0, "cache_read_tokens": 0}],
            )
            p_a2 = fake_poll(93.0, "2026-12-15T12:15:17Z", t0 + 900)
            self.assertAlmostEqual(p_a2["my_used_pct"], 2.0, places=2)

            # 2. User switches Antigravity to Account B (reset Dec 13) at t0 + 1000 -> Account A cached & frozen!
            p_b1 = fake_poll(80.0, "2026-12-13T04:29:05Z", t0 + 1000)
            self.assertAlmostEqual(p_b1["my_used_pct"], 0.0, places=2)

            # While on Account B, user spends $19.2 (= 4.0% of $480 -> 12.8M neon input) -> MUST count on B ONLY!
            _write_transcript_lines(
                home, "conv-b",
                [{"step_index": 1, "created_at": "2026-12-09T04:30:00Z", "model": "gemini-4-neon-xhigh", "input_tokens": 12_800_000, "output_tokens": 0, "cache_read_tokens": 0}],
            )
            p_b2 = fake_poll(76.0, "2026-12-13T04:29:05Z", t0 + 2000)
            self.assertAlmostEqual(p_b2["my_used_pct"], 4.0, places=2)

            # 3. User switches BACK to Account A (reset Dec 15) at t0 + 2500 -> resumes Account A at EXACT 2.0%!
            p_a3 = fake_poll(93.0, "2026-12-15T12:15:17Z", t0 + 2500)
            self.assertAlmostEqual(p_a3["my_used_pct"], 2.0, places=2)

            # Spend another $4.8 (+1.0% -> 3.2M neon input) on Account A -> total on Account A is now 3.0%!
            _write_transcript_lines(
                home, "conv-a",
                [{"step_index": 2, "created_at": "2026-12-09T04:50:00Z", "model": "gemini-4-neon-xhigh", "input_tokens": 3_200_000, "output_tokens": 0, "cache_read_tokens": 0}],
                append=True,
            )
            p_a4 = fake_poll(92.0, "2026-12-15T12:15:17Z", t0 + 3200)
            self.assertAlmostEqual(p_a4["my_used_pct"], 3.0, places=2)

            # Switch back to Account B again -> resumes Account B at EXACT 4.0%!
            p_b3 = fake_poll(76.0, "2026-12-13T04:29:05Z", t0 + 3500)
            self.assertAlmostEqual(p_b3["my_used_pct"], 4.0, places=2)

    def test_targeted_ai_proxy_gate_blocks_ai_allows_non_ai_and_loopback(self) -> None:
        self.assertTrue(is_ai_upstream_host("generativelanguage.googleapis.com"))
        self.assertTrue(is_ai_upstream_host("cloudcode-pa.googleapis.com"))
        self.assertTrue(is_ai_upstream_host("antigravity.google"))
        self.assertTrue(is_ai_upstream_host("api.anthropic.com"))
        self.assertFalse(is_ai_upstream_host("github.com"))
        self.assertFalse(is_ai_upstream_host("localhost"))
        self.assertFalse(is_ai_upstream_host("127.0.0.1"))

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

            # AI upstream host -> blocked with HTTP 503
            with socket.create_connection(("127.0.0.1", gate_port), timeout=5) as s:
                s.sendall(b"CONNECT cloudcode-pa.googleapis.com:443 HTTP/1.1\r\nHost: cloudcode-pa.googleapis.com:443\r\n\r\n")
                resp = s.recv(1024)
            self.assertIn(b"503 Service Unavailable", resp)

            # Loopback -> still allowed
            with socket.create_connection(("127.0.0.1", gate_port), timeout=5) as s:
                s.sendall(f"CONNECT 127.0.0.1:{echo_port} HTTP/1.1\r\nHost: 127.0.0.1:{echo_port}\r\n\r\n".encode("ascii"))
                self.assertIn(b"200 Connection Established", s.recv(1024))
                s.sendall(b"ping")
                self.assertEqual(s.recv(1024), b"ECHO:ping")

            # Remind mode -> immediately unblocks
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

    def test_solo_and_five_hour_unrestricted(self) -> None:
        acct = make_default_account()
        acct["member_count"] = 1
        acct["reserve_buffer_pct"] = 5.0
        snap = parse_agy_usage_json(SAMPLE_AGY_JSON).to_dict()
        _, m, _ = evaluate_group_dual_source(
            account=acct, group_dict=snap["groups"][0], ledger=None,
            transcript_ledger=None, is_active_account=True, now_ts=1796790000.0,
        )
        self.assertEqual(m["status"], "normal")
        self.assertAlmostEqual(m["my_used_pct"], 20.0, places=2)
        self.assertAlmostEqual(m["five_h_remaining_pct"], 0.0, places=2)

    def test_diagnostics_logging_redaction_and_zip_export(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            logs_dir = Path(td) / "logs"
            diag = DiagnosticLogger(logs_dir=logs_dir)

            # Verify privacy redaction across paths, emails, proxy creds, and tokens
            dirty = (
                r"Failed reading C:\Users\AliceReal\.gemini\bin\agy.exe "
                r"via http://alice:supersecret@127.0.0.1:7897 for alice@example.com "
                r"token=ghp_1234567890abcdef123456"
            )
            cleaned = sanitize_text(dirty)
            self.assertNotIn("AliceReal", cleaned)
            self.assertNotIn("supersecret", cleaned)
            self.assertNotIn("alice@example.com", cleaned)
            self.assertNotIn("ghp_1234567890", cleaned)
            self.assertIn("<USER>", cleaned)
            self.assertIn("<EMAIL>", cleaned)
            self.assertIn("<TOKEN>", cleaned)

            # Log operational error and usage record
            diag.info("app", "Started cleanly", port=18765)
            diag.error("poll", dirty, account_id="acct-default")
            diag.record_usage(
                "poll",
                account_id="acct-default",
                group=GEMINI_GROUP,
                weekly_rem_pct=88.5,
                five_h_rem_pct=94.2,
                my_used_pct=2.2,
                local_cost_usd=9.9,
                effective_cap_usd=450.0,
                status="normal",
            )

            stats = diag.get_stats()
            self.assertEqual(stats["usage_events"], 1)
            self.assertEqual(stats["recent_error_count"], 1)

            cfg = {
                "schema_version": 5,
                "proxy": {"mode": "custom", "custom_url": "http://u:pass@127.0.0.1:7897"},
                "launcher": {"agy_path": r"C:\Users\AliceReal\.gemini\bin\agy.exe"},
                "accounts": [
                    {
                        "id": "acct-default",
                        "name": "Alice Personal Family",
                        "member_count": 5,
                        "reserve_buffer_pct": 5.0,
                        "last_error": dirty,
                        "provider_config": {"ccswitch_name": "AliceWork"},
                    }
                ],
            }
            safe_cfg = sanitize_config(cfg)
            self.assertEqual(safe_cfg["accounts"][0]["name"], "Account-1")
            self.assertEqual(safe_cfg["accounts"][0]["provider_config"]["ccswitch_name"], "CCSwitch-1")
            self.assertNotIn("AliceReal", json.dumps(safe_cfg))
            self.assertNotIn("pass@", json.dumps(safe_cfg))

            fake_state = {
                "accounts": [{"id": "acct-default", "name": "Alice Personal Family"}],
                "active_account": {
                    "id": "acct-default",
                    "name": "Alice Personal Family",
                    "member_count": 5,
                    "reserve_buffer_pct": 5.0,
                    "sprint_hours": 36,
                    "enforcement_mode": "interrupt",
                    "primary": {
                        "group_name": GEMINI_GROUP,
                        "status": "normal",
                        "weekly_remaining_pct": 88.5,
                        "five_h_remaining_pct": 94.2,
                        "my_used_pct": 2.2,
                        "others_used_pct": 9.3,
                        "local_available_pct": 88.4,
                        "local_cost_usd": 9.9,
                        "local_requests": 100,
                        "capacity_mode": "auto",
                        "effective_capacity_usd": 450.0,
                        "suggested_capacity_usd": 437.2,
                    },
                },
                "proxy_gate": {"running": True, "blocked": False, "blocked_count": 0},
            }

            raw_zip = diag.build_diagnostic_zip_bytes(fake_state, cfg)
            with zipfile.ZipFile(io.BytesIO(raw_zip), "r") as zf:
                names = set(zf.namelist())
                self.assertEqual(
                    names,
                    {"summary.md", "config_sanitized.json", "state_sanitized.json", "app.log", "usage_history.jsonl"},
                )
                for name in names:
                    content = zf.read(name).decode("utf-8")
                    self.assertNotIn("AliceReal", content, f"Leaked username in {name}")
                    self.assertNotIn("Alice Personal", content, f"Leaked account name in {name}")
                    self.assertNotIn("alice@example.com", content, f"Leaked email in {name}")
                    self.assertNotIn("supersecret", content, f"Leaked proxy secret in {name}")
                    self.assertNotIn("ghp_1234567890", content, f"Leaked token in {name}")

    @unittest.skipUnless(os.name == "nt", "Windows Job Object test")
    def test_single_process_job_blocks_grandchild_spawn(self) -> None:
        """Win32 Job Object with ActiveProcessLimit=1 prevents agy --bg-updater console flashes."""
        child_code = (
            "import subprocess, sys, time\n"
            "time.sleep(0.15)\n"
            "try:\n"
            "    subprocess.Popen([sys.executable, '-c', 'pass']).wait(timeout=5)\n"
            "    print('SPAWNED')\n"
            "except OSError as e:\n"
            "    print('BLOCKED', getattr(e, 'winerror', -1))\n"
        )
        proc = subprocess.Popen(
            [sys.executable, "-c", child_code],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            creationflags=0x08000000,
        )
        job = _attach_single_process_job(proc)
        self.assertIsNotNone(job)
        try:
            out, err = proc.communicate(timeout=10)
        finally:
            _close_win_job(job)
        self.assertEqual(proc.returncode, 0, err)
        self.assertIn("BLOCKED", out)


if __name__ == "__main__":
    unittest.main()
