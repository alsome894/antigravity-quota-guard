"""Comprehensive unit & integration tests for v2.1 Hybrid Auto-Calibrating Engine,
Multi-Account Cache & Resume, Targeted AI Proxy Gate, and Lightweight TranscriptLedger.
"""

from __future__ import annotations

import copy
import http.client
import io
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import uuid
import zipfile
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import app as dashboard
from core.config import ConfigStore, make_default_account
from core.diagnostics import DiagnosticLogger, sanitize_config, sanitize_state, sanitize_text
from core.enforcer import ExternalEnforcer
from core.engine import (
    PRICING_VERSION,
    SETTLEMENT_LAG_SEC,
    QuotaEngine,
    compute_personal_cap_pct,
    evaluate_group_dual_source,
    parse_iso_utc,
)
from core.proxy_gate import LocalProxyGate, _parse_proxy_host_port, is_ai_upstream_host
from core.quota_provider import _run_single_process, fetch_snapshot_file, parse_agy_usage_json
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


@contextmanager
def _test_temp_dir():
    """Use inherited ACLs for synthetic fixtures on restricted Windows runners."""
    if os.name != "nt":
        with tempfile.TemporaryDirectory() as folder:
            yield folder
        return
    root = Path(tempfile.gettempdir()).resolve()
    folder = root / f"aqg-test-{uuid.uuid4().hex}"
    folder.mkdir()
    try:
        yield str(folder)
    finally:
        if folder.resolve() == folder and folder.parent == root:
            shutil.rmtree(folder)


class TestHybridQuotaGuardV21(unittest.TestCase):
    def test_fair_share_1_to_6_members(self) -> None:
        self.assertAlmostEqual(compute_personal_cap_pct(1, 5.0), 95.0)
        self.assertAlmostEqual(compute_personal_cap_pct(5, 5.0), 19.0)
        self.assertAlmostEqual(compute_personal_cap_pct(6, 4.0), 16.0)

    def test_transcript_ledger_incremental_and_retention(self) -> None:
        self.assertEqual(classify_model_group("gemini-4-neon-xhigh"), GEMINI_GROUP)
        self.assertEqual(classify_model_group("claude-opus-5-5-high"), THIRD_PARTY_GROUP)
        self.assertAlmostEqual(estimate_turn_cost_usd("gemini-4-neon-xhigh", 1_000_000, 0, 0), 1.5, places=4)

        with _test_temp_dir() as td:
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
        with _test_temp_dir() as td:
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
            for elapsed in (3600 + SETTLEMENT_LAG_SEC, 3660 + SETTLEMENT_LAG_SEC):
                led, m2, _ = evaluate_group_dual_source(
                    account=acct, group_dict=grp_later, ledger=led, transcript_ledger=tl,
                    is_active_account=True, now_ts=t_install + elapsed, record_official_sample=True,
                )
            self.assertAlmostEqual(m2["my_used_pct"], 2.0, places=2)
            self.assertAlmostEqual(m2["others_used_pct"], 8.0, places=2)
            self.assertAlmostEqual(m2["weekly_remaining_pct"], 90.0, places=2)
            self.assertAlmostEqual(m2["effective_capacity_usd"], 480.0, places=1)

    def test_physical_conservation_auto_calibration_fixes_underestimated_capacity(self) -> None:
        """Reproduces today's real scenario: $180 initial prior, user spends $22.5 while official only drops 4.8%."""
        with _test_temp_dir() as td:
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
                    is_active_account=True, now_ts=t0 + 7200 + SETTLEMENT_LAG_SEC, record_official_sample=True,
                )

            # With SHARD_TOLERANCE_PCT=1.2%, proven lower bound raises $180 -> ~$375–$410 (safely below real ~$480)
            self.assertGreaterEqual(m["effective_capacity_usd"], 370.0)
            self.assertLessEqual(m["effective_capacity_usd"], 480.0)
            # So my_used_pct is ~5.5%–6.1% instead of bogus 12.5%!
            self.assertLessEqual(m["my_used_pct"], 6.2)

    def test_legacy_migrated_ledger_resyncs_anchor_without_spiking(self) -> None:
        """Migrating a v2.0 ledger with historical local spend + stale anchor must resync instead of spiking capacity."""
        with _test_temp_dir() as td:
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
        with _test_temp_dir() as td:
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
        with _test_temp_dir() as td:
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
            "import os, subprocess, sys\n"
            "try:\n"
            "    subprocess.run([sys.executable, '-c', 'pass'], timeout=5, creationflags=subprocess.CREATE_NO_WINDOW)\n"
            "    print('SPAWNED')\n"
            "except OSError as e:\n"
            "    print('BLOCKED', getattr(e, 'winerror', -1))\n"
            "assert sys.stdin.buffer.read() == b''\n"
            "sys.stdout.buffer.write(os.environ['TEST_JOB_VALUE'].encode('utf-8'))\n"
            "sys.stderr.buffer.write(b'x' * 65536)\n"
        )
        for _ in range(3):
            result = _run_single_process([sys.executable, "-c", child_code], dict(os.environ, TEST_JOB_VALUE="额度"), 10)
            self.assertEqual(result.returncode, 0)
            self.assertIn("BLOCKED", result.stdout)
            self.assertNotIn("SPAWNED", result.stdout)
            self.assertIn("额度", result.stdout)
            self.assertEqual(len(result.stderr), 65536)

    @unittest.skipUnless(os.name == "nt", "Windows Job Object test")
    def test_single_process_job_times_out_and_closes_handles(self) -> None:
        import ctypes
        from ctypes import wintypes

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.GetCurrentProcess.restype = wintypes.HANDLE
        kernel32.GetProcessHandleCount.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
        kernel32.GetProcessHandleCount.restype = wintypes.BOOL

        def handle_count():
            count = wintypes.DWORD()
            self.assertTrue(kernel32.GetProcessHandleCount(kernel32.GetCurrentProcess(), ctypes.byref(count)))
            return count.value

        args = [sys.executable, "-c", "import os, time; os.write(1, b'x'*65536); time.sleep(30)"]
        before = handle_count()
        for _ in range(3):
            start = time.monotonic()
            with self.assertRaises(subprocess.TimeoutExpired):
                _run_single_process(args, dict(os.environ), 0.3)
            self.assertLess(time.monotonic() - start, 5)
        self.assertLessEqual(handle_count(), before)


class TestReliabilityV230(unittest.TestCase):
    NOW = datetime(2026, 12, 10, tzinfo=timezone.utc).timestamp()

    @staticmethod
    def iso(ts):
        return datetime.fromtimestamp(ts, timezone.utc).isoformat()

    def group(self, rem, reset=None):
        return {"name": GEMINI_GROUP, "buckets": [{"window": "weekly", "remaining_pct": rem,
                "reset_time": reset if reset is not None else self.iso(self.NOW + 86400)}]}

    def sample(self, acct, rem, *, ledger=None, clock=None, transcript=None, reset=None, fresh=True):
        return evaluate_group_dual_source(
            account=acct, group_dict=self.group(rem, reset), ledger=ledger, transcript_ledger=transcript,
            is_active_account=True, now_ts=self.NOW if clock is None else clock, record_official_sample=fresh,
        )

    def turn(self, ts, step, tokens):
        return {"step_index": step, "created_at": self.iso(ts), "model": "gemini-4-neon-xhigh", "input_tokens": tokens}

    def test_pending_spend_and_shard_bounce_do_not_shrink_others(self) -> None:
        with _test_temp_dir() as td:
            root = Path(td)
            tl = TranscriptLedger(root)
            acct = make_default_account()
            t0 = self.NOW
            led, _, _ = self.sample(acct, 21.57, transcript=tl)
            _write_transcript_lines(root, "family", [self.turn(t0 + 10, 1, 8_000_000)])
            tl.scan_incremental(now_ts=t0 + 20)
            led, pending, _ = self.sample(acct, 22.17, ledger=led, clock=t0 + 60, transcript=tl)
            self.assertEqual(pending["others_used_pct"], 78.43)
            self.assertEqual(pending["my_pending_pct"], pending["my_used_pct"])
            self.assertGreater(pending["my_pending_pct"], 0)
            led, settled, _ = self.sample(acct, 21.57, ledger=led, clock=t0 + 2710, transcript=tl)
            self.assertEqual(settled["others_used_pct"], pending["others_used_pct"])
            self.assertEqual(settled["my_pending_pct"], 0)
            for clock in (t0 + 2800, t0 + 2900):
                led, burned, _ = self.sample(acct, 15.0, ledger=led, clock=clock, transcript=tl)
            self.assertGreater(burned["others_used_pct"], settled["others_used_pct"])

    def test_capacity_uses_settled_delta_at_exact_cutoff(self) -> None:
        with _test_temp_dir() as td:
            root = Path(td)
            tl = TranscriptLedger(root)
            t0 = self.NOW
            acct = make_default_account()
            acct["weekly_capacity_usd"] = 180.0
            led, _, _ = self.sample(acct, 94.8, transcript=tl)
            turn_ts = t0 + 60
            _write_transcript_lines(root, "settlement", [self.turn(turn_ts, 1, 15_000_000)])
            tl.scan_incremental(now_ts=turn_ts)
            led, pending, _ = self.sample(acct, 90, ledger=led, clock=turn_ts + 2400, transcript=tl)
            self.assertEqual(pending["effective_capacity_usd"], 180)
            self.assertIsNone(pending["suggested_capacity_usd"])
            self.assertEqual(pending["my_pending_pct"], 12.5)
            led, settled, _ = self.sample(acct, 90, ledger=led, clock=turn_ts + SETTLEMENT_LAG_SEC, transcript=tl)
            self.assertEqual(led["auto_capacity_usd"], 375)
            self.assertEqual(settled["my_pending_pct"], 0)
            self.assertAlmostEqual(settled["suggested_capacity_usd"], 468.8)

    def test_idle_burn_reanchors_and_small_suggestion_is_suppressed(self) -> None:
        with _test_temp_dir() as td:
            root = Path(td)
            tl = TranscriptLedger(root)
            acct = make_default_account()
            led, _, _ = self.sample(acct, 95, transcript=tl)
            led["suggested_capacity_usd"] = 500
            t1 = self.NOW + 600
            led, idle, _ = self.sample(acct, 75, ledger=led, clock=t1, transcript=tl)
            self.assertEqual(led["cal_anchor_official_rem"], 75)
            self.assertEqual(led["cal_anchor_local_usd"], 0)
            self.assertEqual(led["cal_anchor_ts"], t1)
            self.assertIsNone(idle["suggested_capacity_usd"])
            _write_transcript_lines(root, "idle", [self.turn(t1 + 1, 1, 7_000_000)])
            tl.scan_incremental(now_ts=t1 + 1)
            _, low_hint, _ = self.sample(acct, 65, ledger=led, clock=t1 + 2701, transcript=tl)
            self.assertIsNone(low_hint["suggested_capacity_usd"])
            _, valid_hint, _ = self.sample(acct, 73, ledger=led, clock=t1 + 2701, transcript=tl)
            self.assertEqual(valid_hint["suggested_capacity_usd"], 525)

    def test_manual_anchor_survives_first_snapshot_and_capacity_edit(self) -> None:
        with _test_temp_dir() as td, patch("core.engine.time.time") as clock:
            root = Path(td)
            store = ConfigStore(root / "test-config")
            clock.return_value = self.NOW
            engine = QuotaEngine(store, user_home=root)
            aid = store.get_config()["active_account_id"]
            engine.calibrate_usage(aid, GEMINI_GROUP, 12)
            engine._fetch_single_account = Mock(return_value=(aid, parse_agy_usage_json(SAMPLE_AGY_JSON), ""))
            self.assertEqual(engine.trigger_refresh()["active_account"]["primary"]["my_used_pct"], 12)
            clock.return_value += 100
            _write_transcript_lines(root, "manual", [self.turn(clock.return_value, 1, 8_000_000)])
            state = engine.calibrate_usage(aid, GEMINI_GROUP, 13)
            self.assertEqual(state["active_account"]["primary"]["others_used_pct"], 7)
            led = store.get_config()["accounts"][0]["ledgers"][GEMINI_GROUP]
            self.assertEqual(led["manual_anchor_usd"], 12)
            self.assertEqual(led["calibration_offset_pct"], 0)
            store.update_config(lambda cfg: cfg["accounts"][0].update(capacity_mode="manual", weekly_capacity_usd=1200))
            self.assertEqual(engine.recompute_and_notify()["active_account"]["primary"]["my_used_pct"], 13)
            state = engine.reset_local_ledger(aid, GEMINI_GROUP)
            self.assertEqual(state["active_account"]["primary"]["others_used_pct"], 20)

    def test_invalid_and_out_of_order_transcript_records(self) -> None:
        with _test_temp_dir() as td:
            root = Path(td)
            t0 = time.time()
            tl = TranscriptLedger(root, retention_sec=120)
            transcript = _write_transcript_lines(root, "invalid", [self.turn(t0 - 80, 1, 0)])
            with transcript.open("ab") as f:
                f.write(b'{"input_tokens": garbage}\n')
            _write_transcript_lines(root, "invalid", [
                self.turn(t0 - 50, 1, []), self.turn(t0 - 90, 2, "bad"),
                self.turn(t0 - 10, 1, 50_000), self.turn(t0 - 90, 2, 50_000),
            ], append=True)
            self.assertEqual(tl.scan_incremental(now_ts=t0), 2)
            self.assertAlmostEqual(tl.latest_event_ts(), t0 - 10, places=5)
            self.assertEqual(tl.scan_incremental(now_ts=t0 + 60), 0)
            self.assertEqual(tl.summarize(group_name=GEMINI_GROUP, windows=[(0, None)])["requests"], 1)
            self.assertEqual(tl.scan_incremental(now_ts=t0 + 121), 0)
            self.assertEqual(tl.latest_event_ts(), 0)

    def test_sentinel_preserves_capacity_and_rollover_checks_version(self) -> None:
        self.assertIsNone(parse_iso_utc("1970-01-01T00:00:00Z"))
        self.assertIsNone(parse_iso_utc("1970-01-02T00:00:00Z"))
        self.assertEqual(parse_iso_utc("1970-01-02T00:00:01Z"), 86401)
        acct = make_default_account()
        led, _, _ = self.sample(acct, 50)
        led["auto_capacity_usd"] = 700
        unchanged, metrics, rolled = self.sample(acct, 100, ledger=led, reset="1970-01-01T00:00:00Z")
        self.assertFalse(rolled)
        self.assertEqual(metrics["effective_capacity_usd"], 700)
        self.assertEqual(unchanged["cycle_reset_time"], led["cycle_reset_time"])
        for version, capacity in ((PRICING_VERSION - 1, 480), (PRICING_VERSION, 700)):
            result, _, rolled = self.sample(acct, 100, ledger=dict(led, pricing_version=version),
                                           reset=self.iso(self.NOW + 8 * 86400))
            self.assertTrue(rolled)
            self.assertEqual(result["auto_capacity_usd"], capacity)
            self.assertEqual(result["others_confirmed_pct"], 0)

    def test_missing_malformed_and_stale_quota_not_enforced(self) -> None:
        for value in (None, "bad", float("nan"), float("inf"), True):
            with self.subTest(value=value):
                payload = {"command": {"data": {"groups": [{"buckets": [{"remainingFraction": value}]}]}}}
                with self.assertRaises(ValueError):
                    parse_agy_usage_json(payload)
        acct = make_default_account()
        _, missing, _ = evaluate_group_dual_source(
            account=acct, group_dict={"name": GEMINI_GROUP, "buckets": [{"window": "5h", "remaining_pct": 0}]},
            ledger=None, transcript_ledger=None, is_active_account=True, now_ts=self.NOW,
        )
        _, stale, _ = self.sample(dict(acct, last_error="unreachable"), 0, reset=self.iso(self.NOW - 301))
        for metrics in (missing, stale):
            self.assertFalse(metrics["quota_data_reliable"])
            self.assertEqual(metrics["status"], "stale")
        gate = LocalProxyGate(upstream_resolver=lambda: None)
        enforcer = ExternalEnforcer(proxy_gate=gate)
        _, sprint, _ = self.sample(acct, 0)
        self.assertTrue(sprint["is_sprint"])
        self.assertEqual(sprint["status"], "account_exhausted")
        for primary, enabled, blocked in (
            (sprint, True, True), (sprint, False, False), (dict(sprint, status="exhausted"), True, False),
            (dict(sprint, quota_data_reliable=False), True, False), (stale, True, False),
        ):
            enforcer.sync_gate_from_state({"active_account": dict(acct, enabled=enabled, primary=primary)})
            self.assertEqual(gate.is_blocked(), blocked)

    def test_repeated_snapshot_does_not_append_official_sample(self) -> None:
        with _test_temp_dir() as td, patch("core.engine.probe_ccswitch_status", return_value={}):
            root = Path(td)
            store = ConfigStore(root / "test-config")
            snapshot_path = root / "snapshot.json"
            snapshot_path.write_text(json.dumps(SAMPLE_AGY_JSON), encoding="utf-8")
            self.assertEqual(fetch_snapshot_file(str(snapshot_path)).fetched_ts,
                             fetch_snapshot_file(str(snapshot_path)).fetched_ts)
            store.update_config(lambda cfg: cfg["accounts"][0].update(
                provider_type="snapshot_file", provider_config={"snapshot_path": str(snapshot_path)},
            ))
            engine = QuotaEngine(store, user_home=root)
            for _ in range(4):
                engine.trigger_refresh()
            led = store.get_config()["accounts"][0]["ledgers"][GEMINI_GROUP]
            self.assertEqual(led["recent_official_rems"], [80.0])

    def test_target_poll_of_inactive_card_does_not_autoswitch(self) -> None:
        with _test_temp_dir() as td, patch("core.engine.probe_ccswitch_status", return_value={}):
            root = Path(td)
            store = ConfigStore(root / "test-config")
            active_id = store.get_config()["active_account_id"]
            inactive = make_default_account(name="Secondary card")
            store.update_config(lambda cfg: cfg["accounts"].append(inactive))
            engine = QuotaEngine(store, user_home=root)
            engine._fetch_single_account = Mock(return_value=(inactive["id"], parse_agy_usage_json(SAMPLE_AGY_JSON), ""))
            with patch.object(engine, "_handle_detected_account_switch") as auto_switch:
                engine.trigger_refresh(inactive["id"])
                auto_switch.assert_not_called()
            self.assertEqual(store.get_config()["active_account_id"], active_id)
            self.assertIsNotNone(store.get_config()["accounts"][1]["last_snapshot"])

    def test_proxy_allows_non_ai_and_rejects_unsupported_upstream_schemes(self) -> None:
        for host in ("storage.googleapis.com", "fonts.googleapis.com", "www.googleapis.com", "notopenai.com"):
            self.assertFalse(is_ai_upstream_host(host))
        for host in ("aiplatform.googleapis.com", "daily-cloudcode-pa.googleapis.com",
                     "region.cloudcode-pa.googleapis.com", "model.antigravity.google"):
            self.assertTrue(is_ai_upstream_host(host))
        for scheme in ("socks5", "socks4", "https"):
            self.assertIsNone(_parse_proxy_host_port(f"{scheme}://127.0.0.1:1080"))
        self.assertEqual(_parse_proxy_host_port("127.0.0.1:8080"), ("127.0.0.1", 8080))
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            listener.settimeout(3)
            upstream_port = listener.getsockname()[1]
            gate = LocalProxyGate(upstream_resolver=lambda: f"http://127.0.0.1:{upstream_port}", preferred_port=0)
            self.addCleanup(gate.stop)
            address = ("127.0.0.1", gate.start())
            gate.set_blocked(True)
            for host in ("cloudcode-pa.googleapis.com", "generativelanguage.googleapis.com"):
                with socket.create_connection(address, timeout=3) as client:
                    client.sendall(f"CONNECT {host}:443 HTTP/1.1\r\nHost: {host}\r\n\r\n".encode())
                    self.assertIn(b"503 Service Unavailable", client.recv(4096))
            with socket.create_connection(address, timeout=3) as client:
                client.sendall(b"CONNECT storage.googleapis.com:443 HTTP/1.1\r\nHost: storage.googleapis.com\r\n\r\n")
                conn, _ = listener.accept()
                with conn:
                    conn.settimeout(3)
                    self.assertIn(b"storage.googleapis.com:443", conn.recv(4096))
                    conn.sendall(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                    self.assertIn(b"200 Connection Established", client.recv(4096))
                    gate.stop()
                    self.assertEqual(client.recv(4096), b"")

    def test_proxy_direct_http_closes_headers_and_forwards_only_one_request(self) -> None:
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            listener.settimeout(3)
            host = f"127.0.0.1:{listener.getsockname()[1]}"
            gate = LocalProxyGate(upstream_resolver=lambda: None, preferred_port=0)
            self.addCleanup(gate.stop)
            with socket.create_connection(("127.0.0.1", gate.start()), timeout=3) as client:
                client.sendall((f"POST http://{host}/example HTTP/1.1\r\nHost: invalid.test\r\n"
                                "Connection: keep-alive\r\nProxy-Connection: keep-alive\r\nContent-Length: 2\r\n\r\n"
                                "okGET /ignored HTTP/1.1\r\n\r\n").encode())
                conn, _ = listener.accept()
                with conn, conn.makefile("rb") as upstream:
                    conn.settimeout(3)
                    self.assertEqual(upstream.readline(), b"POST /example HTTP/1.1\r\n")
                    headers = []
                    for line in iter(upstream.readline, b"\r\n"):
                        self.assertTrue(line)
                        headers.append(line)
                    self.assertIn(f"Host: {host}\r\n".encode(), headers)
                    self.assertIn(b"Connection: close\r\n", headers)
                    self.assertIn(b"Proxy-Connection: close\r\n", headers)
                    self.assertNotIn(b"Host: invalid.test\r\n", headers)
                    self.assertEqual(upstream.read(2), b"ok")
                    conn.settimeout(0.1)
                    with self.assertRaises(TimeoutError):
                        upstream.read(1)
                    conn.settimeout(3)
                    conn.sendall(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
                    self.assertIn(b"204 No Content", client.recv(4096))

    def test_proxy_block_during_dial_drops_ai_before_handshake(self) -> None:
        dial_started, allow_dial = threading.Event(), threading.Event()
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            listener.settimeout(3)
            real_connect = socket.create_connection
            upstream = listener.getsockname()
            gate = LocalProxyGate(upstream_resolver=lambda: f"http://127.0.0.1:{upstream[1]}", preferred_port=0)
            self.addCleanup(gate.stop)
            address = ("127.0.0.1", gate.start())

            def connect(dest, timeout):
                if dest == upstream:
                    dial_started.set()
                    if not allow_dial.wait(3):
                        raise TimeoutError
                return real_connect(dest, timeout=timeout)

            with patch("core.proxy_gate.socket.create_connection", side_effect=connect):
                with real_connect(address, timeout=3) as client:
                    client.sendall(b"CONNECT cloudcode-pa.googleapis.com:443 HTTP/1.1\r\n\r\n")
                    try:
                        self.assertTrue(dial_started.wait(3))
                        gate.set_blocked(True)
                        gate.set_blocked(False)
                        self.assertEqual(client.recv(4096), b"")
                    finally:
                        allow_dial.set()
                    conn, _ = listener.accept()
                    with conn:
                        conn.settimeout(3)
                        self.assertEqual(conn.recv(4096), b"")

    def test_diagnostics_scrubs_display_names_credentials_and_paths(self) -> None:
        profile = {"ccswitch_name": "fixture-sensitive-profile", "snapshot_path": "fixture-private-path"}
        acct = {"id": "acct-test", "name": "fixture-account-label", "provider_config": profile}
        original = {
            "accounts": [acct], "active_account": dict(acct), "switch_hint": acct["name"],
            "proxy_gate": {"reason": acct["name"], "block_reason": acct["name"],
                           "url": "socks5://user:pass@localhost:1080"},
        }
        safe = sanitize_state(original)
        self.assertEqual(safe["switch_hint"], "<SWITCH_HINT>")
        self.assertEqual(safe["proxy_gate"]["url"], "socks5://<REDACTED>@localhost:1080")
        for sensitive in ("fixture-account-label", "fixture-sensitive-profile", "fixture-private-path", "user:pass"):
            self.assertNotIn(sensitive, json.dumps(safe))
        self.assertEqual(original["accounts"][0]["provider_config"], profile)

    def test_diagnostic_rotation_counts_incoming_bytes_and_preserves_jsonl(self) -> None:
        with _test_temp_dir() as td:
            logger = DiagnosticLogger(Path(td))
            base = logger.usage_log_path
            base.write_bytes(b'{"old":true}\n')
            backup = base.with_name(base.name + ".1")
            logger._rotate_if_needed(base, base.stat().st_size + 3, 1, 3)
            self.assertFalse(backup.exists())
            with patch("core.diagnostics.USAGE_LOG_MAX_BYTES", base.stat().st_size + 3):
                logger.record_usage("new", detail="额度")
            text = base.read_text(encoding="utf-8")
            self.assertTrue(backup.exists())
            tail = logger._read_rotated_text(base, 1, max_chars=len(text) + 3)
            self.assertEqual(tail, text)
            self.assertEqual(json.loads(tail)["event"], "new")

    def test_config_write_failure_leaves_memory_and_disk_unchanged(self) -> None:
        with _test_temp_dir() as td:
            store = ConfigStore(Path(td))
            initial = store.get_config()
            initial_json = store.config_path.read_bytes()
            with patch.object(store, "_write_json_atomic", side_effect=OSError("simulated write failure")):
                with self.assertRaises(OSError):
                    store.update_config(lambda cfg: cfg["accounts"][0].update(member_count=1))
            self.assertEqual(store.get_config(), initial)
            self.assertEqual(store.config_path.read_bytes(), initial_json)

    def test_config_migration_keeps_polling_intervals_and_unsyncs_cached_anchors(self) -> None:
        with _test_temp_dir() as td:
            root = Path(td)
            cfg = ConfigStore(root).get_config()
            cfg["schema_version"] = 5
            intervals = {"poll_interval_sec": 300, "active_poll_interval_sec": 90, "local_scan_interval_sec": 9}
            cfg["ui"].update(intervals)
            active = cfg["accounts"][0]
            active["ledgers"] = {GEMINI_GROUP: {"cal_anchor_synced": True}}
            active["cycle_cache"] = {"prior": {"ledgers": copy.deepcopy(active["ledgers"])}}
            (root / "config.json").write_text(json.dumps(cfg), encoding="utf-8")
            migrated = ConfigStore(root).get_config()
            self.assertEqual(migrated["schema_version"], 7)
            self.assertEqual({key: migrated["ui"][key] for key in intervals}, intervals)
            active = migrated["accounts"][0]
            self.assertFalse(active["ledgers"][GEMINI_GROUP]["cal_anchor_synced"])
            self.assertFalse(active["cycle_cache"]["prior"]["ledgers"][GEMINI_GROUP]["cal_anchor_synced"])

    def test_duplicate_instance_does_not_initialize_config(self) -> None:
        with (patch.object(sys, "argv", ["app.py", "--no-launch-antigravity"]),
              patch.object(dashboard, "_acquire_single_instance_mutex", return_value=(123, True)),
              patch.object(dashboard, "_release_single_instance_mutex") as release,
              patch.object(dashboard, "ConfigStore") as store,
              patch.object(dashboard, "try_wake_existing_instance", return_value=True)):
            self.assertEqual(dashboard.main(), 0)
            store.assert_not_called()
            release.assert_called_once_with(123)

    @unittest.skipUnless(os.name == "nt", "Windows mutex test")
    def test_named_mutex_identifies_duplicate_handle(self) -> None:
        with patch.object(dashboard, "_SINGLE_INSTANCE_MUTEX_NAME", f"Local\\QuotaGuardTest-{uuid.uuid4().hex}"):
            first, exists = dashboard._acquire_single_instance_mutex()
            try:
                self.assertIsNotNone(first)
                self.assertFalse(exists)
                second, exists = dashboard._acquire_single_instance_mutex()
                try:
                    self.assertIsNotNone(second)
                    self.assertTrue(exists)
                finally:
                    dashboard._release_single_instance_mutex(second)
            finally:
                dashboard._release_single_instance_mutex(first)

    @unittest.skipUnless(os.name == "nt", "Windows dashboard process test")
    def test_dashboard_requires_edge_and_isolated_app_profile(self) -> None:
        profile_arg = f"--user-data-dir={dashboard._DASHBOARD_EDGE_PROFILE}"
        process = Mock()
        mock_psutil = SimpleNamespace(Process=Mock(return_value=process), Error=RuntimeError)
        with patch.dict(sys.modules, psutil=mock_psutil):
            process.name.return_value = "not-edge.exe"
            process.cmdline.return_value = [profile_arg]
            self.assertFalse(dashboard._is_dashboard_edge_process(12))
            process.name.return_value = "msedge.exe"
            process.cmdline.return_value = [f"{profile_arg}-other"]
            self.assertFalse(dashboard._is_dashboard_edge_process(12))
            process.cmdline.return_value = [profile_arg]
            self.assertTrue(dashboard._is_dashboard_edge_process(12))

    def test_dashboard_refuses_bad_host_and_limits_and_transitions_windows(self) -> None:
        with _test_temp_dir() as td:
            app = object.__new__(dashboard.QuotaGuardApp)
            app.store = ConfigStore(Path(td))
            app.engine = Mock()
            app.get_enriched_state = Mock(return_value={})
            app.proxy_gate = Mock()
            app.proxy_gate.status.return_value = {}
            reset = self.iso(self.NOW + 86400)
            app.store.update_config(lambda cfg: cfg["accounts"][0]["ledgers"].update({
                GEMINI_GROUP: {"cycle_reset_time": reset, "tracking_windows": [[self.NOW, None]]},
            }))

            with dashboard.ThreadingHTTPServer(("127.0.0.1", 0), app._make_handler_class()) as server:
                thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
                thread.start()

                def request(method, path, body=None, host="localhost"):
                    conn = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=3)
                    try:
                        conn.request(method, path, json.dumps(body) if body is not None else None, {"Host": host})
                        with conn.getresponse() as response:
                            return response.status, json.loads(response.read())
                    finally:
                        conn.close()

                try:
                    self.assertEqual(request("GET", "/api/health", host="localhost.invalid.test")[0], 400)
                    self.assertEqual(request("GET", "/api/health", host=f"127.0.0.1:{server.server_port}")[0], 200)
                    old_id = app.store.get_config()["active_account_id"]
                    for body in ({"member_count": 0}, {"member_count": 4.5}, {"reserve_buffer_pct": 51},
                                 {"sprint_hours": -1}, {"sprint_hours": True}):
                        self.assertEqual(request("POST", "/api/accounts", body)[0], 400)
                        self.assertEqual(request("PUT", f"/api/accounts/{old_id}", body)[0], 400)
                    status, result = request("POST", "/api/accounts", {"activate": True, "member_count": 6,
                                             "reserve_buffer_pct": 50, "sprint_hours": 168})
                    self.assertEqual(status, 201)
                    cfg = app.store.get_config()
                    self.assertEqual(cfg["active_account_id"], result["account_id"])
                    windows = cfg["accounts"][0]["ledgers"][GEMINI_GROUP]["tracking_windows"]
                    self.assertIsNotNone(windows[-1][1])
                    self.assertEqual(request("DELETE", f"/api/accounts/{result['account_id']}")[0], 200)
                    cfg = app.store.get_config()
                    self.assertEqual(cfg["active_account_id"], old_id)
                    windows = cfg["accounts"][0]["ledgers"][GEMINI_GROUP]["tracking_windows"]
                    self.assertEqual(len(windows), 2)
                    self.assertIsNone(windows[-1][1])
                finally:
                    server.shutdown()
                    thread.join(3)

    def test_failed_bind_does_not_publish_runtime_locks(self) -> None:
        app = object.__new__(dashboard.QuotaGuardApp)
        app.store = Mock()
        app.proxy_gate = Mock()
        app.port = 18765
        with (patch.object(dashboard, "ThreadingHTTPServer", side_effect=OSError("bind failed")),
              patch.object(dashboard, "_write_global_runtime_lock") as publish):
            with self.assertRaises(OSError):
                app.run(open_ui_on_start=False)
            app.store.write_runtime_lock.assert_not_called()
            app.proxy_gate.start.assert_not_called()
            publish.assert_not_called()


if __name__ == "__main__":
    unittest.main()
