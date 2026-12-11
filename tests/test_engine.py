"""Tests for Gemini quota accounting and Windows runtime safeguards."""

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
from core.config import APP_VERSION, DEFAULT_GEMINI_WEEKLY_BUDGET, GEMINI_GROUP, ConfigStore, make_default_account
from core.diagnostics import DiagnosticLogger, sanitize_config, sanitize_state, sanitize_text
from core.enforcer import ExternalEnforcer
from core.engine import (
    WEEK_SECONDS,
    QuotaEngine,
    compute_personal_cap_pct,
    evaluate_gemini_quota,
    parse_iso_utc,
)
from core.proxy_gate import LocalProxyGate, _parse_proxy_host_port, is_ai_upstream_host
from core.quota_provider import _run_single_process, fetch_snapshot_file, parse_agy_usage_json
from core.transcript_ledger import TranscriptLedger, is_gemini_model, resolve_gemini_weights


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


class TestGeminiQuotaGuard(unittest.TestCase):
    def test_fair_share_1_to_6_members(self) -> None:
        self.assertAlmostEqual(compute_personal_cap_pct(1, 5.0), 95.0)
        self.assertAlmostEqual(compute_personal_cap_pct(5, 5.0), 19.0)
        self.assertAlmostEqual(compute_personal_cap_pct(6, 4.0), 16.0)

    def test_transcript_ledger_incremental_and_retention(self) -> None:
        self.assertTrue(is_gemini_model("models/gemini-4-neon-xhigh"))
        self.assertFalse(is_gemini_model("gemini-4-neon-claude"))
        self.assertEqual(resolve_gemini_weights("gemini-4-neon-xhigh"), (1.5, 9.0, 0.075))
        self.assertEqual(resolve_gemini_weights("orchestrator-carbon"), (2.0, 12.0, 0.10))
        self.assertEqual(resolve_gemini_weights("gemini-2.5-flash-lite"), (0.10, 0.40, 0.01))
        for model in ("", "claude-opus-5", "gpt-5", "orchestrator-o3-preview", "gemini-unknown", "unknown"):
            with self.subTest(model=model):
                self.assertIsNone(resolve_gemini_weights(model))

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
            self.assertAlmostEqual(s["units"], 1.5, places=3)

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
                        nl, _, _ = evaluate_gemini_quota(
                            account=target, group_dict=g, ledger=ledgers.get(g["name"]),
                            transcript_ledger=eng.default_transcript, is_active_account=True,
                            now_ts=now_ts, allow_mutate_windows=True,
                        )
                        ledgers[g["name"]] = nl
                store.update_config(_apply)
                with patch("core.engine.time.time", return_value=now_ts):
                    eng._recompute_from_cache()
                return eng.get_dashboard_state()["active_account"]["primary"]

            # 1. Start on Account A (reset Dec 15), spend 12 units (2.0% of 600)
            p_a1 = fake_poll(95.0, "2026-12-15T12:15:17Z", t0)
            self.assertAlmostEqual(p_a1["my_used_pct"], 0.0, places=2)

            _write_transcript_lines(
                home, "conv-a",
                [{"step_index": 1, "created_at": "2026-12-09T04:10:00Z", "model": "gemini-4-neon-xhigh", "input_tokens": 8_000_000, "output_tokens": 0, "cache_read_tokens": 0}],
            )
            p_a2 = fake_poll(93.0, "2026-12-15T12:15:17Z", t0 + 900)
            self.assertAlmostEqual(p_a2["my_used_pct"], 2.0, places=2)

            # 2. User switches Antigravity to Account B (reset Dec 13) at t0 + 1000 -> Account A cached & frozen!
            p_b1 = fake_poll(80.0, "2026-12-13T04:29:05Z", t0 + 1000)
            self.assertAlmostEqual(p_b1["my_used_pct"], 0.0, places=2)

            # While on Account B, user spends 24 units (4.0% of 600) -> MUST count on B ONLY!
            _write_transcript_lines(
                home, "conv-b",
                [{"step_index": 1, "created_at": "2026-12-09T04:30:00Z", "model": "gemini-4-neon-xhigh", "input_tokens": 16_000_000, "output_tokens": 0, "cache_read_tokens": 0}],
            )
            p_b2 = fake_poll(76.0, "2026-12-13T04:29:05Z", t0 + 2000)
            self.assertAlmostEqual(p_b2["my_used_pct"], 4.0, places=2)

            # 3. User switches BACK to Account A (reset Dec 15) at t0 + 2500 -> resumes Account A at EXACT 2.0%!
            p_a3 = fake_poll(93.0, "2026-12-15T12:15:17Z", t0 + 2500)
            self.assertAlmostEqual(p_a3["my_used_pct"], 2.0, places=2)

            # Spend another 6 units (+1.0%) on Account A -> total on Account A is now 3.0%!
            _write_transcript_lines(
                home, "conv-a",
                [{"step_index": 2, "created_at": "2026-12-09T04:50:00Z", "model": "gemini-4-neon-xhigh", "input_tokens": 4_000_000, "output_tokens": 0, "cache_read_tokens": 0}],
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
                        "primary": {"group_name": GEMINI_GROUP, "status": "exhausted", "is_sprint": False,
                                    "quota_data_reliable": True},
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
                        "primary": {"group_name": GEMINI_GROUP, "status": "exhausted", "is_sprint": False,
                                    "quota_data_reliable": True},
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
        ledger, metrics, _ = evaluate_gemini_quota(
            account=acct, group_dict=snap["groups"][0], ledger=None,
            transcript_ledger=None, is_active_account=True, now_ts=1796790000.0,
        )
        self.assertEqual(metrics["status"], "normal")
        self.assertAlmostEqual(metrics["my_used_pct"], 20.0, places=2)
        self.assertEqual(metrics["five_h_remaining_pct"], 0.0)
        gate = Mock()
        ExternalEnforcer(proxy_gate=gate).sync_gate_from_state({"active_account": dict(acct, primary=metrics)})
        gate.set_blocked.assert_called_once_with(False, reason="")
        ledger.update(manual_anchor_pct=23.0, manual_anchor_official_rem=82.0)
        _, anchored, _ = evaluate_gemini_quota(
            account=acct, group_dict=snap["groups"][0], ledger=ledger,
            transcript_ledger=None, is_active_account=True, now_ts=1796790000.0,
        )
        self.assertEqual(anchored["my_used_pct"], 25.0)

    def test_sync_tray_with_missing_quota_percentages(self) -> None:
        app = dashboard.QuotaGuardApp.__new__(dashboard.QuotaGuardApp)
        app.tray = Mock()
        app.proxy_gate = Mock()
        app.proxy_gate.is_blocked.return_value = False
        app._sync_tray({"active_account": {"primary": {
            "status": "stale", "local_available_pct": None, "weekly_remaining_pct": None,
        }}})
        app.tray.update.assert_called_once_with(
            "stale", "Antigravity 额度管家 | 本人可用: 0.0% | 周剩: --%",
        )

    def test_handle_alert_with_missing_quota_percentages(self) -> None:
        for status, level in (("sprint", "info"), ("warning", "warning"), ("exhausted", "error")):
            with self.subTest(status=status):
                balloon = Mock()
                diagnostics = Mock()
                enforcer = ExternalEnforcer(
                    notify_balloon=balloon, diagnostics=diagnostics, sound_enabled_fn=lambda: False,
                )
                enforcer.handle_alert({"id": "acct-default", "enforcement_mode": "remind"}, {
                    "status": status, "local_available_pct": None, "weekly_remaining_pct": None,
                })
                balloon.assert_called_once()
                self.assertIn("--%", balloon.call_args.args[1])
                self.assertEqual(balloon.call_args.args[2], level)
                if status == "warning":
                    self.assertIn("0.0%", balloon.call_args.args[1])
                else:
                    log = diagnostics.info if status == "sprint" else diagnostics.warning
                    self.assertIsNone(log.call_args.kwargs["weekly_rem_pct"])

    def test_diagnostics_summary_with_legacy_and_current_polls(self) -> None:
        with _test_temp_dir() as folder:
            diag = DiagnosticLogger(Path(folder))
            legacy_polls = [
                {"event": "poll", "iso": "legacy", "local_cost_usd": 1.234567},
                {"event": "poll", "iso": "legacy-null", "local_units": None, "local_cost_usd": 2.345678},
                {"event": "poll", "iso": "zero", "local_units": 0.0, "local_cost_usd": 3.456789},
            ]
            diag.usage_log_path.write_text("".join(json.dumps(record) + "\n" for record in legacy_polls), encoding="utf-8")
            primary = {
                "local_units": 4.56789123, "local_uncached_units": 3.45678912,
                "local_cache_units": 1.11110211, "checkpoint_units": 2.3456789,
                "my_used_pct": 12.3456789, "local_available_pct": 45.6789123,
                "weekly_remaining_pct": 78.9123456, "five_h_remaining_pct": 99.1234567,
            }
            diag.record_usage("poll", quota_metrics=primary)
            current = json.loads(diag.usage_log_path.read_text(encoding="utf-8").splitlines()[-1])
            expected = {
                "local_units": 4.5679, "local_uncached_units": 3.4568, "local_cache_units": 1.1111,
                "checkpoint_units": 2.3457, "my_used_pct": 12.346, "local_avail_pct": 45.68,
                "weekly_rem_pct": 78.912, "five_h_rem_pct": 99.123,
            }
            self.assertEqual({key: current[key] for key in expected}, expected)

            state = {"active_account": {"primary": primary}}
            summary = diag.build_summary_markdown(state, {})
            self.assertIn("官方周剩：`78.9%` | 官方 5h 剩：`99.1%`", summary)
            self.assertIn("本人已用：`12.35%` | 本人可用：`45.7%`", summary)
            for label, units in (("legacy", "1.2346"), ("legacy-null", "2.3457"), ("zero", "0.0000")):
                self.assertIn(f"{label} [poll] weekly=- 5h=- my=- avail=- units={units}", summary)
            self.assertIn("[poll] weekly=78.9% 5h=99.1% my=12.35% avail=45.7% units=4.5679", summary)

            primary.update({key: None for key in ("my_used_pct", "local_available_pct", "weekly_remaining_pct", "five_h_remaining_pct")})
            summary = diag.build_summary_markdown(state, {})
            self.assertIn("官方周剩：`-` | 官方 5h 剩：`-`", summary)
            self.assertIn("本人已用：`-` | 本人可用：`-`", summary)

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
                quota_metrics={
                    "weekly_remaining_pct": 88.5, "five_h_remaining_pct": 94.2,
                    "my_used_pct": 2.2, "local_available_pct": 88.4, "local_units": 9.9,
                    "weekly_budget_units": 600.0, "checkpoint_requests": 8, "step_collisions": 1,
                    "local_uncached_units": 9.5, "local_cache_units": 0.4, "ignored_requests": 2,
                    "status": "normal", "is_sprint": False, "quota_data_reliable": True,
                },
            )

            stats = diag.get_stats()
            self.assertEqual(stats["usage_events"], 1)
            self.assertEqual(stats["recent_error_count"], 1)

            cfg = {
                "schema_version": 8,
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
                        "local_available_pct": 88.4,
                        "local_units": 9.9,
                        "local_requests": 100,
                        "weekly_budget_units": 600.0,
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
                usage = json.loads(zf.read("usage_history.jsonl"))
                self.assertEqual(usage["local_cache_units"], 0.4)
                self.assertEqual(usage["local_avail_pct"], 88.4)
                self.assertEqual(usage["checkpoint_requests"], 8)
                self.assertEqual(usage["step_collisions"], 1)
                self.assertEqual(usage["ignored_requests"], 2)
                self.assertTrue(usage["quota_data_reliable"])
                self.assertIn("units=9.9000 budget=600.0", zf.read("summary.md").decode("utf-8"))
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


class TestGeminiReliability(unittest.TestCase):
    NOW = datetime(2026, 12, 10, tzinfo=timezone.utc).timestamp()

    @staticmethod
    def iso(ts):
        return datetime.fromtimestamp(ts, timezone.utc).isoformat()

    def group(self, rem, reset=None):
        return {"name": GEMINI_GROUP, "buckets": [{"window": "weekly", "remaining_pct": rem,
                "reset_time": reset if reset is not None else self.iso(self.NOW + 86400)}]}

    def sample(self, acct, rem, *, ledger=None, clock=None, transcript=None, reset=None, fetched=None):
        return evaluate_gemini_quota(
            account=acct, group_dict=self.group(rem, reset), ledger=ledger, transcript_ledger=transcript,
            is_active_account=True, now_ts=self.NOW if clock is None else clock, snapshot_fetched_ts=fetched,
        )

    def turn(self, ts, step, tokens):
        return {"step_index": step, "created_at": self.iso(ts), "model": "gemini-4-neon-xhigh", "input_tokens": tokens}

    def test_checkpoint_inheritance_and_step_collisions(self) -> None:
        with _test_temp_dir() as td:
            root = Path(td)
            ledger = TranscriptLedger(root)
            now = int(time.time())
            _write_transcript_lines(root, "mixed", [{"model": "orchestrator-neon"}])
            self.assertEqual(ledger.scan_incremental(now_ts=now), 0)
            first = dict(self.turn(now, 1, 1_000_000), model="", type="CHECKPOINT", source="SYSTEM",
                         output_tokens=100_000, thinking_tokens=100_000, cache_read_tokens=1_000_000)
            _write_transcript_lines(root, "mixed", [
                first, first, dict(first, created_at=self.iso(now + 1)),
                dict(first, input_tokens=2_000_000), dict(first, created_at=self.iso(now + 2)),
                dict(first, thinking_tokens=1),
                {"model": "claude-opus-5"}, dict(first, step_index=2), dict(first, step_index=2),
                dict(first, step_index=3, model="unknown-model"), dict(first, step_index=4),
                self.turn(now, 5, 1_000_000), dict(first, step_index=6, model="gpt-5"),
                dict(first, step_index=7, model=""),
            ], append=True)
            self.assertEqual(ledger.scan_incremental(now_ts=now + 3), 2)
            stats = ledger.summarize(windows=[(0.0, None)])
            self.assertEqual(stats["requests"], 2)
            self.assertEqual(stats["checkpoint_requests"], 1)
            self.assertEqual(stats["output_tokens"], 200_000)
            self.assertEqual(stats["ignored_requests"], 5)
            self.assertEqual(stats["step_collisions"], 3)
            self.assertAlmostEqual(stats["checkpoint_units"], 3.375)
            self.assertAlmostEqual(stats["units"], 4.875)
            self.assertAlmostEqual(stats["uncached_units"], 4.8)
            self.assertAlmostEqual(stats["cache_units"], 0.075)
            self.assertEqual(ledger.summarize(group_name="other", windows=[(0.0, None)])["units"], 0)

    def test_rewrite_or_replacement_clears_inherited_model(self) -> None:
        with _test_temp_dir() as td:
            root = Path(td)
            ledger = TranscriptLedger(root)
            now = time.time()
            transcript = _write_transcript_lines(root, "rewrite", [self.turn(now, 1, 10)] * 5)
            self.assertEqual(ledger.scan_incremental(now_ts=now), 1)
            blank = dict(self.turn(now, 1, 10), model="", type="CHECKPOINT")
            _write_transcript_lines(root, "rewrite", [blank])
            self.assertEqual(ledger.scan_incremental(now_ts=now), 0)
            self.assertEqual(ledger.summarize(windows=[(0, None)])["ignored_requests"], 1)
            _write_transcript_lines(root, "rewrite", [self.turn(now, 2, 10)], append=True)
            self.assertEqual(ledger.scan_incremental(now_ts=now), 1)
            replacement = transcript.with_suffix(".tmp")
            replacement.write_text((json.dumps(blank) + "\n") * 10, encoding="utf-8")
            os.replace(replacement, transcript)
            self.assertEqual(ledger.scan_incremental(now_ts=now), 0)
            stats = ledger.summarize(windows=[(0, None)])
            self.assertEqual(stats["requests"], 0)
            self.assertEqual(stats["ignored_requests"], 1)

    def test_cycle_start_grace_and_mid_cycle_non_backfill(self) -> None:
        with _test_temp_dir() as td:
            root = Path(td)
            cycle_start = time.time() - 1000
            reset = self.iso(cycle_start + WEEK_SECONDS)
            ledger = TranscriptLedger(root)
            _write_transcript_lines(root, "grace", [
                self.turn(cycle_start - 61, 1, 1_000_000), self.turn(cycle_start - 3, 2, 1_000_000),
                self.turn(cycle_start + 60, 3, 1_000_000), self.turn(cycle_start + 62, 4, 1_000_000),
            ])
            ledger.scan_incremental()
            account = make_default_account()
            _, pristine, _ = self.sample(account, 100.0, clock=cycle_start + 80, transcript=ledger, reset=reset)
            self.assertEqual(pristine["local_requests"], 3)
            self.assertFalse(pristine["started_mid_cycle"])
            _, mid_cycle, _ = self.sample(account, 95.0, clock=cycle_start + 61, transcript=ledger, reset=reset)
            self.assertEqual(mid_cycle["local_requests"], 1)
            self.assertTrue(mid_cycle["started_mid_cycle"])

    def test_fixed_budget_does_not_drift_with_official_bounces(self) -> None:
        with _test_temp_dir() as td:
            root = Path(td)
            acct = make_default_account()
            now = time.time()
            reset = self.iso(now + 5 * 86400)
            ledger, _, _ = self.sample(acct, 77.0, clock=now, reset=reset)
            transcript = TranscriptLedger(root)
            _write_transcript_lines(root, "fixed", [self.turn(now + 10, 1, 40_000_000)])
            transcript.scan_incremental(now_ts=now + 10)
            for weekly_rem in (76.88321, 77.44111, 30.0, 90.0, 0.0):
                ledger, metrics, _ = self.sample(acct, weekly_rem, ledger=ledger, clock=now + 3600,
                                                  transcript=transcript, reset=reset)
                self.assertEqual(metrics["weekly_remaining_pct"], weekly_rem)
                self.assertEqual(metrics["local_units"], 60.0)
                self.assertEqual(metrics["my_used_pct"], 10.0)
                self.assertEqual(metrics["weekly_budget_units"], 600.0)
                for obsolete in ("others_used_pct", "my_pending_pct", "suggested_capacity_usd", "capacity_mode",
                                 "effective_capacity_usd", "auto_capacity_usd"):
                    self.assertNotIn(obsolete, metrics)
                    self.assertNotIn(obsolete, ledger)

    def test_manual_anchor_survives_first_snapshot_and_budget_edit(self) -> None:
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
            self.assertEqual(state["active_account"]["primary"]["my_used_pct"], 13)
            led = store.get_config()["accounts"][0]["ledgers"][GEMINI_GROUP]
            self.assertEqual(led["manual_anchor_units"], 12)
            self.assertEqual(led["calibration_offset_pct"], 0)
            store.update_config(lambda cfg: cfg["accounts"][0].update(weekly_budget_units=1200))
            self.assertEqual(engine.recompute_and_notify()["active_account"]["primary"]["my_used_pct"], 13)
            clock.return_value += 10
            _write_transcript_lines(root, "manual", [self.turn(clock.return_value, 2, 8_000_000)], append=True)
            self.assertEqual(engine.trigger_refresh()["active_account"]["primary"]["my_used_pct"], 14)
            clock.return_value += 1
            state = engine.reset_local_ledger(aid, GEMINI_GROUP)
            self.assertEqual(state["active_account"]["primary"]["my_used_pct"], 0)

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

    def test_sentinel_reset_time_and_weekly_rollover(self) -> None:
        self.assertIsNone(parse_iso_utc("1970-01-01T00:00:00Z"))
        self.assertIsNone(parse_iso_utc("1970-01-02T00:00:00Z"))
        acct = make_default_account()
        reset = self.NOW + 86400
        ledger, _, _ = self.sample(acct, 70, reset=self.iso(reset))
        ledger.update(manual_anchor_pct=12, manual_anchor_units=4)
        ledger, metrics, rolled = self.sample(acct, 100, ledger=ledger, clock=reset + 1,
                                               reset=self.iso(reset + WEEK_SECONDS))
        self.assertTrue(rolled)
        self.assertNotIn("manual_anchor_pct", ledger)
        self.assertEqual(metrics["my_used_pct"], 0)
        self.assertEqual(ledger["tracking_windows"], [[reset, None]])

    def test_missing_malformed_and_stale_quota_not_enforced(self) -> None:
        for value in (None, "bad", float("nan"), float("inf"), True):
            with self.subTest(value=value):
                payload = {"command": {"data": {"groups": [{"buckets": [{"remainingFraction": value}]}]}}}
                with self.assertRaises(ValueError):
                    parse_agy_usage_json(payload)
        acct = make_default_account()
        _, missing, _ = evaluate_gemini_quota(
            account=acct, group_dict={"name": GEMINI_GROUP, "buckets": [{"window": "5h", "remaining_pct": 0}]},
            ledger=None, transcript_ledger=None, is_active_account=True, now_ts=self.NOW,
        )
        _, expired, _ = self.sample(acct, 0, reset=self.iso(self.NOW - 301))
        _, stale, _ = self.sample(dict(acct, consecutive_errors=3), 90, fetched=self.NOW - 241)
        _, stale_single, _ = self.sample(dict(acct, last_error="unreachable"), 90, fetched=self.NOW - 361)
        for metrics in (missing, expired, stale, stale_single):
            self.assertFalse(metrics["is_sprint"])
            self.assertFalse(metrics["quota_data_reliable"])
            self.assertEqual(metrics["status"], "stale")
        self.assertEqual(stale["snapshot_age_sec"], 241)
        for account, age in ((dict(acct, consecutive_errors=3), 240), (dict(acct, last_error="unreachable"), 360), (acct, 1000)):
            self.assertEqual(self.sample(account, 90, fetched=self.NOW - age)[1]["status"], "sprint")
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

    def test_snapshot_poll_and_recompute_filter_non_gemini_groups(self) -> None:
        with _test_temp_dir() as td, patch("core.engine.probe_ccswitch_status", return_value={}), \
                patch("core.engine.time.time", return_value=self.NOW):
            root = Path(td)
            store = ConfigStore(root / "test-config")
            payload = copy.deepcopy(SAMPLE_AGY_JSON)
            groups = payload["command"]["data"]["groups"]
            groups.reverse()
            snapshot_path = root / "snapshot.json"
            snapshot_path.write_text(json.dumps(payload), encoding="utf-8")
            self.assertEqual(fetch_snapshot_file(str(snapshot_path)).fetched_ts,
                             fetch_snapshot_file(str(snapshot_path)).fetched_ts)
            store.update_config(lambda cfg: cfg["accounts"][0].update(
                provider_type="snapshot_file", provider_config={"snapshot_path": str(snapshot_path)},
            ))
            engine = QuotaEngine(store, user_home=root)
            state = engine.trigger_refresh()
            account = store.get_config()["accounts"][0]
            self.assertEqual([g["name"] for g in account["last_snapshot"]["groups"]], [GEMINI_GROUP])
            self.assertEqual(list(account["ledgers"]), [GEMINI_GROUP])
            self.assertEqual([g["group_name"] for g in state["active_account"]["groups"]], [GEMINI_GROUP])
            self.assertEqual(state["active_account"]["primary"]["weekly_budget_units"], 600.0)

            groups.pop()
            snapshot_path.write_text(json.dumps(payload), encoding="utf-8")
            state = engine.trigger_refresh()
            self.assertEqual(state["active_account"]["groups"], [])
            self.assertEqual(state["active_account"]["primary"]["status"], "stale")
            self.assertIsNone(state["active_account"]["primary"]["weekly_remaining_pct"])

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

    def test_v7_to_v8_migration_cleans_current_and_cached_ledgers(self) -> None:
        with _test_temp_dir() as td:
            root = Path(td)
            cfg = ConfigStore(root).get_config()
            self.assertEqual(APP_VERSION, "3.0.0")
            self.assertEqual(cfg["schema_version"], 8)
            self.assertEqual(cfg["accounts"][0]["weekly_budget_units"], DEFAULT_GEMINI_WEEKLY_BUDGET)
            cfg["schema_version"] = 7
            intervals = {"poll_interval_sec": 300, "active_poll_interval_sec": 90, "local_scan_interval_sec": 9}
            cfg["ui"].update(intervals)
            preserved = {
                "cycle_reset_time": self.iso(self.NOW + 86400), "cycle_start_ts": self.NOW - 86400,
                "started_mid_cycle": True, "tracking_windows": [[self.NOW - 50, self.NOW - 20], [self.NOW, None]],
                "manual_anchor_pct": 7.25, "manual_anchor_official_rem": 84.5, "pending_manual_anchor_pct": 7.5,
                "calibration_offset_pct": 0.2, "last_official_weekly_pct": 83.5, "last_update_ts": self.NOW,
            }
            obsolete = dict.fromkeys(("others_confirmed_pct", "auto_capacity_usd", "suggested_capacity_usd",
                                      "cal_anchor_official_rem", "cal_anchor_local_usd", "cal_anchor_ts",
                                      "cal_anchor_synced", "recent_official_rems", "pricing_version"), 1)
            snapshot = parse_agy_usage_json(SAMPLE_AGY_JSON).to_dict()
            other = "Claude and GPT models"
            active = cfg["accounts"][0]
            active.update(capacity_mode="manual", weekly_capacity_usd=725.5, primary_group=other,
                          last_snapshot=snapshot, ledgers={
                              GEMINI_GROUP: dict(preserved, **obsolete, manual_anchor_usd=34.5), other: {}})
            active["cycle_cache"] = {"prior": {"last_snapshot": snapshot, "cached_ts": self.NOW, "ledgers": {
                GEMINI_GROUP: dict(preserved, **obsolete, manual_anchor_usd=20, manual_anchor_units=21), other: {},
            }}}
            for mode, value in (("auto", 725.5), ("manual", 180), ("manual", 450), ("manual", 480), ("manual", 9)):
                cfg["accounts"].append(dict(make_default_account(), capacity_mode=mode, weekly_capacity_usd=value))
            (root / "config.json").write_text(json.dumps(cfg), encoding="utf-8")
            migrated = ConfigStore(root).get_config()
            self.assertEqual(migrated, json.loads((root / "config.json").read_text(encoding="utf-8")))
            self.assertEqual(migrated["schema_version"], 8)
            self.assertEqual({key: migrated["ui"][key] for key in intervals}, intervals)
            for index, account in enumerate(migrated["accounts"]):
                self.assertEqual(account["primary_group"], GEMINI_GROUP)
                self.assertEqual(account["weekly_budget_units"], 600.0 if index else 725.5)
                self.assertNotIn("capacity_mode", account)
                self.assertNotIn("weekly_capacity_usd", account)
            active = migrated["accounts"][0]
            for entry, units in ((active, 34.5), (active["cycle_cache"]["prior"], 21)):
                self.assertEqual(entry["ledgers"], {GEMINI_GROUP: dict(preserved, manual_anchor_units=units)})
                self.assertEqual([g["name"] for g in entry["last_snapshot"]["groups"]], [GEMINI_GROUP])
            self.assertEqual(ConfigStore(root).get_config(), migrated)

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
                                 {"sprint_hours": -1}, {"sprint_hours": True}, {"weekly_budget_units": 9.9},
                                 {"weekly_budget_units": 10001}, {"weekly_budget_units": "600"},
                                 {"weekly_budget_units": True}):
                        self.assertEqual(request("POST", "/api/accounts", body)[0], 400)
                        self.assertEqual(request("PUT", f"/api/accounts/{old_id}", body)[0], 400)
                    status, _ = request("PUT", f"/api/accounts/{old_id}", {
                        "weekly_budget_units": 725.5, "primary_group": "other", "capacity_mode": "auto",
                    })
                    self.assertEqual(status, 200)
                    entry = app.store.get_config()["accounts"][0]
                    self.assertEqual(entry["weekly_budget_units"], 725.5)
                    self.assertEqual(entry["primary_group"], GEMINI_GROUP)
                    self.assertNotIn("capacity_mode", entry)
                    self.assertEqual(request("POST", f"/api/accounts/{old_id}/calibrate", {"group_name": "other", "my_used_pct": 12})[0], 200)
                    self.assertEqual(request("POST", f"/api/accounts/{old_id}/reset-ledger", {"group_name": "other"})[0], 200)
                    app.engine.calibrate_usage.assert_called_once_with(old_id, GEMINI_GROUP, 12.0)
                    app.engine.reset_local_ledger.assert_called_once_with(old_id, GEMINI_GROUP)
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
