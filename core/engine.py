"""Dual-Source Fusion Quota Engine:
  1) Local `transcript_full.jsonl` incremental scanner -> exact per-machine token cost (zero phantom drift,
     zero offline loss, 100% physical isolation from other family members sharing the account).
  2) Official `agy usage --json` -> exact live account remaining % (100% synced with official UI)
     and authoritative weekly reset_time / sprint window.
"""

from __future__ import annotations

import copy
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from .activity import ActivityState, LocalActivityTracker
from .config import ConfigStore
from .quota_provider import (
    QuotaSnapshot,
    fetch_agy_usage,
    fetch_snapshot_file,
    probe_ccswitch_status,
    resolve_proxy_url,
)
from .transcript_ledger import TranscriptLedger

WEEK_SECONDS = 7 * 86400.0


def parse_iso_utc(ts_str: str) -> float | None:
    """Parse ISO-8601 UTC timestamp into unix epoch seconds. Returns None for epoch-zero/invalid."""
    if not ts_str:
        return None
    s = ts_str.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        if dt.year < 2000:
            return None
        return dt.timestamp()
    except ValueError:
        return None


def format_duration_cn(seconds: float | None) -> str:
    if seconds is None or seconds < 0:
        return "未开启周期"
    secs = int(seconds)
    if secs < 60:
        return f"{secs} 秒"
    days, rem = divmod(secs, 86400)
    hours, rem = divmod(rem, 3600)
    minutes, _ = divmod(rem, 60)
    parts: list[str] = []
    if days > 0:
        parts.append(f"{days} 天")
    if hours > 0 or days > 0:
        parts.append(f"{hours} 小时")
    if days == 0:
        parts.append(f"{minutes} 分钟")
    return " ".join(parts)


def compute_personal_cap_pct(member_count: int, reserve_buffer_pct: float) -> float:
    n = max(1, int(member_count))
    buf = max(0.0, min(60.0, float(reserve_buffer_pct)))
    return max(0.1, (100.0 - buf) / n)


def _clip_windows_to_cycle(
    windows: list[list[float | None]] | list[tuple[float, float | None]],
    cycle_start: float,
    cycle_end: float | None,
) -> list[tuple[float, float | None]]:
    clipped: list[tuple[float, float | None]] = []
    for item in windows:
        if not item or len(item) < 2:
            continue
        s = float(item[0]) if item[0] is not None else cycle_start
        e = float(item[1]) if item[1] is not None else cycle_end
        s = max(s, cycle_start)
        if cycle_end is not None:
            e = min(e, cycle_end) if e is not None else cycle_end
        if e is None or e >= s:
            clipped.append((s, e))
    return clipped


def evaluate_group_dual_source(
    *,
    account: dict[str, Any],
    group_dict: dict[str, Any],
    ledger: dict[str, Any] | None,
    transcript_ledger: TranscriptLedger | None,
    is_active_account: bool,
    now_ts: float,
    allow_mutate_windows: bool = True,
) -> tuple[dict[str, Any], dict[str, Any], bool]:
    """Dual-source fusion state transition and metric computation for one model group.

    - Official `agy usage --json` drives exact displayed weekly_remaining_pct, 5h_remaining_pct,
      reset_time, cycle boundaries, and sprint window (100% synced with official UI).
    - Local `transcript_full.jsonl` drives personal consumption (`my_used_pct`) for shared
      accounts (`member_count >= 2`), guaranteeing zero phantom drift, zero missed offline
      usage, and 100% physical isolation from other family members.
    - For solo users (`member_count == 1`), `my_used_pct` directly tracks official `100% - remaining`.
    """
    member_count = max(1, int(account.get("member_count", 5)))
    reserve_buffer_pct = max(0.0, min(60.0, float(account.get("reserve_buffer_pct", 5.0))))
    sprint_hours = max(0.0, float(account.get("sprint_hours", 36.0)))
    warn_threshold_pct = max(0.0, min(100.0, float(account.get("warn_threshold_pct", 20.0))))
    weekly_capacity_usd = max(5.0, float(account.get("weekly_capacity_usd", 180.0)))

    group_name = str(group_dict.get("name", ""))
    buckets = group_dict.get("buckets") or []
    weekly_b = next((b for b in buckets if b.get("window") == "weekly"), None)
    five_h_b = next((b for b in buckets if b.get("window") == "5h"), None)

    # Direct live official readings (NEVER frozen behind a stale low-water lock!)
    weekly_rem_pct = float(weekly_b["remaining_pct"]) if weekly_b else 100.0
    weekly_reset_str = str(weekly_b.get("reset_time", "")) if weekly_b else ""
    weekly_reset_ts = parse_iso_utc(weekly_reset_str)

    five_h_rem_pct = float(five_h_b["remaining_pct"]) if five_h_b else None
    five_h_reset_str = str(five_h_b.get("reset_time", "")) if five_h_b else ""
    five_h_reset_ts = parse_iso_utc(five_h_reset_str)

    personal_cap_pct = compute_personal_cap_pct(member_count, reserve_buffer_pct)
    cycle_start_ts = (weekly_reset_ts - WEEK_SECONDS) if weekly_reset_ts is not None else None
    official_used_pct = max(0.0, 100.0 - weekly_rem_pct)

    rolled_over = False
    is_new_ledger = not isinstance(ledger, dict) or "tracking_windows" not in ledger

    if is_new_ledger:
        windows: list[list[float | None]] = []
        if cycle_start_ts is not None:
            # First-time initialization sanity check:
            # If scanning back to cycle_start_ts produces much MORE USD than the ENTIRE
            # account has consumed (meaning this PC was logged into another account earlier
            # in the week before switching here), start tracking from now_ts instead of
            # contaminating this account with old logs from a different account.
            start_anchor = cycle_start_ts
            if transcript_ledger is not None:
                full_sum = transcript_ledger.summarize(
                    group_name=group_name,
                    windows=[(cycle_start_ts, weekly_reset_ts)],
                )
                implied_pct = (full_sum["cost_usd"] / weekly_capacity_usd) * 100.0
                if implied_pct > official_used_pct + 2.5:
                    start_anchor = now_ts
            windows = [[start_anchor, None if is_active_account else now_ts]]

        new_ledger: dict[str, Any] = {
            "cycle_reset_time": weekly_reset_str,
            "cycle_start_ts": cycle_start_ts,
            "tracking_windows": windows,
            "calibration_offset_pct": 0.0,
            "cal_anchor_official_rem": round(weekly_rem_pct, 4),
            "cal_anchor_local_usd": 0.0,
            "suggested_capacity_usd": None,
            "last_official_weekly_pct": round(weekly_rem_pct, 4),
            "last_update_ts": now_ts,
        }
    else:
        new_ledger = copy.deepcopy(ledger)
        prev_reset_str = str(new_ledger.get("cycle_reset_time", ""))
        prev_reset_ts = parse_iso_utc(prev_reset_str)
        prev_official = float(new_ledger.get("last_official_weekly_pct", weekly_rem_pct))

        if prev_reset_ts is not None:
            if weekly_reset_ts is not None and abs(weekly_reset_ts - prev_reset_ts) > 12 * 3600:
                rolled_over = True
            elif weekly_reset_ts is None and weekly_rem_pct >= 99.0 and prev_official < 95.0:
                rolled_over = True
            elif now_ts >= prev_reset_ts and (weekly_rem_pct - prev_official) >= 20.0:
                rolled_over = True

        if rolled_over:
            # Determine if this was a true forward weekly rollover vs switching to a different account
            forward_week = (
                prev_reset_ts is not None
                and weekly_reset_ts is not None
                and (weekly_reset_ts - prev_reset_ts) > 5 * 86400
            )
            windows = []
            if cycle_start_ts is not None:
                start_anchor = cycle_start_ts if forward_week else now_ts
                windows = [[start_anchor, None if is_active_account else now_ts]]
            new_ledger = {
                "cycle_reset_time": weekly_reset_str,
                "cycle_start_ts": cycle_start_ts,
                "tracking_windows": windows,
                "calibration_offset_pct": 0.0,
                "cal_anchor_official_rem": round(weekly_rem_pct, 4),
                "cal_anchor_local_usd": 0.0,
                "suggested_capacity_usd": new_ledger.get("suggested_capacity_usd"),
                "last_official_weekly_pct": round(weekly_rem_pct, 4),
                "last_update_ts": now_ts,
            }
        else:
            # Previously unused group (1970-01-01) just started its first real cycle
            if prev_reset_ts is None and weekly_reset_ts is not None and cycle_start_ts is not None:
                new_ledger["cycle_reset_time"] = weekly_reset_str
                new_ledger["cycle_start_ts"] = cycle_start_ts
                if not new_ledger.get("tracking_windows"):
                    new_ledger["tracking_windows"] = [[cycle_start_ts, None if is_active_account else now_ts]]
            elif weekly_reset_str and weekly_reset_ts is not None:
                new_ledger["cycle_reset_time"] = weekly_reset_str
                new_ledger["cycle_start_ts"] = cycle_start_ts

            if allow_mutate_windows and cycle_start_ts is not None:
                tw = new_ledger.setdefault("tracking_windows", [])
                if is_active_account:
                    if not tw:
                        tw.append([now_ts, None])
                    elif tw[-1][1] is not None:
                        tw.append([now_ts, None])
                else:
                    if tw and tw[-1][1] is None:
                        tw[-1][1] = now_ts

            new_ledger["last_official_weekly_pct"] = round(weekly_rem_pct, 4)
            new_ledger["last_update_ts"] = now_ts

    # Summarize local transcript_full.jsonl events inside this cycle's active windows
    local_stats = {
        "cost_usd": 0.0,
        "requests": 0,
        "input_tokens": 0,
        "output_tokens": 0,
        "cache_read_tokens": 0,
        "last_event_ts": 0.0,
    }
    if transcript_ledger is not None and cycle_start_ts is not None:
        clipped = _clip_windows_to_cycle(
            new_ledger.get("tracking_windows") or [],
            cycle_start_ts,
            weekly_reset_ts,
        )
        local_stats = transcript_ledger.summarize(group_name=group_name, windows=clipped)

    local_usd = float(local_stats["cost_usd"])
    cal_offset = float(new_ledger.get("calibration_offset_pct", 0.0))

    # Initialize calibration anchor USD on first evaluation
    if is_new_ledger or rolled_over:
        new_ledger["cal_anchor_local_usd"] = round(local_usd, 4)
    else:
        # Online empirical C_week suggestion (when significant local usage & official drop observed)
        anchor_rem = float(new_ledger.get("cal_anchor_official_rem", weekly_rem_pct))
        anchor_usd = float(new_ledger.get("cal_anchor_local_usd", local_usd))
        d_usd = local_usd - anchor_usd
        d_pct = anchor_rem - weekly_rem_pct
        if d_usd >= 5.0 and d_pct >= 2.5:
            implied = d_usd / (d_pct / 100.0)
            if 20.0 <= implied <= 2000.0:
                new_ledger["suggested_capacity_usd"] = round(implied, 1)

    if member_count == 1:
        # Solo mode: 100% synced with official account usage directly
        my_used_eff = max(0.0, official_used_pct + cal_offset)
        others_used_eff = 0.0
    else:
        # Shared family mode: exact local transcript_full.jsonl token cost / weekly_capacity_usd
        my_used_from_logs = (local_usd / weekly_capacity_usd) * 100.0
        my_used_eff = max(0.0, my_used_from_logs + cal_offset)
        others_used_eff = max(0.0, official_used_pct - my_used_eff)

    personal_nominal_rem_pct = max(0.0, personal_cap_pct - my_used_eff)

    sec_to_weekly_reset = (weekly_reset_ts - now_ts) if weekly_reset_ts is not None else None
    sec_to_5h_reset = (five_h_reset_ts - now_ts) if five_h_reset_ts is not None else None

    sprint_window_sec = sprint_hours * 3600.0
    is_sprint = (
        sprint_window_sec > 0
        and sec_to_weekly_reset is not None
        and 0 < sec_to_weekly_reset <= sprint_window_sec
    )

    normal_avail_account_pct = min(personal_nominal_rem_pct, weekly_rem_pct)
    normal_local_pct = max(
        0.0, min(100.0, (normal_avail_account_pct / max(0.01, personal_cap_pct)) * 100.0)
    )

    if is_sprint:
        effective_avail_account_pct = weekly_rem_pct
        local_available_pct = max(0.0, min(100.0, weekly_rem_pct))
    else:
        effective_avail_account_pct = normal_avail_account_pct
        local_available_pct = normal_local_pct

    if weekly_rem_pct <= 0.01:
        status = "account_exhausted"
    elif is_sprint:
        status = "sprint"
    elif effective_avail_account_pct <= 0.01:
        status = "exhausted"
    elif local_available_pct <= warn_threshold_pct:
        status = "warning"
    else:
        status = "normal"

    sec_until_sprint: float | None = None
    if not is_sprint and sprint_window_sec > 0 and sec_to_weekly_reset is not None:
        diff = sec_to_weekly_reset - sprint_window_sec
        if diff > 0:
            sec_until_sprint = diff

    metrics = {
        "group_name": group_name,
        "status": status,
        "is_sprint": is_sprint,
        "local_available_pct": round(local_available_pct, 2),
        "normal_local_pct": round(normal_local_pct, 2),
        "effective_avail_account_pct": round(effective_avail_account_pct, 3),
        "personal_cap_pct": round(personal_cap_pct, 3),
        "my_used_pct": round(my_used_eff, 3),
        "others_used_pct": round(others_used_eff, 3),
        "weekly_remaining_pct": round(weekly_rem_pct, 3),
        "five_h_remaining_pct": round(five_h_rem_pct, 3) if five_h_rem_pct is not None else None,
        "weekly_reset_time": weekly_reset_str,
        "weekly_reset_countdown": format_duration_cn(sec_to_weekly_reset),
        "sprint_starts_in": format_duration_cn(sec_until_sprint) if sec_until_sprint else None,
        "five_h_reset_countdown": format_duration_cn(sec_to_5h_reset) if five_h_b else "",
        # Local transcript_full.jsonl exact telemetry
        "local_cost_usd": round(local_usd, 3),
        "local_requests": int(local_stats["requests"]),
        "local_input_tokens": int(local_stats["input_tokens"]),
        "local_output_tokens": int(local_stats["output_tokens"]),
        "local_cache_read_tokens": int(local_stats["cache_read_tokens"]),
        "weekly_capacity_usd": round(weekly_capacity_usd, 1),
        "suggested_capacity_usd": new_ledger.get("suggested_capacity_usd"),
    }
    return new_ledger, metrics, rolled_over


class QuotaEngine:
    """Dual-source background orchestrator: fast 4s local transcript scan + calm 45–60s official CLI sync."""

    def __init__(
        self,
        store: ConfigStore,
        on_state_change: Callable[[dict[str, Any]], None] | None = None,
        on_alert: Callable[[dict[str, Any], dict[str, Any]], None] | None = None,
        user_home: Path | None = None,
    ) -> None:
        self.store = store
        self.user_home = user_home or Path.home()
        self.activity_tracker = LocalActivityTracker(user_home=self.user_home)
        self.default_transcript = TranscriptLedger(user_home=self.user_home)
        self._profile_transcripts: dict[str, TranscriptLedger] = {}
        self.on_state_change = on_state_change
        self.on_alert = on_alert

        self._lock = threading.RLock()
        self._poll_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._wake_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._polling = False
        self._last_activity: ActivityState | None = None
        self._last_cli_poll_ts: float = 0.0
        self._computed: dict[str, dict[str, Any]] = {}
        self._last_alert_state: dict[str, str] = {}
        self._ccswitch_info: dict[str, Any] = probe_ccswitch_status()
        self._switch_hint: str = ""

        # Initial fast local transcript scan (<10ms)
        self.default_transcript.scan_incremental()
        self._recompute_from_cache()

    def _get_transcript_for_account(self, acct: dict[str, Any]) -> TranscriptLedger | None:
        ptype = acct.get("provider_type", "agy_default")
        if ptype == "snapshot_file":
            return self.default_transcript
        if ptype == "agy_profile":
            prof = ((acct.get("provider_config") or {}).get("env_userprofile") or "").strip()
            if prof:
                if prof not in self._profile_transcripts:
                    self._profile_transcripts[prof] = TranscriptLedger(user_home=Path(prof))
                return self._profile_transcripts[prof]
        return self.default_transcript

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._loop, name="QuotaEngineLoop", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        self._wake_event.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=3.0)

    def trigger_refresh(self, account_id: str | None = None) -> dict[str, Any]:
        self.poll_accounts(target_account_id=account_id, wait_if_busy=True)
        return self.get_dashboard_state()

    def _scan_local_transcripts_fast(self) -> bool:
        """Scan local transcript_full.jsonl incrementally (<1ms). Returns True if new turns arrived."""
        added = self.default_transcript.scan_incremental(min_interval_sec=1.5)
        for tl in list(self._profile_transcripts.values()):
            added += tl.scan_incremental(min_interval_sec=1.5)
        if added > 0:
            self._recompute_from_cache()
            state = self.get_dashboard_state()
            if self.on_state_change:
                try:
                    self.on_state_change(state)
                except Exception:
                    pass
            # Immediately check alerts / proxy gate on local exhaustion (no waiting 45s for CLI poll!)
            active = state.get("active_account")
            primary = active.get("primary") if active else None
            if active and primary:
                self._maybe_emit_alert(active, primary)
            return True
        return False

    def _maybe_emit_alert(self, acct: dict[str, Any], primary: dict[str, Any]) -> None:
        if not self.on_alert:
            return
        alert_key = f"{acct['id']}:{primary['group_name']}"
        prev_status = self._last_alert_state.get(alert_key, "")
        cur_status = primary["status"]
        should_fire = False
        if cur_status != prev_status:
            self._last_alert_state[alert_key] = cur_status
            if cur_status in ("warning", "exhausted", "account_exhausted", "sprint"):
                should_fire = True
        elif cur_status in ("exhausted", "account_exhausted"):
            should_fire = True
        if should_fire:
            try:
                self.on_alert(copy.deepcopy(acct), copy.deepcopy(primary))
            except Exception:
                pass

    def _loop(self) -> None:
        try:
            self.poll_accounts()
        except Exception:
            pass
        while not self._stop_event.is_set():
            cfg = self.store.get_config()
            ui_cfg = cfg.get("ui", {})
            local_step = max(2.0, min(15.0, float(ui_cfg.get("local_scan_interval_sec", 4))))
            self._wake_event.clear()
            self._wake_event.wait(timeout=local_step)
            if self._stop_event.is_set():
                break

            try:
                # 1. Ultra-fast local transcript scan every ~4s
                had_new_turn = self._scan_local_transcripts_fast()
                grace = float(ui_cfg.get("activity_grace_sec", 75))
                act = self.activity_tracker.sample(grace_sec=grace)
                # Also reflect recent transcript event as active
                last_ev = self.default_transcript.latest_event_ts()
                if last_ev > 0 and (time.time() - last_ev) <= grace:
                    act.is_locally_active = True
                self._last_activity = act

                # 2. Calm official CLI sync every 45s (active) / 60s (idle)
                cli_interval = (
                    float(ui_cfg.get("active_poll_interval_sec", 45))
                    if (act.is_locally_active or had_new_turn)
                    else float(ui_cfg.get("poll_interval_sec", 60))
                )
                cli_interval = max(20.0, min(600.0, cli_interval))
                if time.time() - self._last_cli_poll_ts >= cli_interval:
                    self.poll_accounts()
            except Exception:
                pass

    def _fetch_single_account(
        self,
        acct: dict[str, Any],
        cfg: dict[str, Any],
    ) -> tuple[str, QuotaSnapshot | None, str]:
        acct_id = acct["id"]
        ptype = acct.get("provider_type", "agy_default")
        pcfg = acct.get("provider_config") or {}
        proxy_cfg = cfg.get("proxy", {})
        proxy_url = resolve_proxy_url(proxy_cfg, cfg.get("launcher", {}))
        allow_fallback = (proxy_cfg.get("mode", "auto") == "auto")
        default_agy = (cfg.get("launcher") or {}).get("agy_path", "")
        agy_path = (pcfg.get("agy_path") or "").strip() or default_agy

        try:
            if ptype == "snapshot_file":
                snap_path = (pcfg.get("snapshot_path") or "").strip()
                if not snap_path:
                    return acct_id, None, "未配置快照文件路径"
                return acct_id, fetch_snapshot_file(snap_path), ""

            env_profile = (pcfg.get("env_userprofile") or "").strip() if ptype == "agy_profile" else ""
            snap = fetch_agy_usage(
                agy_path=agy_path,
                proxy_url=proxy_url,
                allow_direct_fallback=allow_fallback,
                env_userprofile=env_profile,
                timeout_sec=35,
            )
            return acct_id, snap, ""
        except Exception as exc:
            return acct_id, None, str(exc)

    def poll_accounts(
        self,
        target_account_id: str | None = None,
        wait_if_busy: bool = False,
    ) -> None:
        if not self._poll_lock.acquire(blocking=wait_if_busy):
            return
        with self._lock:
            self._polling = True

        try:
            # Always scan local transcripts first so local cost is 100% fresh alongside CLI reading
            self.default_transcript.scan_incremental()
            for tl in list(self._profile_transcripts.values()):
                tl.scan_incremental()

            cfg = self.store.get_config()
            ui_cfg = cfg.get("ui", {})
            grace = float(ui_cfg.get("activity_grace_sec", 75))
            activity = self.activity_tracker.sample(grace_sec=grace)
            last_ev = self.default_transcript.latest_event_ts()
            if last_ev > 0 and (time.time() - last_ev) <= grace:
                activity.is_locally_active = True
            self._last_activity = activity
            self._ccswitch_info = probe_ccswitch_status()

            accounts = cfg.get("accounts") or []
            active_id = cfg.get("active_account_id")

            # Auto-switch active card if CC Switch switched to another named agy card
            cc_cur = (self._ccswitch_info.get("current_agy_name") or "").strip()
            if cc_cur and not target_account_id:
                matched = next(
                    (
                        a
                        for a in accounts
                        if a.get("provider_type", "agy_default") == "agy_default"
                        and (
                            ((a.get("provider_config") or {}).get("ccswitch_name") or "").strip() == cc_cur
                            or a.get("name", "").strip() == cc_cur
                        )
                    ),
                    None,
                )
                if matched and matched["id"] != active_id:
                    active_id = matched["id"]
                    self.switch_active_account(active_id)

            to_poll: list[dict[str, Any]] = []
            for a in accounts:
                if not a.get("enabled", True):
                    continue
                if target_account_id and a["id"] != target_account_id:
                    continue
                if a.get("provider_type", "agy_default") == "agy_default" and a["id"] != active_id:
                    if target_account_id != a["id"]:
                        continue
                to_poll.append(a)

            if not to_poll:
                self._recompute_from_cache()
                return

            results: dict[str, tuple[QuotaSnapshot | None, str]] = {}
            with ThreadPoolExecutor(max_workers=min(3, len(to_poll))) as pool:
                futs = [pool.submit(self._fetch_single_account, a, cfg) for a in to_poll]
                for fut in as_completed(futs):
                    aid, snap, err = fut.result()
                    results[aid] = (snap, err)

            now_ts = time.time()
            self._last_cli_poll_ts = now_ts
            pending_alerts: list[tuple[dict[str, Any], dict[str, Any]]] = []

            def _apply_updates(mutable_cfg: dict[str, Any]) -> None:
                cur_active = mutable_cfg.get("active_account_id")
                for acct in mutable_cfg.get("accounts") or []:
                    aid = acct["id"]
                    if aid not in results:
                        continue
                    snap, err = results[aid]
                    acct["last_poll_ts"] = now_ts
                    if err:
                        acct["consecutive_errors"] = int(acct.get("consecutive_errors", 0)) + 1
                        acct["last_error"] = err
                        continue

                    acct["consecutive_errors"] = 0
                    acct["last_error"] = ""
                    if snap is None:
                        continue

                    snap_dict = snap.to_dict()
                    acct["last_snapshot"] = snap_dict
                    ledgers = acct.setdefault("ledgers", {})
                    group_metrics: list[dict[str, Any]] = []
                    tl = self._get_transcript_for_account(acct)
                    is_acct_active = (aid == cur_active) or (acct.get("provider_type") == "agy_profile")

                    self._check_account_switch_hint(mutable_cfg, acct, snap_dict)

                    for g in snap_dict.get("groups") or []:
                        gname = g.get("name", "")
                        new_ledger, metrics, _ = evaluate_group_dual_source(
                            account=acct,
                            group_dict=g,
                            ledger=ledgers.get(gname),
                            transcript_ledger=tl,
                            is_active_account=is_acct_active,
                            now_ts=now_ts,
                            allow_mutate_windows=True,
                        )
                        ledgers[gname] = new_ledger
                        group_metrics.append(metrics)

                    primary = self._pick_primary_metric(acct, group_metrics)
                    self._computed[aid] = {"groups": group_metrics, "primary": primary}
                    if primary is not None:
                        pending_alerts.append((copy.deepcopy(acct), copy.deepcopy(primary)))

            self.store.update_config(_apply_updates)
            self._recompute_from_cache()

            if self.on_state_change:
                try:
                    self.on_state_change(self.get_dashboard_state())
                except Exception:
                    pass

            for acct_copy, prim_copy in pending_alerts:
                self._maybe_emit_alert(acct_copy, prim_copy)
        finally:
            with self._lock:
                self._polling = False
            self._poll_lock.release()

    def switch_active_account(self, new_account_id: str) -> dict[str, Any]:
        """Switch active account card while cleanly closing old account's transcript windows."""
        now_ts = time.time()

        def _upd(cfg: dict[str, Any]) -> None:
            accts = cfg.get("accounts") or []
            if not any(a["id"] == new_account_id for a in accts):
                return
            old_id = cfg.get("active_account_id")
            if old_id == new_account_id:
                return
            cfg["active_account_id"] = new_account_id
            for a in accts:
                if a.get("provider_type", "agy_default") != "agy_default":
                    continue
                for led in (a.get("ledgers") or {}).values():
                    if not isinstance(led, dict) or "tracking_windows" not in led:
                        continue
                    tw = led["tracking_windows"]
                    if a["id"] == old_id:
                        if tw and tw[-1][1] is None:
                            tw[-1][1] = now_ts
                    elif a["id"] == new_account_id:
                        if not tw or tw[-1][1] is not None:
                            tw.append([now_ts, None])

        self.store.update_config(_upd)
        return self.recompute_and_notify()

    def _check_account_switch_hint(
        self,
        cfg: dict[str, Any],
        current_acct: dict[str, Any],
        snap_dict: dict[str, Any],
    ) -> None:
        if current_acct.get("provider_type", "agy_default") != "agy_default":
            return
        cur_primary = current_acct.get("primary_group", "Gemini Models")
        cur_group = next(
            (g for g in (snap_dict.get("groups") or []) if g.get("name") == cur_primary),
            (snap_dict.get("groups") or [None])[0],
        )
        if not cur_group:
            return
        wb = next((b for b in (cur_group.get("buckets") or []) if b.get("window") == "weekly"), None)
        new_reset_ts = parse_iso_utc(wb.get("reset_time", "")) if wb else None
        if new_reset_ts is None:
            self._switch_hint = ""
            return
        cur_ledger = (current_acct.get("ledgers") or {}).get(cur_group.get("name", "")) or {}
        old_reset_ts = parse_iso_utc(cur_ledger.get("cycle_reset_time", ""))
        if old_reset_ts is None or abs(new_reset_ts - old_reset_ts) <= 300:
            self._switch_hint = ""
            return
        for other in cfg.get("accounts") or []:
            if other["id"] == current_acct["id"]:
                continue
            ol = (other.get("ledgers") or {}).get(cur_group.get("name", "")) or {}
            ots = parse_iso_utc(ol.get("cycle_reset_time", ""))
            if ots is not None and abs(ots - new_reset_ts) <= 300:
                self._switch_hint = f"检测到当前登录账号刷新时间与「{other['name']}」吻合，可点击顶部卡片切换。"
                return
        self._switch_hint = ""

    @staticmethod
    def _pick_primary_metric(
        acct: dict[str, Any],
        group_metrics: list[dict[str, Any]],
    ) -> dict[str, Any] | None:
        if not group_metrics:
            return None
        preferred = acct.get("primary_group", "Gemini Models")
        for m in group_metrics:
            if m.get("group_name") == preferred:
                return m
        return group_metrics[0]

    def _recompute_from_cache(self) -> None:
        cfg = self.store.get_config()
        now_ts = time.time()
        active_id = cfg.get("active_account_id")

        for acct in cfg.get("accounts") or []:
            aid = acct["id"]
            snap = acct.get("last_snapshot")
            if not isinstance(snap, dict):
                self._computed[aid] = {"groups": [], "primary": None}
                continue
            ledgers = acct.get("ledgers") or {}
            tl = self._get_transcript_for_account(acct)
            is_acct_active = (aid == active_id) or (acct.get("provider_type") == "agy_profile")
            group_metrics: list[dict[str, Any]] = []
            for g in snap.get("groups") or []:
                gname = g.get("name", "")
                _, metrics, _ = evaluate_group_dual_source(
                    account=acct,
                    group_dict=g,
                    ledger=ledgers.get(gname),
                    transcript_ledger=tl,
                    is_active_account=is_acct_active,
                    now_ts=now_ts,
                    allow_mutate_windows=False,
                )
                group_metrics.append(metrics)
            self._computed[aid] = {
                "groups": group_metrics,
                "primary": self._pick_primary_metric(acct, group_metrics),
            }

    def recompute_and_notify(self) -> dict[str, Any]:
        self.default_transcript.scan_incremental(min_interval_sec=0.5)
        self._recompute_from_cache()
        state = self.get_dashboard_state()
        if self.on_state_change:
            try:
                self.on_state_change(state)
            except Exception:
                pass
        return state

    def calibrate_usage(self, account_id: str, group_name: str, target_my_used_pct: float) -> dict[str, Any]:
        """Calibrate personal used % by adjusting calibration_offset_pct relative to current log-based value."""
        target = max(0.0, min(100.0, float(target_my_used_pct)))
        self.default_transcript.scan_incremental()
        now_ts = time.time()

        def _upd(cfg: dict[str, Any]) -> None:
            for acct in cfg.get("accounts") or []:
                if acct["id"] != account_id:
                    continue
                led = acct.setdefault("ledgers", {}).setdefault(group_name, {})
                member_count = max(1, int(acct.get("member_count", 5)))
                cap_usd = max(5.0, float(acct.get("weekly_capacity_usd", 180.0)))
                if member_count == 1:
                    last_rem = float(led.get("last_official_weekly_pct", 100.0))
                    base_pct = max(0.0, 100.0 - last_rem)
                else:
                    tl = self._get_transcript_for_account(acct)
                    c_start = led.get("cycle_start_ts") or (now_ts - WEEK_SECONDS)
                    c_end = parse_iso_utc(str(led.get("cycle_reset_time", "")))
                    clipped = _clip_windows_to_cycle(led.get("tracking_windows") or [[c_start, None]], float(c_start), c_end)
                    usd = tl.summarize(group_name=group_name, windows=clipped)["cost_usd"] if tl else 0.0
                    base_pct = (usd / cap_usd) * 100.0
                led["calibration_offset_pct"] = round(target - base_pct, 4)
                break

        self.store.update_config(_upd)
        return self.recompute_and_notify()

    def reset_local_ledger(self, account_id: str, group_name: str | None = None) -> dict[str, Any]:
        """Reset local personal counting starting right now (my_used_pct -> 0.00%)."""
        now_ts = time.time()

        def _upd(cfg: dict[str, Any]) -> None:
            for acct in cfg.get("accounts") or []:
                if acct["id"] != account_id:
                    continue
                ledgers = acct.setdefault("ledgers", {})
                targets = [group_name] if group_name else list(ledgers.keys())
                for g in targets:
                    if g in ledgers and isinstance(ledgers[g], dict):
                        ledgers[g]["tracking_windows"] = [[now_ts, None]]
                        ledgers[g]["calibration_offset_pct"] = 0.0
                        ledgers[g]["cal_anchor_local_usd"] = 0.0
                        ledgers[g]["cal_anchor_official_rem"] = ledgers[g].get("last_official_weekly_pct", 100.0)
                break

        self.store.update_config(_upd)
        return self.recompute_and_notify()

    def get_dashboard_state(self) -> dict[str, Any]:
        cfg = self.store.get_config()
        active_id = cfg.get("active_account_id")
        proxy_url = resolve_proxy_url(cfg.get("proxy", {}), cfg.get("launcher", {}))

        accounts_view: list[dict[str, Any]] = []
        for acct in cfg.get("accounts") or []:
            aid = acct["id"]
            comp = self._computed.get(aid) or {"groups": [], "primary": None}
            accounts_view.append(
                {
                    "id": aid,
                    "name": acct.get("name", ""),
                    "color": acct.get("color", "#4f46e5"),
                    "enabled": acct.get("enabled", True),
                    "is_active": aid == active_id,
                    "provider_type": acct.get("provider_type", "agy_default"),
                    "provider_config": acct.get("provider_config") or {},
                    "member_count": acct.get("member_count", 5),
                    "reserve_buffer_pct": acct.get("reserve_buffer_pct", 5.0),
                    "sprint_hours": acct.get("sprint_hours", 36.0),
                    "warn_threshold_pct": acct.get("warn_threshold_pct", 20.0),
                    "weekly_capacity_usd": acct.get("weekly_capacity_usd", 180.0),
                    "primary_group": acct.get("primary_group", "Gemini Models"),
                    "enforcement_mode": acct.get("enforcement_mode", "remind"),
                    "last_error": acct.get("last_error", ""),
                    "consecutive_errors": int(acct.get("consecutive_errors", 0)),
                    "last_poll_ts": acct.get("last_poll_ts", 0.0),
                    "groups": comp.get("groups") or [],
                    "primary": comp.get("primary"),
                }
            )

        active_view = next(
            (a for a in accounts_view if a["is_active"]),
            accounts_view[0] if accounts_view else None,
        )

        return {
            "now_ts": time.time(),
            "polling": self._polling,
            "active_account_id": active_id,
            "active_account": active_view,
            "accounts": accounts_view,
            "activity": self._last_activity.to_dict() if self._last_activity else None,
            "proxy_effective": proxy_url,
            "ccswitch": self._ccswitch_info,
            "switch_hint": self._switch_hint,
            "ui": cfg.get("ui", {}),
            "proxy": cfg.get("proxy", {}),
            "launcher": cfg.get("launcher", {}),
        }
