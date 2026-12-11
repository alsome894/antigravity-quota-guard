"""Track personal Gemini usage and official account quota independently."""

from __future__ import annotations

import copy
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from .config import DEFAULT_GEMINI_WEEKLY_BUDGET, GEMINI_GROUP, ConfigStore, filter_gemini_snapshot
from .quota_provider import (
    QuotaSnapshot,
    fetch_agy_usage,
    fetch_snapshot_file,
    probe_ccswitch_status,
    resolve_proxy_url,
)
from .transcript_ledger import TranscriptLedger

WEEK_SECONDS = 7 * 86400.0
CACHE_RETENTION_SECONDS = 14 * 86400.0
CYCLE_START_GRACE_SEC = 60.0


def parse_iso_utc(ts_str: str) -> float | None:
    if not ts_str:
        return None
    s = ts_str.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        ts = dt.timestamp()
        return ts if ts > 86400 else None
    except (ValueError, OverflowError, OSError):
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
        if s <= cycle_start + CYCLE_START_GRACE_SEC:
            s = cycle_start - CYCLE_START_GRACE_SEC
        if cycle_end is not None:
            e = min(e, cycle_end) if e is not None else cycle_end
        if e is None or e >= s:
            clipped.append((s, e))
    return clipped


def _close_open_windows(ledgers: dict[str, Any], close_ts: float) -> None:
    windows = (ledgers.get(GEMINI_GROUP) or {}).get("tracking_windows") or []
    if windows and windows[-1][1] is None:
        windows[-1][1] = close_ts


def _reopen_windows(ledgers: dict[str, Any], open_ts: float) -> None:
    ledger = ledgers.get(GEMINI_GROUP) or {}
    if parse_iso_utc(str(ledger.get("cycle_reset_time") or "")) is not None:
        windows = ledger.setdefault("tracking_windows", [])
        if not windows or windows[-1][1] is not None:
            windows.append([open_ts, None])


def set_active_account(cfg: dict[str, Any], new_account_id: str, now_ts: float) -> None:
    accounts = cfg.get("accounts") or []
    old_id = cfg.get("active_account_id")
    if old_id == new_account_id or not any(acct["id"] == new_account_id for acct in accounts):
        return
    for acct in accounts:
        if acct.get("provider_type", "agy_default") != "agy_default":
            continue
        if acct["id"] == old_id:
            _close_open_windows(acct.get("ledgers") or {}, now_ts)
        elif acct["id"] == new_account_id:
            _reopen_windows(acct.get("ledgers") or {}, now_ts)
    cfg["active_account_id"] = new_account_id


def _gemini_snapshot_group(snapshot: dict[str, Any]) -> dict[str, Any]:
    return next((group for group in snapshot.get("groups") or []
                 if group.get("name") == GEMINI_GROUP), {})


def _bucket(group: dict[str, Any], window: str) -> dict[str, Any] | None:
    return next((bucket for bucket in group.get("buckets") or [] if bucket.get("window") == window), None)


def _quota_data_reliable(
    account: dict[str, Any], weekly: dict[str, Any] | None, reset_ts: float | None,
    fetched_ts: float, now_ts: float,
) -> bool:
    if weekly is None or (reset_ts is not None and now_ts - reset_ts > 300):
        return False
    if fetched_ts > 0:
        age = now_ts - fetched_ts
        if int(account.get("consecutive_errors", 0)) >= 3 and age > 240:
            return False
        if account.get("last_error") and age > 360:
            return False
    return True


def _prune_cycle_cache(cache: dict[str, Any], now_ts: float) -> None:
    for k in list(cache.keys()):
        entry = cache.get(k)
        if not isinstance(entry, dict) or (now_ts - float(entry.get("cached_ts", 0.0))) > CACHE_RETENTION_SECONDS:
            cache.pop(k, None)


def evaluate_gemini_quota(
    *,
    account: dict[str, Any],
    group_dict: dict[str, Any],
    ledger: dict[str, Any] | None,
    transcript_ledger: TranscriptLedger | None,
    is_active_account: bool,
    now_ts: float,
    allow_mutate_windows: bool = True,
    snapshot_fetched_ts: float | None = None,
) -> tuple[dict[str, Any], dict[str, Any], bool]:
    """Return an updated cycle ledger, dashboard metrics, and a rollover flag."""
    member_count = max(1, int(account.get("member_count", 5)))
    personal_cap_pct = compute_personal_cap_pct(member_count, account.get("reserve_buffer_pct", 5.0))
    weekly_budget_units = max(10.0, float(account.get("weekly_budget_units", DEFAULT_GEMINI_WEEKLY_BUDGET)))
    sprint_window_sec = max(0.0, float(account.get("sprint_hours", 48.0))) * 3600.0
    warn_threshold_pct = max(0.0, min(100.0, float(account.get("warn_threshold_pct", 20.0))))

    weekly = _bucket(group_dict, "weekly") if group_dict.get("name") == GEMINI_GROUP else None
    five_h = _bucket(group_dict, "5h") if group_dict.get("name") == GEMINI_GROUP else None
    weekly_reset_time = str(weekly.get("reset_time") or "") if weekly else ""
    weekly_reset_ts = parse_iso_utc(weekly_reset_time)
    five_h_reset_ts = parse_iso_utc(str(five_h.get("reset_time") or "")) if five_h else None
    if snapshot_fetched_ts is None:
        snapshot_fetched_ts = float((account.get("last_snapshot") or {}).get("fetched_ts") or 0.0)
    reliable = _quota_data_reliable(account, weekly, weekly_reset_ts, snapshot_fetched_ts, now_ts)
    weekly_rem_pct = weekly["remaining_pct"] if weekly else None
    five_h_rem_pct = five_h["remaining_pct"] if five_h else None

    new_ledger = copy.deepcopy(ledger) if ledger else {}
    prev_reset_ts = parse_iso_utc(str(new_ledger.get("cycle_reset_time") or ""))
    rolled_over = False
    if reliable and weekly_reset_ts is not None:
        cycle_start = weekly_reset_ts - WEEK_SECONDS
        if prev_reset_ts is not None:
            rolled_over = abs(weekly_reset_ts - prev_reset_ts) > 12 * 3600 or (
                now_ts >= prev_reset_ts and weekly_rem_pct - new_ledger.get("last_official_weekly_pct", weekly_rem_pct) >= 20.0
            )
        if prev_reset_ts is None or rolled_over:
            from_cycle_start = (
                weekly_reset_ts - prev_reset_ts > 5 * 86400 if prev_reset_ts is not None
                else 100.0 - weekly_rem_pct < 0.5
            )
            if rolled_over:
                new_ledger.clear()
            new_ledger.update(
                started_mid_cycle=not from_cycle_start,
                tracking_windows=[[cycle_start if from_cycle_start else now_ts, None]] if is_active_account else [],
                calibration_offset_pct=0.0,
            )
        new_ledger.update(cycle_reset_time=weekly_reset_time, cycle_start_ts=cycle_start)

    windows = new_ledger.get("tracking_windows") or []
    cycle_start = new_ledger.get("cycle_start_ts")
    if allow_mutate_windows and cycle_start is not None:
        if is_active_account and (not windows or windows[-1][1] is not None):
            windows.append([now_ts, None])
        elif not is_active_account and windows and windows[-1][1] is None:
            windows[-1][1] = now_ts
        new_ledger["tracking_windows"] = windows

    cycle_end = parse_iso_utc(str(new_ledger.get("cycle_reset_time") or ""))
    clipped = _clip_windows_to_cycle(windows, cycle_start, cycle_end) if cycle_start is not None else []
    stats = transcript_ledger.summarize(windows=clipped) if transcript_ledger is not None else {}
    local_units = stats.get("units", 0.0)
    if reliable:
        new_ledger.update(last_official_weekly_pct=weekly_rem_pct, last_update_ts=now_ts)
        if "pending_manual_anchor_pct" in new_ledger:
            new_ledger.update(
                manual_anchor_pct=new_ledger.pop("pending_manual_anchor_pct"), manual_anchor_units=local_units,
                manual_anchor_official_rem=weekly_rem_pct, calibration_offset_pct=0.0,
            )
    manual_pct = new_ledger.get("manual_anchor_pct")
    manual_units = new_ledger.get("manual_anchor_units")
    remaining = weekly_rem_pct if weekly_rem_pct is not None else new_ledger.get("last_official_weekly_pct", 100.0)
    if member_count == 1:
        anchor_rem = new_ledger.get("manual_anchor_official_rem")
        my_used_pct = max(0.0, manual_pct + anchor_rem - remaining) if manual_pct is not None and anchor_rem is not None else max(0.0, 100.0 - remaining)
    elif manual_pct is not None and manual_units is not None:
        my_used_pct = max(0.0, manual_pct + max(0.0, local_units - manual_units) / weekly_budget_units * 100.0)
    else:
        my_used_pct = max(0.0, local_units / weekly_budget_units * 100.0 + float(new_ledger.get("calibration_offset_pct", 0.0)))

    personal_nominal_rem_pct = max(0.0, personal_cap_pct - my_used_pct)
    normal_avail = min(personal_nominal_rem_pct, remaining)
    normal_local_pct = max(0.0, min(100.0, normal_avail / max(0.01, personal_cap_pct) * 100.0))
    sec_to_weekly_reset = weekly_reset_ts - now_ts if weekly_reset_ts is not None else None
    is_sprint = reliable and sprint_window_sec > 0 and sec_to_weekly_reset is not None and 0 < sec_to_weekly_reset <= sprint_window_sec
    effective_avail = remaining if is_sprint else normal_avail
    local_available_pct = max(0.0, min(100.0, remaining)) if is_sprint else normal_local_pct
    if not reliable:
        status = "stale"
    elif remaining <= 0.01:
        status = "account_exhausted"
    elif is_sprint:
        status = "sprint"
    elif effective_avail <= 0.01:
        status = "exhausted"
    elif local_available_pct <= warn_threshold_pct:
        status = "warning"
    else:
        status = "normal"

    sprint_starts_in = None
    if reliable and sprint_window_sec > 0 and sec_to_weekly_reset is not None and sec_to_weekly_reset > sprint_window_sec:
        sprint_starts_in = format_duration_cn(sec_to_weekly_reset - sprint_window_sec)
    metrics = {
        "group_name": GEMINI_GROUP,
        "status": status,
        "is_sprint": is_sprint,
        "is_paused_cached": not is_active_account,
        "started_mid_cycle": bool(new_ledger.get("started_mid_cycle", False)),
        "local_available_pct": local_available_pct,
        "normal_local_pct": normal_local_pct,
        "effective_avail_account_pct": effective_avail,
        "personal_cap_pct": personal_cap_pct,
        "my_used_pct": my_used_pct,
        "quota_data_reliable": reliable,
        "snapshot_age_sec": max(0.0, now_ts - snapshot_fetched_ts) if snapshot_fetched_ts > 0 else None,
        "weekly_remaining_pct": weekly_rem_pct,
        "five_h_remaining_pct": five_h_rem_pct,
        "weekly_reset_time": weekly_reset_time,
        "weekly_reset_countdown": format_duration_cn(sec_to_weekly_reset),
        "sprint_starts_in": sprint_starts_in,
        "five_h_reset_countdown": format_duration_cn(five_h_reset_ts - now_ts if five_h_reset_ts is not None else None) if five_h else "",
        "local_units": local_units,
        "local_uncached_units": stats.get("uncached_units", 0.0),
        "local_cache_units": stats.get("cache_units", 0.0),
        "local_requests": stats.get("requests", 0),
        "checkpoint_requests": stats.get("checkpoint_requests", 0),
        "checkpoint_units": stats.get("checkpoint_units", 0.0),
        "step_collisions": stats.get("step_collisions", 0),
        "ignored_requests": stats.get("ignored_requests", 0),
        "weekly_budget_units": weekly_budget_units,
    }
    return new_ledger, metrics, rolled_over


evaluate_group_dual_source = evaluate_gemini_quota


class QuotaEngine:
    """Ultra-lightweight background orchestrator with persistent multi-account cache & resume."""

    def __init__(
        self,
        store: ConfigStore,
        on_state_change: Callable[[dict[str, Any]], None] | None = None,
        on_alert: Callable[[dict[str, Any], dict[str, Any]], None] | None = None,
        user_home: Path | None = None,
        diagnostics: Any = None,
    ) -> None:
        self.store = store
        self.user_home = user_home or Path.home()
        self.default_transcript = TranscriptLedger(user_home=self.user_home)
        self._profile_transcripts: dict[str, TranscriptLedger] = {}
        self.on_state_change = on_state_change
        self.on_alert = on_alert
        self.diagnostics = diagnostics

        self._lock = threading.RLock()
        self._poll_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._wake_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._polling = False
        self._last_cli_poll_ts: float = 0.0
        self._computed: dict[str, dict[str, Any]] = {}
        self._last_alert_state: dict[str, str] = {}
        self._ccswitch_info: dict[str, Any] = probe_ccswitch_status()
        self._switch_hint: str = ""

        self.default_transcript.scan_incremental()
        self._recompute_from_cache()

    def _get_transcript_for_account(self, acct: dict[str, Any]) -> TranscriptLedger | None:
        ptype = acct.get("provider_type", "agy_default")
        if ptype == "agy_profile":
            prof = ((acct.get("provider_config") or {}).get("env_userprofile") or "").strip()
            if prof:
                if prof not in self._profile_transcripts:
                    self._profile_transcripts[prof] = TranscriptLedger(user_home=Path(prof))
                return self._profile_transcripts[prof]
        return self.default_transcript

    def _is_locally_active(self, grace_sec: float = 180.0) -> bool:
        last_ev = self.default_transcript.latest_event_ts()
        return last_ev > 0 and (time.time() - last_ev) <= grace_sec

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
        added = self.default_transcript.scan_incremental(min_interval_sec=2.0)
        for tl in list(self._profile_transcripts.values()):
            added += tl.scan_incremental(min_interval_sec=2.0)
        if added > 0:
            self._recompute_from_cache()
            state = self.get_dashboard_state()
            if self.on_state_change:
                try:
                    self.on_state_change(state)
                except Exception:
                    pass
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
        """Ultra-low-CPU loop: 5s local file stat check (<0.2ms), 60s/120s official CLI poll."""
        try:
            self.poll_accounts()
        except Exception:
            pass
        while not self._stop_event.is_set():
            cfg = self.store.get_config()
            ui_cfg = cfg.get("ui", {})
            local_step = max(3.0, min(15.0, float(ui_cfg.get("local_scan_interval_sec", 5))))
            self._wake_event.clear()
            self._wake_event.wait(timeout=local_step)
            if self._stop_event.is_set():
                break

            try:
                had_new = self._scan_local_transcripts_fast()
                grace = float(ui_cfg.get("activity_grace_sec", 180))
                active_now = had_new or self._is_locally_active(grace_sec=grace)
                cli_interval = (
                    float(ui_cfg.get("active_poll_interval_sec", 60))
                    if active_now
                    else float(ui_cfg.get("poll_interval_sec", 120))
                )
                cli_interval = max(30.0, min(600.0, cli_interval))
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

    def _handle_detected_account_switch(
        self,
        mutable_cfg: dict[str, Any],
        polled_acct: dict[str, Any],
        snap_dict: dict[str, Any],
        now_ts: float,
    ) -> dict[str, Any]:
        """Auto-detect when the user switched Antigravity accounts directly outside our UI.

        1) If the incoming weekly reset_time matches ANOTHER configured `agy_default` card:
           freeze the old card (preserving 100% of its usage & cache), auto-switch active_account_id
           to the matched card, and resume the matched card's previous ledger!
        2) Otherwise, if it's a different account (not a normal +7d weekly rollover) on the same card:
           cache the old account's complete ledger under `cycle_cache[old_reset_time]`, and restore
           `cycle_cache[new_reset_time]` if we previously logged into that account!
        """
        if polled_acct.get("provider_type", "agy_default") != "agy_default":
            return polled_acct

        weekly = _bucket(_gemini_snapshot_group(snap_dict), "weekly")
        new_key = str(weekly.get("reset_time") or "") if weekly else ""
        new_ts = parse_iso_utc(new_key)
        if new_ts is None or now_ts - new_ts > 300:
            return polled_acct

        cur_led = (polled_acct.get("ledgers") or {}).get(GEMINI_GROUP) or {}
        old_key = str(cur_led.get("cycle_reset_time") or "")
        old_ts = parse_iso_utc(old_key)

        if old_ts is None or abs(new_ts - old_ts) <= 12 * 3600:
            self._switch_hint = ""
            return polled_acct

        # Case 1: Check if new_key matches another configured agy_default card!
        for other in mutable_cfg.get("accounts") or []:
            if other["id"] == polled_acct["id"]:
                continue
            if other.get("provider_type", "agy_default") != "agy_default":
                continue
            o_led = (other.get("ledgers") or {}).get(GEMINI_GROUP) or {}
            o_ts = parse_iso_utc(str(o_led.get("cycle_reset_time") or ""))
            if o_ts is not None and abs(o_ts - new_ts) <= 300:
                # Freeze old card & seamlessly resume matched card!
                _close_open_windows(polled_acct.get("ledgers") or {}, now_ts)
                mutable_cfg["active_account_id"] = other["id"]
                _reopen_windows(other.get("ledgers") or {}, now_ts)
                self._switch_hint = f"已自动识别账号切换至「{other['name']}」，原账号记录已安全缓存。"
                if self.diagnostics is not None:
                    self.diagnostics.info("engine", "Auto-switched to matched card", from_id=polled_acct["id"], to_id=other["id"])
                    self.diagnostics.record_usage("switch", kind="auto_card", from_id=polled_acct["id"], to_id=other["id"], reset_time=new_key)
                return other

        # Case 2: Different account on the same single card (not a normal +7d weekly rollover)
        is_normal_next_week = (5 * 86400) <= (new_ts - old_ts) <= (9 * 86400)
        if not is_normal_next_week:
            cache = polled_acct.setdefault("cycle_cache", {})
            _prune_cycle_cache(cache, now_ts)

            # Freeze and archive old account's ledger + snapshot in cycle_cache
            old_ledgers = copy.deepcopy(polled_acct.get("ledgers") or {})
            _close_open_windows(old_ledgers, now_ts)
            cache[old_key] = {
                "ledgers": old_ledgers,
                "last_snapshot": copy.deepcopy(polled_acct.get("last_snapshot")),
                "cached_ts": now_ts,
            }

            # If we have a cached record for `new_key`, restore and resume it!
            restored_key = next(
                (ck for ck in cache if (parse_iso_utc(ck) is not None and abs(parse_iso_utc(ck) - new_ts) <= 300)),
                None,
            )
            if restored_key:
                restored_ledgers = copy.deepcopy(cache[restored_key].get("ledgers") or {})
                _reopen_windows(restored_ledgers, now_ts)
                polled_acct["ledgers"] = restored_ledgers
                self._switch_hint = "检测到切回历史账号，已自动恢复并复用该账号此前的本周使用记录。"
                if self.diagnostics is not None:
                    self.diagnostics.info("engine", "Restored cached account ledger", account_id=polled_acct["id"], reset_time=new_key)
                    self.diagnostics.record_usage("switch", kind="cache_restore", account_id=polled_acct["id"], old_reset=old_key, new_reset=new_key)
            else:
                polled_acct["ledgers"] = {GEMINI_GROUP: {
                    "cycle_reset_time": new_key,
                    "cycle_start_ts": new_ts - WEEK_SECONDS,
                    "started_mid_cycle": True,
                    "tracking_windows": [[now_ts, None]],
                    "calibration_offset_pct": 0.0,
                }}
                self._switch_hint = "检测到切换至新账号，已缓存旧账号记录并为新账号独立起算。"
                if self.diagnostics is not None:
                    self.diagnostics.info("engine", "Cached old account and started fresh ledger", account_id=polled_acct["id"], reset_time=new_key)
                    self.diagnostics.record_usage("switch", kind="cache_new", account_id=polled_acct["id"], old_reset=old_key, new_reset=new_key)

        return polled_acct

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
            self.default_transcript.scan_incremental()
            for tl in list(self._profile_transcripts.values()):
                tl.scan_incremental()

            cfg = self.store.get_config()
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
                # Inactive `agy_default` cards are NOT polled — they stay frozen with cached records!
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
            diag_events: list[tuple[str, dict[str, Any]]] = []

            def _apply_updates(mutable_cfg: dict[str, Any]) -> None:
                for polled_id, (snap, err) in results.items():
                    acct = next((a for a in (mutable_cfg.get("accounts") or []) if a["id"] == polled_id), None)
                    if acct is None:
                        continue
                    if err:
                        acct["last_poll_ts"] = now_ts
                        acct["consecutive_errors"] = int(acct.get("consecutive_errors", 0)) + 1
                        acct["last_error"] = err
                        diag_events.append(
                            (
                                "poll_error",
                                {
                                    "account_id": polled_id,
                                    "consecutive_errors": acct["consecutive_errors"],
                                    "error": err,
                                },
                            )
                        )
                        continue
                    if snap is None:
                        continue

                    snap_dict = snap.to_dict()
                    filter_gemini_snapshot(snap_dict)
                    # May auto-switch to another matched card OR restore cached ledger on single card!
                    target_acct = acct
                    if not (target_account_id and acct["id"] != mutable_cfg.get("active_account_id")
                            and acct.get("provider_type", "agy_default") == "agy_default"):
                        target_acct = self._handle_detected_account_switch(mutable_cfg, acct, snap_dict, now_ts)
                    target_acct["last_poll_ts"] = now_ts
                    target_acct["consecutive_errors"] = 0
                    target_acct["last_error"] = ""
                    target_acct["last_snapshot"] = snap_dict

                    group = _gemini_snapshot_group(snap_dict)
                    ledgers = target_acct.setdefault("ledgers", {})
                    new_ledger, primary, rolled_over = evaluate_gemini_quota(
                        account=target_acct,
                        group_dict=group,
                        ledger=ledgers.get(GEMINI_GROUP),
                        transcript_ledger=self._get_transcript_for_account(target_acct),
                        is_active_account=(target_acct["id"] == mutable_cfg.get("active_account_id")
                                           or target_acct.get("provider_type") == "agy_profile"),
                        now_ts=now_ts,
                    )
                    if new_ledger:
                        ledgers[GEMINI_GROUP] = new_ledger
                    if rolled_over:
                        diag_events.append(("rollover", {
                            "account_id": target_acct["id"],
                            "group": GEMINI_GROUP,
                            "reset_time": primary["weekly_reset_time"],
                            "weekly_rem_pct": primary["weekly_remaining_pct"],
                        }))
                    pending_alerts.append((copy.deepcopy(target_acct), primary))
                    diag_events.append(("poll", {
                        "account_id": target_acct["id"],
                        "group": GEMINI_GROUP,
                        "quota_metrics": primary,
                        "member_count": target_acct.get("member_count"),
                        "reserve_buffer_pct": target_acct.get("reserve_buffer_pct"),
                    }))

            self.store.update_config(_apply_updates)
            self._recompute_from_cache()

            if self.diagnostics is not None:
                for ev_type, payload in diag_events:
                    self.diagnostics.record_usage(ev_type, **payload)
                    if ev_type == "poll_error":
                        self.diagnostics.error("poll", str(payload.get("error", "")), account_id=payload.get("account_id"), consecutive=payload.get("consecutive_errors"))
                    elif ev_type == "rollover":
                        self.diagnostics.info("engine", "Weekly cycle rollover detected", **payload)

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
        """Manually switch active card: freezes old account's usage & resumes target card's cached ledger."""
        now_ts = time.time()

        def _upd(cfg: dict[str, Any]) -> None:
            set_active_account(cfg, new_account_id, now_ts)

        self.store.update_config(_upd)
        self._switch_hint = ""
        if self.diagnostics is not None:
            self.diagnostics.info("engine", "Manual active account switch", to_id=new_account_id)
            self.diagnostics.record_usage("switch", kind="manual", to_id=new_account_id)
        return self.recompute_and_notify()

    def _recompute_from_cache(self) -> None:
        cfg = self.store.get_config()
        now_ts = time.time()
        active_id = cfg.get("active_account_id")
        computed: dict[str, dict[str, Any]] = {}
        for acct in cfg.get("accounts") or []:
            aid = acct["id"]
            group = _gemini_snapshot_group(acct.get("last_snapshot") or {})
            _, metrics, _ = evaluate_gemini_quota(
                account=acct,
                group_dict=group,
                ledger=(acct.get("ledgers") or {}).get(GEMINI_GROUP),
                transcript_ledger=self._get_transcript_for_account(acct),
                is_active_account=(aid == active_id or acct.get("provider_type") == "agy_profile"),
                now_ts=now_ts,
                allow_mutate_windows=False,
            )
            computed[aid] = {"groups": [metrics] if group else [], "primary": metrics}
        self._computed = computed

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
        if group_name != GEMINI_GROUP:
            raise ValueError("Only Gemini usage can be calibrated")
        target = max(0.0, min(100.0, float(target_my_used_pct)))
        self.default_transcript.scan_incremental()
        now_ts = time.time()

        def _upd(cfg: dict[str, Any]) -> None:
            for acct in cfg.get("accounts") or []:
                if acct["id"] != account_id:
                    continue
                led = acct.setdefault("ledgers", {}).setdefault(group_name, {})
                if "last_official_weekly_pct" not in led or "tracking_windows" not in led:
                    led["pending_manual_anchor_pct"] = round(target, 4)
                    break
                tl = self._get_transcript_for_account(acct)
                if tl is not None and tl is not self.default_transcript:
                    tl.scan_incremental()
                cycle_start = led.get("cycle_start_ts") or (now_ts - WEEK_SECONDS)
                cycle_end = parse_iso_utc(str(led.get("cycle_reset_time", "")))
                clipped = _clip_windows_to_cycle(led["tracking_windows"], cycle_start, cycle_end)
                local_units = tl.summarize(windows=clipped)["units"] if tl else 0.0
                led.update(manual_anchor_pct=round(target, 4), manual_anchor_units=local_units,
                           manual_anchor_official_rem=led["last_official_weekly_pct"], calibration_offset_pct=0.0)
                led.pop("pending_manual_anchor_pct", None)
                break

        self.store.update_config(_upd)
        if self.diagnostics is not None:
            self.diagnostics.info("calibrate", "Manual usage calibration", account_id=account_id, group=group_name, target_pct=target)
            self.diagnostics.record_usage("manual_cal", account_id=account_id, group=group_name, target_pct=target)
        return self.recompute_and_notify()

    def reset_local_ledger(self, account_id: str, group_name: str = GEMINI_GROUP) -> dict[str, Any]:
        if group_name != GEMINI_GROUP:
            raise ValueError("Only Gemini usage can be reset")
        now_ts = time.time()

        def _upd(cfg: dict[str, Any]) -> None:
            for acct in cfg.get("accounts") or []:
                if acct["id"] != account_id:
                    continue
                ledgers = acct.get("ledgers") or {}
                ledger = ledgers.get(GEMINI_GROUP)
                if ledger is not None:
                    if "tracking_windows" not in ledger:
                        ledgers.pop(GEMINI_GROUP)
                    else:
                        tracking = (account_id == cfg.get("active_account_id")
                                    or acct.get("provider_type") == "agy_profile")
                        ledger["tracking_windows"] = [[now_ts, None]] if tracking else []
                        ledger["started_mid_cycle"] = True
                        ledger["calibration_offset_pct"] = 0.0
                        for key in ("manual_anchor_pct", "manual_anchor_units", "manual_anchor_official_rem",
                                    "pending_manual_anchor_pct"):
                            ledger.pop(key, None)
                break

        self.store.update_config(_upd)
        if self.diagnostics is not None:
            self.diagnostics.info("calibrate", "Reset local ledger", account_id=account_id, group=GEMINI_GROUP)
            self.diagnostics.record_usage("reset_ledger", account_id=account_id, group=GEMINI_GROUP)
        return self.recompute_and_notify()

    def get_dashboard_state(self) -> dict[str, Any]:
        cfg = self.store.get_config()
        active_id = cfg.get("active_account_id")
        proxy_url = resolve_proxy_url(cfg.get("proxy", {}), cfg.get("launcher", {}))
        grace = float((cfg.get("ui") or {}).get("activity_grace_sec", 180))
        local_active = self._is_locally_active(grace_sec=grace)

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
                    "sprint_hours": acct.get("sprint_hours", 48.0),
                    "warn_threshold_pct": acct.get("warn_threshold_pct", 20.0),
                    "weekly_budget_units": acct.get("weekly_budget_units", DEFAULT_GEMINI_WEEKLY_BUDGET),
                    "enforcement_mode": acct.get("enforcement_mode", "interrupt"),
                    "cached_cycles_count": len(acct.get("cycle_cache") or {}),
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
            "activity": {
                "is_locally_active": local_active,
                "latest_event_ts": self.default_transcript.latest_event_ts(),
            },
            "proxy_effective": proxy_url,
            "ccswitch": self._ccswitch_info,
            "switch_hint": self._switch_hint,
            "ui": cfg.get("ui", {}),
            "proxy": cfg.get("proxy", {}),
            "launcher": cfg.get("launcher", {}),
        }
