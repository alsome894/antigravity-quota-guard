"""v2.1 Hybrid Anchored Auto-Calibrating Dual-Source Quota Engine.

Core principles:
  1) Official `agy usage --json` -> displayed verbatim (100% synced with Antigravity official UI),
     provides exact weekly reset_time / sprint window and serves as physical conservation anchor.
  2) Local `transcript_full.jsonl` -> exact per-machine token cost (zero phantom drift when idle,
     zero missed offline turns, 100% physical isolation from other family members).
  3) Physical Conservation Auto-Calibration:
     Because my_real_drop <= total_official_drop (even with 6 concurrent family members!),
     C_true >= delta_local_usd / (total_official_drop / 100). Whenever current capacity_usd
     violates this proven lower bound, `auto` mode raises it automatically using 3-sample
     median-smoothed official readings (immune to Google's ±0.6% dual-shard bounce).
  4) Multi-Account Persistent Cache & Seamless Resume:
     Switching accounts (via UI card, CC Switch, or directly inside Antigravity) freezes
     the old account's open window & caches its complete ledger keyed by cycle_reset_time,
     and seamlessly resumes it next time you log back into that account!
  5) Lightweight Resource Footprint:
     Zero 4s OS process scans; 5s local `os.stat` incremental scan (<0.2ms CPU) + calm
     60s/120s official CLI sync.
"""

from __future__ import annotations

import copy
import statistics
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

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
CACHE_RETENTION_SECONDS = 14 * 86400.0
SETTLEMENT_LAG_SEC = 2700.0
PRICING_VERSION = 2
SHARD_TOLERANCE_PCT = 1.2  # Absorbs Google's ~±0.6% dual-shard bounce under 3-sample median smoothing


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
        s = max(s, cycle_start)
        if cycle_end is not None:
            e = min(e, cycle_end) if e is not None else cycle_end
        if e is None or e >= s:
            clipped.append((s, e))
    return clipped


def _close_open_windows(ledgers: dict[str, Any], close_ts: float) -> None:
    """Freeze all open tracking_windows in a ledger map at `close_ts`."""
    for led in ledgers.values():
        if isinstance(led, dict) and isinstance(led.get("tracking_windows"), list):
            tw = led["tracking_windows"]
            if tw and tw[-1][1] is None:
                tw[-1][1] = close_ts


def _reopen_windows(ledgers: dict[str, Any], open_ts: float) -> None:
    """Resume tracking on a restored/reactivated ledger map by opening a fresh window `[open_ts, None]`."""
    for led in ledgers.values():
        if isinstance(led, dict) and isinstance(led.get("tracking_windows"), list):
            if parse_iso_utc(str(led.get("cycle_reset_time", ""))) is None:
                continue
            tw = led["tracking_windows"]
            if not tw or tw[-1][1] is not None:
                tw.append([open_ts, None])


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


def _extract_primary_reset_key(acct: dict[str, Any], snap_dict: dict[str, Any]) -> str:
    """Extract canonical weekly reset_time string of primary model group as account cycle fingerprint."""
    pref = acct.get("primary_group", "Gemini Models")
    groups = snap_dict.get("groups") or []
    grp = next((g for g in groups if g.get("name") == pref), groups[0] if groups else None)
    if not grp:
        return ""
    wb = next((b for b in (grp.get("buckets") or []) if b.get("window") == "weekly"), None)
    if not wb:
        return ""
    rt = str(wb.get("reset_time") or "")
    return rt if parse_iso_utc(rt) is not None else ""


def _prune_cycle_cache(cache: dict[str, Any], now_ts: float) -> None:
    for k in list(cache.keys()):
        entry = cache.get(k)
        if not isinstance(entry, dict) or (now_ts - float(entry.get("cached_ts", 0.0))) > CACHE_RETENTION_SECONDS:
            cache.pop(k, None)


def evaluate_group_dual_source(
    *,
    account: dict[str, Any],
    group_dict: dict[str, Any],
    ledger: dict[str, Any] | None,
    transcript_ledger: TranscriptLedger | None,
    is_active_account: bool,
    now_ts: float,
    allow_mutate_windows: bool = True,
    record_official_sample: bool = False,
) -> tuple[dict[str, Any], dict[str, Any], bool]:
    """Hybrid anchored dual-source computation for one model group.

    - Official weekly & 5h percentages are reported directly (100% synced with official UI).
    - Personal usage for shared accounts (2-6 members) comes from exact local `transcript_full.jsonl`
      divided by effective weekly capacity ($), which automatically self-corrects upward via
      the physical conservation lower bound `C_true >= delta_local_usd / (official_drop + tol)`.
    - Solo accounts (1 member) read official `100% - weekly_remaining_pct` directly.
    """
    member_count = max(1, int(account.get("member_count", 5)))
    reserve_buffer_pct = max(0.0, min(60.0, float(account.get("reserve_buffer_pct", 5.0))))
    sprint_hours = max(0.0, float(account.get("sprint_hours", 48.0)))
    warn_threshold_pct = max(0.0, min(100.0, float(account.get("warn_threshold_pct", 20.0))))
    capacity_mode = str(account.get("capacity_mode", "auto"))
    configured_cap_usd = max(10.0, float(account.get("weekly_capacity_usd", 480.0)))

    group_name = str(group_dict.get("name", ""))
    buckets = group_dict.get("buckets") or []
    weekly_b = next((b for b in buckets if b.get("window") == "weekly"), None)
    five_h_b = next((b for b in buckets if b.get("window") == "5h"), None)

    weekly_rem_pct = float(weekly_b["remaining_pct"]) if weekly_b else 100.0
    weekly_reset_str = str(weekly_b.get("reset_time", "")) if weekly_b else ""
    weekly_reset_ts = parse_iso_utc(weekly_reset_str)
    quota_data_reliable = weekly_b is not None and not (
        weekly_reset_ts is not None and now_ts - weekly_reset_ts > 300 and account.get("last_error")
    )
    record_official_sample = record_official_sample and quota_data_reliable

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
        started_mid_cycle = False
        if cycle_start_ts is not None:
            # Only backfill from cycle_start_ts on a brand-new untouched week (official_used < 0.5%).
            # If the account ALREADY has usage on first install (e.g. other family members already
            # used 5%, or this PC previously logged into a different account earlier in the week),
            # start cleanly from now_ts so pre-install / other-account logs NEVER get misattributed
            # as this user's usage on this shared account!
            if official_used_pct < 0.5:
                start_anchor = cycle_start_ts
            else:
                start_anchor = now_ts
                started_mid_cycle = True
            windows = [[start_anchor, None if is_active_account else now_ts]]

        new_ledger: dict[str, Any] = {
            "cycle_reset_time": weekly_reset_str,
            "cycle_start_ts": cycle_start_ts,
            "started_mid_cycle": started_mid_cycle,
            "tracking_windows": windows,
            "calibration_offset_pct": 0.0,
            "cal_anchor_official_rem": round(weekly_rem_pct, 4),
            "cal_anchor_local_usd": 0.0,
            "cal_anchor_ts": now_ts,
            "cal_anchor_synced": False,
            "pricing_version": PRICING_VERSION,
            "auto_capacity_usd": round(configured_cap_usd, 1),
            "suggested_capacity_usd": None,
            "recent_official_rems": [round(weekly_rem_pct, 4)] if record_official_sample else [],
            "last_official_weekly_pct": round(weekly_rem_pct, 4),
            "last_update_ts": now_ts,
        }
    else:
        new_ledger = copy.deepcopy(ledger)
        prev_reset_str = str(new_ledger.get("cycle_reset_time", ""))
        prev_reset_ts = parse_iso_utc(prev_reset_str)
        prev_official = float(new_ledger.get("last_official_weekly_pct", weekly_rem_pct))

        if quota_data_reliable and prev_reset_ts is not None and weekly_reset_ts is not None:
            if abs(weekly_reset_ts - prev_reset_ts) > 12 * 3600:
                rolled_over = True
            elif now_ts >= prev_reset_ts and (weekly_rem_pct - prev_official) >= 20.0:
                rolled_over = True

        if rolled_over:
            forward_week = (
                prev_reset_ts is not None
                and weekly_reset_ts is not None
                and (weekly_reset_ts - prev_reset_ts) > 5 * 86400
            )
            windows = []
            if cycle_start_ts is not None:
                start_anchor = cycle_start_ts if forward_week else now_ts
                windows = [[start_anchor, None if is_active_account else now_ts]]
            carry_capacity = forward_week and new_ledger.get("pricing_version") == PRICING_VERSION
            carried_cap = float(new_ledger.get("auto_capacity_usd") or configured_cap_usd) if carry_capacity else configured_cap_usd
            new_ledger = {
                "cycle_reset_time": weekly_reset_str,
                "cycle_start_ts": cycle_start_ts,
                "tracking_windows": windows,
                "calibration_offset_pct": 0.0,
                "cal_anchor_official_rem": round(weekly_rem_pct, 4),
                "cal_anchor_local_usd": 0.0,
                "cal_anchor_ts": now_ts,
                "cal_anchor_synced": False,
                "pricing_version": PRICING_VERSION,
                "auto_capacity_usd": round(carried_cap, 1),
                "suggested_capacity_usd": new_ledger.get("suggested_capacity_usd") if carry_capacity else None,
                "recent_official_rems": [round(weekly_rem_pct, 4)] if record_official_sample else [],
                "last_official_weekly_pct": round(weekly_rem_pct, 4),
                "last_update_ts": now_ts,
            }
        else:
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

            if record_official_sample:
                recent = list(new_ledger.get("recent_official_rems") or [])
                recent.append(round(weekly_rem_pct, 4))
                new_ledger["recent_official_rems"] = recent[-3:]
            if quota_data_reliable:
                new_ledger["last_official_weekly_pct"] = round(weekly_rem_pct, 4)
            new_ledger["last_update_ts"] = now_ts

    # Summarize local transcript_full.jsonl events strictly inside THIS account's active windows
    local_stats = {
        "cost_usd": 0.0,
        "uncached_usd": 0.0,
        "cache_usd": 0.0,
        "requests": 0,
        "input_tokens": 0,
        "output_tokens": 0,
        "cache_read_tokens": 0,
        "last_event_ts": 0.0,
    }
    settled_local_usd = 0.0
    if transcript_ledger is not None and cycle_start_ts is not None:
        clipped = _clip_windows_to_cycle(
            new_ledger.get("tracking_windows") or [],
            cycle_start_ts,
            weekly_reset_ts,
        )
        local_stats = transcript_ledger.summarize(group_name=group_name, windows=clipped)
        if member_count >= 2 and weekly_reset_ts is not None:
            settled_windows = _clip_windows_to_cycle(
                clipped, cycle_start_ts, min(weekly_reset_ts, now_ts - SETTLEMENT_LAG_SEC)
            )
            settled_local_usd = float(transcript_ledger.summarize(group_name=group_name, windows=settled_windows)["cost_usd"])

    local_usd = float(local_stats["cost_usd"])
    if is_new_ledger and isinstance(ledger, dict) and "pending_manual_anchor_pct" in ledger:
        new_ledger["pending_manual_anchor_pct"] = ledger["pending_manual_anchor_pct"]
    if quota_data_reliable and "pending_manual_anchor_pct" in new_ledger:
        target = new_ledger.pop("pending_manual_anchor_pct")
        new_ledger.update(manual_anchor_pct=target, manual_anchor_usd=round(local_usd, 4),
                          manual_anchor_official_rem=weekly_rem_pct,
                          others_confirmed_pct=round(max(0.0, official_used_pct - target), 4))
    manual_pct = new_ledger.get("manual_anchor_pct")
    manual_usd = new_ledger.get("manual_anchor_usd")
    cal_offset = float(new_ledger.get("calibration_offset_pct", 0.0)) if manual_pct is None else 0.0

    # Smoothed readings are for attribution and calibration, not official quota display.
    recent_rems = new_ledger.get("recent_official_rems") or [weekly_rem_pct]
    smoothed_official_rem = float(statistics.median(recent_rems))

    # Effective weekly capacity ($)
    auto_cap = float(new_ledger.get("auto_capacity_usd") or configured_cap_usd)
    if capacity_mode == "manual":
        effective_cap_usd = configured_cap_usd
    else:
        effective_cap_usd = max(10.0, auto_cap)

    if is_active_account and member_count >= 2 and record_official_sample:
        if not new_ledger.get("cal_anchor_synced") or "cal_anchor_ts" not in new_ledger:
            # Re-sync anchor on first fresh official poll after schema migration
            new_ledger["cal_anchor_local_usd"] = round(local_usd, 4)
            new_ledger["cal_anchor_official_rem"] = round(weekly_rem_pct, 4)
            new_ledger["cal_anchor_ts"] = now_ts
            new_ledger["cal_anchor_synced"] = True
        else:
            anchor_rem = float(new_ledger.get("cal_anchor_official_rem", smoothed_official_rem))
            anchor_usd = float(new_ledger.get("cal_anchor_local_usd", local_usd))
            anchor_ts = float(new_ledger["cal_anchor_ts"])
            d_usd = local_usd - anchor_usd
            eff_now_rem = min(weekly_rem_pct, smoothed_official_rem)

            # If official quota rebounded upward after an initial in-flight dip while spend is minimal,
            # lift the anchor so future drops aren't underestimated.
            idle_burn = d_usd < 0.5 and eff_now_rem < anchor_rem - 0.5
            rebound = smoothed_official_rem > anchor_rem and d_usd < 3.0
            if idle_burn or rebound:
                anchor_rem = eff_now_rem if idle_burn else smoothed_official_rem
                if idle_burn:
                    new_ledger["suggested_capacity_usd"] = None
                anchor_usd = local_usd
                anchor_ts = now_ts
                new_ledger["cal_anchor_official_rem"] = round(anchor_rem, 4)
                new_ledger["cal_anchor_local_usd"] = round(anchor_usd, 4)
                new_ledger["cal_anchor_ts"] = anchor_ts

            # Use min(live, median) so a real drop is seen immediately (no 1-poll median lag),
            # while upward stale-shard bounces are still smoothed out.
            d_official_pct = max(0.0, anchor_rem - eff_now_rem)
            d_settled_usd = max(0.0, settled_local_usd - anchor_usd)

            # Proven physical conservation lower bound (valid even with 6 concurrent family members!):
            if len(recent_rems) >= 2 and now_ts - anchor_ts >= SETTLEMENT_LAG_SEC and (
                (d_settled_usd >= 6.0 and d_official_pct >= 0.5) or d_settled_usd >= 16.0
            ):
                lower_bound_cap = d_settled_usd / ((d_official_pct + SHARD_TOLERANCE_PCT) / 100.0)
                lower_bound_cap = max(80.0, min(1200.0, lower_bound_cap))
                if capacity_mode == "auto" and lower_bound_cap > effective_cap_usd:
                    effective_cap_usd = round(lower_bound_cap, 1)
                    new_ledger["auto_capacity_usd"] = effective_cap_usd
                    new_ledger["pricing_version"] = PRICING_VERSION

            if d_settled_usd >= 8.0 and d_official_pct >= 2.0:
                implied_mid = d_settled_usd / (d_official_pct / 100.0)
                new_ledger["suggested_capacity_usd"] = round(implied_mid, 1) if implied_mid >= 150.0 else None

    my_pending_pct = 0.0
    if member_count == 1:
        if manual_pct is not None:
            anchor_rem = new_ledger.get("manual_anchor_official_rem", weekly_rem_pct)
            my_used_eff = max(0.0, manual_pct + anchor_rem - weekly_rem_pct)
        else:
            my_used_eff = max(0.0, official_used_pct + cal_offset)
        others_used_eff = 0.0
    else:
        if manual_pct is not None and manual_usd is not None:
            my_used_eff = max(0.0, manual_pct + max(0.0, local_usd - manual_usd) / effective_cap_usd * 100.0)
            my_settled_pct = max(0.0, manual_pct + max(0.0, settled_local_usd - manual_usd) / effective_cap_usd * 100.0)
        else:
            my_used_eff = max(0.0, local_usd / effective_cap_usd * 100.0 + cal_offset)
            my_settled_pct = max(0.0, settled_local_usd / effective_cap_usd * 100.0 + cal_offset)
        my_pending_pct = max(0.0, my_used_eff - my_settled_pct)
        smoothed_official_used = max(0.0, 100.0 - smoothed_official_rem)
        confirmed = float(new_ledger.get("others_confirmed_pct", 0.0))
        if 0.0 < confirmed - max(smoothed_official_used, official_used_pct) <= SHARD_TOLERANCE_PCT:
            smoothed_official_used = confirmed
        raw_others_pct = max(0.0, smoothed_official_used - my_settled_pct)
        official_ceiling = max(smoothed_official_used, official_used_pct)
        if record_official_sample or "others_confirmed_pct" not in new_ledger:
            confirmed = round(min(official_ceiling, max(confirmed, raw_others_pct)), 4)
            new_ledger["others_confirmed_pct"] = confirmed
        others_used_eff = min(official_ceiling, max(confirmed, raw_others_pct))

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

    if not quota_data_reliable:
        status = "stale"
    elif weekly_rem_pct <= 0.01:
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
        "is_paused_cached": not is_active_account,
        "started_mid_cycle": bool(new_ledger.get("started_mid_cycle", False)),
        "local_available_pct": round(local_available_pct, 2),
        "normal_local_pct": round(normal_local_pct, 2),
        "effective_avail_account_pct": round(effective_avail_account_pct, 3),
        "personal_cap_pct": round(personal_cap_pct, 3),
        "my_used_pct": round(my_used_eff, 3),
        "my_pending_pct": round(my_pending_pct, 3),
        "others_used_pct": round(others_used_eff, 3),
        "quota_data_reliable": quota_data_reliable,
        "weekly_remaining_pct": round(weekly_rem_pct, 3),
        "five_h_remaining_pct": round(five_h_rem_pct, 3) if five_h_rem_pct is not None else None,
        "weekly_reset_time": weekly_reset_str,
        "weekly_reset_countdown": format_duration_cn(sec_to_weekly_reset),
        "sprint_starts_in": format_duration_cn(sec_until_sprint) if sec_until_sprint else None,
        "five_h_reset_countdown": format_duration_cn(sec_to_5h_reset) if five_h_b else "",
        "local_cost_usd": round(local_usd, 3),
        "local_uncached_usd": round(float(local_stats["uncached_usd"]), 3),
        "local_cache_usd": round(float(local_stats["cache_usd"]), 3),
        "local_requests": int(local_stats["requests"]),
        "capacity_mode": capacity_mode,
        "effective_capacity_usd": round(effective_cap_usd, 1),
        "weekly_capacity_usd": round(configured_cap_usd, 1),
        "suggested_capacity_usd": new_ledger.get("suggested_capacity_usd"),
    }
    return new_ledger, metrics, rolled_over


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

        new_key = _extract_primary_reset_key(polled_acct, snap_dict)
        if not new_key:
            return polled_acct
        new_ts = parse_iso_utc(new_key)
        if new_ts is None:
            return polled_acct

        pref = polled_acct.get("primary_group", "Gemini Models")
        cur_led = (polled_acct.get("ledgers") or {}).get(pref) or {}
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
            o_led = (other.get("ledgers") or {}).get(other.get("primary_group", "Gemini Models")) or {}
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
                # Brand-new account switched into mid-session: seed tracking_windows at now_ts
                # so earlier transcript_full.jsonl entries from the previous account NEVER leak in!
                fresh_ledgers: dict[str, Any] = {}
                configured_cap = max(10.0, float(polled_acct.get("weekly_capacity_usd", 480.0)))
                for g in snap_dict.get("groups") or []:
                    gname = str(g.get("name", ""))
                    wb = next((b for b in (g.get("buckets") or []) if b.get("window") == "weekly"), None)
                    w_rem = float(wb["remaining_pct"]) if wb else 100.0
                    w_rst = str(wb.get("reset_time", "")) if wb else ""
                    w_ts = parse_iso_utc(w_rst)
                    c_start = (w_ts - WEEK_SECONDS) if w_ts is not None else None
                    fresh_ledgers[gname] = {
                        "cycle_reset_time": w_rst,
                        "cycle_start_ts": c_start,
                        "tracking_windows": [[now_ts, None]] if c_start is not None else [],
                        "calibration_offset_pct": 0.0,
                        "cal_anchor_official_rem": round(w_rem, 4),
                        "cal_anchor_local_usd": 0.0,
                        "cal_anchor_ts": now_ts,
                        "cal_anchor_synced": False,
                        "pricing_version": PRICING_VERSION,
                        "auto_capacity_usd": round(configured_cap, 1),
                        "suggested_capacity_usd": None,
                        "recent_official_rems": [],
                        "last_official_weekly_pct": round(w_rem, 4),
                        "last_update_ts": now_ts,
                    }
                polled_acct["ledgers"] = fresh_ledgers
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
                    # May auto-switch to another matched card OR restore cached ledger on single card!
                    target_acct = acct
                    if not (target_account_id and acct["id"] != mutable_cfg.get("active_account_id")
                            and acct.get("provider_type", "agy_default") == "agy_default"):
                        target_acct = self._handle_detected_account_switch(mutable_cfg, acct, snap_dict, now_ts)
                    prev_snap = target_acct.get("last_snapshot") or {}
                    fresh_sample = not (
                        snap.source == prev_snap.get("source") == "snapshot_file"
                        and snap.fetched_ts == prev_snap.get("fetched_ts")
                    )
                    target_acct["last_poll_ts"] = now_ts
                    target_acct["consecutive_errors"] = 0
                    target_acct["last_error"] = ""
                    target_acct["last_snapshot"] = snap_dict

                    ledgers = target_acct.setdefault("ledgers", {})
                    group_metrics: list[dict[str, Any]] = []
                    tl = self._get_transcript_for_account(target_acct)
                    is_acct_active = (
                        target_acct["id"] == mutable_cfg.get("active_account_id")
                        or target_acct.get("provider_type") == "agy_profile"
                    )

                    for g in snap_dict.get("groups") or []:
                        gname = g.get("name", "")
                        prev_led = ledgers.get(gname)
                        prev_auto_cap = float(prev_led.get("auto_capacity_usd", 0.0)) if isinstance(prev_led, dict) else 0.0
                        new_ledger, metrics, rolled_over = evaluate_group_dual_source(
                            account=target_acct,
                            group_dict=g,
                            ledger=prev_led,
                            transcript_ledger=tl,
                            is_active_account=is_acct_active,
                            now_ts=now_ts,
                            allow_mutate_windows=True,
                            record_official_sample=fresh_sample,
                        )
                        ledgers[gname] = new_ledger
                        group_metrics.append(metrics)
                        if rolled_over:
                            diag_events.append(
                                (
                                    "rollover",
                                    {
                                        "account_id": target_acct["id"],
                                        "group": gname,
                                        "reset_time": metrics.get("weekly_reset_time", ""),
                                        "weekly_rem_pct": metrics.get("weekly_remaining_pct"),
                                    },
                                )
                            )
                        new_auto_cap = float(new_ledger.get("auto_capacity_usd", 0.0))
                        if prev_auto_cap > 0 and new_auto_cap > prev_auto_cap + 0.5:
                            diag_events.append(
                                (
                                    "calibrate",
                                    {
                                        "account_id": target_acct["id"],
                                        "group": gname,
                                        "prev_cap_usd": prev_auto_cap,
                                        "new_cap_usd": new_auto_cap,
                                        "weekly_rem_pct": metrics.get("weekly_remaining_pct"),
                                        "local_cost_usd": metrics.get("local_cost_usd"),
                                    },
                                )
                            )

                    primary = self._pick_primary_metric(target_acct, group_metrics)
                    if primary is not None:
                        pending_alerts.append((copy.deepcopy(target_acct), copy.deepcopy(primary)))
                        diag_events.append(
                            (
                                "poll",
                                {
                                    "account_id": target_acct["id"],
                                    "group": primary.get("group_name"),
                                    "weekly_rem_pct": primary.get("weekly_remaining_pct"),
                                    "five_h_rem_pct": primary.get("five_h_remaining_pct"),
                                    "my_used_pct": primary.get("my_used_pct"),
                                    "others_used_pct": primary.get("others_used_pct"),
                                    "local_avail_pct": primary.get("local_available_pct"),
                                    "local_cost_usd": primary.get("local_cost_usd"),
                                    "local_uncached_usd": primary.get("local_uncached_usd"),
                                    "local_cache_usd": primary.get("local_cache_usd"),
                                    "local_requests": primary.get("local_requests"),
                                    "effective_cap_usd": primary.get("effective_capacity_usd"),
                                    "suggested_cap_usd": primary.get("suggested_capacity_usd"),
                                    "capacity_mode": primary.get("capacity_mode"),
                                    "status": primary.get("status"),
                                    "is_sprint": primary.get("is_sprint"),
                                    "member_count": target_acct.get("member_count"),
                                    "reserve_buffer_pct": target_acct.get("reserve_buffer_pct"),
                                },
                            )
                        )

            self.store.update_config(_apply_updates)
            self._recompute_from_cache()

            if self.diagnostics is not None:
                for ev_type, payload in diag_events:
                    self.diagnostics.record_usage(ev_type, **payload)
                    if ev_type == "poll_error":
                        self.diagnostics.error("poll", str(payload.get("error", "")), account_id=payload.get("account_id"), consecutive=payload.get("consecutive_errors"))
                    elif ev_type == "calibrate":
                        self.diagnostics.info("calibrate", "Auto-calibrated weekly capacity lower bound", **payload)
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
                    record_official_sample=False,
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
        target = max(0.0, min(100.0, float(target_my_used_pct)))
        self.default_transcript.scan_incremental()
        now_ts = time.time()

        def _upd(cfg: dict[str, Any]) -> None:
            for acct in cfg.get("accounts") or []:
                if acct["id"] != account_id:
                    continue
                led = acct.setdefault("ledgers", {}).setdefault(group_name, {})
                if "tracking_windows" not in led:
                    led["pending_manual_anchor_pct"] = round(target, 4)
                    break
                tl = self._get_transcript_for_account(acct)
                if tl is not None and tl is not self.default_transcript:
                    tl.scan_incremental()
                cycle_start = led.get("cycle_start_ts") or (now_ts - WEEK_SECONDS)
                cycle_end = parse_iso_utc(str(led.get("cycle_reset_time", "")))
                clipped = _clip_windows_to_cycle(led["tracking_windows"], cycle_start, cycle_end)
                cur_usd = tl.summarize(group_name=group_name, windows=clipped)["cost_usd"] if tl else 0.0
                last_rem = float(led.get("last_official_weekly_pct", 100.0))
                led.update(manual_anchor_pct=round(target, 4), manual_anchor_usd=round(cur_usd, 4),
                           manual_anchor_official_rem=last_rem, calibration_offset_pct=0.0,
                           others_confirmed_pct=round(max(0.0, 100.0 - last_rem - target), 4),
                           recent_official_rems=[last_rem])
                break

        self.store.update_config(_upd)
        if self.diagnostics is not None:
            self.diagnostics.info("calibrate", "Manual usage calibration", account_id=account_id, group=group_name, target_pct=target)
            self.diagnostics.record_usage("manual_cal", account_id=account_id, group=group_name, target_pct=target)
        return self.recompute_and_notify()

    def reset_local_ledger(self, account_id: str, group_name: str | None = None) -> dict[str, Any]:
        now_ts = time.time()

        def _upd(cfg: dict[str, Any]) -> None:
            for acct in cfg.get("accounts") or []:
                if acct["id"] != account_id:
                    continue
                ledgers = acct.setdefault("ledgers", {})
                targets = [group_name] if group_name else list(ledgers.keys())
                for g in targets:
                    if g in ledgers and isinstance(ledgers[g], dict):
                        led = ledgers[g]
                        if "tracking_windows" not in led:
                            ledgers.pop(g)
                            continue
                        tracking = (account_id == cfg.get("active_account_id")
                                    or acct.get("provider_type") == "agy_profile")
                        led["tracking_windows"] = [[now_ts, None]] if tracking else []
                        for key in ("manual_anchor_pct", "manual_anchor_usd", "manual_anchor_official_rem",
                                    "others_confirmed_pct", "pending_manual_anchor_pct"):
                            led.pop(key, None)
                        led.update(calibration_offset_pct=0.0, cal_anchor_synced=False, suggested_capacity_usd=None)
                break

        self.store.update_config(_upd)
        if self.diagnostics is not None:
            self.diagnostics.info("calibrate", "Reset local ledger", account_id=account_id, group=group_name or "all")
            self.diagnostics.record_usage("reset_ledger", account_id=account_id, group=group_name or "all")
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
                    "capacity_mode": acct.get("capacity_mode", "auto"),
                    "weekly_capacity_usd": acct.get("weekly_capacity_usd", 480.0),
                    "primary_group": acct.get("primary_group", "Gemini Models"),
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
