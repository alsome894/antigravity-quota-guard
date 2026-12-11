"""Lightweight rotating logger, structured usage history, and privacy-sanitized diagnostic exporter.

Design goals:
- Pure Python standard library, tiny memory/CPU footprint, bounded disk usage (< 3.5 MB total).
- Collects structured usage & error telemetry locally in `data/logs/` for debugging & calibration.
- Automatically scrubs personal info (usernames, emails, paths, credentials, account labels)
  before exporting a one-click `.zip` diagnostic bundle or Markdown summary for GitHub Issues.
"""

from __future__ import annotations

import copy
import io
import json
import os
import platform
import re
import sys
import threading
import time
import traceback
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import APP_NAME, APP_VERSION, DATA_DIR, IS_FROZEN

APP_LOG_MAX_BYTES = 512 * 1024       # 512 KB per app.log file (x3 = 1.5 MB max)
APP_LOG_BACKUPS = 2
USAGE_LOG_MAX_BYTES = 1024 * 1024    # 1 MB per usage_history.jsonl (x2 = 2.0 MB max)
USAGE_LOG_BACKUPS = 1
USAGE_RETENTION_SEC = 14 * 86400     # Keep at most 14 days of structured usage records

_RE_WIN_USER_PATH = re.compile(r"([A-Za-z]:[\\/]+Users[\\/]+)([^\\/\s\"'<>|]+)", re.IGNORECASE)
_RE_POSIX_USER_PATH = re.compile(r"(/(?:Users|home)/)([^/\s\"'<>|]+)")
_RE_EMAIL = re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")
_RE_URL_AUTH = re.compile(r"([a-zA-Z][a-zA-Z0-9+.-]*://)([^:@/\s]+:[^@/\s]+)@")
_RE_SECRET_TOKEN = re.compile(
    r"(?:Bearer\s+[A-Za-z0-9._\-]{16,}|(?:sk|ghp|gho|github_pat|AIza)[A-Za-z0-9_\-]{12,})",
    re.IGNORECASE,
)


def _utc_iso(ts: float | None = None) -> str:
    dt = datetime.fromtimestamp(ts if ts is not None else time.time(), tz=timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def sanitize_text(text: str) -> str:
    """Scrub Windows/POSIX usernames, emails, proxy credentials, and token-like strings."""
    if not text:
        return ""
    s = str(text)
    s = _RE_URL_AUTH.sub(r"\1<REDACTED>@", s)
    s = _RE_WIN_USER_PATH.sub(r"\1<USER>", s)
    s = _RE_POSIX_USER_PATH.sub(r"\1<USER>", s)
    s = _RE_EMAIL.sub("<EMAIL>", s)
    s = _RE_SECRET_TOKEN.sub("<TOKEN>", s)
    return s


def _sanitize_any(obj: Any) -> Any:
    if isinstance(obj, str):
        return sanitize_text(obj)
    if isinstance(obj, list):
        return [_sanitize_any(v) for v in obj]
    if isinstance(obj, dict):
        return {str(k): _sanitize_any(v) for k, v in obj.items()}
    return obj


def _scrub_provider_config(acct: dict[str, Any], profile_alias: str) -> None:
    provider = acct.get("provider_config")
    if isinstance(provider, dict):
        for key in ("agy_path", "env_userprofile", "snapshot_path", "custom_command"):
            if provider.get(key):
                provider[key] = "<REDACTED>"
        if provider.get("ccswitch_name"):
            provider["ccswitch_name"] = profile_alias


def sanitize_config(cfg: dict[str, Any]) -> dict[str, Any]:
    """Return a privacy-safe deep copy of config.json suitable for public issue diagnostics."""
    safe = copy.deepcopy(cfg) if isinstance(cfg, dict) else {}

    # Scrub launcher local paths
    launcher = safe.get("launcher")
    if isinstance(launcher, dict):
        for k in ("agy_path", "antigravity_exe", "antigravity_ide_exe", "clash_verge_config"):
            if k in launcher and launcher[k]:
                launcher[k] = sanitize_text(str(launcher[k]))

    # Scrub custom proxy credentials
    proxy = safe.get("proxy")
    if isinstance(proxy, dict) and proxy.get("custom_url"):
        proxy["custom_url"] = sanitize_text(str(proxy["custom_url"]))

    # Anonymize account names & provider paths while preserving all quota/calibration math
    accounts = safe.get("accounts")
    if isinstance(accounts, list):
        for idx, acct in enumerate(accounts, start=1):
            if not isinstance(acct, dict):
                continue
            acct["name"] = f"Account-{idx}"
            if acct.get("email_hint"):
                acct["email_hint"] = "<REDACTED>"
            if acct.get("last_error"):
                acct["last_error"] = sanitize_text(str(acct["last_error"]))
            _scrub_provider_config(acct, f"CCSwitch-{idx}")

    return _sanitize_any(safe)


def sanitize_state(state: dict[str, Any]) -> dict[str, Any]:
    """Return a privacy-safe copy of dashboard state JSON."""
    safe = copy.deepcopy(state) if isinstance(state, dict) else {}
    id_to_alias: dict[str, str] = {}
    accounts = safe.get("accounts")
    if isinstance(accounts, list):
        for idx, acct in enumerate(accounts, start=1):
            if not isinstance(acct, dict):
                continue
            alias = f"Account-{idx}"
            if acct.get("id"):
                id_to_alias[str(acct["id"])] = alias
            acct["name"] = alias
            _scrub_provider_config(acct, f"CCSwitch-{idx}")
            if acct.get("last_error"):
                acct["last_error"] = sanitize_text(str(acct["last_error"]))

    active = safe.get("active_account")
    if isinstance(active, dict):
        aid = str(active.get("id") or "")
        active["name"] = id_to_alias.get(aid, "Account-Active")
        _scrub_provider_config(active, "<CCSWITCH_PROFILE>")
        if active.get("last_error"):
            active["last_error"] = sanitize_text(str(active["last_error"]))

    cc = safe.get("ccswitch")
    if isinstance(cc, dict):
        if cc.get("current_agy_name"):
            cc["current_agy_name"] = "<CCSWITCH_PROFILE>"
        provs = cc.get("agy_providers")
        if isinstance(provs, list):
            for idx, item in enumerate(provs, start=1):
                if isinstance(item, dict):
                    item["name"] = f"CCSwitch-{idx}"
                    item["id"] = f"cc-{idx}"

    if isinstance(safe.get("launcher"), dict):
        for k in ("agy_path", "antigravity_exe", "antigravity_ide_exe", "clash_verge_config"):
            if safe["launcher"].get(k):
                safe["launcher"][k] = sanitize_text(str(safe["launcher"][k]))

    gate = safe.get("proxy_gate")
    if isinstance(gate, dict):
        for key in ("reason", "block_reason"):
            if gate.get(key):
                gate[key] = "<BLOCK_REASON>"
    if safe.get("switch_hint"):
        safe["switch_hint"] = "<SWITCH_HINT>"

    return _sanitize_any(safe)


class DiagnosticLogger:
    """Thread-safe bounded logger + structured JSONL usage recorder + sanitized ZIP exporter."""

    def __init__(self, logs_dir: Path | None = None) -> None:
        self.logs_dir = Path(logs_dir) if logs_dir else (DATA_DIR / "logs")
        self.logs_dir.mkdir(parents=True, exist_ok=True)
        self.app_log_path = self.logs_dir / "app.log"
        self.usage_log_path = self.logs_dir / "usage_history.jsonl"
        self._lock = threading.RLock()
        self._prune_old_usage_records()

    def _rotate_if_needed(self, path: Path, max_bytes: int, backups: int, next_bytes: int) -> None:
        try:
            if not path.exists() or path.stat().st_size + next_bytes <= max_bytes:
                return
            for i in range(backups, 0, -1):
                src = path if i == 1 else Path(f"{path}.{i - 1}")
                dst = Path(f"{path}.{i}")
                if src.exists():
                    try:
                        os.replace(src, dst)
                    except OSError:
                        pass
        except OSError:
            pass

    def _prune_old_usage_records(self) -> None:
        """Drop usage records older than USAGE_RETENTION_SEC on startup to keep files small."""
        cutoff = time.time() - USAGE_RETENTION_SEC
        with self._lock:
            if not self.usage_log_path.exists():
                return
            try:
                if self.usage_log_path.stat().st_size == 0:
                    return
                kept: list[str] = []
                dropped = 0
                with self.usage_log_path.open("r", encoding="utf-8", errors="replace") as f:
                    for line in f:
                        s = line.strip()
                        if not s:
                            continue
                        try:
                            rec = json.loads(s)
                            if float(rec.get("ts", 0.0)) >= cutoff:
                                kept.append(s)
                            else:
                                dropped += 1
                        except Exception:
                            dropped += 1
                if dropped > 0:
                    tmp = self.usage_log_path.with_suffix(".tmp")
                    with tmp.open("w", encoding="utf-8") as f:
                        if kept:
                            f.write("\n".join(kept) + "\n")
                    os.replace(tmp, self.usage_log_path)
            except OSError:
                pass

    def log(
        self,
        level: str,
        component: str,
        message: str,
        *,
        exc: BaseException | None = None,
        **fields: Any,
    ) -> None:
        lvl = level.upper()
        msg = sanitize_text(message)
        extras = ""
        if fields:
            safe_fields = {k: _sanitize_any(v) for k, v in fields.items() if v is not None}
            if safe_fields:
                try:
                    extras = " | " + json.dumps(safe_fields, ensure_ascii=False, separators=(",", ":"))
                except Exception:
                    extras = f" | {safe_fields}"
        line = f"{_utc_iso()} [{lvl}] [{component}] {msg}{extras}\n"
        if exc is not None:
            tb = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
            line += sanitize_text(tb).rstrip() + "\n"

        encoded = line.encode("utf-8", errors="replace")
        with self._lock:
            try:
                self._rotate_if_needed(self.app_log_path, APP_LOG_MAX_BYTES, APP_LOG_BACKUPS, len(encoded))
                with self.app_log_path.open("ab") as f:
                    f.write(encoded)
            except OSError:
                pass

    def info(self, component: str, message: str, **fields: Any) -> None:
        self.log("INFO", component, message, **fields)

    def warning(self, component: str, message: str, **fields: Any) -> None:
        self.log("WARN", component, message, **fields)

    def error(
        self,
        component: str,
        message: str,
        *,
        exc: BaseException | None = None,
        **fields: Any,
    ) -> None:
        self.log("ERROR", component, message, exc=exc, **fields)

    def record_usage(
        self, event_type: str, *, quota_metrics: dict[str, Any] | None = None, **fields: Any,
    ) -> None:
        """Append one compact structured usage/calibration/switch record to usage_history.jsonl."""
        if quota_metrics is not None:
            for key in (
                "local_units", "local_uncached_units", "local_cache_units", "local_requests",
                "weekly_budget_units", "checkpoint_requests", "checkpoint_units", "step_collisions", "ignored_requests",
                "my_used_pct", "status", "is_sprint", "quota_data_reliable",
            ):
                fields[key] = quota_metrics.get(key)
            fields.update(
                local_avail_pct=quota_metrics.get("local_available_pct"),
                weekly_rem_pct=quota_metrics.get("weekly_remaining_pct"),
                five_h_rem_pct=quota_metrics.get("five_h_remaining_pct"),
            )
            for digits, keys in (
                (4, ("local_units", "local_uncached_units", "local_cache_units", "checkpoint_units")),
                (3, ("my_used_pct", "weekly_rem_pct", "five_h_rem_pct")),
                (2, ("local_avail_pct",)),
            ):
                for key in keys:
                    value = fields[key]
                    if isinstance(value, (int, float)):
                        fields[key] = round(value, digits)
        now_ts = round(time.time(), 3)
        rec: dict[str, Any] = {
            "ts": now_ts,
            "iso": _utc_iso(now_ts),
            "event": event_type,
        }
        for k, v in fields.items():
            if v is not None:
                rec[k] = _sanitize_any(v)

        encoded = (json.dumps(rec, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8", errors="replace")
        with self._lock:
            try:
                self._rotate_if_needed(self.usage_log_path, USAGE_LOG_MAX_BYTES, USAGE_LOG_BACKUPS, len(encoded))
                with self.usage_log_path.open("ab") as f:
                    f.write(encoded)
            except OSError:
                pass

    def _read_rotated_text(self, base: Path, backups: int, max_chars: int = 0) -> str:
        chunks: list[str] = []
        with self._lock:
            for i in range(backups, 0, -1):
                p = Path(f"{base}.{i}")
                if p.exists():
                    try:
                        chunks.append(p.read_text(encoding="utf-8", errors="replace"))
                    except OSError:
                        pass
            if base.exists():
                try:
                    chunks.append(base.read_text(encoding="utf-8", errors="replace"))
                except OSError:
                    pass
        joined = "".join(chunks)
        if max_chars > 0 and len(joined) > max_chars:
            start = len(joined) - max_chars
            if joined[start - 1] != "\n":
                newline = joined.find("\n", start)
                start = newline + 1 if newline >= 0 else len(joined)
            joined = joined[start:]
        return sanitize_text(joined)

    def get_stats(self) -> dict[str, Any]:
        app_bytes = 0
        usage_bytes = 0
        usage_events = 0
        recent_errors: list[str] = []

        with self._lock:
            for i in range(APP_LOG_BACKUPS + 1):
                p = self.app_log_path if i == 0 else Path(f"{self.app_log_path}.{i}")
                if p.exists():
                    try:
                        app_bytes += p.stat().st_size
                    except OSError:
                        pass
            for i in range(USAGE_LOG_BACKUPS + 1):
                p = self.usage_log_path if i == 0 else Path(f"{self.usage_log_path}.{i}")
                if p.exists():
                    try:
                        usage_bytes += p.stat().st_size
                    except OSError:
                        pass

            if self.usage_log_path.exists():
                try:
                    with self.usage_log_path.open("r", encoding="utf-8", errors="replace") as f:
                        for line in f:
                            if line.strip():
                                usage_events += 1
                except OSError:
                    pass

            if self.app_log_path.exists():
                try:
                    lines = self.app_log_path.read_text(encoding="utf-8", errors="replace").splitlines()
                    errs = [sanitize_text(l) for l in lines if "[ERROR]" in l or "[WARN]" in l]
                    recent_errors = errs[-5:]
                except OSError:
                    pass

        return {
            "logs_dir": str(self.logs_dir),
            "app_log_kb": round(app_bytes / 1024.0, 1),
            "usage_log_kb": round(usage_bytes / 1024.0, 1),
            "total_kb": round((app_bytes + usage_bytes) / 1024.0, 1),
            "usage_events": usage_events,
            "recent_error_count": len(recent_errors),
            "recent_errors": recent_errors,
        }

    def build_summary_markdown(self, state: dict[str, Any], cfg: dict[str, Any]) -> str:
        """Build a concise, privacy-sanitized Markdown summary ready to paste into GitHub Issues."""
        safe_state = sanitize_state(state)
        stats = self.get_stats()
        active = safe_state.get("active_account") or {}
        pri = active.get("primary") or {}
        gate = safe_state.get("proxy_gate") or {}

        def fmt_pct(value: Any, digits: int = 1) -> str:
            return f"{value:.{digits}f}%" if isinstance(value, (int, float)) else "-"

        lines = [
            f"### {APP_NAME} 诊断摘要（已自动脱敏）",
            "",
            f"- **版本**：`v{APP_VERSION}`（{'EXE 单文件版' if IS_FROZEN else '源码版'}）",
            f"- **系统 / Python**：`{platform.system()} {platform.release()}` / `Python {sys.version.split()[0]}`",
            f"- **导出时间 (UTC)**：`{_utc_iso()}`",
            f"- **账号数 / 成员配置**：`{len(safe_state.get('accounts') or [])}` 个卡片，"
            f"`N={active.get('member_count', '-')}` 人，余量 `{active.get('reserve_buffer_pct', '-')}%`，"
            f"冲刺 `{active.get('sprint_hours', '-')}h`，动作 `{active.get('enforcement_mode', '-')}`",
            f"- **Gemini 固定周基准**：`{pri.get('weekly_budget_units', '-')} 单位`",
            f"- **状态**：`{pri.get('status', '-')}` | 冲刺 `{pri.get('is_sprint', False)}`"
            f" | 官方数据可靠 `{pri.get('quota_data_reliable', False)}`",
            f"  - 官方周剩：`{fmt_pct(pri.get('weekly_remaining_pct'))}` | 官方 5h 剩：`{fmt_pct(pri.get('five_h_remaining_pct'))}`（不限制）",
            f"  - 本人已用：`{fmt_pct(pri.get('my_used_pct'), 2)}` | 本人可用：`{fmt_pct(pri.get('local_available_pct'))}`",
            f"  - 本机统计：`{pri.get('local_units', 0):.4f}` 单位（非缓存 `{pri.get('local_uncached_units', 0):.4f}`"
            f" / 缓存 `{pri.get('local_cache_units', 0):.4f}`；`{pri.get('local_requests', 0)}` 次）",
            f"  - 检查点：`{pri.get('checkpoint_requests', 0)}` 次，`{pri.get('checkpoint_units', 0):.4f}` 单位"
            f" | 步骤冲突：`{pri.get('step_collisions', 0)}` | 已忽略：`{pri.get('ignored_requests', 0)}`",
            f"- **代理闸门**：监听={gate.get('running', False)}，断流={gate.get('blocked', False)}，已拦截 AI 请求=`{gate.get('blocked_count', 0)}`",
            f"- **本地日志占用**：`{stats['total_kb']} KB`（使用记录 `{stats['usage_events']}` 条）",
        ]

        last_err = (active.get("last_error") or "").strip()
        if last_err:
            lines.append(f"- **最近轮询错误**：`{last_err}`")

        # Include compact recent usage trajectory (up to last 8 poll records)
        recent_polls: list[dict[str, Any]] = []
        raw_usage = self._read_rotated_text(self.usage_log_path, USAGE_LOG_BACKUPS)
        for ln in raw_usage.splitlines()[-40:]:
            try:
                rec = json.loads(ln)
                if rec.get("event") in ("poll", "poll_error", "manual_cal", "reset_ledger", "rollover", "switch", "enforce"):
                    recent_polls.append(rec)
            except Exception:
                continue
        if recent_polls:
            lines.extend(["", "#### 最近关键记录（最多 8 条）", "```text"])
            for r in recent_polls[-8:]:
                ev = r.get("event", "")
                iso = r.get("iso", "")
                if ev == "poll":
                    units = r.get("local_units")
                    if units is None:
                        units = r.get("local_cost_usd") or 0
                    lines.append(
                        f"{iso} [poll] weekly={fmt_pct(r.get('weekly_rem_pct'))} 5h={fmt_pct(r.get('five_h_rem_pct'))} "
                        f"my={fmt_pct(r.get('my_used_pct'), 2)} avail={fmt_pct(r.get('local_avail_pct'))} "
                        f"units={units:.4f} budget={r.get('weekly_budget_units', '-')} "
                        f"checkpoint={r.get('checkpoint_requests', 0)} collisions={r.get('step_collisions', 0)} "
                        f"ignored={r.get('ignored_requests', 0)} status={r.get('status')} "
                        f"sprint={r.get('is_sprint')} reliable={r.get('quota_data_reliable')}"
                    )
                elif ev == "poll_error":
                    lines.append(f"{iso} [poll_error] err={r.get('error', '')}")
                else:
                    brief = {k: v for k, v in r.items() if k not in ("ts", "iso", "event")}
                    lines.append(f"{iso} [{ev}] {json.dumps(brief, ensure_ascii=False)}")
            lines.append("```")

        if stats["recent_errors"]:
            lines.extend(["", "#### 最近警告/报错日志", "```text"])
            lines.extend(stats["recent_errors"])
            lines.append("```")

        return "\n".join(lines) + "\n"

    def build_diagnostic_zip_bytes(self, state: dict[str, Any], cfg: dict[str, Any]) -> bytes:
        """Build an in-memory privacy-sanitized ZIP archive ready for GitHub Issue upload."""
        summary_md = self.build_summary_markdown(state, cfg)
        safe_cfg = sanitize_config(cfg)
        safe_state = sanitize_state(state)
        app_log_text = self._read_rotated_text(self.app_log_path, APP_LOG_BACKUPS, max_chars=250_000)
        usage_text = self._read_rotated_text(self.usage_log_path, USAGE_LOG_BACKUPS, max_chars=500_000)

        buf = io.BytesIO()
        with zipfile.ZipFile(buf, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
            zf.writestr("summary.md", summary_md.encode("utf-8"))
            zf.writestr(
                "config_sanitized.json",
                json.dumps(safe_cfg, ensure_ascii=False, indent=2).encode("utf-8"),
            )
            zf.writestr(
                "state_sanitized.json",
                json.dumps(safe_state, ensure_ascii=False, indent=2).encode("utf-8"),
            )
            zf.writestr("app.log", (app_log_text or "# (empty)\n").encode("utf-8"))
            zf.writestr("usage_history.jsonl", (usage_text or "").encode("utf-8"))
        return buf.getvalue()
