"""100% external quota alerting & gentle upstream-block interruption.

Only 2 modes:
  - remind:    Windows tray balloon + optional gentle alert sound (never blocks requests).
  - interrupt: Gently blocks external upstream packets via LocalProxyGate so the exhausted
               account cannot send new requests upstream, while keeping Antigravity open
               so the user can still read all existing outputs and code.
               NEVER closes Antigravity and NEVER modifies Antigravity files/hooks.
"""

from __future__ import annotations

import os
import threading
import time
from typing import Any, Callable

from .proxy_gate import LocalProxyGate


def _play_alert_beep(urgent: bool = False) -> None:
    if os.name != "nt":
        return
    try:
        import winsound

        winsound.MessageBeep(winsound.MB_ICONHAND if urgent else winsound.MB_ICONEXCLAMATION)
    except Exception:
        pass


class ExternalEnforcer:
    """Coordinates gentle upstream blocking (proxy gate) and external tray notifications."""

    def __init__(
        self,
        *,
        proxy_gate: LocalProxyGate | None = None,
        notify_balloon: Callable[[str, str, str], None] | None = None,
        on_open_dashboard: Callable[[], None] | None = None,
        sound_enabled_fn: Callable[[], bool] | None = None,
        diagnostics: Any = None,
    ) -> None:
        self.proxy_gate = proxy_gate
        self.notify_balloon = notify_balloon
        self.on_open_dashboard = on_open_dashboard
        self.sound_enabled_fn = sound_enabled_fn
        self.diagnostics = diagnostics

        self._lock = threading.Lock()
        self._last_alert_ts: dict[str, float] = {}
        self._last_gate_blocked: bool | None = None

    def _sound_enabled(self) -> bool:
        return bool(self.sound_enabled_fn()) if self.sound_enabled_fn else True

    def sync_gate_from_state(self, state: dict[str, Any]) -> None:
        """Keep LocalProxyGate strictly aligned with the currently active account's weekly quota."""
        if not self.proxy_gate:
            return
        acct = state.get("active_account") or {}
        primary = acct.get("primary") or {}
        mode = str(acct.get("enforcement_mode", "interrupt"))
        status = str(primary.get("status", "normal"))
        is_sprint = bool(primary.get("is_sprint", False))

        should_block = (
            bool(primary.get("quota_data_reliable", False))
            and acct.get("enabled", True)
            and mode == "interrupt"
            and (status == "account_exhausted" or (status == "exhausted" and not is_sprint))
        )
        exhausted_scope = "账号" if status == "account_exhausted" else "个人"
        reason = (
            f"账号「{acct.get('name', '')}」本周{exhausted_scope}配额已耗尽（{primary.get('group_name', '')}），已停止向上游发包"
            if should_block
            else ""
        )
        self.proxy_gate.set_blocked(should_block, reason=reason)
        if self._last_gate_blocked is not should_block:
            self._last_gate_blocked = should_block
            if self.diagnostics is not None:
                if should_block:
                    self.diagnostics.warning(
                        "enforcer",
                        "AI upstream proxy gate BLOCKED",
                        account_id=acct.get("id", ""),
                        group=primary.get("group_name", ""),
                        status=status,
                        mode=mode,
                    )
                else:
                    self.diagnostics.info(
                        "enforcer",
                        "AI upstream proxy gate OPEN",
                        account_id=acct.get("id", ""),
                        group=primary.get("group_name", ""),
                        status=status,
                        mode=mode,
                    )
                self.diagnostics.record_usage(
                    "enforce",
                    account_id=acct.get("id", ""),
                    group=primary.get("group_name", ""),
                    blocked=should_block,
                    status=status,
                    mode=mode,
                    is_sprint=is_sprint,
                )

    def handle_alert(self, acct: dict[str, Any], primary: dict[str, Any]) -> None:
        aid = acct["id"]
        gname = primary.get("group_name", "")
        status = primary.get("status", "normal")
        mode = str(acct.get("enforcement_mode", "interrupt"))
        now = time.time()

        cooldown = 240.0 if status in ("exhausted", "account_exhausted") else 900.0
        key = f"{aid}:{gname}:{status}"
        with self._lock:
            if now - self._last_alert_ts.get(key, 0.0) < cooldown:
                return
            self._last_alert_ts[key] = now

        acct_name = acct.get("name", "Antigravity")
        local_pct = float(primary.get("local_available_pct") or 0.0)
        weekly_raw = primary.get("weekly_remaining_pct")
        weekly_txt = f"{float(weekly_raw):.1f}%" if weekly_raw is not None else "--%"

        if status == "sprint":
            if self.diagnostics is not None:
                self.diagnostics.info("enforcer", "Sprint window alert", account_id=aid, group=gname, weekly_rem_pct=weekly_raw)
            self._emit_balloon(
                f"🚀 冲刺期已开启 · {acct_name}",
                f"{gname} 已进入周刷新前冲刺窗口，个人上限已解除，上游发包畅通（账号剩 {weekly_txt}）。",
                "info",
            )
            return

        if status == "warning":
            self._emit_balloon(
                f"⚠️ 额度预警 · {acct_name}",
                f"{gname} 本人周配额仅剩 {local_pct:.1f}%（账号周剩 {weekly_txt}）。",
                "warning",
            )
            if self._sound_enabled():
                _play_alert_beep(urgent=False)
            return

        if status in ("exhausted", "account_exhausted"):
            if self.diagnostics is not None:
                self.diagnostics.warning(
                    "enforcer",
                    "Quota exhausted alert",
                    account_id=aid,
                    group=gname,
                    status=status,
                    mode=mode,
                    local_avail_pct=local_pct,
                    weekly_rem_pct=weekly_raw,
                )
            if mode == "interrupt":
                title = f"🛡️ 已断流中断 · {acct_name}"
                msg = (
                    f"{gname} 本周个人额度已耗尽，已停止向上游发包（窗口保持打开，仍可查看已有输出）。"
                    f"距周刷新：{primary.get('weekly_reset_countdown', '')}。"
                )
            else:
                title = f"⛔ 周额度已耗尽 · {acct_name}"
                msg = (
                    f"{gname} 本周个人平分额度已用完（账号总剩 {weekly_txt}），请暂停使用或等待冲刺期/周刷新。"
                )
            self._emit_balloon(title, msg, "error")
            if self._sound_enabled():
                _play_alert_beep(urgent=True)

    def _emit_balloon(self, title: str, msg: str, level: str) -> None:
        if self.notify_balloon:
            try:
                self.notify_balloon(title, msg, level)
            except Exception:
                pass
