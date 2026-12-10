"""Antigravity Quota Guard — Single-Screen Desktop Host with Local Proxy Gate."""

from __future__ import annotations

import argparse
import ctypes
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request
import webbrowser
from datetime import datetime
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from core.config import APP_NAME, APP_VERSION, BUNDLE_DIR, DATA_DIR, IS_FROZEN, ROOT_DIR, ConfigStore, make_default_account
from core.diagnostics import DiagnosticLogger
from core.enforcer import ExternalEnforcer
from core.engine import QuotaEngine, set_active_account
from core.launcher import create_combined_desktop_shortcut, launch_antigravity_official
from core.proxy_gate import LocalProxyGate
from core.quota_provider import resolve_proxy_url
from ui.tray import NativeTrayIcon

INDEX_HTML = BUNDLE_DIR / "ui" / "web" / "index.html"
DASHBOARD_TITLE_PREFIX = "Antigravity 额度管家"
GLOBAL_RUNTIME_LOCK = Path.home() / ".antigravity_quota_guard_runtime.json"
_SINGLE_INSTANCE_MUTEX_NAME = "Local\\AntigravityQuotaGuard_SingleInstance_v1"
_DASHBOARD_EDGE_PROFILE = DATA_DIR / "edge_app_profile"
_dashboard_edge_process: subprocess.Popen | None = None


def _is_dashboard_edge_process(pid: int) -> bool:
    if os.name != "nt":
        return False
    try:
        import psutil
    except ImportError:
        proc = _dashboard_edge_process
        return (proc is not None and proc.pid == pid and proc.poll() is None
                and Path(proc.args[0]).name.lower() == "msedge.exe")
    try:
        proc = psutil.Process(pid)
        profile_arg = os.path.normcase(f"--user-data-dir={_DASHBOARD_EDGE_PROFILE}")
        return proc.name().lower() == "msedge.exe" and any(
            os.path.normcase(arg) == profile_arg for arg in proc.cmdline()
        )
    except (psutil.Error, OSError):
        return False


def _find_dashboard_hwnds() -> list[int]:
    """Find only Edge app windows whose dashboard process can be verified."""
    if os.name != "nt":
        return []
    try:
        import ctypes.wintypes as wt

        user32 = ctypes.windll.user32
        user32.GetWindowThreadProcessId.argtypes = [wt.HWND, ctypes.POINTER(wt.DWORD)]
        user32.GetWindowThreadProcessId.restype = wt.DWORD
        enum_proc = ctypes.WINFUNCTYPE(wt.BOOL, wt.HWND, wt.LPARAM)
        user32.EnumWindows.argtypes = [enum_proc, wt.LPARAM]
        for func in (user32.IsWindowVisible, user32.IsIconic):
            func.argtypes = [wt.HWND]
        for func in (user32.GetClassNameW, user32.GetWindowTextW):
            func.argtypes = [wt.HWND, wt.LPWSTR, ctypes.c_int]
        found: list[int] = []

        def _cb(hwnd: int, _lparam: int) -> bool:
            try:
                if not user32.IsWindowVisible(hwnd) and not user32.IsIconic(hwnd):
                    return True
                cls = ctypes.create_unicode_buffer(128)
                user32.GetClassNameW(hwnd, cls, 128)
                if cls.value != "Chrome_WidgetWin_1":
                    return True
                txt = ctypes.create_unicode_buffer(256)
                user32.GetWindowTextW(hwnd, txt, 256)
                pid = wt.DWORD()
                if (txt.value == DASHBOARD_TITLE_PREFIX
                        and user32.GetWindowThreadProcessId(hwnd, ctypes.byref(pid))
                        and _is_dashboard_edge_process(pid.value)):
                    found.append(int(hwnd))
            except Exception:
                pass
            return True

        user32.EnumWindows(enum_proc(_cb), 0)
        return found
    except Exception:
        return []


def focus_existing_dashboard_window() -> bool:
    """Bring an already-open Quota Guard dashboard window to the foreground instead of opening a 2nd window."""
    hwnds = _find_dashboard_hwnds()
    if not hwnds or os.name != "nt":
        return False
    try:
        user32 = ctypes.windll.user32
        hwnd = hwnds[0]
        if user32.IsIconic(hwnd):
            user32.ShowWindow(hwnd, 9)  # SW_RESTORE
        else:
            user32.ShowWindow(hwnd, 5)  # SW_SHOW
        user32.SetForegroundWindow(hwnd)
        return True
    except Exception:
        return False


def close_dashboard_windows() -> None:
    """Gracefully close ONLY our own dashboard app windows when exiting Quota Guard."""
    if os.name != "nt":
        return
    try:
        import ctypes.wintypes as wt

        user32 = ctypes.windll.user32
        user32.PostMessageW.argtypes = [wt.HWND, wt.UINT, wt.WPARAM, wt.LPARAM]
        user32.PostMessageW.restype = wt.BOOL
        WM_CLOSE = 0x0010
        for hwnd in _find_dashboard_hwnds():
            user32.PostMessageW(hwnd, WM_CLOSE, 0, 0)
    except Exception:
        pass


def _clear_stale_edge_sessions(profile_dir: Path) -> None:
    """Remove Edge session-restore files inside our isolated profile so Edge never restores a 2nd ghost window."""
    sessions_dir = profile_dir / "Default" / "Sessions"
    if not sessions_dir.exists():
        return
    try:
        for f in sessions_dir.iterdir():
            if f.is_file():
                try:
                    f.unlink()
                except OSError:
                    pass
    except OSError:
        pass


def _acquire_single_instance_mutex() -> tuple[int | None, bool]:
    """Return (mutex_handle, already_exists) using a Windows Named Mutex across VBS & EXE."""
    if os.name != "nt":
        return None, False
    import ctypes.wintypes as wt

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.CreateMutexW.argtypes = [wt.LPVOID, wt.BOOL, wt.LPCWSTR]
    kernel32.CreateMutexW.restype = wt.HANDLE
    ctypes.set_last_error(0)
    handle = kernel32.CreateMutexW(None, False, _SINGLE_INSTANCE_MUTEX_NAME)
    err = ctypes.get_last_error()
    if not handle:
        raise ctypes.WinError(err)
    return int(handle), err == 183


def _release_single_instance_mutex(handle: int | None) -> None:
    if handle and os.name == "nt":
        import ctypes.wintypes as wt

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.CloseHandle.argtypes = [wt.HANDLE]
        kernel32.CloseHandle.restype = wt.BOOL
        kernel32.CloseHandle(handle)


def _write_global_runtime_lock(port: int, pid: int) -> None:
    try:
        tmp = GLOBAL_RUNTIME_LOCK.with_suffix(".tmp")
        tmp.write_text(json.dumps({"port": port, "pid": pid, "ts": time.time()}), encoding="utf-8")
        os.replace(tmp, GLOBAL_RUNTIME_LOCK)
    except OSError:
        pass


def _read_global_runtime_lock() -> dict[str, Any] | None:
    if not GLOBAL_RUNTIME_LOCK.exists():
        return None
    try:
        data = json.loads(GLOBAL_RUNTIME_LOCK.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else None
    except Exception:
        return None


def _clear_global_runtime_lock(pid: int) -> None:
    info = _read_global_runtime_lock()
    if info and info.get("pid") == pid:
        try:
            GLOBAL_RUNTIME_LOCK.unlink(missing_ok=True)
        except OSError:
            pass


def find_edge_executable() -> str | None:
    if os.name != "nt":
        return None
    for c in (
        r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
        r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
        os.path.expandvars(r"%LOCALAPPDATA%\Microsoft\Edge\Application\msedge.exe"),
    ):
        if Path(c).exists():
            return c
    return shutil.which("msedge")


def open_dashboard_window(url: str, width: int = 980, height: int = 670) -> None:
    global _dashboard_edge_process
    # Never spawn a duplicate window if our dashboard is already open
    if focus_existing_dashboard_window():
        return
    edge = find_edge_executable()
    if edge:
        profile_dir = _DASHBOARD_EDGE_PROFILE
        profile_dir.mkdir(parents=True, exist_ok=True)
        _clear_stale_edge_sessions(profile_dir)
        try:
            _dashboard_edge_process = subprocess.Popen(
                [
                    edge,
                    f"--app={url}",
                    f"--user-data-dir={profile_dir}",
                    f"--window-size={width},{height}",
                    "--disable-extensions",
                    "--no-first-run",
                    "--no-default-browser-check",
                    "--disable-session-crashed-bubble",
                    "--hide-crash-restore-bubble",
                ],
                stdin=subprocess.DEVNULL,
                close_fds=True,
                creationflags=subprocess.DETACHED_PROCESS | subprocess.CREATE_NEW_PROCESS_GROUP
                if os.name == "nt"
                else 0,
            )
            return
        except Exception:
            pass
    webbrowser.open(url)


def try_wake_existing_instance(
    store: ConfigStore | None,
    open_ui: bool = True,
    launch_agy: bool | None = False,
    fallback_ports: tuple[int, ...] = (),
) -> bool:
    ports: list[int] = []
    for lock in (_read_global_runtime_lock(), store.read_runtime_lock() if store is not None else None):
        if lock and lock.get("port"):
            p = int(lock["port"])
            if p not in ports:
                ports.append(p)
    for p in fallback_ports:
        if p not in ports:
            ports.append(p)

    for port in ports:
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/api/wakeup",
            data=json.dumps({"open_ui": open_ui, "launch_agy": launch_agy}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=1.5) as resp:
                if resp.status == 200:
                    return True
        except Exception:
            continue
    return False


def pick_available_port(preferred_port: int) -> int:
    for port in [preferred_port, *range(preferred_port + 1, preferred_port + 20), 0]:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            try:
                s.bind(("127.0.0.1", port))
                return int(s.getsockname()[1])
            except OSError:
                continue
    return preferred_port


def _validate_account_limits(body: dict[str, Any]) -> None:
    for key, minimum, maximum in (("member_count", 1, 6), ("reserve_buffer_pct", 0, 50), ("sprint_hours", 0, 168)):
        if key not in body:
            continue
        value = body[key]
        if (type(value) not in (int, float) or not minimum <= value <= maximum
                or (key == "member_count" and value != int(value))):
            raise ValueError(f"{key} must be between {minimum} and {maximum}")


class QuotaGuardApp:
    def __init__(
        self,
        *,
        headless: bool = False,
        no_tray: bool = False,
        port_override: int | None = None,
        gate_port_override: int | None = None,
        store: ConfigStore | None = None,
    ) -> None:
        self.store = store if store is not None else ConfigStore()
        self.diagnostics = DiagnosticLogger(self.store.data_dir / "logs")
        self.headless = headless
        cfg = self.store.get_config()
        ui_cfg = cfg.get("ui") or {}
        self.port = pick_available_port(port_override or int(ui_cfg.get("port", 18765)))
        self.url = f"http://127.0.0.1:{self.port}"
        self._server: ThreadingHTTPServer | None = None
        self._launched_via_gate = False

        # Local outbound proxy gate (enables gentle upstream cutoff without closing Antigravity)
        gate_pref = gate_port_override or int(ui_cfg.get("proxy_gate_port", 18766))
        self.proxy_gate = LocalProxyGate(
            upstream_resolver=self._resolve_upstream_proxy,
            preferred_port=gate_pref,
        )

        self.tray: NativeTrayIcon | None = None
        if not no_tray and os.name == "nt":
            self.tray = NativeTrayIcon(
                DATA_DIR / "icons",
                on_open=self.open_ui,
                on_refresh=lambda: self.engine.trigger_refresh(),
                on_launch_agy=self.launch_antigravity,
                on_toggle_session=self.open_ui,
                on_exit=self.request_shutdown,
            )

        self.enforcer = ExternalEnforcer(
            proxy_gate=self.proxy_gate,
            notify_balloon=self._tray_balloon,
            on_open_dashboard=self.open_ui,
            sound_enabled_fn=lambda: bool((self.store.get_config().get("ui") or {}).get("sound_alert", True)),
            diagnostics=self.diagnostics,
        )

        self.engine = QuotaEngine(
            self.store,
            on_state_change=self._on_state_change,
            on_alert=self.enforcer.handle_alert,
            diagnostics=self.diagnostics,
        )

    def _resolve_upstream_proxy(self) -> str | None:
        cfg = self.store.get_config()
        return resolve_proxy_url(cfg.get("proxy", {}), cfg.get("launcher", {}))

    def _tray_balloon(self, title: str, msg: str, level: str) -> None:
        if self.tray:
            self.tray.show_balloon(title, msg, level)

    def _on_state_change(self, state: dict[str, Any]) -> None:
        self.enforcer.sync_gate_from_state(state)
        self._sync_tray(state)

    def _sync_tray(self, state: dict[str, Any]) -> None:
        if not self.tray:
            return
        active = state.get("active_account") or {}
        primary = active.get("primary") or {}
        if not primary:
            self.tray.update("idle", "Antigravity 额度管家 | 等待同步...")
            return
        status = primary.get("status", "normal")
        local_pct = primary.get("local_available_pct", 0.0)
        weekly_pct = primary.get("weekly_remaining_pct", 0.0)
        gate_tag = " [已断流]" if self.proxy_gate.is_blocked() else ""
        tag = "🚀冲刺" if primary.get("is_sprint") else "本人可用"
        self.tray.update(
            status,
            f"Antigravity 额度管家 | {tag}: {local_pct:.1f}% | 周剩: {weekly_pct:.1f}%{gate_tag}",
        )

    def get_enriched_state(self) -> dict[str, Any]:
        st = self.engine.get_dashboard_state()
        gate_st = self.proxy_gate.status()
        gate_st["antigravity_attached"] = (
            self._launched_via_gate or gate_st["active_tunnels"] > 0 or gate_st.get("seen_traffic", False)
        )
        st["proxy_gate"] = gate_st
        return st

    def open_ui(self) -> None:
        if self.headless:
            return
        ui_cfg = self.store.get_config().get("ui") or {}
        open_dashboard_window(
            self.url,
            width=int(ui_cfg.get("window_width", 980)),
            height=int(ui_cfg.get("window_height", 670)),
        )

    def launch_antigravity(
        self,
        target_override: str | None = None,
        skip_if_running: bool = False,
    ) -> dict[str, Any]:
        res = launch_antigravity_official(
            self.store.get_config(),
            target_override=target_override,
            proxy_gate_url=self.proxy_gate.url,
            skip_if_running=skip_if_running,
        )
        if res.get("routed_via_gate"):
            self._launched_via_gate = True
        return res

    def request_shutdown(self) -> None:
        if self._server:
            threading.Thread(target=self._server.shutdown, daemon=True).start()

    def _make_handler_class(self):
        app = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                return

            def _validate_host(self) -> bool:
                hosts = self.headers.get_all("Host", [])
                if len(hosts) == 1:
                    host, sep, port = hosts[0].lower().partition(":")
                    if host in ("localhost", "127.0.0.1") and (
                        not sep or (1 <= len(port) <= 5 and port.isascii() and port.isdigit() and 0 < int(port) <= 65535)
                    ):
                        return True
                self._send_json({"error": "Invalid Host"}, status=400)
                return False

            def _send_json(self, data: Any, status: int = 200) -> None:
                body = json.dumps(data, ensure_ascii=False).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def _send_html(self, path: Path) -> None:
                if not path.exists():
                    self.send_error(HTTPStatus.NOT_FOUND, "UI missing")
                    return
                body = path.read_bytes()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def _read_json(self) -> dict[str, Any]:
                length = int(self.headers.get("Content-Length", "0") or "0")
                if length <= 0:
                    return {}
                raw = self.rfile.read(min(length, 512 * 1024))
                data = json.loads(raw.decode("utf-8"))
                return data if isinstance(data, dict) else {}

            def do_GET(self) -> None:
                if not self._validate_host():
                    return
                path = urllib.parse.urlparse(self.path).path
                try:
                    if path in ("/", "/index.html"):
                        self._send_html(INDEX_HTML)
                    elif path == "/api/health":
                        self._send_json(
                            {
                                "ok": True,
                                "app": APP_NAME,
                                "version": APP_VERSION,
                                "pid": os.getpid(),
                                "proxy_gate": app.proxy_gate.status(),
                            }
                        )
                    elif path == "/api/state":
                        self._send_json(app.get_enriched_state())
                    elif path == "/api/diagnostics/info":
                        self._send_json(app.diagnostics.get_stats())
                    elif path == "/api/diagnostics/summary":
                        summary = app.diagnostics.build_summary_markdown(
                            app.get_enriched_state(),
                            app.store.get_config(),
                        )
                        self._send_json({"ok": True, "summary": summary, "stats": app.diagnostics.get_stats()})
                    elif path == "/api/diagnostics/export":
                        payload = app.diagnostics.build_diagnostic_zip_bytes(
                            app.get_enriched_state(),
                            app.store.get_config(),
                        )
                        stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
                        fname = f"aqg-diagnostics-{stamp}.zip"
                        self.send_response(200)
                        self.send_header("Content-Type", "application/zip")
                        self.send_header("Content-Disposition", f'attachment; filename="{fname}"')
                        self.send_header("Cache-Control", "no-store")
                        self.send_header("Content-Length", str(len(payload)))
                        self.end_headers()
                        self.wfile.write(payload)
                    else:
                        self._send_json({"error": "Not found"}, status=404)
                except Exception as exc:
                    app.diagnostics.error("http", f"GET {path} failed", exc=exc)
                    self._send_json({"error": str(exc)}, status=500)

            def do_POST(self) -> None:
                if not self._validate_host():
                    return
                path = urllib.parse.urlparse(self.path).path
                try:
                    body = self._read_json()

                    if path == "/api/wakeup":
                        launch_agy = body.get("launch_agy", False)
                        if launch_agy is None:
                            launch_agy = (app.store.get_config().get("launcher") or {}).get("auto_launch_antigravity", True)
                        if launch_agy:
                            threading.Thread(
                                target=lambda: app.launch_antigravity(skip_if_running=True),
                                daemon=True,
                            ).start()
                        if body.get("open_ui", True):
                            threading.Thread(target=app.open_ui, daemon=True).start()
                        self._send_json({"ok": True})
                        return

                    if path == "/api/refresh":
                        app.engine.trigger_refresh(account_id=body.get("account_id"))
                        self._send_json(app.get_enriched_state())
                        return

                    if path == "/api/accounts":
                        try:
                            _validate_account_limits(body)
                        except ValueError as exc:
                            self._send_json({"error": str(exc)}, status=400)
                            return
                        new_acct = make_default_account(
                            name=str(body.get("name") or "新共享账号"),
                            provider_type=str(body.get("provider_type") or "agy_default"),
                            color=str(body.get("color") or "#0ea5e9"),
                        )
                        for key in ("member_count", "reserve_buffer_pct", "sprint_hours", "enforcement_mode"):
                            if key in body:
                                new_acct[key] = body[key]
                        if new_acct["enforcement_mode"] not in ("remind", "interrupt"):
                            new_acct["enforcement_mode"] = "interrupt"
                        if isinstance(body.get("provider_config"), dict):
                            new_acct["provider_config"].update(body["provider_config"])

                        def _add(cfg: dict[str, Any]) -> None:
                            cfg.setdefault("accounts", []).append(new_acct)
                            if body.get("activate", False):
                                set_active_account(cfg, new_acct["id"], time.time())

                        app.store.update_config(_add)
                        app.engine.recompute_and_notify()
                        self._send_json(
                            {"ok": True, "account_id": new_acct["id"], "state": app.get_enriched_state()},
                            status=201,
                        )
                        return

                    parts = [p for p in path.split("/") if p]
                    if len(parts) == 4 and parts[0] == "api" and parts[1] == "accounts":
                        aid, action = parts[2], parts[3]
                        if action == "activate":
                            app.engine.switch_active_account(aid)
                            self._send_json(app.get_enriched_state())
                            return
                        if action == "calibrate":
                            gname = str(body.get("group_name") or "Gemini Models")
                            app.engine.calibrate_usage(aid, gname, float(body.get("my_used_pct", 0.0)))
                            self._send_json(app.get_enriched_state())
                            return
                        if action == "reset-ledger":
                            app.engine.reset_local_ledger(aid, body.get("group_name"))
                            self._send_json(app.get_enriched_state())
                            return

                    if path == "/api/launch-antigravity":
                        res = app.launch_antigravity(
                            target_override=body.get("target"),
                            skip_if_running=bool(body.get("skip_if_running", False)),
                        )
                        self._send_json(res)
                        return

                    if path == "/api/create-shortcut":
                        name = str(body.get("shortcut_name") or "Antigravity (含额度管家).lnk")
                        self._send_json(create_combined_desktop_shortcut(shortcut_name=name))
                        return

                    if path == "/api/test-alert":
                        st = app.get_enriched_state()
                        acct = st.get("active_account") or {}
                        primary = acct.get("primary") or {}
                        mode = acct.get("enforcement_mode", "interrupt")
                        msg = (
                            f"当前本地可用 {primary.get('local_available_pct', 0):.1f}%（提醒模式正常）。"
                            if mode == "remind"
                            else f"当前本地可用 {primary.get('local_available_pct', 0):.1f}%；耗尽时将通过本地代理闸门温和停止发包，窗口保持可看输出。"
                        )
                        app._tray_balloon(f"🔔 提醒测试 · {acct.get('name', 'Antigravity')}", msg, "info")
                        self._send_json({"ok": True})
                        return

                    if path == "/api/diagnostics/open-logs":
                        log_dir = app.diagnostics.logs_dir
                        log_dir.mkdir(parents=True, exist_ok=True)
                        if os.name == "nt":
                            os.startfile(str(log_dir))  # type: ignore[attr-defined]
                        self._send_json({"ok": True, "logs_dir": str(log_dir)})
                        return

                    if path == "/api/shutdown":
                        self._send_json({"ok": True})
                        threading.Timer(0.2, app.request_shutdown).start()
                        return

                    self._send_json({"error": "Not found"}, status=404)
                except Exception as exc:
                    app.diagnostics.error("http", f"POST {path} failed", exc=exc)
                    self._send_json({"error": str(exc)}, status=500)

            def do_PUT(self) -> None:
                if not self._validate_host():
                    return
                path = urllib.parse.urlparse(self.path).path
                try:
                    body = self._read_json()

                    if path == "/api/settings":
                        def _upd_global(cfg: dict[str, Any]) -> None:
                            for sec in ("ui", "proxy", "launcher"):
                                if isinstance(body.get(sec), dict):
                                    cfg.setdefault(sec, {}).update(body[sec])
                        app.store.update_config(_upd_global)
                        app.engine.recompute_and_notify()
                        self._send_json(app.get_enriched_state())
                        return

                    parts = [p for p in path.split("/") if p]
                    if len(parts) == 3 and parts[0] == "api" and parts[1] == "accounts":
                        aid = parts[2]
                        try:
                            _validate_account_limits(body)
                        except ValueError as exc:
                            self._send_json({"error": str(exc)}, status=400)
                            return
                        editable = {
                            "name", "color", "enabled", "provider_type",
                            "member_count", "reserve_buffer_pct", "sprint_hours",
                            "warn_threshold_pct", "capacity_mode", "weekly_capacity_usd",
                            "primary_group", "enforcement_mode",
                        }
                        def _upd_acct(cfg: dict[str, Any]) -> None:
                            for a in cfg.get("accounts") or []:
                                if a["id"] == aid:
                                    for k, v in body.items():
                                        if k in editable:
                                            if k == "enforcement_mode" and v not in ("remind", "interrupt"):
                                                v = "interrupt"
                                            if k == "capacity_mode" and v not in ("auto", "manual"):
                                                v = "auto"
                                            a[k] = v
                                    # When user explicitly edits weekly_capacity_usd, align auto_capacity_usd too
                                    if "weekly_capacity_usd" in body:
                                        new_cap = max(10.0, float(body["weekly_capacity_usd"]))
                                        for led in (a.get("ledgers") or {}).values():
                                            if isinstance(led, dict):
                                                led["auto_capacity_usd"] = round(new_cap, 1)
                                    if isinstance(body.get("provider_config"), dict):
                                        a.setdefault("provider_config", {}).update(body["provider_config"])
                                    break
                        app.store.update_config(_upd_acct)
                        app.engine.recompute_and_notify()
                        self._send_json(app.get_enriched_state())
                        return

                    self._send_json({"error": "Not found"}, status=404)
                except Exception as exc:
                    self._send_json({"error": str(exc)}, status=500)

            def do_DELETE(self) -> None:
                if not self._validate_host():
                    return
                parts = [p for p in urllib.parse.urlparse(self.path).path.split("/") if p]
                try:
                    if len(parts) == 3 and parts[0] == "api" and parts[1] == "accounts":
                        aid = parts[2]
                        def _del(cfg: dict[str, Any]) -> None:
                            accts = cfg.get("accounts") or []
                            if len(accts) <= 1:
                                raise ValueError("至少需要保留 1 个监控账号")
                            remaining = [a for a in accts if a["id"] != aid]
                            if cfg.get("active_account_id") == aid:
                                set_active_account(cfg, remaining[0]["id"], time.time())
                            cfg["accounts"] = remaining
                        app.store.update_config(_del)
                        app.engine.recompute_and_notify()
                        self._send_json(app.get_enriched_state())
                        return
                    self._send_json({"error": "Not found"}, status=404)
                except Exception as exc:
                    self._send_json({"error": str(exc)}, status=400)

        return Handler

    def run(self, *, open_ui_on_start: bool = True, launch_agy_on_start: bool = False) -> None:
        self._server = ThreadingHTTPServer(("127.0.0.1", self.port), self._make_handler_class())
        self._server.daemon_threads = True
        self.port = self._server.server_port
        self.url = f"http://127.0.0.1:{self.port}"
        try:
            self.proxy_gate.start()
            self.diagnostics.info(
                "app",
                "Quota Guard started",
                version=APP_VERSION,
                frozen=IS_FROZEN,
                headless=self.headless,
                port=self.port,
                proxy_gate_port=self.proxy_gate.port,
            )
            self.diagnostics.record_usage("startup", version=APP_VERSION, frozen=IS_FROZEN)
            self.store.write_runtime_lock(self.port, os.getpid())
            if not self.headless:
                _write_global_runtime_lock(self.port, os.getpid())

            if self.tray:
                self.tray.start()
            self.engine.start()
            # Immediately align gate state with cached quota before launching Antigravity
            self.enforcer.sync_gate_from_state(self.engine.get_dashboard_state())

            if launch_agy_on_start:
                # skip_if_running=True ensures we never disrupt an already open Antigravity session
                threading.Thread(
                    target=lambda: self.launch_antigravity(skip_if_running=True),
                    daemon=True,
                ).start()
            if open_ui_on_start and not self.headless:
                threading.Timer(0.35, self.open_ui).start()

            try:
                signal.signal(signal.SIGINT, lambda *_: self.request_shutdown())
                signal.signal(signal.SIGTERM, lambda *_: self.request_shutdown())
            except Exception:
                pass
            self._server.serve_forever(poll_interval=0.5)
        finally:
            self.diagnostics.info("app", "Quota Guard stopping")
            self.engine.stop()
            self.proxy_gate.stop()
            if self.tray:
                self.tray.stop()
            if not self.headless:
                close_dashboard_windows()
                _clear_global_runtime_lock(os.getpid())
            self.store.clear_runtime_lock(os.getpid())
            try:
                self._server.server_close()
            except Exception:
                pass


def main() -> int:
    parser = argparse.ArgumentParser(description="Antigravity 家庭组额度管家")
    parser.add_argument("--no-ui", action="store_true", help="静默启动到系统托盘")
    parser.add_argument("--no-tray", action="store_true", help="禁用系统托盘图标")
    parser.add_argument("--headless", action="store_true", help="无头服务模式")
    parser.add_argument("--port", type=int, default=None, help="指定本地 HTTP 端口")
    parser.add_argument("--with-antigravity", action="store_true", help="同时按官方路径启动 Antigravity")
    parser.add_argument("--no-launch-antigravity", action="store_true", help="本次启动不顺带拉起 Antigravity")
    args = parser.parse_args()

    mutex_handle, already_exists = _acquire_single_instance_mutex()
    try:
        if already_exists:
            if not args.headless:
                launch_override = False if args.no_launch_antigravity else True if args.with_antigravity else None
                for _ in range(8):
                    if try_wake_existing_instance(
                        None, open_ui=not args.no_ui, launch_agy=launch_override, fallback_ports=(18765,)
                    ):
                        break
                    time.sleep(0.35)
            return 0
        store = ConfigStore()
        cfg = store.get_config()
        auto_launch = bool((cfg.get("launcher") or {}).get("auto_launch_antigravity", True))
        want_launch_agy = not args.headless and not args.no_launch_antigravity and (args.with_antigravity or auto_launch)
        if not args.headless and try_wake_existing_instance(store, open_ui=not args.no_ui, launch_agy=want_launch_agy):
            return 0
        app = QuotaGuardApp(
            headless=args.headless,
            no_tray=args.no_tray or args.headless,
            port_override=args.port,
            store=store,
        )
        start_minimized = bool((cfg.get("ui") or {}).get("start_minimized", False))
        app.run(
            open_ui_on_start=(not args.no_ui) and (not args.headless) and (not start_minimized),
            launch_agy_on_start=want_launch_agy,
        )
    finally:
        _release_single_instance_mutex(mutex_handle)
    return 0


if __name__ == "__main__":
    sys.exit(main())
