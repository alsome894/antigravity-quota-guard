"""Non-invasive official Antigravity launcher and desktop shortcut generator.

Calls Antigravity's official executable path without modifying any Antigravity files
or updater paths. Optionally routes Antigravity through our local passthrough proxy
gate so gentle upstream-block interruption works without closing Antigravity.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path
from typing import Any

from .activity import list_running_antigravity_processes
from .config import IS_FROZEN, ROOT_DIR
from .quota_provider import resolve_proxy_url

CREATE_NO_WINDOW = 0x08000000 if os.name == "nt" else 0


def _hidden_startupinfo():
    if os.name != "nt":
        return None
    si = subprocess.STARTUPINFO()
    si.dwFlags |= subprocess.STARTF_USESHOWWINDOW
    si.wShowWindow = 0  # SW_HIDE
    return si


def launch_antigravity_official(
    cfg: dict[str, Any],
    *,
    target_override: str | None = None,
    proxy_gate_url: str | None = None,
    skip_if_running: bool = False,
) -> dict[str, Any]:
    """Launch Antigravity Desktop and/or IDE via official executable paths."""
    launcher_cfg = cfg.get("launcher") or {}
    proxy_cfg = cfg.get("proxy") or {}
    target = target_override or launcher_cfg.get("launch_target", "desktop")

    if skip_if_running:
        running = [
            p["name"]
            for p in list_running_antigravity_processes()
            if p["name"].lower() in ("antigravity.exe", "antigravity ide.exe")
        ]
        if running:
            return {
                "ok": True,
                "already_running": True,
                "launched": [],
                "running": sorted(set(running)),
                "routed_via_gate": False,
            }

    targets: list[tuple[str, str]] = []
    if target in ("desktop", "both"):
        exe = str(launcher_cfg.get("antigravity_exe", "")).strip()
        if exe:
            targets.append(("Antigravity", exe))
    if target in ("ide", "both"):
        ide_exe = str(launcher_cfg.get("antigravity_ide_exe", "")).strip()
        if ide_exe:
            targets.append(("Antigravity IDE", ide_exe))

    if not targets:
        return {"ok": False, "error": "未配置 Antigravity 官方可执行文件路径"}

    use_gate = bool(launcher_cfg.get("use_proxy_gate", True)) and bool(proxy_gate_url)
    pass_proxy = bool(launcher_cfg.get("pass_proxy_to_antigravity", True))
    upstream_proxy = resolve_proxy_url(proxy_cfg, launcher_cfg) if pass_proxy else None
    effective_proxy = proxy_gate_url if use_gate else upstream_proxy

    env = os.environ.copy()
    if effective_proxy:
        env["HTTP_PROXY"] = effective_proxy
        env["HTTPS_PROXY"] = effective_proxy
        env["NO_PROXY"] = "localhost,127.0.0.1,::1"

    launched: list[str] = []
    errors: list[str] = []
    for label, exe_path in targets:
        p = Path(exe_path)
        if not p.exists():
            errors.append(f"{label} 未找到: {exe_path}")
            continue
        cmd = [str(p)]
        if effective_proxy:
            cmd.append(f"--proxy-server={effective_proxy}")
        try:
            subprocess.Popen(
                cmd,
                cwd=str(p.parent),
                env=env,
                close_fds=True,
                stdin=subprocess.DEVNULL,
                creationflags=subprocess.DETACHED_PROCESS | subprocess.CREATE_NEW_PROCESS_GROUP
                if os.name == "nt"
                else 0,
            )
            launched.append(label)
        except Exception as exc:
            errors.append(f"{label} 启动失败: {exc}")

    return {
        "ok": len(launched) > 0,
        "already_running": False,
        "launched": launched,
        "proxy_used": effective_proxy,
        "routed_via_gate": use_gate and len(launched) > 0,
        "errors": errors,
    }


def create_combined_desktop_shortcut(
    *,
    shortcut_name: str = "Antigravity (含额度管家).lnk",
    icon_source: str = "",
) -> dict[str, Any]:
    """Create a NEW desktop shortcut pointing to our zero-flash VBS launcher."""
    if os.name != "nt":
        return {"ok": False, "error": "仅支持在 Windows 上创建 .lnk 快捷方式"}

    if IS_FROZEN:
        target_path = str(Path(sys.executable).resolve())
        target_args = ""
    else:
        vbs_launcher = ROOT_DIR / "启动额度管家.vbs"
        if not vbs_launcher.exists():
            vbs_launcher = ROOT_DIR / "scripts" / "start_monitor.vbs"
        if not vbs_launcher.exists():
            return {"ok": False, "error": f"未找到启动脚本: {vbs_launcher}"}
        target_path = "wscript.exe"
        target_args = f'"{vbs_launcher}"'

    desktop = Path.home() / "Desktop"
    shortcut_path = desktop / shortcut_name
    icon_loc = icon_source
    if not icon_loc:
        default_exe = Path(os.environ.get("LOCALAPPDATA", "")) / "Programs" / "antigravity" / "Antigravity.exe"
        if default_exe.exists():
            icon_loc = f"{default_exe},0"

    ps_script = (
        "$sh = New-Object -ComObject WScript.Shell; "
        f"$s = $sh.CreateShortcut('{str(shortcut_path).replace(chr(39), chr(39)*2)}'); "
        f"$s.TargetPath = '{target_path.replace(chr(39), chr(39)*2)}'; "
        + (f"$s.Arguments = '{target_args.replace(chr(39), chr(39)*2)}'; " if target_args else "")
        + f"$s.WorkingDirectory = '{str(ROOT_DIR).replace(chr(39), chr(39)*2)}'; "
        "$s.Description = '一键启动 Antigravity 与家庭组额度管家（无黑框、不破坏官方更新）'; "
        + (f"$s.IconLocation = '{icon_loc.replace(chr(39), chr(39)*2)}'; " if icon_loc else "")
        + "$s.Save()"
    )
    proc = subprocess.run(
        ["powershell", "-NoProfile", "-NonInteractive", "-WindowStyle", "Hidden", "-Command", ps_script],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        creationflags=CREATE_NO_WINDOW,
        startupinfo=_hidden_startupinfo(),
    )
    if proc.returncode != 0:
        return {"ok": False, "error": (proc.stderr or proc.stdout).strip()}
    return {"ok": True, "shortcut_path": str(shortcut_path)}
