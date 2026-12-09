"""External read-only local Antigravity activity detector.

Does NOT modify Antigravity or read any private conversation contents.
Tracks real changes in local conversation file sizes/mtimes (ignoring read-only .db-shm
locks and pre-startup history) so idle Antigravity windows never falsely charge my_used.
"""

from __future__ import annotations

import os
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path

try:
    import psutil  # type: ignore
except ImportError:
    psutil = None

CREATE_NO_WINDOW = 0x08000000 if os.name == "nt" else 0

ANTIGRAVITY_PROC_NAMES = {
    "antigravity.exe",
    "antigravity ide.exe",
    "agy.exe",
}


@dataclass
class ActivityState:
    checked_ts: float
    antigravity_running: bool
    running_targets: list[str]
    latest_conversation_mtime: float
    seconds_since_local_activity: float
    is_locally_active: bool

    def to_dict(self) -> dict:
        return {
            "checked_ts": self.checked_ts,
            "antigravity_running": self.antigravity_running,
            "running_targets": self.running_targets,
            "latest_conversation_mtime": self.latest_conversation_mtime,
            "seconds_since_local_activity": round(self.seconds_since_local_activity, 1)
            if self.seconds_since_local_activity < 1e9
            else None,
            "is_locally_active": self.is_locally_active,
        }


def list_running_antigravity_processes() -> list[dict]:
    """Return running Antigravity Desktop / IDE processes (external read-only)."""
    found: list[dict] = []
    if psutil is not None:
        for proc in psutil.process_iter(["pid", "name"]):
            try:
                name = (proc.info.get("name") or "").strip()
                if name.lower() in ANTIGRAVITY_PROC_NAMES:
                    found.append({"pid": proc.info["pid"], "name": name})
            except Exception:
                continue
        return found

    if os.name == "nt":
        try:
            si = subprocess.STARTUPINFO()
            si.dwFlags |= subprocess.STARTF_USESHOWWINDOW
            si.wShowWindow = 0
            out = subprocess.check_output(
                ["tasklist", "/FO", "CSV", "/NH"],
                stdin=subprocess.DEVNULL,
                text=True,
                encoding="utf-8",
                errors="replace",
                creationflags=CREATE_NO_WINDOW,
                startupinfo=si,
                timeout=4,
            )
            for line in out.splitlines():
                parts = [p.strip('"') for p in line.split('","')]
                if len(parts) >= 2 and parts[0].lower() in ANTIGRAVITY_PROC_NAMES:
                    try:
                        found.append({"pid": int(parts[1]), "name": parts[0]})
                    except ValueError:
                        pass
        except Exception:
            pass
    return found


def scan_conversation_signatures(user_home: Path | None = None) -> tuple[dict[str, tuple[float, int]], float]:
    """Snapshot {file_path: (mtime, size)} under local Antigravity conversation dirs (read-only).

    Ignores SQLite .db-shm index files which are touched on read-only opens.
    """
    home = user_home or Path.home()
    gemini_dir = home / ".gemini"
    watch_dirs = [
        gemini_dir / "antigravity" / "conversations",
        gemini_dir / "antigravity-ide" / "conversations",
        gemini_dir / "antigravity-cli" / "conversations",
    ]
    sigs: dict[str, tuple[float, int]] = {}
    latest_mtime = 0.0
    for d in watch_dirs:
        if not d.exists():
            continue
        try:
            with os.scandir(d) as it:
                for entry in it:
                    name_low = entry.name.lower()
                    if name_low.endswith(".db-shm") or name_low.endswith(".lock"):
                        continue
                    try:
                        st = entry.stat()
                        sigs[entry.path] = (round(st.st_mtime, 2), st.st_size)
                        if st.st_mtime > latest_mtime:
                            latest_mtime = st.st_mtime
                    except OSError:
                        continue
        except OSError:
            continue
    return sigs, latest_mtime


class LocalActivityTracker:
    """Tracks genuine local Antigravity conversation writes occurring AFTER startup."""

    def __init__(self, user_home: Path | None = None) -> None:
        self.user_home = user_home or Path.home()
        self._baseline_sigs, self._last_seen_mtime = scan_conversation_signatures(self.user_home)
        self._last_active_ts: float = 0.0

    def sample(self, grace_sec: float = 75.0, now_ts: float | None = None) -> ActivityState:
        now = now_ts if now_ts is not None else time.time()
        procs = list_running_antigravity_processes()
        gui_targets = sorted({p["name"] for p in procs if p["name"].lower() != "agy.exe"})
        any_running = len(gui_targets) > 0

        sigs, latest_mtime = scan_conversation_signatures(self.user_home)
        changed = False
        for path, (mt, sz) in sigs.items():
            prev = self._baseline_sigs.get(path)
            if prev is None:
                # Brand new conversation file created after monitor started
                changed = True
                break
            prev_mt, prev_sz = prev
            # Require actual byte-size growth/change or meaningful mtime advance
            if sz != prev_sz or (mt > prev_mt + 1.0 and sz > 32):
                changed = True
                break

        self._baseline_sigs = sigs
        if latest_mtime > self._last_seen_mtime:
            self._last_seen_mtime = latest_mtime
        if changed:
            self._last_active_ts = now

        sec_since = (now - self._last_active_ts) if self._last_active_ts > 0 else 1e12
        is_active = sec_since <= grace_sec

        return ActivityState(
            checked_ts=now,
            antigravity_running=any_running or is_active,
            running_targets=gui_targets if gui_targets else (["agy.exe"] if is_active else []),
            latest_conversation_mtime=self._last_seen_mtime,
            seconds_since_local_activity=sec_since,
            is_locally_active=is_active,
        )
