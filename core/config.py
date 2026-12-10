"""Lightweight persistent JSON configuration for Antigravity Quota Guard."""

from __future__ import annotations

import copy
import json
import os
import sys
import threading
import time
import uuid
from pathlib import Path
from typing import Any

APP_NAME = "Antigravity 额度管家"
APP_VERSION = "2.3.0"

IS_FROZEN = bool(getattr(sys, "frozen", False))
ROOT_DIR = Path(sys.executable).resolve().parent if IS_FROZEN else Path(__file__).resolve().parent.parent
BUNDLE_DIR = Path(getattr(sys, "_MEIPASS", ROOT_DIR)) if IS_FROZEN else ROOT_DIR
DATA_DIR = ROOT_DIR / "data"


def _default_agy_path() -> str:
    candidate = Path.home() / ".gemini" / "bin" / "agy.exe"
    if candidate.exists():
        return str(candidate)
    return "agy"


def _default_antigravity_exe() -> str:
    local_app = os.environ.get("LOCALAPPDATA", "")
    return str(Path(local_app) / "Programs" / "antigravity" / "Antigravity.exe")


def _default_ide_exe() -> str:
    local_app = os.environ.get("LOCALAPPDATA", "")
    return str(Path(local_app) / "Programs" / "Antigravity IDE" / "Antigravity IDE.exe")


def make_default_account(
    name: str = "家庭主账号",
    provider_type: str = "agy_default",
    color: str = "#4f46e5",
    account_id: str | None = None,
) -> dict[str, Any]:
    return {
        "id": account_id or f"acct-{uuid.uuid4().hex[:8]}",
        "name": name,
        "color": color,
        "enabled": True,
        "provider_type": provider_type,  # agy_default (直接登录 / CC Switch) | agy_profile | snapshot_file
        "provider_config": {
            "agy_path": "",
            "env_userprofile": "",
            "snapshot_path": "",
            "ccswitch_name": "",
        },
        # Core family fair-share parameters (ONLY applies to weekly quota; 5h is unrestricted)
        "member_count": 5,               # 1-6 people (default 5)
        "reserve_buffer_pct": 5.0,       # Buffer held outside equal split (e.g. 5%)
        "sprint_hours": 48.0,            # Hours before weekly reset to lift personal cap (default 48h / 2 days)
        "warn_threshold_pct": 20.0,
        "capacity_mode": "auto",         # auto (physical lower-bound self-calibrating) | manual
        "weekly_capacity_usd": 480.0,    # Reference 100% weekly quota capacity ($480 Ultra / $180 Pro)
        "primary_group": "Gemini Models",
        # Exhaustion action: only "remind" (alert) or "interrupt" (targeted AI upstream cutoff)
        "enforcement_mode": "interrupt", # interrupt (default) | remind
        # Persisted per-group local ledger + multi-account cycle cache (preserves old account records on switch)
        "ledgers": {},
        "cycle_cache": {},
        "last_snapshot": None,
        "last_error": "",
        "consecutive_errors": 0,
        "last_poll_ts": 0.0,
    }


def default_config() -> dict[str, Any]:
    return {
        "schema_version": 7,
        "ui": {
            "theme": "light",            # Default Light theme; VS Code Dark+ inverted dark mode
            "port": 18765,
            "proxy_gate_port": 18766,
            "poll_interval_sec": 120,    # Lightweight idle CLI sync (2 min)
            "active_poll_interval_sec": 60,  # Active CLI sync (1 min); local transcript updates every 5s
            "local_scan_interval_sec": 5,
            "activity_grace_sec": 180,
            "sound_alert": True,
            "start_minimized": False,
            "window_width": 980,
            "window_height": 670,
        },
        "proxy": {
            "mode": "auto",              # auto (Env / Clash Verge / CC Switch) | none | custom
            "custom_url": "",
        },
        "launcher": {
            "agy_path": _default_agy_path(),
            "antigravity_exe": _default_antigravity_exe(),
            "antigravity_ide_exe": _default_ide_exe(),
            "launch_target": "desktop",  # desktop | ide | both
            "auto_launch_antigravity": True,   # Default ON: starting our app also launches Antigravity
            "use_proxy_gate": True,            # Route launched Antigravity through local gate for gentle cutoff
            "pass_proxy_to_antigravity": True,
            "clash_verge_config": str(
                Path(os.environ.get("APPDATA", ""))
                / "io.github.clash-verge-rev.clash-verge-rev"
                / "clash-verge.yaml"
            ),
        },
        "active_account_id": "acct-default",
        "accounts": [
            make_default_account(
                name="家庭主账号",
                provider_type="agy_default",
                color="#4f46e5",
                account_id="acct-default",
            )
        ],
    }


def _deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    merged = copy.deepcopy(base)
    for k, v in override.items():
        if isinstance(v, dict) and isinstance(merged.get(k), dict):
            merged[k] = _deep_merge(merged[k], v)
        else:
            merged[k] = copy.deepcopy(v)
    return merged


class ConfigStore:
    """Thread-safe atomic JSON configuration & runtime lock store."""

    def __init__(self, data_dir: Path | None = None) -> None:
        self.data_dir = data_dir or DATA_DIR
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.config_path = self.data_dir / "config.json"
        self.lock_path = self.data_dir / "runtime.json"
        self._lock = threading.RLock()
        self._config = self._load_config()

    def _load_config(self) -> dict[str, Any]:
        defaults = default_config()
        if not self.config_path.exists():
            self._write_json_atomic(self.config_path, defaults)
            return defaults
        try:
            with self.config_path.open("r", encoding="utf-8") as f:
                raw = json.load(f)
            if not isinstance(raw, dict):
                return defaults
            prev_schema = int(raw.get("schema_version", 1))
            cfg = _deep_merge(defaults, raw)
            if prev_schema < 7:
                cfg["schema_version"] = 7
            if prev_schema < 3:
                cfg["ui"]["theme"] = "light"
                cfg["launcher"]["auto_launch_antigravity"] = True
                cfg["launcher"]["use_proxy_gate"] = True
            if isinstance(raw.get("accounts"), list) and len(raw["accounts"]) > 0:
                tmpl = make_default_account()
                normalized: list[dict[str, Any]] = []
                for acct in raw["accounts"]:
                    if isinstance(acct, dict):
                        item = _deep_merge(tmpl, acct)
                        if item.get("enforcement_mode") not in ("remind", "interrupt"):
                            item["enforcement_mode"] = "interrupt"
                        if item.get("capacity_mode") not in ("auto", "manual"):
                            item["capacity_mode"] = "auto"
                        if prev_schema < 4:
                            item["ledgers"] = {}
                        elif isinstance(acct.get("ledgers"), dict):
                            item["ledgers"] = copy.deepcopy(acct["ledgers"])
                        if prev_schema < 6:
                            if item.get("capacity_mode") == "auto" and float(item.get("weekly_capacity_usd", 480.0)) in (180.0, 450.0):
                                item["weekly_capacity_usd"] = 480.0
                            # Force clean calibration re-anchor on first fresh poll after pricing calibration
                            for led in (item.get("ledgers") or {}).values():
                                if isinstance(led, dict):
                                    led["cal_anchor_synced"] = False
                                    led["auto_capacity_usd"] = float(item["weekly_capacity_usd"])
                        if isinstance(acct.get("cycle_cache"), dict):
                            item["cycle_cache"] = copy.deepcopy(acct["cycle_cache"])
                        if prev_schema < 7:
                            maps = [item.get("ledgers"), *(
                                entry.get("ledgers") for entry in (item.get("cycle_cache") or {}).values()
                                if isinstance(entry, dict)
                            )]
                            for ledger_map in maps:
                                if isinstance(ledger_map, dict):
                                    for ledger in ledger_map.values():
                                        if isinstance(ledger, dict):
                                            ledger["cal_anchor_synced"] = False
                        item["last_snapshot"] = copy.deepcopy(acct.get("last_snapshot"))
                        normalized.append(item)
                cfg["accounts"] = normalized
            if prev_schema < 7:
                self._write_json_atomic(self.config_path, cfg)
            return cfg
        except Exception:
            return defaults

    @staticmethod
    def _write_json_atomic(path: Path, data: Any) -> None:
        tmp = path.with_suffix(".tmp")
        with tmp.open("w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        os.replace(tmp, path)

    def get_config(self) -> dict[str, Any]:
        with self._lock:
            return copy.deepcopy(self._config)

    def update_config(self, updater) -> dict[str, Any]:
        with self._lock:
            candidate = copy.deepcopy(self._config)
            updater(candidate)
            self._write_json_atomic(self.config_path, candidate)
            self._config = candidate
            return copy.deepcopy(candidate)

    def write_runtime_lock(self, port: int, pid: int) -> None:
        self._write_json_atomic(self.lock_path, {"port": port, "pid": pid, "ts": time.time()})

    def read_runtime_lock(self) -> dict[str, Any] | None:
        if not self.lock_path.exists():
            return None
        try:
            with self.lock_path.open("r", encoding="utf-8") as f:
                data = json.load(f)
            return data if isinstance(data, dict) else None
        except Exception:
            return None

    def clear_runtime_lock(self, pid: int) -> None:
        info = self.read_runtime_lock()
        if info and info.get("pid") == pid:
            try:
                self.lock_path.unlink(missing_ok=True)
            except Exception:
                pass
