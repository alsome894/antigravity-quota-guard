"""Official quota providers (`agy usage --json`, multi-profile, snapshot file),
proxy auto-discovery (Env / Clash Verge / CC Switch), and read-only CC Switch linkage.

Never reads or modifies any OAuth tokens, secrets, or Antigravity internal files.
"""

from __future__ import annotations

import ctypes
import json
import math
import os
import re
import shutil
import socket
import sqlite3
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

CREATE_NO_WINDOW = 0x08000000 if os.name == "nt" else 0
CREATE_SUSPENDED = 0x00000004


@dataclass
class BucketQuota:
    bucket_id: str
    name: str
    window: str  # "weekly" | "5h" | other
    remaining_fraction: float  # 0.0 .. 1.0
    reset_time: str  # ISO UTC string
    description: str = ""

    @property
    def remaining_pct(self) -> float:
        return max(0.0, min(100.0, self.remaining_fraction * 100.0))

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.bucket_id,
            "name": self.name,
            "window": self.window,
            "remaining_fraction": self.remaining_fraction,
            "remaining_pct": round(self.remaining_pct, 4),
            "reset_time": self.reset_time,
            "description": self.description,
        }


@dataclass
class GroupQuota:
    name: str
    description: str
    buckets: list[BucketQuota] = field(default_factory=list)

    def get_bucket(self, window: str) -> BucketQuota | None:
        for b in self.buckets:
            if b.window == window:
                return b
        return None

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "description": self.description,
            "buckets": [b.to_dict() for b in self.buckets],
        }


@dataclass
class QuotaSnapshot:
    fetched_ts: float
    source: str
    groups: list[GroupQuota]
    raw_description: str = ""
    raw_status: str = "SUCCESS"

    def to_dict(self) -> dict[str, Any]:
        return {
            "fetched_ts": self.fetched_ts,
            "source": self.source,
            "raw_status": self.raw_status,
            "description": self.raw_description,
            "groups": [g.to_dict() for g in self.groups],
        }


def _tcp_port_open(host: str, port: int, timeout: float = 0.6) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def detect_clash_verge_proxy(clash_cfg_path: str | None = None) -> str | None:
    """Detect active Clash Verge mixed-port proxy if running locally (read-only)."""
    candidates: list[Path] = []
    if clash_cfg_path:
        candidates.append(Path(clash_cfg_path))
    appdata = os.environ.get("APPDATA", "")
    if appdata:
        candidates.append(
            Path(appdata) / "io.github.clash-verge-rev.clash-verge-rev" / "clash-verge.yaml"
        )
    for cfg in candidates:
        if not cfg.exists():
            continue
        try:
            text = cfg.read_text(encoding="utf-8", errors="ignore")
            m = re.search(r"(?m)^mixed-port:[ \t]*(\d+)[ \t]*\r?$", text)
            if not m:
                continue
            port = int(m.group(1))
            if _tcp_port_open("127.0.0.1", port, timeout=0.6):
                return f"http://127.0.0.1:{port}"
        except Exception:
            continue
    return None


def detect_ccswitch_proxy() -> str | None:
    """Read-only check for CC Switch global proxy setting (if configured and reachable)."""
    settings_path = Path.home() / ".cc-switch" / "settings.json"
    if not settings_path.exists():
        return None
    try:
        data = json.loads(settings_path.read_text(encoding="utf-8", errors="ignore"))
        if not isinstance(data, dict):
            return None
        for key in ("globalProxy", "proxyUrl", "httpProxy", "proxy"):
            val = data.get(key)
            if isinstance(val, str) and val.strip().startswith(("http://", "https://", "socks5://")):
                return val.strip()
    except Exception:
        pass
    return None


def resolve_proxy_url(proxy_cfg: dict[str, Any], launcher_cfg: dict[str, Any] | None = None) -> str | None:
    mode = (proxy_cfg or {}).get("mode", "auto")
    if mode == "none":
        return None
    if mode == "custom":
        url = (proxy_cfg or {}).get("custom_url", "").strip()
        return url or None
    # Auto mode: environment variable -> Clash Verge mixed-port -> CC Switch global proxy
    for env_key in ("HTTPS_PROXY", "HTTP_PROXY", "https_proxy", "http_proxy"):
        val = os.environ.get(env_key, "").strip()
        if val:
            return val
    clash_path = (launcher_cfg or {}).get("clash_verge_config")
    clash = detect_clash_verge_proxy(clash_path)
    if clash:
        return clash
    return detect_ccswitch_proxy()


def find_agy_executable(preferred_path: str = "") -> str | None:
    candidates: list[str] = []
    if preferred_path:
        candidates.append(preferred_path)
    default_bin = Path.home() / ".gemini" / "bin" / ("agy.exe" if os.name == "nt" else "agy")
    candidates.append(str(default_bin))
    found_in_path = shutil.which("agy")
    if found_in_path:
        candidates.append(found_in_path)
    for c in candidates:
        if c and Path(c).exists():
            return str(Path(c))
    return None


def _build_subprocess_env(proxy_url: str | None, extra_userprofile: str = "") -> dict[str, str]:
    env = os.environ.copy()
    # Clean proxy vars first so direct fallback is genuinely direct
    for k in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
        env.pop(k, None)
    if proxy_url:
        env["HTTP_PROXY"] = proxy_url
        env["HTTPS_PROXY"] = proxy_url
        env["NO_PROXY"] = "localhost,127.0.0.1,::1"
    if extra_userprofile:
        env["USERPROFILE"] = extra_userprofile
        env["HOME"] = extra_userprofile
    return env


def parse_agy_usage_json(payload: dict[str, Any], source: str = "agy_cli") -> QuotaSnapshot:
    """Parse official `agy usage --json` output into structured QuotaSnapshot."""
    status = str(payload.get("status", "SUCCESS"))
    cmd = payload.get("command") or {}
    data = cmd.get("data") if isinstance(cmd, dict) else {}
    if not isinstance(data, dict):
        data = payload.get("data") if isinstance(payload.get("data"), dict) else {}

    raw_groups = data.get("groups") or []
    groups: list[GroupQuota] = []
    for g in raw_groups:
        if not isinstance(g, dict):
            continue
        buckets: list[BucketQuota] = []
        for b in g.get("buckets") or []:
            if not isinstance(b, dict):
                continue
            rem = b.get("remaining_fraction")
            if rem is None:
                rem = b.get("remainingFraction")
            try:
                rem_f = float(rem)
            except (TypeError, ValueError, OverflowError) as exc:
                raise ValueError("Missing or invalid quota remaining fraction") from exc
            if isinstance(rem, bool) or not math.isfinite(rem_f):
                raise ValueError("Invalid quota remaining fraction")
            buckets.append(
                BucketQuota(
                    bucket_id=str(b.get("id", "")),
                    name=str(b.get("name", "")),
                    window=str(b.get("window", "")).lower(),
                    remaining_fraction=max(0.0, min(1.0, rem_f)),
                    reset_time=str(b.get("reset_time") or b.get("resetTime") or ""),
                    description=str(b.get("description", "")),
                )
            )
        groups.append(
            GroupQuota(
                name=str(g.get("name", "Unknown Group")),
                description=str(g.get("description", "")),
                buckets=buckets,
            )
        )

    return QuotaSnapshot(
        fetched_ts=time.time(),
        source=source,
        groups=groups,
        raw_description=str(data.get("description", "")),
        raw_status=status,
    )


def _extract_json_object(stdout: str) -> dict[str, Any]:
    text = (stdout or "").strip()
    if not text:
        raise RuntimeError("agy usage 返回空输出，请确认已登录 Antigravity")
    try:
        obj = json.loads(text)
        if isinstance(obj, dict):
            return obj
    except json.JSONDecodeError:
        pass
    for line in reversed(text.splitlines()):
        line = line.strip()
        if line.startswith("{") and line.endswith("}"):
            try:
                obj = json.loads(line)
                if isinstance(obj, dict):
                    return obj
            except json.JSONDecodeError:
                continue
    raise RuntimeError(f"无法解析 agy 输出: {text[:180]}")


def _hidden_startupinfo():
    if os.name != "nt":
        return None
    si = subprocess.STARTUPINFO()
    si.dwFlags |= subprocess.STARTF_USESHOWWINDOW
    si.wShowWindow = 0
    return si


def _create_single_process_job() -> tuple[Any, int]:
    """Create an isolated, kill-on-close job for a single quota query."""
    import ctypes.wintypes as wt

    class _IO_COUNTERS(ctypes.Structure):
        _fields_ = [
            (f, ctypes.c_uint64)
            for f in (
                "ReadOperationCount",
                "WriteOperationCount",
                "OtherOperationCount",
                "ReadTransferCount",
                "WriteTransferCount",
                "OtherTransferCount",
            )
        ]

    class _JOBOBJECT_BASIC_LIMIT_INFORMATION(ctypes.Structure):
        _fields_ = [
            ("PerProcessUserTimeLimit", ctypes.c_int64),
            ("PerJobUserTimeLimit", ctypes.c_int64),
            ("LimitFlags", wt.DWORD),
            ("MinimumWorkingSetSize", ctypes.c_size_t),
            ("MaximumWorkingSetSize", ctypes.c_size_t),
            ("ActiveProcessLimit", wt.DWORD),
            ("Affinity", ctypes.c_size_t),
            ("PriorityClass", wt.DWORD),
            ("SchedulingClass", wt.DWORD),
        ]

    class _JOBOBJECT_EXTENDED_LIMIT_INFORMATION(ctypes.Structure):
        _fields_ = [
            ("BasicLimitInformation", _JOBOBJECT_BASIC_LIMIT_INFORMATION),
            ("IoInfo", _IO_COUNTERS),
            ("ProcessMemoryLimit", ctypes.c_size_t),
            ("JobMemoryLimit", ctypes.c_size_t),
            ("PeakProcessMemoryUsed", ctypes.c_size_t),
            ("PeakJobMemoryUsed", ctypes.c_size_t),
        ]

    JOB_OBJECT_LIMIT_ACTIVE_PROCESS = 0x00000008
    JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE = 0x00002000
    JobObjectExtendedLimitInformation = 9

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.CreateJobObjectW.argtypes = [wt.LPVOID, wt.LPCWSTR]
    kernel32.CreateJobObjectW.restype = wt.HANDLE
    kernel32.SetInformationJobObject.argtypes = [wt.HANDLE, ctypes.c_int, wt.LPVOID, wt.DWORD]
    kernel32.SetInformationJobObject.restype = wt.BOOL
    kernel32.AssignProcessToJobObject.argtypes = [wt.HANDLE, wt.HANDLE]
    kernel32.AssignProcessToJobObject.restype = wt.BOOL
    kernel32.CloseHandle.argtypes = [wt.HANDLE]
    kernel32.CloseHandle.restype = wt.BOOL
    kernel32.ResumeThread.argtypes = [wt.HANDLE]
    kernel32.ResumeThread.restype = wt.DWORD

    job = kernel32.CreateJobObjectW(None, None)
    if not job:
        raise ctypes.WinError(ctypes.get_last_error())

    info = _JOBOBJECT_EXTENDED_LIMIT_INFORMATION()
    info.BasicLimitInformation.LimitFlags = (
        JOB_OBJECT_LIMIT_ACTIVE_PROCESS | JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
    )
    info.BasicLimitInformation.ActiveProcessLimit = 1
    if not kernel32.SetInformationJobObject(
        job, JobObjectExtendedLimitInformation, ctypes.byref(info), ctypes.sizeof(info)
    ):
        error = ctypes.WinError(ctypes.get_last_error())
        kernel32.CloseHandle(job)
        raise error
    return kernel32, job


def _run_single_process(args: list[str], env: dict[str, str], timeout_sec: float) -> subprocess.CompletedProcess:
    if os.name != "nt":
        return subprocess.run(args, stdin=subprocess.DEVNULL, capture_output=True, env=env,
                              encoding="utf-8", errors="replace", timeout=timeout_sec, check=False)

    import _winapi
    import msvcrt

    with ExitStack() as pipes, ExitStack() as child_streams, ThreadPoolExecutor(max_workers=2) as readers:
        def output_pipe():
            read_fd, write_fd = os.pipe()
            pipes.callback(os.close, read_fd)
            child_streams.callback(os.close, write_fd)
            return pipes.enter_context(open(read_fd, "rb", closefd=False)), msvcrt.get_osfhandle(write_fd)

        stdin = child_streams.enter_context(open(os.devnull, "rb"))
        stdout, stdout_handle = output_pipe()
        stderr, stderr_handle = output_pipe()
        startup = _hidden_startupinfo()
        startup.dwFlags |= subprocess.STARTF_USESTDHANDLES
        startup.hStdInput = msvcrt.get_osfhandle(stdin.fileno())
        startup.hStdOutput = stdout_handle
        startup.hStdError = stderr_handle
        handles = [startup.hStdInput, stdout_handle, stderr_handle]
        startup.lpAttributeList = {"handle_list": handles}
        for handle in handles:
            os.set_handle_inheritable(handle, True)

        kernel32, job = _create_single_process_job()
        process = thread = None
        assigned = False
        try:
            process, thread, _, _ = _winapi.CreateProcess(
                args[0], subprocess.list2cmdline(args), None, None, True,
                CREATE_NO_WINDOW | CREATE_SUSPENDED, env, None, startup,
            )
            child_streams.close()
            if not kernel32.AssignProcessToJobObject(job, process):
                raise ctypes.WinError(ctypes.get_last_error())
            assigned = True
            out = readers.submit(stdout.read)
            err = readers.submit(stderr.read)
            if kernel32.ResumeThread(thread) == 0xFFFFFFFF:
                raise ctypes.WinError(ctypes.get_last_error())
            if _winapi.WaitForSingleObject(process, int(timeout_sec * 1000)) == _winapi.WAIT_TIMEOUT:
                raise subprocess.TimeoutExpired(args, timeout_sec)
            returncode = _winapi.GetExitCodeProcess(process)
        finally:
            kernel32.CloseHandle(job)
            if thread is not None:
                _winapi.CloseHandle(thread)
            if process is not None:
                try:
                    if not assigned and _winapi.WaitForSingleObject(process, 0) == _winapi.WAIT_TIMEOUT:
                        _winapi.TerminateProcess(process, 1)
                    _winapi.WaitForSingleObject(process, _winapi.INFINITE)
                finally:
                    _winapi.CloseHandle(process)
        return subprocess.CompletedProcess(args, returncode, out.result().decode("utf-8", "replace"),
                                           err.result().decode("utf-8", "replace"))


def _run_agy_once(exe: str, proxy_url: str | None, env_userprofile: str, timeout_sec: int) -> QuotaSnapshot:
    env = _build_subprocess_env(proxy_url, extra_userprofile=env_userprofile)
    try:
        proc = _run_single_process([exe, "usage", "--json"], env, timeout_sec)
    except subprocess.TimeoutExpired as exc:
        raise TimeoutError(f"查询超时（超过 {timeout_sec} 秒），请检查代理或网络连通性") from exc
    stdout, stderr = proc.stdout, proc.stderr

    if proc.returncode != 0:
        err = (stderr or stdout or "").strip()
        if "login" in err.lower() or "auth" in err.lower():
            raise RuntimeError("Antigravity 登录态未就绪或已过期，请在客户端或 CC Switch 重新登录")
        raise RuntimeError(f"agy 查询返回异常 (code={proc.returncode}): {err[:220]}")

    payload = _extract_json_object(stdout)
    if str(payload.get("status", "SUCCESS")).upper() != "SUCCESS":
        raise RuntimeError(f"额度接口返回失败: {payload.get('response') or payload.get('status')}")
    return parse_agy_usage_json(payload, source="agy_cli")


def fetch_agy_usage(
    *,
    agy_path: str = "",
    proxy_url: str | None = None,
    allow_direct_fallback: bool = True,
    env_userprofile: str = "",
    timeout_sec: int = 35,
) -> QuotaSnapshot:
    """Fetch official quota via `agy usage --json` with clean process cleanup and 1 automatic retry."""
    exe = find_agy_executable(agy_path)
    if not exe:
        raise FileNotFoundError(
            "未找到官方 agy.exe，请确认已安装 Antigravity 或在右上角设置中指定路径。"
        )

    attempts: list[tuple[str | None, int]] = [(proxy_url, timeout_sec)]
    if allow_direct_fallback and proxy_url:
        # Retry once toggling direct mode (handles Clash TUN mode vs HTTP proxy mismatch)
        attempts.append((None, timeout_sec))
    else:
        # Single retry on transient network stall
        attempts.append((proxy_url, timeout_sec))

    last_err: Exception | None = None
    for idx, (p_url, tout) in enumerate(attempts):
        try:
            return _run_agy_once(exe, p_url, env_userprofile, tout)
        except Exception as exc:
            last_err = exc
            if idx + 1 < len(attempts):
                time.sleep(0.8)
                continue
    raise last_err if last_err else RuntimeError("额度查询失败")


def fetch_snapshot_file(snapshot_path: str) -> QuotaSnapshot:
    """Load quota snapshot from a local JSON file."""
    p = Path(snapshot_path)
    if not p.exists():
        raise FileNotFoundError(f"快照文件不存在: {snapshot_path}")
    with p.open("r", encoding="utf-8") as f:
        payload = json.load(f)
        modified_ts = os.fstat(f.fileno()).st_mtime
    if not isinstance(payload, dict):
        raise ValueError("快照文件格式无效")
    if "command" in payload:
        snap = parse_agy_usage_json(payload, source="snapshot_file")
    elif "groups" in payload:
        snap = parse_agy_usage_json({"status": "SUCCESS", "command": {"data": payload}}, source="snapshot_file")
    else:
        raise ValueError("快照 JSON 缺少 groups 或 command.data 字段")
    fetched_ts = payload.get("fetched_ts")
    snap.fetched_ts = float(fetched_ts) if fetched_ts is not None else modified_ts
    if not math.isfinite(snap.fetched_ts):
        raise ValueError("Invalid snapshot timestamp")
    return snap


def probe_ccswitch_status() -> dict[str, Any]:
    """Read-only non-secret probe of local CC Switch installation & Antigravity provider names."""
    cc_dir = Path.home() / ".cc-switch"
    db_path = cc_dir / "cc-switch.db"
    result: dict[str, Any] = {
        "installed": cc_dir.exists(),
        "db_exists": db_path.exists(),
        "agy_providers": [],
        "current_agy_name": "",
        "proxy_detected": detect_ccswitch_proxy(),
    }
    if not db_path.exists():
        return result
    try:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=2.0)
        try:
            rows = conn.execute(
                "SELECT id, app_type, name, category, is_current FROM providers"
            ).fetchall()
            for rid, app_type, name, category, is_current in rows:
                if str(app_type or "").lower() in ("agy", "antigravity"):
                    item = {
                        "id": rid,
                        "name": name or rid,
                        "category": category or "",
                        "is_current": bool(is_current),
                    }
                    result["agy_providers"].append(item)
                    if is_current:
                        result["current_agy_name"] = item["name"]
        finally:
            conn.close()
    except Exception as exc:
        result["error"] = str(exc)
    return result
