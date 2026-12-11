"""Incrementally read local Antigravity transcripts and tally Gemini weighted units."""

from __future__ import annotations

import json
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import GEMINI_GROUP

GEMINI_MODEL_WEIGHTS_PER_M: dict[str, tuple[float, float, float]] = {
    "gemini-4-carbon": (2.0, 12.0, 0.10),
    "gemini-4-argon": (2.0, 12.0, 0.10),
    "gemini-4-neon": (1.5, 9.0, 0.075),
    "gemini-4-hydrogen": (0.75, 4.5, 0.0375),
    "orchestrator-neon": (1.5, 9.0, 0.075),
    "orchestrator-argon": (2.0, 12.0, 0.10),
    "orchestrator-carbon": (2.0, 12.0, 0.10),
    "orchestrator": (2.0, 12.0, 0.10),
    "gemini-3.5-flash-lite": (0.30, 2.50, 0.03),
    "gemini-3.1-flash-lite": (0.25, 1.50, 0.025),
    "gemini-3.8-flash": (0.75, 3.75, 0.075),
    "gemini-3.7-flash": (0.75, 3.75, 0.075),
    "gemini-3.6-flash": (0.75, 3.75, 0.075),
    "gemini-3.5-flash": (1.50, 9.00, 0.15),
    "gemini-3.1-pro": (2.0, 12.0, 0.20),
    "gemini-3-pro": (2.0, 12.0, 0.20),
    "gemini-3-flash": (0.50, 3.00, 0.05),
    "gemini-2.5-pro": (0.75, 3.75, 0.075),
    "gemini-2.5-flash-lite": (0.10, 0.40, 0.01),
    "gemini-2.5-flash": (0.30, 2.50, 0.03),
}

RETENTION_SECONDS = 14 * 86400.0


def is_gemini_model(model_name: str) -> bool:
    model = model_name.strip().lower()
    return ("gemini" in model or "orchestrator" in model) and not any(
        name in model for name in ("claude", "gpt", "o1-", "o3-", "o4-")
    )


def resolve_gemini_weights(model_name: str) -> tuple[float, float, float] | None:
    model = model_name.strip().lower()
    if not is_gemini_model(model):
        return None
    for name, weights in GEMINI_MODEL_WEIGHTS_PER_M.items():
        if name == "orchestrator":
            if model.rsplit("/", 1)[-1] == name:
                return weights
        elif name in model:
            return weights
    return None


def _parse_ts(ts_str: str) -> float | None:
    if not ts_str:
        return None
    s = ts_str.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except ValueError:
        return None


@dataclass(slots=True)
class UsageEvent:
    ts: float
    input_tokens: int
    output_tokens: int
    cache_read_tokens: int
    uncached_units: float
    cache_units: float
    is_checkpoint: bool


@dataclass(slots=True)
class _FileState:
    identity: tuple[int, int] = (0, 0)
    mtime_ns: int = 0
    size: int = 0
    offset: int = 0
    last_known_model: str = ""
    seen_steps: dict[int, tuple[float, int, int, int, int, str]] = field(default_factory=dict)
    events: list[UsageEvent] = field(default_factory=list)
    oldest_ts: float = float("inf")
    latest_event_ts: float = 0.0
    step_collisions: int = 0
    ignored_requests: int = 0


class TranscriptLedger:
    """Thread-safe, low-memory incremental scanner over local Antigravity `transcript_full.jsonl` files."""

    def __init__(self, user_home: Path | None = None, retention_sec: float = RETENTION_SECONDS) -> None:
        self.user_home = user_home or Path.home()
        self.retention_sec = retention_sec
        self._lock = threading.RLock()
        self._files: dict[str, _FileState] = {}
        self._last_scan_ts: float = 0.0

    def _discover_files(self) -> list[Path]:
        gemini = self.user_home / ".gemini"
        found: list[Path] = []
        for sub in ("antigravity", "antigravity-ide", "antigravity-cli"):
            brain = gemini / sub / "brain"
            if not brain.exists():
                continue
            try:
                for p in brain.glob("*/.system_generated/logs/transcript_full.jsonl"):
                    found.append(p)
            except OSError:
                continue
        return found

    def scan_incremental(self, min_interval_sec: float = 0.0, now_ts: float | None = None) -> int:
        now = now_ts if now_ts is not None else time.time()
        cutoff = now - self.retention_sec if self.retention_sec > 0 else 0.0

        with self._lock:
            if min_interval_sec > 0 and (now - self._last_scan_ts) < min_interval_sec:
                return 0
            self._last_scan_ts = now

            new_count = 0
            current_paths: set[str] = set()
            for fp in self._discover_files():
                try:
                    st = fp.stat()
                except OSError:
                    continue
                # Skip untouched old conversation files (>14 days old) completely
                if cutoff > 0 and st.st_mtime < cutoff:
                    continue

                key = str(fp)
                current_paths.add(key)

                fstate = self._files.get(key)
                identity = (st.st_dev, st.st_ino)
                if fstate is None or identity != fstate.identity or st.st_size < fstate.size or (
                    st.st_size == fstate.size and st.st_mtime_ns != fstate.mtime_ns
                ):
                    fstate = _FileState(identity=identity)
                    self._files[key] = fstate
                if 0 < cutoff and fstate.oldest_ts < cutoff:
                    fstate.events = [ev for ev in fstate.events if ev.ts >= cutoff]
                    fstate.seen_steps = {step: fp for step, fp in fstate.seen_steps.items() if fp[0] >= cutoff}
                    fstate.oldest_ts = min(
                        min((ev.ts for ev in fstate.events), default=float("inf")),
                        min((fp[0] for fp in fstate.seen_steps.values()), default=float("inf")),
                    )
                    if not fstate.events:
                        fstate.latest_event_ts = 0.0
                if fstate.size == st.st_size and fstate.mtime_ns == st.st_mtime_ns:
                    continue

                try:
                    with fp.open("rb") as f:
                        f.seek(fstate.offset)
                        raw_chunk = f.read()
                except OSError:
                    continue

                last_nl = raw_chunk.rfind(b"\n")
                if last_nl == -1:
                    continue
                complete_bytes = raw_chunk[: last_nl + 1]

                for raw_line in complete_bytes.splitlines():
                    if b'"input_tokens"' not in raw_line and b'"model"' not in raw_line:
                        continue
                    try:
                        obj = json.loads(raw_line.decode("utf-8", errors="replace"))
                        if not isinstance(obj, dict):
                            continue
                        raw_model = obj.get("model")
                        model = raw_model.strip().lower() if isinstance(raw_model, str) else ""
                        if model:
                            fstate.last_known_model = model
                        if "input_tokens" not in obj:
                            continue
                        ts = _parse_ts(str(obj.get("created_at") or ""))
                        if ts is None or (cutoff > 0 and ts < cutoff):
                            continue
                        inp = int(obj.get("input_tokens") or 0)
                        outp = int(obj.get("output_tokens") or 0)
                        cache = int(obj.get("cache_read_tokens") or 0)
                        thinking = int(obj.get("thinking_tokens") or 0)
                        if min(inp, outp, cache, thinking) < 0 or not any((inp, outp, cache, thinking)):
                            continue
                        blank_model = raw_model is None or (isinstance(raw_model, str) and not model)
                        eff_model = fstate.last_known_model if blank_model else model
                        step_idx = obj.get("step_index")
                        if type(step_idx) is int:
                            fingerprint = (ts, inp, outp, cache, thinking, eff_model)
                            previous = fstate.seen_steps.get(step_idx)
                            if previous is not None:
                                if fingerprint[1:] != previous[1:] or abs(ts - previous[0]) > 1.0:
                                    fstate.step_collisions += 1
                                continue
                        weights = resolve_gemini_weights(eff_model)
                        if weights is not None:
                            in_rate, out_rate, cache_rate = weights
                            uncached_units = (inp * in_rate + (outp + thinking) * out_rate) / 1_000_000.0
                            cache_units = cache * cache_rate / 1_000_000.0
                    except (ValueError, TypeError, OverflowError, OSError, RecursionError):
                        continue
                    if type(step_idx) is int:
                        fstate.seen_steps[step_idx] = fingerprint
                        fstate.oldest_ts = min(fstate.oldest_ts, ts)
                    if weights is None:
                        fstate.ignored_requests += 1
                        continue
                    fstate.events.append(UsageEvent(
                        ts, inp, outp + thinking, cache, uncached_units, cache_units,
                        is_checkpoint=not model or obj.get("type") == "CHECKPOINT" or obj.get("source") == "SYSTEM",
                    ))
                    fstate.oldest_ts = min(fstate.oldest_ts, ts)
                    fstate.latest_event_ts = max(fstate.latest_event_ts, ts)
                    new_count += 1
                fstate.offset += len(complete_bytes)
                fstate.mtime_ns = st.st_mtime_ns
                fstate.size = st.st_size

            # Drop removed or expired files from memory
            for old_key in list(self._files.keys()):
                if old_key not in current_paths:
                    self._files.pop(old_key, None)

            return new_count

    def summarize(
        self,
        *,
        group_name: str = GEMINI_GROUP,
        windows: list[tuple[float, float | None]],
    ) -> dict[str, Any]:
        """Count usage inside the given windows; diagnostic counters cover retained files."""
        uncached_units = cache_units = checkpoint_units = last_event_ts = 0.0
        requests = input_tokens = output_tokens = cache_read_tokens = checkpoint_requests = 0
        step_collisions = ignored_requests = 0
        if group_name == GEMINI_GROUP:
            with self._lock:
                for fstate in self._files.values():
                    step_collisions += fstate.step_collisions
                    ignored_requests += fstate.ignored_requests
                    if not windows:
                        continue
                    for ev in fstate.events:
                        for start, end in windows:
                            if start <= ev.ts and (end is None or ev.ts <= end):
                                break
                        else:
                            continue
                        uncached_units += ev.uncached_units
                        cache_units += ev.cache_units
                        requests += 1
                        input_tokens += ev.input_tokens
                        output_tokens += ev.output_tokens
                        cache_read_tokens += ev.cache_read_tokens
                        if ev.is_checkpoint:
                            checkpoint_requests += 1
                            checkpoint_units += ev.uncached_units + ev.cache_units
                        last_event_ts = max(last_event_ts, ev.ts)

        return {
            "units": uncached_units + cache_units,
            "uncached_units": uncached_units,
            "cache_units": cache_units,
            "requests": requests,
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
            "cache_read_tokens": cache_read_tokens,
            "checkpoint_requests": checkpoint_requests,
            "checkpoint_units": checkpoint_units,
            "step_collisions": step_collisions,
            "ignored_requests": ignored_requests,
            "last_event_ts": last_event_ts,
        }

    def latest_event_ts(self) -> float:
        with self._lock:
            return max((fs.latest_event_ts for fs in self._files.values()), default=0.0)
