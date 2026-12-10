"""Lightweight incremental read-only scanner for Antigravity's native `transcript_full.jsonl` logs.

Optimizations for minimal CPU/RAM footprint:
  - Skips files whose mtime is older than 14 days (never reads stale history).
  - Seeks directly to the previous byte offset and parses only newly appended lines.
  - Prunes in-memory events older than 14 days so RAM stays well under 1 MB.
  - Tracks both uncached (input + output) and cache_read costs separately for accurate
    calibration against Google's official weekly quota.
"""

from __future__ import annotations

import json
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

MODEL_PRICING_PER_M: list[tuple[str, tuple[float, float, float]]] = [
    # Empirically calibrated against Google Antigravity weekly & 5h quota buckets
    ("gemini-4-carbon", (2.0, 12.0, 0.10)),
    ("gemini-4-argon", (2.0, 12.0, 0.10)),
    ("gemini-4-neon", (1.5, 9.0, 0.075)),
    ("gemini-4-hydrogen", (0.75, 4.5, 0.0375)),
    ("orchestrator-neon", (1.5, 9.0, 0.075)),
    ("orchestrator-argon", (2.0, 12.0, 0.10)),
    ("orchestrator", (2.0, 12.0, 0.10)),
    ("gemini-3.5-flash-lite", (0.30, 2.50, 0.03)),
    ("gemini-3.1-flash-lite", (0.25, 1.50, 0.025)),
    ("gemini-3.8-flash", (0.75, 3.75, 0.075)),
    ("gemini-3.7-flash", (0.75, 3.75, 0.075)),
    ("gemini-3.6-flash", (0.75, 3.75, 0.075)),
    ("gemini-3.5-flash", (1.50, 9.00, 0.15)),
    ("gemini-3.1-pro", (2.0, 12.0, 0.20)),
    ("gemini-3-pro", (2.0, 12.0, 0.20)),
    ("gemini-3-flash", (0.50, 3.00, 0.05)),
    ("gemini-2.5-pro", (0.75, 3.75, 0.075)),
    ("gemini-2.5-flash-lite", (0.10, 0.40, 0.01)),
    ("gemini-2.5-flash", (0.30, 2.50, 0.03)),
    ("claude-opus-5", (5.0, 25.0, 0.50)),
    ("claude-sonnet-5", (3.0, 15.0, 0.30)),
    ("claude-opus-4", (5.0, 25.0, 0.50)),
    ("claude-sonnet-4", (3.0, 15.0, 0.30)),
    ("claude-haiku-4", (1.0, 5.0, 0.10)),
    ("claude-3-5-sonnet", (3.0, 15.0, 0.30)),
    ("claude-3-5-haiku", (0.80, 4.0, 0.08)),
    ("gpt-5", (2.5, 10.0, 0.25)),
    ("gpt-4", (2.5, 10.0, 0.25)),
]

GEMINI_GROUP = "Gemini Models"
THIRD_PARTY_GROUP = "Claude and GPT models"
RETENTION_SECONDS = 14 * 86400.0


def classify_model_group(model_name: str) -> str:
    m = (model_name or "").strip().lower()
    if any(k in m for k in ("claude", "gpt", "o1-", "o3-", "o4-")):
        return THIRD_PARTY_GROUP
    return GEMINI_GROUP


def estimate_turn_cost_parts_usd(
    model_name: str,
    input_tokens: int,
    output_tokens: int,
    cache_read_tokens: int,
    thinking_tokens: int = 0,
) -> tuple[float, float]:
    """Return (uncached_usd, cache_usd) for a single model invocation."""
    m = (model_name or "").strip().lower()
    rates = (3.0, 15.0, 0.30) if classify_model_group(m) == THIRD_PARTY_GROUP else (3.0, 15.0, 0.15)
    for prefix, r in MODEL_PRICING_PER_M:
        if prefix in m:
            rates = r
            break
    in_r, out_r, cache_r = rates
    eff_out = max(0, output_tokens) + max(0, thinking_tokens)
    uncached = (max(0, input_tokens) * in_r + eff_out * out_r) / 1_000_000.0
    cached = (max(0, cache_read_tokens) * cache_r) / 1_000_000.0
    return uncached, cached


def estimate_turn_cost_usd(
    model_name: str,
    input_tokens: int,
    output_tokens: int,
    cache_read_tokens: int,
    thinking_tokens: int = 0,
) -> float:
    u, c = estimate_turn_cost_parts_usd(model_name, input_tokens, output_tokens, cache_read_tokens, thinking_tokens)
    return u + c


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
    group: str
    input_tokens: int
    output_tokens: int
    cache_read_tokens: int
    uncached_usd: float
    cache_usd: float

    @property
    def cost_usd(self) -> float:
        return self.uncached_usd + self.cache_usd


@dataclass
class _FileState:
    mtime: float = 0.0
    size: int = 0
    offset: int = 0
    seen_steps: dict[int, float] = field(default_factory=dict)
    events: list[UsageEvent] = field(default_factory=list)
    oldest_event_ts: float = float("inf")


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
                if fstate is not None and 0 < cutoff and fstate.oldest_event_ts < cutoff:
                    fstate.events = [ev for ev in fstate.events if ev.ts >= cutoff]
                    fstate.seen_steps = {step: ts for step, ts in fstate.seen_steps.items() if ts >= cutoff}
                    fstate.oldest_event_ts = min((ev.ts for ev in fstate.events), default=float("inf"))
                if fstate is not None and fstate.size == st.st_size and abs(fstate.mtime - st.st_mtime) < 0.001:
                    continue

                if fstate is None or st.st_size < fstate.offset:
                    fstate = _FileState()
                    self._files[key] = fstate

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
                    if b'"input_tokens"' not in raw_line:
                        continue
                    try:
                        obj = json.loads(raw_line.decode("utf-8", errors="replace"))
                        if not isinstance(obj, dict) or "input_tokens" not in obj:
                            continue
                        step_idx = obj.get("step_index")
                        if type(step_idx) is int and step_idx in fstate.seen_steps:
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
                        model = str(obj.get("model") or "")
                        grp = classify_model_group(model)
                        u_usd, c_usd = estimate_turn_cost_parts_usd(model, inp, outp, cache, thinking)
                    except (ValueError, TypeError, OverflowError, OSError, RecursionError):
                        continue
                    if type(step_idx) is int:
                        fstate.seen_steps[step_idx] = ts
                    fstate.events.append(
                        UsageEvent(
                            ts=ts,
                            group=grp,
                            input_tokens=inp,
                            output_tokens=outp + thinking,
                            cache_read_tokens=cache,
                            uncached_usd=u_usd,
                            cache_usd=c_usd,
                        )
                    )
                    fstate.oldest_event_ts = min(fstate.oldest_event_ts, ts)
                    new_count += 1
                fstate.offset += len(complete_bytes)
                fstate.mtime = st.st_mtime
                fstate.size = st.st_size

            # Drop removed or expired files from memory
            for old_key in list(self._files.keys()):
                if old_key not in current_paths:
                    self._files.pop(old_key, None)

            return new_count

    def summarize(
        self,
        *,
        group_name: str,
        windows: list[tuple[float, float | None]],
    ) -> dict[str, Any]:
        """Aggregate local usage events for `group_name` falling inside any (start, end) window."""
        if not windows:
            return {
                "cost_usd": 0.0,
                "uncached_usd": 0.0,
                "cache_usd": 0.0,
                "requests": 0,
                "input_tokens": 0,
                "output_tokens": 0,
                "cache_read_tokens": 0,
                "last_event_ts": 0.0,
            }

        uncached_usd = 0.0
        cache_usd = 0.0
        requests = 0
        inp_total = 0
        out_total = 0
        cache_total = 0
        last_ts = 0.0

        with self._lock:
            for fstate in self._files.values():
                if not fstate.events:
                    continue
                for ev in fstate.events:
                    if ev.group != group_name:
                        continue
                    matched = False
                    for w_start, w_end in windows:
                        if ev.ts >= w_start and (w_end is None or ev.ts <= w_end):
                            matched = True
                            break
                    if not matched:
                        continue
                    uncached_usd += ev.uncached_usd
                    cache_usd += ev.cache_usd
                    requests += 1
                    inp_total += ev.input_tokens
                    out_total += ev.output_tokens
                    cache_total += ev.cache_read_tokens
                    if ev.ts > last_ts:
                        last_ts = ev.ts

        return {
            "cost_usd": round(uncached_usd + cache_usd, 4),
            "uncached_usd": round(uncached_usd, 4),
            "cache_usd": round(cache_usd, 4),
            "requests": requests,
            "input_tokens": inp_total,
            "output_tokens": out_total,
            "cache_read_tokens": cache_total,
            "last_event_ts": last_ts,
        }

    def latest_event_ts(self) -> float:
        with self._lock:
            return max((max((ev.ts for ev in fs.events), default=0.0)
                        for fs in self._files.values()), default=0.0)
