"""Small, dependency-free RSS helpers for ETL processes."""

from __future__ import annotations

import json
import os
import sys
import threading
import time
from dataclasses import asdict, dataclass
from pathlib import Path

try:
    import resource
except ImportError:  # pragma: no cover - Windows has no resource module.
    resource = None


@dataclass(frozen=True)
class RSSSnapshot:
    pid: int
    timestamp_ms: int
    rss_bytes: int | None = None
    peak_rss_bytes: int | None = None
    source: str = "unavailable"

    def to_dict(self) -> dict:
        return asdict(self)


def _now_ms() -> int:
    return time.time_ns() // 1_000_000


def parse_proc_status_rss(
    text: str,
    *,
    pid: int,
    timestamp_ms: int | None = None,
    source: str | None = None,
) -> RSSSnapshot:
    """Parse VmRSS and VmHWM from Linux /proc/PID/status contents."""

    values: dict[str, int] = {}
    for line in text.splitlines():
        name, separator, raw_value = line.partition(":")
        if not separator or name not in {"VmRSS", "VmHWM"}:
            continue
        parts = raw_value.split()
        if not parts:
            raise ValueError(f"missing value for {name}")
        value = int(parts[0])
        unit = parts[1].lower() if len(parts) > 1 else "b"
        multiplier = {
            "b": 1,
            "kb": 1024,
            "mb": 1024**2,
            "gb": 1024**3,
        }.get(unit)
        if multiplier is None:
            raise ValueError(f"unsupported RSS unit for {name}: {parts[1]}")
        values[name] = value * multiplier
    if not values:
        raise ValueError("proc status contains neither VmRSS nor VmHWM")
    return RSSSnapshot(
        pid=pid,
        timestamp_ms=_now_ms() if timestamp_ms is None else timestamp_ms,
        rss_bytes=values.get("VmRSS"),
        peak_rss_bytes=values.get("VmHWM"),
        source=source or f"/proc/{pid}/status",
    )


def read_process_rss(pid: int, *, status_path: str | Path | None = None) -> RSSSnapshot:
    """Read current and peak RSS without failing when procfs is unavailable."""

    path = Path(status_path) if status_path is not None else Path(f"/proc/{pid}/status")
    try:
        return parse_proc_status_rss(
            path.read_text(encoding="utf-8"),
            pid=pid,
            source=str(path),
        )
    except (OSError, ValueError):
        return RSSSnapshot(pid=pid, timestamp_ms=_now_ms(), source=str(path))


def resource_peak_rss(*, children: bool = False, pid: int | None = None) -> RSSSnapshot:
    """Return the platform getrusage high-water mark as a fallback."""

    pid = os.getpid() if pid is None else pid
    source = f"resource.getrusage({'RUSAGE_CHILDREN' if children else 'RUSAGE_SELF'})"
    if resource is None:
        return RSSSnapshot(pid=pid, timestamp_ms=_now_ms(), source=source)
    who = resource.RUSAGE_CHILDREN if children else resource.RUSAGE_SELF
    try:
        peak = int(resource.getrusage(who).ru_maxrss)
    except (OSError, ValueError):
        return RSSSnapshot(pid=pid, timestamp_ms=_now_ms(), source=source)
    # Linux reports KiB; macOS and the BSDs report bytes.
    peak_bytes = peak if sys.platform == "darwin" or "bsd" in sys.platform else peak * 1024
    return RSSSnapshot(
        pid=pid,
        timestamp_ms=_now_ms(),
        peak_rss_bytes=peak_bytes,
        source=source,
    )


def self_rss_snapshot() -> RSSSnapshot:
    """Read this process's RSS, filling only a missing peak from getrusage."""

    current = read_process_rss(os.getpid())
    if current.peak_rss_bytes is not None:
        return current
    fallback = resource_peak_rss()
    return RSSSnapshot(
        pid=current.pid,
        timestamp_ms=current.timestamp_ms,
        rss_bytes=current.rss_bytes,
        peak_rss_bytes=fallback.peak_rss_bytes,
        source=current.source if fallback.peak_rss_bytes is None else fallback.source,
    )


class RSSMonitor:
    """Sample one child on a daemon thread and retain its last/peak values."""

    def __init__(self, pid: int, output_path: str | Path, *, interval_seconds: float = 5.0):
        if interval_seconds <= 0:
            raise ValueError("RSS sample interval must be positive")
        self.pid = pid
        self.output_path = Path(output_path)
        self.interval_seconds = interval_seconds
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._lock = threading.Lock()
        self._last: RSSSnapshot | None = None
        self._peak_bytes: int | None = None
        self._peak_source = "unavailable"

    @property
    def last_snapshot(self) -> RSSSnapshot | None:
        with self._lock:
            return self._last

    @property
    def peak_rss_bytes(self) -> int | None:
        with self._lock:
            return self._peak_bytes

    @property
    def peak_source(self) -> str:
        with self._lock:
            return self._peak_source

    def _record(self, snapshot: RSSSnapshot) -> None:
        with self._lock:
            self._last = snapshot
            candidates = [snapshot.rss_bytes, snapshot.peak_rss_bytes]
            numeric = [value for value in candidates if value is not None]
            if numeric and (self._peak_bytes is None or max(numeric) > self._peak_bytes):
                self._peak_bytes = max(numeric)
                self._peak_source = snapshot.source
            self.output_path.parent.mkdir(parents=True, exist_ok=True)
            with self.output_path.open("a", encoding="utf-8") as output:
                output.write(json.dumps(snapshot.to_dict(), sort_keys=True) + "\n")
                output.flush()

    def _run(self) -> None:
        while not self._stop.is_set():
            snapshot = read_process_rss(self.pid)
            if self._last is None or snapshot.rss_bytes is not None:
                self._record(snapshot)
            if self._stop.wait(self.interval_seconds):
                break

    def start(self) -> None:
        if self._thread is not None:
            return
        self.output_path.parent.mkdir(parents=True, exist_ok=True)
        self._thread = threading.Thread(
            target=self._run,
            name=f"rss-monitor-{self.pid}",
            daemon=True,
        )
        self._thread.start()

    def finish(self) -> None:
        """Stop sampling and persist a getrusage fallback if procfs gave no peak."""

        self._stop.set()
        if self._thread is not None:
            self._thread.join()
        if self.peak_rss_bytes is None:
            self._record(resource_peak_rss(children=True, pid=self.pid))
