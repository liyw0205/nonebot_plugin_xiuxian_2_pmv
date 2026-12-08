from __future__ import annotations

from datetime import datetime
import re
import shlex
from threading import Lock
from time import monotonic
from typing import Any, Callable

_AUTO_PSUTIL = object()
_SECRET_ARGUMENT = re.compile(r"(?:token|password|passwd|secret|api[_-]?key|authorization|cookie|credential)", re.I)


def _display_command(arguments: list[str]) -> str:
    safe = []
    hide_next = False
    for argument in arguments:
        if hide_next:
            safe.append("[redacted]")
            hide_next = False
            continue
        key, separator, value = argument.partition("=")
        if _SECRET_ARGUMENT.search(key) and (key.startswith("-") or separator):
            safe.append(key + "=[redacted]" if separator else key)
            hide_next = not separator
        else:
            safe.append(argument)
    return shlex.join(safe)


def _optional_psutil() -> Any | None:
    try:
        import psutil
    except ImportError:
        return None
    return psutil


class ProcessInfoProvider:
    """Collect memory leaders and sample CPU without blocking each process."""

    def __init__(
        self,
        *,
        psutil_module: Any = _AUTO_PSUTIL,
        now: Callable[[], datetime] = datetime.now,
        from_timestamp: Callable[[float], datetime] = datetime.fromtimestamp,
        clock: Callable[[], float] = monotonic,
    ) -> None:
        self._psutil = _optional_psutil() if psutil_module is _AUTO_PSUTIL else psutil_module
        self._now = now
        self._from_timestamp = from_timestamp
        self._clock = clock
        self._samples: dict[tuple[int, float], tuple[float, float]] = {}
        self._sample_lock = Lock()

    @property
    def available(self) -> bool:
        return self._psutil is not None

    def snapshot(self, limit: int = 5) -> list[dict[str, Any]]:
        if self._psutil is None or limit <= 0:
            return []

        processes = []
        for process in self._psutil.process_iter(["pid", "name", "memory_percent", "create_time"]):
            try:
                memory_mb = process.memory_info().rss / 1024 / 1024
                processes.append(
                    ({
                        "pid": process.pid,
                        "name": process.name(),
                        "memory": f"{memory_mb:.1f}MB",
                        "memory_mb": round(memory_mb, 1),
                    }, process, memory_mb)
                )
            except Exception:
                continue

        processes.sort(key=lambda item: item[2], reverse=True)
        rows = []
        samples = {}
        with self._sample_lock:
            for row, process, _ in processes[:limit]:
                row.update(time="--", started_at=None, runtime_seconds=None, cpu_percent=None, command=None)
                try:
                    timestamp = process.create_time()
                    created_at = self._from_timestamp(timestamp)
                    run_time = self._now() - created_at
                    row.update(time=str(run_time).split(".")[0], started_at=created_at.isoformat(timespec="seconds"),
                               runtime_seconds=max(0, int(run_time.total_seconds())))
                    times = process.cpu_times()
                    total = times.user + times.system
                    measured_at = self._clock()
                    key = (process.pid, timestamp)
                    previous = self._samples.get(key)
                    samples[key] = (measured_at, total)
                    if previous and measured_at > previous[0] and total >= previous[1]:
                        row["cpu_percent"] = round(100 * (total - previous[1]) / (measured_at - previous[0]), 1)
                except Exception:
                    pass
                try:
                    row["command"] = _display_command(process.cmdline()) or None
                except Exception:
                    pass
                rows.append(row)
            # Retain only this snapshot's leaders, including process start time to avoid PID reuse.
            self._samples = samples
        return rows


__all__ = ["ProcessInfoProvider"]
