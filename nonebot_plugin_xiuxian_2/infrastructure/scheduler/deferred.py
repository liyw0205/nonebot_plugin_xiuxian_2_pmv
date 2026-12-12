"""Deferred declarations and the neutral scheduling port for an injected backend."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, Mapping


@dataclass(frozen=True)
class _PendingJob:
    function: Callable[..., Any]
    args: tuple[Any, ...]
    kwargs: dict[str, Any]

    @property
    def job_id(self) -> str | None:
        value = self.kwargs.get("id")
        return str(value) if value is not None else None


class DeferredScheduler:
    """Preserve legacy declarations while exposing core.ports.JobScheduler."""

    def __init__(self, scheduler: Any) -> None:
        self._scheduler = scheduler
        self._pending: list[_PendingJob] = []
        self._registered: set[str] = set()
        self._active = False

    @property
    def active(self) -> bool:
        return self._active

    @property
    def pending_ids(self) -> tuple[str, ...]:
        return tuple(item.job_id for item in self._pending if item.job_id)

    @property
    def registered_ids(self) -> tuple[str, ...]:
        return tuple(sorted(self._registered))

    def scheduled_job(self, *args: Any, **kwargs: Any):
        def decorator(function: Callable[..., Any]) -> Callable[..., Any]:
            pending = _PendingJob(function, tuple(args), dict(kwargs))
            if self._active:
                self._register(pending)
            else:
                self._pending.append(pending)
            return function

        return decorator

    def add_job(self, function: Callable[..., Any] | None = None, *args: Any, **kwargs: Any):
        if function is None:
            function = kwargs.pop("func", None)
        if not callable(function):
            raise TypeError("add_job() requires a callable function")
        pending = _PendingJob(function, tuple(args), dict(kwargs))
        if not self._active:
            self._pending.append(pending)
            return None
        return self._register(pending)

    def schedule(self, job_id: str, callback: Callable[..., Any], *, trigger: Mapping[str, Any]) -> Any:
        if not isinstance(job_id, str) or not job_id.strip():
            raise ValueError("schedule() requires a nonempty job id")
        options = dict(trigger)
        kind = options.pop("type", None)
        if not isinstance(kind, str) or kind not in {"interval", "cron", "date"}:
            raise ValueError("schedule() requires an interval, cron or date trigger type")
        if "id" in options:
            raise ValueError("schedule() takes the job id separately from the trigger")
        return self.add_job(callback, kind, id=job_id, **options)

    def remove(self, job_id: str) -> bool:
        if job_id not in self._registered and job_id not in self.pending_ids:
            return False
        if job_id in self._registered and self._scheduler.get_job(job_id) is None:
            self._registered.discard(job_id)
            return False
        self.remove_job(job_id)
        return True

    def activate(self) -> None:
        if self._active:
            return
        # Retain the failed declaration and its successors for startup retry.
        while self._pending:
            self._register(self._pending[0])
            self._pending.pop(0)
        self._active = True

    def remove_job(self, job_id):
        self._pending = [pending for pending in self._pending if pending.job_id != job_id]
        result = self._scheduler.remove_job(job_id) if job_id in self._registered else None
        self._registered.discard(job_id)
        return result

    def _register(self, pending: _PendingJob):
        job_id = pending.job_id
        if job_id and job_id in self._registered:
            return self._scheduler.get_job(job_id)
        if job_id:
            existing = self._scheduler.get_job(job_id)
            if existing is not None:
                raise RuntimeError(f"duplicate legacy scheduler job id: {job_id}")
        job = self._scheduler.add_job(pending.function, *pending.args, **pending.kwargs)
        if job_id:
            self._registered.add(job_id)
        return job

    def __getattr__(self, name: str) -> Any:
        return getattr(self._scheduler, name)


__all__ = ["DeferredScheduler"]
