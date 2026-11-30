'Ports the scheduler administration owner needs.\n\n``SchedulerAdminManager`` is the whole dependency of\n``SchedulerAdminApplication``.  In production the implementation is the legacy\n``SchedulerJobManager`` (``features/scheduler/apscheduler_manager.py``), reached\nthrough the re-export in ``features/scheduler/job_manager.py``; the Web\nlayer injects it via ``runtime.build_scheduler_admin_application``.  Keeping the\nProtocol here states that the use case depends on a manager port, not on\nAPScheduler.\n'

from __future__ import annotations

from typing import Any, Protocol


class SchedulerAdminManager(Protocol):
    def list_jobs(self) -> list[dict[str, Any]]: ...

    def set_enabled(self, job_id: str, enabled: bool) -> dict[str, Any]: ...

    def reschedule(self, job_id: str, trigger_spec: object) -> dict[str, Any]: ...

    def queue_manual_run(self, job_id: str) -> dict[str, Any]: ...

    def get_run(self, run_id: str) -> dict[str, Any]: ...


__all__ = ["SchedulerAdminManager"]
