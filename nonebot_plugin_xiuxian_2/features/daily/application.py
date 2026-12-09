from __future__ import annotations

import logging
import time
import uuid
from typing import Mapping

from ...core.errors import DomainError
from .domain import CLAIM_SOURCES, TERMINAL_STEPS, ClaimBatch, ClaimSource, ClaimStepResult, DailyActor, PrepareFailure
from .repository import DailyClaimRepository


logger = logging.getLogger(__name__)


class DailyClaimApplication:
    def __init__(self, repository: DailyClaimRepository, sources: Mapping[str, ClaimSource],
                 *, clock=None, monotonic=None) -> None:
        if set(sources) - set(CLAIM_SOURCES):
            raise ValueError("unknown daily claim source")
        self.repository = repository
        self.sources = dict(sources)
        self.clock = clock or time.time
        self.monotonic = monotonic or time.monotonic

    def claim(self, actor: DailyActor, operation_id: str, scope: str = "all") -> ClaimBatch:
        if not operation_id.strip() or scope not in {"all", *self.sources}:
            raise ValueError("a nonempty operation and available source are required")
        previous = self.repository.get(actor, operation_id, scope)
        if previous is None:
            plans = []
            failures = []
            for key in CLAIM_SOURCES:
                if key not in self.sources or scope not in {"all", key}:
                    continue
                try:
                    prepared = tuple(self.sources[key].prepare(actor))
                    if any(plan.source_key != key for plan in prepared):
                        raise ValueError("source prepared another source's claim")
                except DomainError as exc:
                    failures.append(PrepareFailure(
                        key, str(exc.details.get("reason") or exc.code), str(exc.details.get("subject") or key),
                    ))
                    continue
                except Exception:
                    reference = uuid.uuid4().hex[:12]
                    logger.exception("Daily preparation failed: operation=%s source=%s reference=%s", operation_id, key, reference)
                    failures.append(PrepareFailure(key, "daily_source_prepare_failed", key, reference))
                    continue
                plans.extend(prepared)
            self.repository.create(actor, operation_id, scope, plans, self.clock(), prepare_failures=failures)
        return self.resume(actor, operation_id, scope)[0]

    def resume(self, actor: DailyActor, operation_id: str, scope: str, *,
               max_steps: int = 50, deadline: float | None = None) -> tuple[ClaimBatch, int]:
        if not 0 <= max_steps <= 50:
            raise ValueError("at most 50 steps may be resumed per batch")
        batch = self.repository.get(actor, operation_id, scope)
        if batch is None:
            raise ValueError("daily claim batch is missing")
        if batch.status in {"completed", "partial"} or max_steps == 0:
            return batch, 0
        deadline = min(deadline if deadline is not None else float("inf"), self.monotonic() + 10)
        token = uuid.uuid4().hex
        if not self.repository.acquire(operation_id, token, self.clock(), 30):
            return self.repository.get(actor, operation_id, scope), 0
        processed = 0
        try:
            # Reload after acquiring: another worker may have completed steps since our read.
            batch = self.repository.get(actor, operation_id, scope)
            for step in batch.steps:
                if step["status"] in TERMINAL_STEPS:
                    continue
                if processed >= max_steps or self.monotonic() >= deadline:
                    break
                source = self.sources.get(step["source_key"])
                if source is None:
                    result = ClaimStepResult("retryable", reason="daily_source_unavailable", subject=step["source_key"])
                else:
                    try:
                        result = source.claim(actor, step["child_operation_id"], step["payload"])
                    except DomainError as exc:
                        result = ClaimStepResult(
                            "retryable", reason=str(exc.details.get("reason") or exc.code),
                            subject=str(exc.details.get("subject") or step["source_key"]),
                        )
                    except Exception:
                        # The source may already have committed. Its receipt decides on recovery.
                        logger.exception("Daily claim source failed: operation=%s source=%s", operation_id, step["source_key"])
                        result = ClaimStepResult("retryable", reason="daily_source_retry_required", subject=step["source_key"])
                processed += 1
                if not self.repository.save_step(operation_id, token, step["child_operation_id"], result, self.clock()):
                    break
        finally:
            self.repository.release(operation_id, token, self.clock())
        return self.repository.get(actor, operation_id, scope), processed

    def recover(self) -> int:
        deadline = self.monotonic() + 10
        processed = 0
        for actor, operation, scope in self.repository.pending(self.clock()):
            if processed >= 50 or self.monotonic() >= deadline:
                break
            _, count = self.resume(actor, operation, scope, max_steps=50 - processed, deadline=deadline)
            processed += count
        return processed
