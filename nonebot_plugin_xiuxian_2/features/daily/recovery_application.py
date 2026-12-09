from __future__ import annotations

import logging
import re
import secrets
import sqlite3
import time
import uuid

from ...core.errors import DomainError
from .domain import DailyActor
from .history_evidence import RecoveryRule
from .recovery_domain import RecoveryOperation, RecoveryPreview, amount, reject, rule_fingerprint, selection, yesterday
from .recovery_entitlements import DailyRecoveryEntitlements
from .recovery_repository import DailyRecoveryRepository

logger = logging.getLogger(__name__)


class DailyRecoveryApplication:
    def __init__(self, repository: DailyRecoveryRepository, entitlements: DailyRecoveryEntitlements,
                 *, clock=None, monotonic=None, enabled=None, rules=None, preview_seconds=None, tokens=None) -> None:
        self.repository = repository
        self.entitlements = entitlements
        self.clock = clock or time.time
        self.monotonic = monotonic or time.monotonic
        self.enabled = enabled or (lambda: False)
        self.rules = rules or RecoveryRule
        self.preview_seconds = preview_seconds or (lambda: 300)
        self.tokens = tokens or (lambda: secrets.token_hex(16))

    def _fingerprint(self) -> str:
        return rule_fingerprint(self.rules(), self.preview_seconds())

    def preview(self, actor: DailyActor, project_keys="all") -> RecoveryPreview | RecoveryOperation:
        keys = selection(project_keys)
        active = self.repository.active(actor)
        if active:
            return active
        if self.enabled() is not True:
            reject("daily_recovery_disabled")
        now = int(self.clock())
        period = yesterday(now)
        lifetime = self.preview_seconds()
        fingerprint = rule_fingerprint(self.rules(), lifetime)
        items, failures = self.entitlements.preview(actor.user_id, period, keys, all_projects=project_keys == "all")
        if not items:
            return RecoveryPreview(actor, "", period, "unavailable", 0, failures=failures)
        plan = dict(period=period, rules_fingerprint=fingerprint, projects=items,
                    cost_text=str(sum(amount(item["cost_text"]) for item in items)),
                    reward_text=str(sum(amount(item["reward_text"]) for item in items)))
        for _ in range(3):
            token = self.tokens()
            self._token(token)
            try:
                return self.repository.create_preview(actor, token, plan, failures, now, now + lifetime)
            except sqlite3.IntegrityError as exc:
                if "daily_recovery_previews.token" not in str(exc):
                    raise
            except DomainError as exc:
                if exc.code != "daily_recovery_token_collision":
                    raise
        raise RuntimeError("could not allocate a unique daily recovery preview")

    @staticmethod
    def _token(token) -> None:
        if type(token) is not str or re.fullmatch(r"[0-9a-f]{32}", token) is None:
            reject("daily_recovery_token_invalid")

    def _current_token(self, actor: DailyActor) -> str:
        preview = self.repository.current_preview(actor)
        if preview is None:
            reject("daily_recovery_preview_missing")
        return preview.token

    def confirm(self, actor: DailyActor, operation_id: str, token: str | None = None) -> RecoveryOperation:
        if type(operation_id) is not str or not operation_id.strip():
            raise ValueError("a nonempty recovery confirmation request is required")
        token = token if token is not None else self._current_token(actor)
        self._token(token)
        now = int(self.clock())
        operation = self.repository.bind(actor, operation_id, token, now=now, period=yesterday(now),
                                         rules_fingerprint=self._fingerprint, enabled=self.enabled)
        return self.resume(actor, operation.operation_id)

    def cancel(self, actor: DailyActor, token: str | None = None):
        token = token if token is not None else self._current_token(actor)
        self._token(token)
        return self.repository.cancel(actor, token)

    def resume(self, actor: DailyActor, operation_id: str, *, deadline: float | None = None) -> RecoveryOperation:
        operation = self.repository.get(actor, operation_id)
        if operation is None:
            raise ValueError("daily recovery operation is missing")
        if operation.state == "completed":
            self.repository.financial_result(actor, operation_id)
            return operation
        if operation.state == "rejected" and not operation.release_pending:
            return operation
        deadline = min(deadline if deadline is not None else float("inf"), self.monotonic() + 10)
        if self.monotonic() >= deadline:
            return operation
        lease = uuid.uuid4().hex
        if not self.repository.acquire(operation_id, lease, int(self.clock())):
            return self.repository.get(actor, operation_id)
        release_lease = True
        try:
            for _ in range(5):
                if self.monotonic() >= deadline:
                    break
                operation = self.repository.get(actor, operation_id)
                if operation.state == "prepared":
                    try:
                        self.repository.reserve_entitlements(operation_id, lease, int(self.clock()), self.entitlements.reserve)
                    except DomainError as exc:
                        if exc.code in {"daily_recovery_entitlement_write_rejected", "daily_recovery_entitlement_mismatch",
                                        "daily_recovery_receipt_write_rejected", "daily_recovery_lease_lost", "daily_recovery_stage_conflict"}:
                            raise
                        self.repository.reject(operation_id, lease, int(self.clock()), exc)
                elif operation.state == "reserved":
                    self.entitlements.verify(actor.user_id, operation_id, operation.plan)
                    self.repository.apply_financial(operation_id, lease, int(self.clock()))
                elif operation.state == "financial_applied":
                    result = self.repository.financial_result(actor, operation_id)
                    self.entitlements.finalize(actor.user_id, operation_id, operation.plan, result)
                    self.repository.complete(operation_id, lease, int(self.clock()))
                elif operation.state == "rejected" and operation.release_pending:
                    # Rejection is durable in game before any player rights are released.
                    self.entitlements.release(actor.user_id, operation_id, operation.plan)
                    self.repository.finish_release(operation_id, lease, int(self.clock()))
                else:
                    break
        except Exception as exc:
            if isinstance(exc, DomainError) and exc.code == "daily_recovery_lease_lost":
                return self.repository.get(actor, operation_id)
            reference = uuid.uuid4().hex[:12]
            reason = str(exc.details.get("reason") or exc.code) if isinstance(exc, DomainError) else "daily_recovery_retry_required"
            subject = str(exc.details.get("subject") or "operation") if isinstance(exc, DomainError) else "operation"
            logger.exception("Daily recovery needs reconciliation: operation=%s reference=%s", operation_id, reference)
            try:
                self.repository.retry(operation_id, lease, int(self.clock()), reason=reason, subject=subject, reference=reference)
            except Exception:
                release_lease = False
                logger.exception("Daily recovery retry checkpoint failed: operation=%s reference=%s", operation_id, reference)
        finally:
            if release_lease:
                self.repository.release_lease(operation_id, lease, int(self.clock()))
        return self.repository.get(actor, operation_id)

    def recover(self, *, deadline: float | None = None, limit: int = 50) -> int:
        if type(limit) is not int or not 0 <= limit <= 50:
            raise ValueError("at most 50 recovery operations may be processed")
        deadline = min(deadline if deadline is not None else float("inf"), self.monotonic() + 10)
        processed = 0
        if limit == 0 or self.monotonic() >= deadline:
            return processed
        for operation in self.repository.pending(int(self.clock()), limit):
            if self.monotonic() >= deadline:
                break
            self.resume(operation.actor, operation.operation_id, deadline=deadline)
            processed += 1
        return processed
