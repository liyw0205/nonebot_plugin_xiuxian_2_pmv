from __future__ import annotations

import logging
import time
from datetime import timedelta

from ...infrastructure.database import DatabaseUnitOfWork
from ...core.ports import JobScheduler
from .overview_sources import BUSINESS_ZONE


logger = logging.getLogger(__name__)


class DailyMaintenance:
    def __init__(self, claims, recovery, *, clock, monotonic=None):
        self.claims, self.recovery, self.clock = claims, recovery, clock
        self.monotonic = monotonic or time.monotonic
        self._claims_first = True

    def recover(self):
        deadline, processed = self.monotonic() + 10, 0

        def claims(limit):
            count = 0
            for actor, operation, scope in self.claims.repository.pending(self.clock().timestamp(), limit):
                if self.monotonic() >= deadline or count >= limit:
                    break
                try:
                    _, used = self.claims.resume(actor, operation, scope, max_steps=limit - count, deadline=deadline)
                    count += used
                except Exception:
                    logger.exception("Daily claim recovery failed: operation=%s", operation)
                    count += 1
            return count

        def recovery(limit):
            return self.recovery.recover(limit=limit, deadline=deadline)

        runners = (claims, recovery) if self._claims_first else (recovery, claims)
        self._claims_first = not self._claims_first
        for index, runner in enumerate(runners):
            if self.monotonic() >= deadline:
                break
            processed += runner(25 if index == 0 else 50 - processed)
        return processed

    def cleanup(self, *, limit=200):
        if type(limit) is not int or not 0 <= limit <= 200:
            raise ValueError("daily cleanup is limited to 200 rows")
        if not limit:
            return 0
        now = self.clock()
        cutoff = (now.astimezone(BUSINESS_ZONE).date() - timedelta(days=7)).isoformat()
        deadline, deleted = self.monotonic() + 10, 0
        # Hold both write locks while checking references; no financial or uniqueness receipts are deleted.
        with DatabaseUnitOfWork(self.claims.repository.database, immediate=True, require_exists=True, timeout=3) as unit:
            unit.attach_database(self.recovery.entitlements.database, "player_data")
            unit.execute("UPDATE player_data.daily_task_history SET progress=progress WHERE 0")
            rows = unit.query_all("SELECT h.user_id,h.period,h.task_key FROM player_data.daily_task_history AS h "
                                  "WHERE h.period<? AND NOT EXISTS(SELECT 1 FROM player_data.daily_task_entitlements AS e "
                                  "WHERE e.user_id=h.user_id AND e.period=h.period AND e.task_key=h.task_key AND e.status='reserved') "
                                  "AND NOT EXISTS(SELECT 1 FROM player_data.task_reward_claim_reservations AS r "
                                  "WHERE r.user_id=h.user_id AND r.cycle='daily' AND r.period=h.period AND r.task_key=h.task_key) "
                                  "AND NOT EXISTS(SELECT 1 FROM daily_claim_batches AS b WHERE b.user_id=h.user_id "
                                  "AND b.status IN ('prepared','running','retryable')) "
                                  "AND NOT EXISTS(SELECT 1 FROM daily_recovery_operations AS o,json_each(o.plan_json,'$.projects') AS p "
                                  "WHERE o.user_id=h.user_id AND json_extract(p.value,'$.period')=h.period "
                                  "AND json_extract(p.value,'$.task_key')=h.task_key AND "
                                  "(o.state IN ('prepared','reserved','financial_applied') OR (o.state='rejected' AND o.release_pending=1))) "
                                  "ORDER BY h.period,h.user_id,h.task_key LIMIT ?", (cutoff, limit))
            for row in rows:
                if self.monotonic() >= deadline:
                    break
                deleted += unit.execute("DELETE FROM player_data.daily_task_history WHERE user_id=? AND period=? AND task_key=?",
                                        (row["user_id"], row["period"], row["task_key"])).rowcount
            if deleted < limit and self.monotonic() < deadline:
                previews = unit.query_all("SELECT token FROM daily_recovery_previews AS p WHERE p.expires_at<=? "
                                          "AND p.state IN ('available','cancelled') AND NOT EXISTS("
                                          "SELECT 1 FROM daily_recovery_operations AS o WHERE o.preview_token=p.token) "
                                          "ORDER BY p.expires_at,p.token LIMIT ?", (int(now.timestamp()), limit - deleted))
                for row in previews:
                    if self.monotonic() >= deadline:
                        break
                    deleted += unit.execute("DELETE FROM daily_recovery_previews WHERE token=?", (row["token"],)).rowcount
        return deleted


def register_daily_jobs(bridge: JobScheduler | None, maintenance):
    import asyncio

    async def recover(scheduled_at=None):
        return await asyncio.to_thread(maintenance.recover)

    async def cleanup(scheduled_at=None):
        return await asyncio.to_thread(maintenance.cleanup)

    handlers = {"daily.recover": recover, "daily.cleanup": cleanup}
    if bridge is not None:
        for job_id, handler in handlers.items():
            bridge.schedule(job_id, handler, trigger={
                "type": "interval", "seconds": 30 if job_id == "daily.recover" else 300,
                "max_instances": 1, "coalesce": True, "misfire_grace_time": 60,
            })
    return handlers
