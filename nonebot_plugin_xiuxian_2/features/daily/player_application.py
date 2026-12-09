from __future__ import annotations

from ...core.errors import DomainError
from ...infrastructure.database import DatabaseUnitOfWork
from .application import DailyClaimApplication
from .messages import claim_message, explanation, message, overview_message, recovery_message


class _EnabledSource:
    def __init__(self, source, enabled):
        self.source, self.enabled = source, enabled

    def prepare(self, actor):
        if not self.enabled():
            raise DomainError("source_disabled", "source is disabled", {"reason": "source_disabled", "subject": "source"})
        return self.source.prepare(actor)

    def claim(self, *args):
        return self.source.claim(*args)


class DailyPlayerApplication:
    def __init__(self, claims, recovery, overview, *, enabled=None):
        self.claims, self.recovery, self.overview = claims, recovery, overview
        self.enabled = enabled or (lambda: True)

    def read(self, actor, category, page, *, profile=None):
        self._enabled()
        return overview_message(self.overview.read(actor, category, page, profile=profile))

    def _enabled(self):
        if not self.enabled():
            raise DomainError("daily_relief_disabled", "daily relief is disabled", {"reason": "daily_relief_disabled", "subject": "daily"})

    def claim(self, actor, operation_id, scope):
        self._enabled()
        sources = {key: _EnabledSource(source, lambda key=key: self.overview.enabled(key)) for key, source in self.claims.sources.items()}
        app = DailyClaimApplication(self.claims.repository, sources, clock=self.claims.clock, monotonic=self.claims.monotonic)
        return claim_message(app.claim(actor, operation_id, scope))

    def preview(self, actor, scope):
        self._enabled()
        return recovery_message(self.recovery.preview(actor, scope))

    def confirm(self, actor, operation_id, token):
        self._enabled()
        return recovery_message(self.recovery.confirm(actor, operation_id, token))

    def cancel(self, actor):
        return recovery_message(self.recovery.cancel(actor))

    def history(self, actor, page):
        if type(page) is not int or not 1 <= page <= 10000:
            raise ValueError("daily history page must be from 1 to 10000")
        with DatabaseUnitOfWork(self.claims.repository.database, read_only=True, require_exists=True) as unit:
            rows = unit.query_all("SELECT '领取' AS kind,operation_id,status AS state,updated_at,scope,reason FROM "
                                  "(SELECT operation_id,status,updated_at,scope,'' AS reason FROM daily_claim_batches WHERE namespace=? AND user_id=?) "
                                  "UNION ALL SELECT '追回',operation_id,state,updated_at,'all',reason FROM daily_recovery_operations "
                                  "WHERE namespace=? AND user_id=? ORDER BY updated_at DESC,operation_id LIMIT 6 OFFSET ?",
                                  (actor.namespace, actor.user_id, actor.namespace, actor.user_id, (page - 1) * 5))
        lines = [f"修行领取记录  第{page}页"]
        states = {"completed": "已完成", "partial": "部分未领取", "prepared": "正在处理", "running": "正在处理",
                  "retryable": "待核对", "reserved": "正在处理", "financial_applied": "费用奖励已入账，记录待确认", "rejected": "未完成"}
        for row in rows[:5]:
            lines.append(f"{row['kind']} · {states[row['state']]}")
            if row["reason"]:
                lines.append(explanation(row["reason"]))
        if not rows:
            lines.append("本页没有领取或追回记录。")
        links = []
        if page > 1:
            links.append(("上一页", f"修行领取记录 {page - 1}"))
        if len(rows) > 5:
            links.append(("下一页", f"修行领取记录 {page + 1}"))
        return message(lines, links=links, buttons=(("今日", "今日修行"), ("领取", "修行领取")))
