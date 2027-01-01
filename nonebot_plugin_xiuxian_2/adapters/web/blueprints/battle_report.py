"""Admin-only read-only battle report HTTP endpoints."""

from __future__ import annotations

from flask import Blueprint, request

from ....core.player_reasons import reason_text
from ....features.battle_report.application import BattleReportApplication
from ..api import api_error, api_success
from ._common import guard


def create_blueprint(*, application=None, player_database=None, settings=None, permission) -> Blueprint:
    router = Blueprint("battle_report", __name__)

    def _app():
        if application is not None:
            return application
        if player_database is None:
            return None
        return BattleReportApplication(str(player_database))

    def _fail(res, default_subject=""):
        reason = getattr(res, "reason", "") or "battle_report_write_rejected"
        subject = getattr(res, "subject", "") or default_subject
        status = 404 if reason == "battle_report_missing" else 403 if reason == "battle_report_forbidden" else 409 if reason in {"battle_report_corrupt", "battle_report_receipt_conflict"} else 400
        message = getattr(res, "message", "") or reason_text(reason) or "战报查询未完成"
        details = dict(getattr(res, "data", None) or {}) if not getattr(res, "ok", False) else {}
        details.setdefault("reason", reason)
        details.setdefault("subject", subject)
        return api_error(reason, message, details=details, status=status)

    @router.get("/api/v1/battle-report/recent")
    @guard("admin", permission)
    def recent():
        gameplay = (request.args.get("gameplay") or "").strip()
        try:
            page = max(1, int(request.args.get("page", "1")))
            page_size = max(1, min(50, int(request.args.get("page_size", "10"))))
        except ValueError:
            return api_error("validation_error", "page 与 page_size 必须为正整数", status=400)
        viewer = (request.args.get("owner_user_id") or request.args.get("viewer_user_id") or "").strip()
        app = _app()
        if app is None:
            return api_error("service_unavailable", "战报服务未启用", status=503)
        if not viewer:
            rows = app.repository.recent_for_admin(gameplay=gameplay, limit=min(100, page * page_size))
            items = rows[(page - 1) * page_size: page * page_size]
            return api_success({"reports": items, "count": len(items), "page": page, "page_size": page_size, "total_scanned": len(rows)})
        fetch_limit = min(100, page * page_size)
        res = app.list_reports(viewer, gameplay=gameplay, limit=fetch_limit)
        if not getattr(res, "ok", False):
            return _fail(res, viewer)
        rows = list(res.data.get("reports", ()))
        start = (page - 1) * page_size
        items = rows[start:start + page_size]
        return api_success({
            "reports": items, "count": len(items), "page": page, "page_size": page_size,
            "has_more": len(rows) >= fetch_limit or len(items) == page_size and len(rows) > start + page_size,
        })

    @router.get("/api/v1/battle-report/detail")
    @guard("admin", permission)
    def detail():
        report_id = (request.args.get("report_id") or request.args.get("id") or "").strip()
        if not report_id:
            return api_error("validation_error", "缺少 report_id", status=400)
        try:
            page = max(1, int(request.args.get("page", "1")))
        except ValueError:
            return api_error("validation_error", "page 必须为正整数", status=400)
        app = _app()
        if app is None:
            return api_error("service_unavailable", "战报服务未启用", status=503)
        res = app.read("__admin_panel__", report_id, page=page, page_size=8, admin=True)
        if not getattr(res, "ok", False):
            return _fail(res, report_id)
        return api_success(res.data)

    return router


__all__ = ["create_blueprint"]
