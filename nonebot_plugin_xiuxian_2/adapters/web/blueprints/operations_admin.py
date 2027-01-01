"""Admin-only operations monitoring, player inspection and economy analysis."""

from __future__ import annotations

from flask import Blueprint, render_template, request

from ..api import api_error, api_success
from ._common import guard


def _parse_positive_int(raw: str | None, default: int, *, minimum: int = 1, maximum: int = 100) -> int:
    if raw is None or raw == "":
        return default
    value = int(raw)
    if value < minimum or value > maximum:
        raise ValueError("数值超出允许范围")
    return value


def create_blueprint(*, context=None, permission=None) -> Blueprint:
    router = Blueprint("operations_admin", __name__, template_folder="../../panel_templates")
    resolver = permission or (lambda _required: False)

    @router.get("/pages/players")
    @guard("admin", resolver)
    def players_page():
        return render_template("player_overview.html")

    @router.get("/pages/inspection")
    @guard("admin", resolver)
    def inspection_page():
        return render_template("inspection_report.html")

    @router.get("/pages/economy-analytics")
    @guard("admin", resolver)
    def economy_page():
        return render_template("economy_analytics.html")

    @router.get("/api/v1/admin/monitor-ops")
    @guard("admin", resolver)
    def monitor_ops_api():
        from ....features.status.operations_monitor import collect_monitoring
        return api_success(collect_monitoring(context))

    @router.get("/api/v1/admin/players/search")
    @guard("admin", resolver)
    def players_search_api():
        from ....features.status.player_inspection import search_players
        query = str(request.args.get("query") or "").strip()
        if len(query) > 64:
            raise ValueError("搜索内容过长")
        page = _parse_positive_int(request.args.get("page"), 1, maximum=100000)
        page_size = _parse_positive_int(request.args.get("page_size"), 20, maximum=100)
        return api_success(search_players(context, query, page=page, page_size=page_size))

    @router.get("/api/v1/admin/players/<path:user_id>")
    @guard("admin", resolver)
    def player_detail_api(user_id: str):
        from ....features.status.player_inspection import inspect_player
        user_id = str(user_id or "").strip()
        if not user_id or len(user_id) > 128:
            return api_error("validation_error", "无效的角色标识", status=400)
        return api_success(inspect_player(context, user_id))

    @router.get("/api/v1/admin/inspection")
    @guard("admin", resolver)
    def inspection_api():
        from ....features.status.consistency_inspection import run_inspection
        raw = str(request.args.get("checks") or "").strip()
        checks = tuple(item.strip() for item in raw.split(",") if item.strip()) if raw else None
        sample_limit = _parse_positive_int(request.args.get("sample_limit"), 50, maximum=100)
        return api_success(run_inspection(context, checks=checks, sample_limit=sample_limit))

    @router.get("/api/v1/admin/economy-analytics")
    @guard("admin", resolver)
    def economy_analytics_api():
        from ....features.economy_ledger.analytics import analyze_economy
        start = str(request.args.get("start_date") or "").strip() or None
        end = str(request.args.get("end_date") or "").strip() or None
        days = _parse_positive_int(request.args.get("days"), 14, maximum=90)
        return api_success(analyze_economy(context, start_date=start, end_date=end, days=days))

    return router


__all__ = ["create_blueprint"]
