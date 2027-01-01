from __future__ import annotations

import tempfile
from pathlib import Path

import pytest

from nonebot_plugin_xiuxian_2.bootstrap import build_runtime_context
from nonebot_plugin_xiuxian_2.bootstrap.platform_manifest import FEATURE
from nonebot_plugin_xiuxian_2.adapters.web.app import create_app

ADMIN_ROUTES = (
    "/pages/players",
    "/pages/inspection",
    "/pages/economy-analytics",
    "/api/v1/admin/monitor-ops",
    "/api/v1/admin/players/search?query=测试",
    "/api/v1/admin/players/u-test",
    "/api/v1/admin/inspection",
    "/api/v1/admin/economy-analytics",
)


@pytest.fixture
def web_app():
    with tempfile.TemporaryDirectory(prefix="xiuxian-ops-routes-") as directory:
        context = build_runtime_context(data_dir=directory)
        app = create_app(context=context)
        yield app


def test_new_routes_declared_admin_in_manifest():
    declared = {(route.path, method): route.permission for route in FEATURE.routes for method in route.methods}
    assert declared[("/pages/players", "GET")] == "admin"
    assert declared[("/pages/inspection", "GET")] == "admin"
    assert declared[("/pages/economy-analytics", "GET")] == "admin"
    assert declared[("/api/v1/admin/monitor-ops", "GET")] == "admin"
    assert declared[("/api/v1/admin/players/search", "GET")] == "admin"
    assert declared[("/api/v1/admin/players/<path:user_id>", "GET")] == "admin"
    assert declared[("/api/v1/admin/inspection", "GET")] == "admin"
    assert declared[("/api/v1/admin/economy-analytics", "GET")] == "admin"


def test_unauthenticated_requests_are_denied(web_app):
    client = web_app.test_client()
    for url in ADMIN_ROUTES:
        response = client.get(url)
        assert response.status_code in (302, 403), (url, response.status_code)
        assert b"traceback" not in response.data.lower()


def test_navigation_links_resolve_and_invalid_params_return_400(web_app):
    with web_app.test_client() as client:
        with client.session_transaction() as session:
            session["role"] = "admin"
            session["admin_id"] = "admin-test"
        from flask import render_template
        with web_app.test_request_context("/pages/players"):
            shell_html = render_template("player_overview.html").encode("utf-8")
        for text in ("玩家综合查询", "只读巡检", "经济分析"):
            assert text.encode("utf-8") in shell_html
        for bad in (
            "/api/v1/admin/players/search?page=0",
            "/api/v1/admin/players/search?page_size=999",
            "/api/v1/admin/inspection?sample_limit=0",
            "/api/v1/admin/economy-analytics?days=0",
            "/api/v1/admin/economy-analytics?days=500",
            "/api/v1/admin/players/%20",
        ):
            response = client.get(bad)
            assert response.status_code == 400, (bad, response.status_code)


def test_admin_pages_render_with_full_migrations(tmp_path):
    import nonebot
    nonebot.init()
    from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, MigrationRunner
    from nonebot_plugin_xiuxian_2.plugin import build_migrations, migrations_for_database

    context = build_runtime_context(data_dir=str(tmp_path))
    for spec in context.database.specs():
        with DatabaseUnitOfWork(spec.path, immediate=True) as uow:
            MigrationRunner(migrations_for_database(build_migrations(), spec.key)).apply(uow)
    app = create_app(context=context)
    with app.test_client() as client:
        with client.session_transaction() as session:
            session["role"] = "admin"
            session["admin_id"] = "admin-test"
        for url in ("/pages/players", "/pages/inspection", "/pages/economy-analytics"):
            response = client.get(url)
            assert response.status_code == 200 and response.content_type.startswith("text/html"), url
            assert "mqqapi://" not in response.get_data(as_text=True)
