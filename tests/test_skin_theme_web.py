from __future__ import annotations

from datetime import date
import importlib
import io
import contextlib

import tests  # noqa: F401 - isolate data paths
import nonebot
import pytest

with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
    try:
        nonebot.get_driver()
    except ValueError:
        nonebot.init(command_start={""})

from nonebot_plugin_xiuxian_2.features.skins import global_theme as gt
from nonebot_plugin_xiuxian_2.features.skins.migrations import apply_skins_global_overrides
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork

importlib.import_module("nonebot_plugin_xiuxian_2.adapters.web.server")
from nonebot_plugin_xiuxian_2.adapters.web.server import app

CSRF = "skin-theme-test-csrf"


@pytest.fixture
def client(tmp_path, monkeypatch):
    db = tmp_path / "player.db"
    with DatabaseUnitOfWork(db) as uow:
        apply_skins_global_overrides(uow)
    gt.configure_global_theme_database(str(db))
    gt.set_today_provider_for_tests(date(2026, 12, 24))
    monkeypatch.setitem(app.config, "TESTING", True)
    monkeypatch.setitem(app.config, "SECRET_KEY", "skin-theme-test-secret")
    monkeypatch.setitem(app.config, "WEB_REQUIRE_CSRF", False)
    c = app.test_client()
    with c.session_transaction() as sess:
        sess["admin_id"] = "test-admin"
        sess["_csrf_token"] = CSRF
    yield c
    gt.set_today_provider_for_tests(None)
    gt.configure_global_theme_database("")


def test_skin_theme_page_renders_and_endpoints_declared(client):
    from nonebot_plugin_xiuxian_2.adapters.web.access import undeclared_endpoints
    undeclared = undeclared_endpoints(app)
    assert not {"skin_theme_page", "skin_theme_apply", "skin_theme_set_slot", "skin_theme_clear"} & undeclared

    r = client.get("/skin_theme")
    assert r.status_code == 200
    html = r.get_data(as_text=True)
    assert "全局皮肤主题" in html
    assert "一键套用主题套装" in html
    assert "排行榜（全服公共）" in html


def test_apply_theme_batch_clear_and_per_slot_set(client):
    # Batch apply to rank + 日常 for 3 days
    r = client.post("/skin_theme/apply", data={
        "_csrf_token": CSRF,
        "theme_name": "中秋拜月",
        "days": "3",
        "slots": ["rank", "日常"],
    }, follow_redirects=True)
    assert r.status_code == 200
    html = r.get_data(as_text=True)
    assert "已设置全局主题「中秋拜月」" in html
    assert "2026-12-27" in html

    # Apply single slot override on 宗门
    r2 = client.post("/skin_theme/set_slot", data={
        "_csrf_token": CSRF,
        "slot": "宗门",
        "skin_name": "青云志",
        "days": "5",
    }, follow_redirects=True)
    assert r2.status_code == 200 and "已设置全局主题" in r2.get_data(as_text=True)

    # Clear batch for 中秋拜月 only; 宗门 remains
    active = gt.list_active_overrides()
    bid = active["rank"].batch_id
    r3 = client.post("/skin_theme/clear", data={
        "_csrf_token": CSRF, "batch_id": bid,
    }, follow_redirects=True)
    assert r3.status_code == 200
    after = gt.list_active_overrides()
    assert "rank" not in after and "日常" not in after
    assert "宗门" in after

    # Clear all
    client.post("/skin_theme/clear", data={"_csrf_token": CSRF, "all": "1"})
    assert gt.list_active_overrides() == {}


def test_skin_theme_page_layout_has_no_nested_forms_or_missing_utility_classes(client):
    from html.parser import HTMLParser

    class FormNestingChecker(HTMLParser):
        def __init__(self):
            super().__init__()
            self.depth = 0
            self.max_depth = 0

        def handle_starttag(self, tag, attrs):
            if tag == "form":
                self.depth += 1
                self.max_depth = max(self.max_depth, self.depth)

        def handle_endtag(self, tag):
            if tag == "form":
                self.depth = max(0, self.depth - 1)

    r = client.get("/skin_theme")
    assert r.status_code == 200
    html = r.get_data(as_text=True)
    checker = FormNestingChecker()
    checker.feed(html)
    assert checker.max_depth <= 1, "页面中存在嵌套 <form>，会破坏浏览器 DOM 卡片布局"
    # Avoid classes that do not exist in panel_static CSS and caused unstyled cards/inputs
    assert 'class="form-control"' not in html and 'class="table"' not in html
    assert "sk-card" in html and "sk-slot-card" in html
    # Fragment mode (sidebar SPA switch) must also render the self-contained styles
    frag = client.get("/skin_theme", headers={"X-Xiuxian-Fragment": "1"})
    assert frag.status_code == 200
    payload = frag.get_json()
    assert "<style>" in payload["content"] and "sk-slot-card" in payload["content"]
