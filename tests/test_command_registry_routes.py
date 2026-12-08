from __future__ import annotations

from html.parser import HTMLParser

import tests  # Establish isolated data paths before importing plugin modules.
import nonebot
import pytest
from unittest.mock import Mock, patch

nonebot.init()

from nonebot_plugin_xiuxian_2.features.admin.command_control_application import AdminCommandControlApplication
from nonebot_plugin_xiuxian_2.features.admin.command_control_repository import AdminCommandControlRepository
from nonebot_plugin_xiuxian_2.adapters.web.server import app
from nonebot_plugin_xiuxian_2.adapters.web import core
from nonebot_plugin_xiuxian_2.adapters.web import command_registry_web as routes


REGISTRY = {
    "灵石": "xiuxian_base", "修仙签到": "xiuxian_base",
    "修炼": "xiuxian_training", "闭关": "xiuxian_training", "我的修仙信息": "xiuxian_info",
    "虚神界帮助": "xiuxian_impart", "虚神界修炼": "xiuxian_impart_pk", "虚神界闭关": "xiuxian_impart_pk",
    "传承祈愿": "xiuxian_impart", "传承背包": "xiuxian_impart",
    "虚空幻境": "xiuxian_void_realm", "幻境帮助": "xiuxian_void_realm", "幻境PVP": "xiuxian_void_realm",
    "指令禁用": "xiuxian_admin",
}
ALIASES = {"钱包": "灵石", "签到": "修仙签到", "管理禁用": "指令禁用"}
CSRF_TOKEN = "command-registry-test-token"


@pytest.fixture
def command_registry_client(tmp_path, monkeypatch):
    repository = AdminCommandControlRepository(tmp_path / "command_disable.json")
    repository.sync_command_registry(REGISTRY, aliases=ALIASES)
    monkeypatch.setattr(core, "ADMIN_IDS", {"test-admin"})
    monkeypatch.setitem(app.config, "TESTING", True)
    monkeypatch.setitem(app.config, "SECRET_KEY", "command-registry-test-secret")
    application_factory = Mock(return_value=AdminCommandControlApplication(repository))
    monkeypatch.setattr(routes, "AdminCommandControlApplication", application_factory)
    return app.test_client(), repository, application_factory


def _login(client, admin="test-admin"):
    with client.session_transaction() as session:
        session["admin_id"] = admin
        session["_csrf_token"] = CSRF_TOKEN


def _post(client, path, payload):
    return client.post(path, json=payload, headers={"X-CSRF-Token": CSRF_TOKEN})


def _assert_api_error(response, message, status=400):
    assert response.status_code == status
    body = response.get_json()
    assert body["success"] is False
    assert message in body["error"]


def _page_counts(html):
    class Counts(HTMLParser):
        def __init__(self):
            super().__init__()
            self.values = {}
            self.key = None

        def handle_starttag(self, tag, attrs):
            if tag == "span" and "data-cmd-count" in dict(attrs):
                self.key = dict(attrs)["data-cmd-count"]

        def handle_data(self, data):
            if self.key is not None:
                self.values[self.key] = int(data)

        def handle_endtag(self, tag):
            if tag == "span":
                self.key = None

    parser = Counts()
    parser.feed(html)
    return parser.values


def test_registry_page_auth_gameplay_categories_and_filtered_scope(command_registry_client):
    client, repository, factory = command_registry_client
    assert client.get("/command_registry").status_code == 302
    factory.assert_not_called()
    _login(client)
    groups = {group["category"]: group for group in routes._command_list_groups(repository.collect_command_list_rows())}
    assert {cmd["name"] for cmd in groups["cultivation"]["commands"]} == {"灵石", "修仙签到", "修炼", "闭关", "我的修仙信息"}
    assert {cmd["name"] for cmd in groups["virtual_god"]["commands"]} == {"虚神界帮助", "虚神界修炼", "虚神界闭关"}
    assert {cmd["name"] for cmd in groups["inheritance"]["commands"]} == {"传承祈愿", "传承背包"}
    body = client.get("/command_registry").get_data(as_text=True)
    assert _page_counts(body) == {"categories": 4, "total": 13, "disabled": 0}
    assert "data-module" not in body
    assert 'id="commandCategories"' in body and 'data-ui-tabs' in body
    assert 'form="commandRegistrySearch"' in body
    assert '<select id="cmdCategory"' not in body
    assert '<details class="cmd-mod-group"' not in body
    assert "当前筛选" in body and "names: names" in body
    assert "querySelectorAll('.cmd-toggle-input')" in body
    filtered = client.get("/command_registry?category=void_realm&q=虚空幻境").get_data(as_text=True)
    assert 'data-name="虚空幻境"' in filtered
    assert 'data-name="幻境帮助"' not in filtered and 'data-name="幻境PVP"' not in filtered
    assert "禁用当前 1 条" in filtered
    repository.set_command_disabled("灵石", disabled=True)
    filtered = client.get("/command_registry?q=钱包&only_disabled=yes").get_data(as_text=True)
    assert 'name="q" type="search" value="钱包"' in filtered
    assert 'name="only_disabled" value="1" checked' in filtered
    assert _page_counts(filtered) == {"categories": 1, "total": 1, "disabled": 1}
    assert 'data-name="修仙签到"' not in filtered
    assert 'data-name="灵石"' in filtered
    assert 'data-name="指令禁用"' not in filtered


@pytest.mark.parametrize("category,active", [
    ("void_realm", "void_realm"), ("missing", "cultivation"), ("", "cultivation"),
])
def test_category_selects_a_panel_without_discarding_other_navigation_groups(command_registry_client, category, active):
    client, _, _ = command_registry_client
    _login(client)
    with patch.object(routes, "render_template", wraps=routes.render_template) as render:
        response = client.get("/command_registry", query_string={"category": category})
    context = render.call_args.kwargs
    assert context["active_category"] == active
    assert context["filters"]["category"] == (category if category == "void_realm" else "")
    assert [group["category"] for group in context["groups"]] == ["cultivation", "inheritance", "virtual_god", "void_realm"]
    assert context["stats"] == {"categories": 4, "total": 13, "disabled": 0}
    body = response.get_data(as_text=True)
    assert 'data-name="虚空幻境"' in body and 'data-name="灵石"' in body
    assert f'id="cmdCategory" name="category" type="hidden" value="{active}"' in body


def test_empty_search_keeps_category_navigation_and_hides_bulk_controls(command_registry_client):
    client, _, _ = command_registry_client
    _login(client)
    with patch.object(routes, "render_template", wraps=routes.render_template) as render:
        response = client.get("/command_registry?q=not-a-command&category=void_realm")
    context = render.call_args.kwargs
    assert context["active_category"] == "void_realm"
    assert len(context["groups"]) == 4
    assert all(group["total"] == 0 and not group["commands"] for group in context["groups"])
    body = response.get_data(as_text=True)
    assert _page_counts(body) == {"categories": 0, "total": 0, "disabled": 0}
    assert body.count('class="cmd-mod-bulk" data-no-progress="true" hidden') == 4
    assert 'data-name="灵石"' not in body
    assert "此分类没有匹配指令。" in body


def test_unregistered_commands_have_a_safe_empty_page(command_registry_client):
    client, _, factory = command_registry_client
    _login(client)
    factory.return_value.collect_command_list_rows = Mock(return_value=[])
    response = client.get("/command_registry")
    assert response.status_code == 200
    body = response.get_data(as_text=True)
    assert "暂无已登记的指令。" in body
    assert 'id="commandCategories"' not in body
    assert _page_counts(body) == {"categories": 0, "total": 0, "disabled": 0}


def test_post_auth_csrf_and_non_admin_session(command_registry_client):
    client, repository, factory = command_registry_client
    original = repository.path.read_bytes()
    for path in ("/api/command_registry/toggle", "/api/command_registry/bulk_toggle"):
        _assert_api_error(client.post(path, json={}), "未登录", 401)
    _login(client)
    for path in ("/api/command_registry/toggle", "/api/command_registry/bulk_toggle"):
        _assert_api_error(client.post(path, json={}), "CSRF", 403)
    _login(client, "not-admin")
    for path in ("/api/command_registry/toggle", "/api/command_registry/bulk_toggle"):
        _assert_api_error(_post(client, path, {}), "未登录", 401)
    factory.assert_not_called()
    assert repository.path.read_bytes() == original


@pytest.mark.parametrize("flag,value,disabled", [("disabled", True, True), ("disabled", False, False), ("enabled", True, False), ("enabled", False, True)])
def test_toggle_alias_booleans_and_refreshed_chat_state(command_registry_client, flag, value, disabled):
    client, repository, _ = command_registry_client
    _login(client)
    response = _post(client, "/api/command_registry/toggle", {"name": "钱包", flag: value})
    assert response.status_code == 200
    assert response.get_json() == {"success": True, "names": ["灵石"], "disabled": disabled, "count": 1}
    assert repository.is_command_disabled("钱包") is disabled
    assert AdminCommandControlRepository(repository.path).is_command_disabled("灵石") is disabled
    repository.apply_disable_targets("签到", disabled=True)
    assert 'data-cmd-name="修仙签到"' in client.get("/command_registry?only_disabled=1").get_data(as_text=True)


@pytest.mark.parametrize("payload,message", [
    (["bad"], "JSON 必须是对象"), ({}, "非空字符串"),
    ({"name": []}, "非空字符串"), ({"name": 4}, "非空字符串"),
    ({"name": "灵石"}, "指定 enabled 或 disabled"),
    ({"name": "灵石", "disabled": False, "enabled": False}, "中的一项"),
    ({"name": "灵石", "disabled": "false"}, "布尔值"),
    ({"name": "灵石", "disabled": 1}, "布尔值"),
    ({"name": "灵石", "enabled": None}, "布尔值"),
    ({"name": "unknown", "disabled": True}, "未登记指令"),
    ({"name": "指令禁用", "disabled": True}, "管理员指令不可修改"),
    ({"name": "管理禁用", "disabled": False}, "管理员指令不可修改"),
    ({"name": "基础修炼", "disabled": True}, "未登记指令"),
    ({"name": "灵石", "disabled": True, "module": "xiuxian_admin"}, "不支持的参数"),
])
def test_toggle_strict_validation_preserves_state(command_registry_client, payload, message):
    client, repository, _ = command_registry_client
    _login(client)
    before = repository.path.read_bytes()
    _assert_api_error(_post(client, "/api/command_registry/toggle", payload), message)
    assert repository.path.read_bytes() == before


def test_bulk_explicit_filtered_selection_is_atomic_and_deduplicated(command_registry_client):
    client, repository, _ = command_registry_client
    _login(client)
    for disabled in (True, True, False):
        response = _post(client, "/api/command_registry/bulk_toggle", {"names": ["钱包", "灵石", "签到"], "disabled": disabled})
        assert response.get_json() == {"success": True, "names": ["灵石", "修仙签到"], "disabled": disabled, "count": 2}
        assert repository.is_command_disabled("灵石") is disabled
        assert repository.is_command_disabled("修仙签到") is disabled
        assert not repository.is_command_disabled("闭关")
    response = _post(client, "/api/command_registry/bulk_toggle", {"names": ["虚空幻境"], "disabled": True})
    assert response.get_json()["count"] == 1
    assert repository.is_command_disabled("虚空幻境")
    assert not repository.is_command_disabled("幻境帮助") and not repository.is_command_disabled("幻境PVP")


@pytest.mark.parametrize("payload,message", [
    ("bad", "JSON 必须是对象"), ({}, "非空字符串数组"),
    ({"names": "灵石", "disabled": True}, "非空字符串数组"),
    ({"names": [], "disabled": True}, "非空字符串数组"),
    ({"names": ["灵石", 1], "disabled": True}, "非空字符串数组"),
    ({"names": ["灵石", " "], "disabled": True}, "非空字符串数组"),
    ({"names": ["灵石"], "disabled": "false"}, "布尔值"),
    ({"names": ["灵石"], "disabled": 0}, "布尔值"),
    ({"names": ["灵石"], "disabled": None}, "布尔值"),
    ({"names": ["灵石"]}, "布尔值"),
    ({"names": ["灵石", "unknown"], "disabled": True}, "未登记指令"),
    ({"names": ["灵石", "管理禁用"], "disabled": True}, "管理员指令不可修改"),
    ({"names": ["灵石", "指令禁用"], "disabled": False}, "管理员指令不可修改"),
    ({"names": ["xiuxian_base"], "disabled": True}, "未登记指令"),
    ({"module": "xiuxian_base", "disabled": True}, "仅接受具体"),
    ({"category": "cultivation", "names": ["灵石"], "disabled": True}, "仅接受具体"),
])
def test_bulk_validation_never_partially_changes_selection(command_registry_client, payload, message):
    client, repository, _ = command_registry_client
    _login(client)
    before = repository.path.read_bytes()
    _assert_api_error(_post(client, "/api/command_registry/bulk_toggle", payload), message)
    assert repository.path.read_bytes() == before


def test_bulk_persistence_failure_is_explicit_and_keeps_previous_flags(command_registry_client):
    client, repository, _ = command_registry_client
    _login(client)
    before = repository.path.read_bytes()
    with patch.object(repository, "_persist", side_effect=OSError("injected disk failure")):
        _assert_api_error(_post(client, "/api/command_registry/bulk_toggle", {"names": ["灵石", "修仙签到"], "disabled": True}), "无法读取或保存", 500)
    assert repository.path.read_bytes() == before
    assert not repository.is_command_disabled("灵石") and not repository.is_command_disabled("修仙签到")
