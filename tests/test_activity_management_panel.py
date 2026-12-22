from __future__ import annotations

from copy import deepcopy
from datetime import datetime
from html.parser import HTMLParser
from pathlib import Path
from types import SimpleNamespace

import tests
import nonebot
import pytest

nonebot.init()
from nonebot_plugin_xiuxian_2.adapters.web import activity, core, pages, server as _web_server
from nonebot_plugin_xiuxian_2.features.activity.config_application import ActivityConfigApplication
from nonebot_plugin_xiuxian_2.features.activity.config_repository import ActivityConfigSqlRepository
from nonebot_plugin_xiuxian_2.features.activity.presentation.activity_config import (
    _load_default_config, activity_runtime_state,
)


@pytest.fixture
def activity_panel(tmp_path, monkeypatch):
    initial = _load_default_config()
    initial["gameplay_activities"] = [
        deepcopy(activity.GAMEPLAY_TEMPLATE_DEFINITIONS[key]["config"])
        for key in ("summer_collect", "cultivation_points", "festival_world_boss")
    ]
    initial["gameplay_activities"][0]["synthesis_cost"] = 7
    initial["gameplay_activities"][2]["max_hp"] = 9223372036854775807
    initial["extensions"]["stages"][0]["rewards"] = [
        {"key": "stage-gift", "reward": "灵石x100", "name": "阶段礼"},
    ]
    database = tmp_path / "activity.db"
    repository = ActivityConfigSqlRepository(
        database, config_loader=lambda: deepcopy(initial), projection_writer=lambda _config: None,
    )
    application = ActivityConfigApplication(repository)
    monkeypatch.setattr(activity, "_activity_config_application", lambda: application)
    monkeypatch.setattr(core, "ADMIN_IDS", {"panel-admin"})
    monkeypatch.setattr(pages, "ADMIN_IDS", core.ADMIN_IDS)
    client = core.app.test_client()
    with client.session_transaction() as session:
        session["admin_id"] = "panel-admin"
        session["_csrf_token"] = "test-csrf"
    return SimpleNamespace(client=client, database=database, initial=initial)


def save(panel, config, *, operation="panel-save", revision=0):
    return panel.client.post("/api/activity/config", json={
        "config": config, "operation_id": operation, "expected_revision": revision,
    }, headers={"X-CSRF-Token": "test-csrf"})


class ActivityDialogParser(HTMLParser):
    def __init__(self):
        super().__init__()
        self.stack = []
        self.dialogs = {}
        self.controls = {}

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "dialog":
            self.stack.append(attrs["id"])
            self.dialogs[attrs["id"]] = attrs
        if attrs.get("id"):
            self.controls[attrs["id"]] = self.stack[-1] if self.stack else None

    def handle_endtag(self, tag):
        if tag == "dialog":
            self.stack.pop()


def test_activity_landing_contains_list_and_closed_editors(activity_panel):
    response = activity_panel.client.get("/activity")
    assert response.status_code == 200
    parser = ActivityDialogParser()
    parser.feed(response.get_data(as_text=True))
    assert parser.controls["activityList"] is None
    assert parser.controls["newActivityBtn"] is None
    assert parser.controls["activityForm"] == "activityEditor"
    assert parser.controls["activityName"] == "activityEditor"
    assert parser.controls["passSettings"] == "activityEditor"
    assert parser.controls["activityTemplateSearch"] == "activityTemplates"
    assert set(parser.dialogs) >= {"activityEditor", "activityTemplates"}
    assert all("open" not in attrs for attrs in parser.dialogs.values())
    assert not activity_panel.database.exists()


@pytest.mark.parametrize("key", ["weekend_sign", "summer_sign", "winter_sign"])
def test_extended_sign_templates_are_valid(key):
    config = deepcopy(activity.ACTIVITY_TEMPLATE_DEFINITIONS[key]["config"])
    result = activity._normalize_activity_config(config)
    assert result["template_key"] == key
    assert result["daily_rewards"]
    assert result["daily_tasks"]


@pytest.mark.parametrize("key", ["summer_collect", "winter_collect", "cultivation_points", "exploration_points"])
def test_extended_gameplay_templates_are_valid(key):
    config = _load_default_config()
    config["gameplay_activities"] = [deepcopy(activity.GAMEPLAY_TEMPLATE_DEFINITIONS[key]["config"])]
    result = activity._normalize_activity_config(config)
    assert result["gameplay_activities"][0]["key"] == key


@pytest.mark.parametrize("key", ["cultivation_pass", "exploration_pass"])
def test_extended_pass_templates_are_valid(key):
    config = _load_default_config()
    config["extensions"]["activity_pass"] = deepcopy(activity.GAMEPLAY_TEMPLATE_DEFINITIONS[key]["config"])
    result = activity._normalize_activity_config(config)["extensions"]["activity_pass"]
    assert result["enabled"] and result["event_rules"] and result["level_rewards"]


@pytest.mark.parametrize("key", ["summer_combo", "winter_combo"])
def test_extended_bundles_contain_valid_independent_gameplays(key):
    bundle = activity.GAMEPLAY_BUNDLE_DEFINITIONS[key]
    config = _load_default_config()
    config["gameplay_activities"] = [
        deepcopy(activity.GAMEPLAY_TEMPLATE_DEFINITIONS[source]["config"])
        for source in bundle["template_keys"]
    ]
    rows = activity._normalize_activity_config(config)["gameplay_activities"]
    assert len(rows) == 2 and len({row["key"] for row in rows}) == 2


def test_edit_preserves_boss_stage_rewards_and_collect_settings(activity_panel):
    config = activity_panel.client.get("/api/activity/config").get_json()["config"]
    original = deepcopy(config)
    config["gameplay_activities"][1]["name"] = "新的商店名称"
    response = save(activity_panel, config)
    assert response.status_code == 200
    result = response.get_json()
    assert result["success"] and result["config_revision"] == 1
    assert result["config"]["gameplay_activities"][0]["synthesis_cost"] == 7
    assert result["config"]["extensions"]["stages"][0]["rewards"] == original["extensions"]["stages"][0]["rewards"]
    boss = result["config"]["gameplay_activities"][2]
    for key in ("boss_name", "mode", "max_hp", "atk_ratio", "hit_hp_cap_ratio", "daily_fight_limit", "items", "rank_rewards", "server_milestones"):
        assert boss[key] == original["gameplay_activities"][2][key], key


def test_boss_large_damage_values_remain_exact_in_browser_payload(activity_panel):
    config = activity_panel.client.get("/api/activity/config").get_json()["config"]
    boss = config["gameplay_activities"][2]
    boss["mode"] = "both"
    boss["items"] = [{"id": "talisman", "name": "灵符", "damage_min": "9007199254740993", "damage_max": "9007199254741993", "cost": 1}]
    first = save(activity_panel, config).get_json()
    assert first["success"]
    saved = first["config"]["gameplay_activities"][2]
    assert saved["max_hp"] == "9223372036854775807"
    assert saved["items"][0]["damage_min"] == "9007199254740993"
    assert saved["items"][0]["damage_max"] == "9007199254741993"


@pytest.mark.parametrize("kind", ["invalid_item", "duplicate_pass_event", "duplicate_pass_level"])
def test_invalid_editor_rows_do_not_write_partial_configuration(activity_panel, kind):
    config = activity_panel.client.get("/api/activity/config").get_json()["config"]
    if kind == "invalid_item":
        config["gameplay_activities"][2]["items"] = [{"id": "bad", "damage_min": 20, "damage_max": 10}]
    elif kind == "duplicate_pass_event":
        rules = config["extensions"]["activity_pass"]["event_rules"]
        rules.append(deepcopy(rules[0]))
    else:
        rows = config["extensions"]["activity_pass"]["level_rewards"]
        rows.append(deepcopy(rows[0]))
    result = save(activity_panel, config).get_json()
    assert not result["success"]
    assert not activity_panel.database.exists()


def test_activity_ui_uses_existing_dialog_api_and_cancels_page_requests():
    root = Path(__file__).resolve().parents[1] / "nonebot_plugin_xiuxian_2/adapters/web"
    source = (root / "panel_templates/activity.html").read_text(encoding="utf-8")
    assert "XiuxianUI.confirm(" in source
    assert "XiuxianUI.confirmAction(" not in source
    assert "const pageScope = window.XiuxianPageScope()" in source
    assert "signal: pageScope.signal" in source and "pageScope.abort()" in source
    assert "expected_revision: activityConfigRevision" in source
    assert "location.reload(" not in source


@pytest.mark.parametrize("key", ["dragon_boat", "mid_autumn", "national_day", "new_year"])
def test_holiday_preview_then_one_save_preserves_rules_and_other_activities(activity_panel, key):
    panel = activity_panel
    response = panel.client.post("/api/activity/holiday/preview", json={
        "key": key, "name": "节日庆典", "start_time": "2026-12-08 00:00:00", "end_time": "2026-12-10 23:59:59", "expected_revision": 0,
    }, headers={"X-CSRF-Token": "test-csrf"})
    preview = response.get_json()
    assert preview["success"], preview
    assert not panel.database.exists()
    config = preview["config"]
    assert len(config["gameplay_activities"]) == len(panel.initial["gameplay_activities"]) + 3
    assert save(panel, config).get_json()["success"]
    read = panel.client.get("/api/activity/config").get_json()["config"]
    for row in read["gameplay_activities"][-3:-1]:
        assert all(rule["amount"] > 0 for rule in row["event_rules"])
    assert save(panel, read, operation="roundtrip", revision=1).get_json()["success"]
    assert panel.client.get("/api/activity/config").get_json()["config"]["gameplay_activities"] == read["gameplay_activities"]


@pytest.mark.parametrize("field,value,error", [
    ("key", "unknown", "未找到节日方案"),
    ("start_time", "", "开始时间"),
    ("end_time", "2026-12-07 00:00:00", "结束时间须晚于开始时间"),
    ("name", "", "活动名称"),
    ("expected_revision", 8, "活动配置已被其他操作修改"),
])
def test_holiday_preview_rejects_invalid_inputs_without_writes(activity_panel, field, value, error):
    payload = {"key": "dragon_boat", "name": "端午", "start_time": "2026-12-08 00:00:00", "end_time": "2026-12-10 23:59:59", "expected_revision": 0, field: value}
    response = activity_panel.client.post("/api/activity/holiday/preview", json=payload, headers={"X-CSRF-Token": "test-csrf"}).get_json()
    assert not response["success"] and error in response["error"]
    assert not activity_panel.database.exists()


def test_holiday_preview_accepts_native_datetime_inputs_without_seconds(activity_panel):
    response = activity_panel.client.post("/api/activity/holiday/preview", json={
        "key": "new_year", "name": "元旦", "start_time": "2026-12-08T00:00", "end_time": "2026-12-10T23:59", "expected_revision": 0,
    }, headers={"X-CSRF-Token": "test-csrf"}).get_json()
    assert response["success"], response
    assert response["config"]["start_time"] == "2026-12-08 00:00:00"
    assert response["config"]["end_time"] == "2026-12-10 23:59:00"
    assert not activity_panel.database.exists()


def test_holiday_preview_keeps_authentication_and_csrf(activity_panel):
    anonymous = core.app.test_client().post("/api/activity/holiday/preview", json={})
    assert anonymous.status_code == 401
    no_csrf = activity_panel.client.post("/api/activity/holiday/preview", json={})
    assert no_csrf.status_code == 403
    assert not activity_panel.database.exists()


@pytest.mark.parametrize("kind,field", [("festival_lottery", "prizes"), ("community_goal", "milestones")])
def test_new_activity_rewards_are_validated_before_saving(activity_panel, kind, field):
    config = activity_panel.client.get("/api/activity/config").get_json()["config"]
    row = deepcopy(activity.GAMEPLAY_TEMPLATE_DEFINITIONS[kind]["config"])
    row[field][0]["reward"] = "灵石x0"
    config["gameplay_activities"].append(row)
    response = save(activity_panel, config).get_json()
    assert not response["success"] and row[field][0]["name"] in response["error"]
    assert not activity_panel.database.exists()


@pytest.mark.parametrize("field,value", [("sign_activity_removed", True), ("sign_activity_enabled", False)])
def test_removing_or_disabling_sign_keeps_other_features(activity_panel, field, value):
    config = activity_panel.client.get("/api/activity/config").get_json()["config"]
    config["extensions"][field] = value
    result = save(activity_panel, config).get_json()
    assert result["success"]
    saved = result["config"]
    state = activity_runtime_state(saved, at_time=datetime(2026, 12, 8))
    assert saved["enabled"] and state["ok"]
    assert "sign" not in state["features"] and "task" not in state["features"]
    assert {"boss", "collect", "points", "pass"} <= set(state["features"])
    assert len(saved["gameplay_activities"]) == 3
    assert saved["daily_rewards"] == config["daily_rewards"]


def test_removed_sign_can_be_recreated_without_changing_other_activities(activity_panel):
    config = activity_panel.client.get("/api/activity/config").get_json()["config"]
    config["extensions"]["sign_activity_removed"] = True
    first = save(activity_panel, config).get_json()
    restored = first["config"]
    restored["extensions"]["sign_activity_removed"] = False
    restored["extensions"]["sign_activity_enabled"] = True
    second = save(activity_panel, restored, operation="recreate-sign", revision=1).get_json()
    assert second["success"] and second["config_revision"] == 2
    assert "sign" in second["state"]["runtime"]["features"]
    assert second["config"]["gameplay_activities"] == first["config"]["gameplay_activities"]


def test_gameplay_removal_is_versioned_and_preserves_other_rows(activity_panel):
    config = activity_panel.client.get("/api/activity/config").get_json()["config"]
    removed = config["gameplay_activities"].pop(0)
    first = save(activity_panel, config)
    replay = save(activity_panel, config)
    stale = save(activity_panel, config, operation="stale")
    assert first.get_json()["success"] and replay.get_json()["config_revision"] == 1
    assert stale.status_code == 409
    current = activity_panel.client.get("/api/activity/config").get_json()["config"]
    assert removed["key"] not in [row["key"] for row in current["gameplay_activities"]]
    assert len(current["gameplay_activities"]) == 2
    assert current["daily_rewards"] == config["daily_rewards"]


def test_duplicate_gameplay_keys_do_not_save_partial_configuration(activity_panel):
    config = activity_panel.client.get("/api/activity/config").get_json()["config"]
    config["gameplay_activities"].append(deepcopy(config["gameplay_activities"][0]))
    result = save(activity_panel, config).get_json()
    assert not result["success"] and "重复" in result["error"]
    assert not activity_panel.database.exists()


def test_disabled_campaign_still_blocks_removed_sign_and_other_features(activity_panel):
    config = deepcopy(activity_panel.initial)
    config["enabled"] = False
    config["extensions"]["sign_activity_removed"] = True
    runtime = activity_runtime_state(config)
    assert not runtime["ok"] and runtime["features"] == []
