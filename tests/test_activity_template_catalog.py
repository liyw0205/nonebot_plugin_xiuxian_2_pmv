from copy import deepcopy
from datetime import datetime
import json
from pathlib import Path
import re

import tests
import nonebot
import pytest

nonebot.init()
from nonebot_plugin_xiuxian_2.adapters.web import activity
from nonebot_plugin_xiuxian_2.adapters.web.activity_templates import (
    AUDIENCE_LABELS, PERIOD_LABELS, build_diverse_templates, materialize_template, template_metadata,
)
from nonebot_plugin_xiuxian_2.features.activity.activity_boss import normalize_activity_boss
from nonebot_plugin_xiuxian_2.features.activity.collect_synthesis import synthesis_cost
from nonebot_plugin_xiuxian_2.features.activity.presentation.activity_config import _load_default_config, activity_state


NOW = datetime(2026, 12, 8, 12, 30)


@pytest.mark.parametrize("key", activity.ACTIVITY_TEMPLATE_DEFINITIONS)
def test_every_sign_template_can_be_saved(key):
    template = activity.ACTIVITY_TEMPLATE_DEFINITIONS[key]
    result = activity._normalize_activity_config(deepcopy(template["config"]))
    assert result["daily_rewards"] and result["template_key"] == key


@pytest.mark.parametrize("key", activity.GAMEPLAY_TEMPLATE_DEFINITIONS)
def test_every_gameplay_template_can_be_saved_without_losing_its_rules(key):
    template = activity.GAMEPLAY_TEMPLATE_DEFINITIONS[key]
    config = _load_default_config()
    preset = materialize_template(template, at_time=NOW)
    if template.get("type_tag") == "activity_pass":
        config["extensions"]["activity_pass"] = preset["config"]
        saved = activity._normalize_activity_config(config)["extensions"]["activity_pass"]
        assert saved["event_rules"] == preset["config"]["event_rules"]
        assert saved["level_rewards"] == preset["config"]["level_rewards"]
    else:
        config["gameplay_activities"] = [preset["config"]]
        saved = activity._normalize_activity_config(config)["gameplay_activities"][0]
        assert saved["key"] == preset["config"]["key"]
        assert saved["start_time"] == preset["schedule"]["start_time"]
        assert saved["end_time"] == preset["schedule"]["end_time"]
        if saved["type"] == "activity_boss":
            assert saved["server_milestones"] == preset["config"]["server_milestones"]
        if saved["type"] == "collect_words":
            assert synthesis_cost(saved) == synthesis_cost(preset["config"])
        if saved["type"] == "event_points":
            assert saved["event_rules"] == preset["config"]["event_rules"]
            assert saved["shop"] == preset["config"]["shop"]


@pytest.mark.parametrize("key", activity.GAMEPLAY_BUNDLE_DEFINITIONS)
def test_every_bundle_has_multiple_distinct_supported_sources(key):
    bundle = activity.GAMEPLAY_BUNDLE_DEFINITIONS[key]
    sources = bundle["template_keys"]
    assert len(sources) >= 2 and len(sources) == len(set(sources))
    config = _load_default_config()
    config["gameplay_activities"] = [deepcopy(activity.GAMEPLAY_TEMPLATE_DEFINITIONS[source]["config"]) for source in sources]
    assert len(activity._normalize_activity_config(config)["gameplay_activities"]) == len(sources)


@pytest.mark.parametrize("time,period,season,start,end", [
    (NOW, "permanent", None, "0", "无限"),
    (NOW, "limited", None, "2026-12-08 00:00:00", "2026-12-10 23:59:59"),
    (NOW, "weekly", None, "2026-12-07 00:00:00", "2026-12-13 23:59:59"),
    (datetime(2026, 12, 13, 23, 59, 59), "weekly", None, "2026-12-07 00:00:00", "2026-12-13 23:59:59"),
    (datetime(2026, 12, 14), "weekly", None, "2026-12-14 00:00:00", "2026-12-20 23:59:59"),
    (datetime(2026, 2, 8), "monthly", None, "2026-02-01 00:00:00", "2026-02-28 23:59:59"),
    (datetime(2028, 2, 8), "monthly", None, "2028-02-01 00:00:00", "2028-02-29 23:59:59"),
    (NOW, "monthly", None, "2026-12-01 00:00:00", "2026-12-31 23:59:59"),
    (NOW, "seasonal", None, "2026-12-01 00:00:00", "2027-02-28 23:59:59"),
    (datetime(2027, 1, 2), "seasonal", 12, "2026-12-01 00:00:00", "2027-02-28 23:59:59"),
    (datetime(2028, 1, 2), "seasonal", 12, "2027-12-01 00:00:00", "2028-02-29 23:59:59"),
    (NOW, "seasonal", 3, "2027-03-01 00:00:00", "2027-05-31 23:59:59"),
    (datetime(2027, 5, 31, 23, 59, 59), "seasonal", 3, "2027-03-01 00:00:00", "2027-05-31 23:59:59"),
    (datetime(2027, 6, 1), "seasonal", 3, "2028-03-01 00:00:00", "2028-05-31 23:59:59"),
])
def test_calendar_windows_have_exact_boundaries(time, period, season, start, end):
    result = template_metadata({"period": period, "season_start_month": season, "duration_days": 3}, at_time=time)
    assert result["schedule"] == {"start_time": start, "end_time": end}


def test_weekend_template_only_runs_friday_to_sunday():
    template = activity.ACTIVITY_TEMPLATE_DEFINITIONS["weekend_sign"]
    result = template_metadata(template, at_time=NOW)
    assert result["schedule"] == {"start_time": "2026-12-11 00:00:00", "end_time": "2026-12-13 23:59:59"}


def mechanical_signature(value):
    def rules(data):
        if isinstance(data, dict):
            return {key: rules(item) for key, item in data.items()
                    if key not in {"name", "description", "key", "template_key", "festival_name", "point_name", "exp_name",
                                   "boss_name", "id", "item_key", "start_time", "end_time"}}
        if isinstance(data, list):
            return [rules(item) for item in data]
        return data
    return json.dumps(rules(value["config"]), sort_keys=True, ensure_ascii=False)


def test_new_templates_are_not_renamed_copies_and_cover_every_period_and_audience():
    signs, gameplays, bundles = build_diverse_templates(activity.TASK_TEMPLATES, activity.DEFAULT_ACTIVITY_PASS)
    signatures = {}
    for key, value in {**signs, **gameplays}.items():
        signature = mechanical_signature(value)
        assert signature not in signatures, f"{key} duplicates {signatures.get(signature)}"
        signatures[signature] = key
    templates = list(signs.values()) + list(gameplays.values()) + list(bundles.values())
    assert set(PERIOD_LABELS) == {row["period"] for row in templates}
    assert set(AUDIENCE_LABELS) == {row["audience"] for row in templates}
    assert {3, 6, 9, 12} <= {row.get("season_start_month") for row in templates if row["period"] == "seasonal"}


def test_period_keys_isolate_new_week_and_month_without_mutating_catalog():
    for key in ("weekly_dungeon_points", "monthly_explorer_points"):
        template = activity.GAMEPLAY_TEMPLATE_DEFINITIONS[key]
        original = deepcopy(template)
        first = materialize_template(template, at_time=NOW)
        next_period = materialize_template(template, at_time=datetime(2027, 1, 4))
        assert first["config"]["key"] != next_period["config"]["key"]
        assert template == original
    permanent = activity.GAMEPLAY_TEMPLATE_DEFINITIONS["permanent_bounty_points"]
    assert materialize_template(permanent, at_time=NOW)["config"]["key"] == materialize_template(permanent, at_time=datetime(2027, 1, 4))["config"]["key"]


def test_permanent_templates_can_continue_earning_and_spending_without_lifetime_caps():
    for key in ("permanent_bounty_points", "permanent_craft_points", "permanent_journey_collect"):
        preset = materialize_template(activity.GAMEPLAY_TEMPLATE_DEFINITIONS[key], at_time=NOW)["config"]
        assert activity_state(preset, at_time=datetime(2035, 1, 1))[0]
        for row in preset.get("shop", preset.get("phrases", [])):
            assert row["limit"] == 0 and row.get("stock_limit", 0) == 0


def test_multiplayer_templates_use_existing_shared_play_but_keep_personal_balances():
    _, gameplays, _ = build_diverse_templates(activity.TASK_TEMPLATES, activity.DEFAULT_ACTIVITY_PASS)
    for template in gameplays.values():
        if template["audience"] != "multiplayer":
            continue
        config = template["config"]
        events = set(config.get("drop_events", [])) | {row["event"] for row in config.get("event_rules", [])}
        assert events and events <= {"dungeon_clear", "sect_task_complete"}
    market = gameplays["monthly_server_market"]["config"]
    assert any(row["stock_limit"] > 0 for row in market["shop"])
    assert any(row["stock_limit"] == 0 for row in market["shop"])


def test_defeated_boss_reward_survives_editor_validation_and_runtime_normalization():
    original = deepcopy(activity.GAMEPLAY_TEMPLATE_DEFINITIONS["weekly_world_siege"]["config"])
    activity._validate_boss_editor_config(original, "首领")
    normalized = normalize_activity_boss(original, 1, original["key"])
    assert normalized["server_milestones"][-1]["hp_percent"] == 0
    assert normalized["server_milestones"][-1]["reward"] == "灵石x300000"


def test_boss_editor_accepts_zero_health_threshold():
    source = (Path(__file__).resolve().parents[1] / "nonebot_plugin_xiuxian_2/adapters/web/panel_templates/activity.html").read_text(encoding="utf-8")
    field = re.search(r"\{key: 'hp_percent',[^}]+\}", source).group()
    assert "min: 0," in field


@pytest.mark.parametrize("percent", [-1, 101, float("nan"), float("inf")])
def test_invalid_boss_thresholds_cannot_be_saved(percent):
    config = deepcopy(activity.GAMEPLAY_TEMPLATE_DEFINITIONS["weekly_world_siege"]["config"])
    config["server_milestones"][0]["hp_percent"] = percent
    with pytest.raises(ValueError, match="百分比"):
        activity._validate_boss_editor_config(config, "首领")


def test_serialized_catalog_has_filter_metadata_and_schedules_for_every_template():
    for template in list(activity._serialize_templates().values()) + list(activity._serialize_gameplay_templates().values()):
        assert template["period"] in PERIOD_LABELS
        assert template["audience"] in AUDIENCE_LABELS
        assert template["schedule"]["start_time"] and template["schedule"]["end_time"]
    monthly = activity.ACTIVITY_TEMPLATE_DEFINITIONS["monthly_growth_sign"]["config"]
    assert max(row["days"] for row in monthly["milestone_rewards"]) <= 28
    assert monthly["extensions"]["repeat_last_daily_reward"]
