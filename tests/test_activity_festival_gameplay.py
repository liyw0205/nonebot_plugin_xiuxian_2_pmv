from copy import deepcopy
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import asyncio
import sqlite3
from types import SimpleNamespace
from unittest.mock import AsyncMock

import tests
import nonebot
import pytest

nonebot.init()
from nonebot_plugin_xiuxian_2.adapters.web import activity
from nonebot_plugin_xiuxian_2.adapters.web.activity_holidays import holiday_catalog, build_holiday_config, festival_gameplay_templates
from nonebot_plugin_xiuxian_2.core.numeric import as_int_like
from nonebot_plugin_xiuxian_2.features.activity.application import ActivityApplication
from nonebot_plugin_xiuxian_2.features.activity.admin_data_application import ActivityAdminDataApplication
from nonebot_plugin_xiuxian_2.features.activity import service
from nonebot_plugin_xiuxian_2.features.activity.festival_gameplay import FestivalGameplayRepository
from nonebot_plugin_xiuxian_2.features.activity.festival_rules import normalize_festival_activity
from nonebot_plugin_xiuxian_2.features.activity.migrations import apply_activity_state_schema, apply_activity_event_receipts, apply_festival_gameplay
from nonebot_plugin_xiuxian_2.features.activity.presentation import activity_config
from nonebot_plugin_xiuxian_2.features.activity.presentation import activity_commands as legacy_commands
from nonebot_plugin_xiuxian_2.adapters.nonebot import activity_mutations as commands
from nonebot_plugin_xiuxian_2.adapters.nonebot import activity_queries as queries
from nonebot_plugin_xiuxian_2.adapters.nonebot.activity_messages import render_activity_message
from nonebot_plugin_xiuxian_2.features.activity.redemption import ActivityRedemptionRejected
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger
from nonebot_plugin_xiuxian_2.adapters.nonebot.markdown import strip_md_command_links

NOW = datetime(2026, 12, 8, 12)


@pytest.fixture
def festival(tmp_path, monkeypatch):
    cfg = {"enabled": True, "name": "庆典", "template_key": "festival", "start_time": "0", "end_time": "无限",
           "daily_tasks": [], "weekly_tasks": [], "extensions": {"activity_pass": {"enabled": False}},
           "gameplay_activities": [deepcopy(row["config"]) for row in festival_gameplay_templates().values()]}
    db = tmp_path / "game.db"
    with DatabaseUnitOfWork(db, immediate=True) as uow:
        apply_activity_state_schema(uow)
        apply_activity_event_receipts(uow)
        apply_festival_gameplay(uow)
        apply_festival_gameplay(uow)
        OperationLedger().ensure_schema(uow)
        uow.execute("CREATE TABLE user_xiuxian(user_id TEXT,user_name TEXT,stone INTEGER)")
        uow.execute("INSERT INTO user_xiuxian VALUES('u','道友',10)")
        uow.execute("INSERT INTO user_xiuxian VALUES('v','同门',10)")
        uow.execute("CREATE TABLE back(user_id TEXT,goods_id INTEGER,goods_name TEXT,goods_type TEXT,goods_num INTEGER,create_time TEXT,update_time TEXT,bind_num INTEGER,UNIQUE(user_id,goods_id))")
    monkeypatch.setattr(service, "DB_PATH", db)
    monkeypatch.setattr(service, "ensure_activity_files", lambda: None)
    monkeypatch.setattr(service, "load_config", lambda: cfg)
    monkeypatch.setattr(activity_config, "load_config", lambda: cfg)
    repo = FestivalGameplayRepository(db, config_loader=lambda: cfg, max_goods_num=100,
        rng=SimpleNamespace(randrange=lambda _maximum: 0), clock=lambda: NOW)
    return SimpleNamespace(db=db, cfg=cfg, repo=repo)


def event(festival, uid="u", event="sign_in", amount=1, id="first"):
    return service.record_activity_event(uid, event, amount, event_id=id, occurred_at=NOW.isoformat())


def scalar(festival, sql):
    with sqlite3.connect(festival.db) as conn:
        return conn.execute(sql).fetchone()[0]


def test_events_cap_daily_and_replay_without_extra_tickets_or_global_contribution(festival):
    assert len(event(festival)) == 2
    assert not event(festival)
    assert not event(festival, amount=10000, id="second")
    assert scalar(festival, "SELECT balance FROM activity_festival_progress WHERE activity_key='festival_lottery' AND user_id='u'") == "2"
    assert scalar(festival, "SELECT total FROM activity_community_progress") == "1"
    assert scalar(festival, "SELECT COUNT(*) FROM activity_festival_daily") == 2


def test_new_only_stage_produces_and_stopped_stage_does_not(festival):
    festival.cfg["extensions"]["stages"] = [{"key": "only", "name": "祈福", "stage_type": "open", "start_time": "0", "end_time": "无限", "features": ["lottery", "community", "claim"]}]
    assert len(event(festival)) == 2
    festival.cfg["extensions"]["stages"][0]["features"] = ["claim"]
    assert not event(festival, uid="v", id="stopped")
    assert scalar(festival, "SELECT total FROM activity_community_progress") == "1"


def test_ignored_event_write_rolls_back_daily_global_and_event_receipt(festival):
    with sqlite3.connect(festival.db) as conn:
        conn.execute("CREATE TRIGGER refuse BEFORE INSERT ON activity_community_progress BEGIN SELECT RAISE(IGNORE); END")
    with pytest.raises(ActivityRedemptionRejected):
        event(festival)
    assert scalar(festival, "SELECT COUNT(*) FROM activity_festival_progress") == 0
    assert scalar(festival, "SELECT COUNT(*) FROM activity_festival_daily") == 0
    assert scalar(festival, "SELECT COUNT(*) FROM activity_event_operations") == 0


def test_draw_reward_and_receipt_are_atomic_and_frozen(festival):
    event(festival)
    result = festival.repo.settle("draw", "u", "draw")
    assert result["status"] == "applied" and result["rewards"][0]["key"] == "small"
    assert scalar(festival, "SELECT stone FROM user_xiuxian WHERE user_id='u'") == 20010
    festival.cfg["gameplay_activities"] = []
    duplicate = festival.repo.settle("draw", "u", "draw")
    assert duplicate["status"] == "duplicate" and duplicate["message"] == result["message"]
    assert scalar(festival, "SELECT stone FROM user_xiuxian WHERE user_id='u'") == 20010
    assert festival.repo.settle("draw", "v", "draw")["reason"] == "operation_conflict"


def test_unknown_target_ambiguous_target_stage_and_daily_limit_have_specific_reasons(festival):
    assert festival.repo.settle("none", "u", "draw", "不存在")["reason"] == "festival_not_found"
    copy = deepcopy(festival.cfg["gameplay_activities"][0])
    copy.update(key="other", template_key="other", name="另一个抽奖")
    festival.cfg["gameplay_activities"].append(copy)
    assert festival.repo.settle("many", "u", "draw")["reason"] == "festival_target_required"
    festival.cfg["gameplay_activities"].pop()
    event(festival)
    festival.cfg["gameplay_activities"][0]["daily_draw_limit"] = 1
    assert festival.repo.settle("once", "u", "draw")["status"] == "applied"
    assert festival.repo.settle("twice", "u", "draw")["reason"] == "festival_draw_limit"
    festival.cfg["extensions"]["stages"] = [{"key": "settle", "name": "结算", "stage_type": "settlement", "start_time": "0", "end_time": "无限"}]
    assert festival.repo.settle("stage", "u", "draw")["reason"] == "festival_stage_closed"


def test_global_goals_are_shared_but_rewards_require_personal_participation(festival):
    community = festival.cfg["gameplay_activities"][1]
    community["milestones"] = [{"key": "one", "name": "第一阶段", "target": 2, "reward": "灵石x100"}]
    event(festival)
    assert festival.repo.settle("early", "u", "claim")["reason"] == "community_goal_unreached"
    event(festival, uid="v", id="second-player")
    assert scalar(festival, "SELECT total FROM activity_community_progress") == "2"
    assert festival.repo.settle("u-claim", "u", "claim")["status"] == "applied"
    assert festival.repo.settle("v-claim", "v", "claim")["status"] == "applied"
    assert festival.repo.settle("again", "u", "claim")["reason"] == "community_rewards_claimed"
    with DatabaseUnitOfWork(festival.db, immediate=True) as uow:
        uow.execute("INSERT INTO user_xiuxian VALUES('new','新道友',0)")
    assert festival.repo.settle("new-claim", "new", "claim")["reason"] == "community_not_participant"
    text = festival.repo.progress_text("u", "community_goal")
    assert "全服贡献：2" in text and "已领取" in text and "我的贡献：1" in text


@pytest.mark.parametrize("closed", ["disabled", "ended", "future", "stage"])
def test_closed_parent_or_stage_hides_unavailable_player_links(festival, closed):
    if closed == "disabled":
        festival.cfg["enabled"] = False
    elif closed == "ended":
        festival.cfg["end_time"] = "2026-12-07 23:59:59"
    elif closed == "future":
        festival.cfg["start_time"] = "2026-12-09 00:00:00"
    else:
        festival.cfg["extensions"]["stages"] = [{"key": "prepare", "name": "预告", "stage_type": "preheat", "start_time": "0", "end_time": "无限", "features": ["preview"]}]
    text = festival.repo.progress_text("u")
    assert "进行中" not in text
    assert "[抽奖]" not in text and "[领取共建奖励]" not in text
    assert festival.repo.settle("closed", "u", "draw")["reason"] == "festival_stage_closed"
    assert festival.repo.settle("closed-claim", "u", "claim")["reason"] == "festival_stage_closed"


def test_settlement_stage_can_claim_ended_community_but_not_draw(festival):
    event(festival)
    festival.cfg["gameplay_activities"][1]["milestones"][0]["target"] = 1
    festival.cfg["gameplay_activities"][1]["end_time"] = "2026-12-07 23:59:59"
    festival.cfg["extensions"]["stages"] = [{"key": "settle", "name": "领奖期", "stage_type": "settlement", "start_time": "0", "end_time": "无限", "features": ["claim"]}]
    message = festival.repo.progress_message("u")
    text = render_activity_message(message)
    assert festival.repo.progress_text("u") == message.plain
    assert "[抽奖]" not in text and "[领取共建奖励]" in text
    assert festival.repo.settle("settle-draw", "u", "draw")["reason"] == "festival_stage_closed"
    assert festival.repo.settle("settle-claim", "u", "claim")["status"] == "applied"


@pytest.mark.parametrize("refusal", ["capacity", "insert", "update"])
def test_item_reward_refusal_rolls_back_wallet_tickets_and_receipt(festival, refusal):
    event(festival)
    festival.repo.reward_parser = lambda _reward: [
        {"type": "stone", "quantity": 10},
        {"id": 42, "name": "活动丹药", "type": "丹药", "quantity": 2},
    ]
    with sqlite3.connect(festival.db) as conn:
        if refusal != "insert":
            conn.execute("INSERT INTO back VALUES('u',42,'活动丹药','丹药',?,?,?,?)", (99 if refusal == "capacity" else 1, "", "", 0))
        if refusal in {"insert", "update"}:
            conn.execute(f"CREATE TRIGGER refuse BEFORE {refusal.upper()} ON back BEGIN SELECT RAISE(IGNORE); END")
    with pytest.raises(ActivityRedemptionRejected) as error:
        festival.repo.settle("item-failed", "u", "draw")
    assert error.value.code == ("inventory_full" if refusal == "capacity" else "festival_reward_item_write_rejected")
    assert scalar(festival, "SELECT stone FROM user_xiuxian WHERE user_id='u'") == 10
    assert scalar(festival, "SELECT balance FROM activity_festival_progress WHERE activity_key='festival_lottery' AND user_id='u'") == "2"
    assert scalar(festival, "SELECT COUNT(*) FROM activity_festival_operations") == 0


def test_item_reward_merges_same_item_and_binds_it(festival):
    event(festival)
    festival.repo.reward_parser = lambda _reward: [
        {"id": 42, "name": "活动丹药", "type": "丹药", "quantity": 2},
        {"id": 42, "name": "活动丹药", "type": "丹药", "quantity": 3},
    ]
    assert festival.repo.settle("item", "u", "draw")["status"] == "applied"
    assert scalar(festival, "SELECT goods_num FROM back WHERE goods_id=42") == 5
    assert scalar(festival, "SELECT bind_num FROM back WHERE goods_id=42") == 5


def test_invalid_reward_is_a_specific_refusal_without_spending_tickets(festival):
    event(festival)
    festival.cfg["gameplay_activities"][0]["prizes"][0]["reward"] = "灵石x0"
    result = festival.repo.settle("bad-reward", "u", "draw")
    assert result["reason"] == "festival_reward_invalid" and "平安礼" in result["message"]
    assert scalar(festival, "SELECT stone FROM user_xiuxian WHERE user_id='u'") == 10
    assert scalar(festival, "SELECT balance FROM activity_festival_progress WHERE activity_key='festival_lottery' AND user_id='u'") == "2"
    assert scalar(festival, "SELECT COUNT(*) FROM activity_festival_operations") == 0


@pytest.mark.parametrize("kind", ["draw", "claim"])
def test_real_reward_handlers_settle_once_and_return_specific_refusals(festival, monkeypatch, kind):
    event(festival)
    festival.cfg["gameplay_activities"][1]["milestones"][0]["target"] = 1
    handler = (commands.activity_lottery_cmd if kind == "draw" else commands.activity_community_claim_cmd).handlers[0].call
    monkeypatch.setattr(commands, "activity_application", ActivityApplication(festival.db))
    monkeypatch.setattr(commands, "assign_bot", AsyncMock())
    monkeypatch.setattr(commands, "_ensure_user", AsyncMock(return_value=(True, {"user_id": "u"}, "")))
    send = AsyncMock()
    monkeypatch.setattr(commands, "handle_send", send)
    args = SimpleNamespace(extract_plain_text=lambda: "")
    request = SimpleNamespace(message_id="handler")
    asyncio.run(handler("bot", request, args))
    first = send.call_args.args[2]
    assert "抽中了" in first if kind == "draw" else "领取成功" in first
    asyncio.run(handler("bot", request, args))
    assert send.call_args.args[2] == first
    assert scalar(festival, "SELECT COUNT(*) FROM activity_festival_operations") == 1
    asyncio.run(handler("bot", SimpleNamespace(message_id="bad-target"), SimpleNamespace(extract_plain_text=lambda: "不存在")))
    assert "没有匹配" in send.call_args.args[2]


def test_real_community_view_handler_supplies_plain_text_fallback(festival, monkeypatch):
    event(festival)
    monkeypatch.setattr(legacy_commands, "activity_application", ActivityApplication(festival.db))
    monkeypatch.setattr(queries, "assign_bot", AsyncMock())
    monkeypatch.setattr(queries, "check_user", lambda event: (True, {"user_id": "u"}, ""))
    send = AsyncMock()
    monkeypatch.setattr(queries, "handle_send", send)
    bot = SimpleNamespace(adapter=SimpleNamespace(get_name=lambda: "QQ"), self_id="fixture")
    request = SimpleNamespace(get_user_id=lambda: "u", message_id="community")
    asyncio.run(queries.activity_community_cmd.handlers[0].call(bot, request, SimpleNamespace(extract_plain_text=lambda: "")))
    text = send.call_args.args[2]
    assert "我的贡献：1" in text and "[领取共建奖励]" in text
    assert send.call_args.kwargs["native_markdown"] is True
    assert send.call_args.kwargs["fallback_msg"] == strip_md_command_links(text)


@pytest.mark.parametrize("table", ["activity_festival_progress", "activity_lottery_daily", "activity_festival_operations", "user_xiuxian"])
def test_any_failed_write_rolls_back_reward_ticket_and_receipt(festival, table):
    event(festival)
    mutation = "UPDATE" if table in {"activity_festival_progress", "user_xiuxian"} else "INSERT"
    with sqlite3.connect(festival.db) as conn:
        conn.execute(f"CREATE TRIGGER refuse BEFORE {mutation} ON {table} BEGIN SELECT RAISE(IGNORE); END")
    with pytest.raises(ActivityRedemptionRejected):
        festival.repo.settle("failed", "u", "draw")
    assert scalar(festival, "SELECT stone FROM user_xiuxian WHERE user_id='u'") == 10
    assert scalar(festival, "SELECT balance FROM activity_festival_progress WHERE activity_key='festival_lottery' AND user_id='u'") == "2"
    assert scalar(festival, "SELECT COUNT(*) FROM activity_lottery_daily") == 0
    assert scalar(festival, "SELECT COUNT(*) FROM activity_festival_operations") == 0


def test_concurrent_repeated_draw_only_settles_once(festival):
    event(festival)
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda _index: festival.repo.settle("same", "u", "draw"), range(2)))
    assert sorted(result["status"] for result in results) == ["applied", "duplicate"]
    assert scalar(festival, "SELECT stone FROM user_xiuxian WHERE user_id='u'") == 20010


def test_admin_stats_and_targeted_reset_preserve_other_gameplay(festival):
    event(festival)
    admin = ActivityAdminDataApplication(festival.db, config_loader=lambda: festival.cfg, today_provider=lambda: "2026-12-08")
    stats = {row["type"]: row for row in admin.overview(user_id="u")["activities"]}
    assert stats["festival_lottery"]["counts"]["ticket_balance"] == "2"
    assert stats["community_goal"]["counts"]["total_progress"] == "1"
    assert stats["community_goal"]["user"]["total"] == "1"
    admin.repository.reset("activity", "festival_lottery", "festival")
    assert scalar(festival, "SELECT COUNT(*) FROM activity_festival_progress WHERE activity_key='festival_lottery'") == 0
    assert scalar(festival, "SELECT total FROM activity_community_progress") == "1"


def test_exact_large_wallet_and_application_ledger(festival):
    event(festival)
    with DatabaseUnitOfWork(festival.db, immediate=True) as uow:
        uow.execute("UPDATE user_xiuxian SET stone=xiuxian_int_store(?) WHERE user_id='u'", (10**30,))
    app = ActivityApplication(festival.db)
    result = app.execute(operation_id="app-draw", user_id="u", payload={"action": "draw_activity_lottery"})
    assert result.ok, result
    awarded = int(result.data["rewards"][0]["reward"].split("x")[1])
    assert as_int_like(scalar(festival, "SELECT stone FROM user_xiuxian WHERE user_id='u'")) == 10**30 + awarded
    assert app.execute(operation_id="app-draw", user_id="u", payload={"action": "draw_activity_lottery"}).ok
    assert scalar(festival, "SELECT COUNT(*) FROM activity_festival_operations") == 1


@pytest.mark.parametrize("field,value", [("draw_cost", 0), ("daily_draw_limit", "NaN"), ("daily_draw_limit", 1001)])
def test_invalid_new_type_config_is_rejected(field, value):
    row = deepcopy(festival_gameplay_templates()["festival_lottery"]["config"])
    row[field] = value
    with pytest.raises(ValueError):
        normalize_festival_activity(row, 1, row["key"])


@pytest.mark.parametrize("key", holiday_catalog(NOW))
def test_holiday_is_one_complete_config_and_preserves_unrelated_activities(key):
    current = activity_config._load_default_config()
    before = deepcopy(current)
    preset = holiday_catalog(NOW)[key]
    result = build_holiday_config(current, key, preset["name"], preset["start_time"], preset["end_time"],
        activity.ACTIVITY_TEMPLATE_DEFINITIONS["festival_sign"]["config"], activity.DEFAULT_ACTIVITY_PASS, activity.GAMEPLAY_TEMPLATE_DEFINITIONS)
    saved = activity._normalize_activity_config(result)
    assert current == before
    assert saved["daily_rewards"] and saved["extensions"]["activity_pass"]["enabled"]
    assert saved["gameplay_activities"][:len(before["gameplay_activities"])] == activity._normalize_activity_config(before)["gameplay_activities"]
    new = saved["gameplay_activities"][len(before["gameplay_activities"]):]
    assert len(new) == 3 and {"festival_lottery", "community_goal"} <= {row["type"] for row in new}
    assert all(row["start_time"] == preset["start_time"] and row["end_time"] == preset["end_time"] for row in new)
    with pytest.raises(ValueError, match="重复创建"):
        build_holiday_config(saved, key, preset["name"], preset["start_time"], preset["end_time"],
            activity.ACTIVITY_TEMPLATE_DEFINITIONS["festival_sign"]["config"], activity.DEFAULT_ACTIVITY_PASS, activity.GAMEPLAY_TEMPLATE_DEFINITIONS)
