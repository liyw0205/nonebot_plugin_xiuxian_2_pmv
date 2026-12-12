import asyncio
import json
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch
from urllib.parse import unquote
import re

import pytest

from nonebot_plugin_xiuxian_2.core.errors import DomainError, OperationConflictError
from nonebot_plugin_xiuxian_2.features.base.season_reward_binding import configure_season_reward_application
from nonebot_plugin_xiuxian_2.features.base.season_reward_domain import RANK_TYPES, TITLE_DEFINITIONS, local_time, reward
from nonebot_plugin_xiuxian_2.features.base.season_reward_messages import claim_message, snapshot_message, status_message
from nonebot_plugin_xiuxian_2.features.daily.domain import DailyActor
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from tests.test_season_reward_cycles import season, five_days, rows, seal
from tests.test_daily_bootstrap import runtime


def test_all_boards_claim_duplicate_messages_conflict_and_cross_month_titles(season):
    for name in RANK_TYPES:
        five_days(season, name=name)
    seal(season)
    first = season.app.claim(season.actor, "first", "讨伐")
    assert first["status"] == "completed"
    for name in RANK_TYPES:
        result = season.app.claim(season.actor, f"claim:{name}", name)
        assert result["status"] == "completed" and result["title_id"] in TITLE_DEFINITIONS
    assert len(rows(season, "season_title_sources", player=True)) == 3
    assert len(json.loads(rows(season, "title", player=True)[0]["unlocked"])) == 3
    assert season.app.claim(season.actor, "first", "讨伐")["replayed"]
    with pytest.raises(OperationConflictError):
        season.app.claim(season.actor, "first", "试炼")
    # Frozen per-request default must not change when a newer month is sealed.
    with DatabaseUnitOfWork(season.game) as uow:
        uow.execute("INSERT INTO season_reward_cycles SELECT '2026-12','sealed',rules_json,'new','{}',"
                    "freeze_at,sealed_at,expire_at,'',0,0 FROM season_reward_cycles WHERE period_key='2026-11'")
        uow.execute("INSERT INTO season_rank_snapshots SELECT 'new',rank_type,user_id,score_text,rank,active_days,eligible,reward_key "
                    "FROM season_rank_snapshots WHERE snapshot_id<>'new'")
    season.now = local_time("2027-01-01")
    assert season.app.claim(season.actor, "first", "讨伐")["period_key"] == "2026-11"
    result = season.app.claim(season.actor, "december", "讨伐", "2026-12")
    # Test copied cycle above has an expired claim window: no invented eligibility.
    assert result["reason"] == "season_claim_expired"
    with DatabaseUnitOfWork(season.game) as uow:
        uow.execute("UPDATE season_reward_cycles SET expire_at=? WHERE period_key='2026-12'", (season.now.timestamp() + 100,))
    result = season.app.claim(season.actor, "december-new", "讨伐", "2026-12")
    assert result["status"] == "completed"
    assert len(rows(season, "season_title_sources", player=True)) == 4
    assert len(json.loads(rows(season, "title", player=True)[0]["unlocked"])) == 3


@pytest.mark.parametrize("stage", ("source", "confirmation", "ledger"))
def test_separate_commit_failures_retry_original_plan_without_duplicate_grants(season, stage):
    five_days(season)
    cycle = seal(season)
    target = season.player if stage == "source" else season.game
    sql = {
        "source": "CREATE TRIGGER reject_stage BEFORE INSERT ON season_title_sources BEGIN SELECT RAISE(ABORT,'source failure'); END",
        "confirmation": "CREATE TRIGGER reject_stage BEFORE UPDATE ON season_reward_claims WHEN NEW.status='completed' BEGIN SELECT RAISE(ABORT,'confirmation failure'); END",
        "ledger": "CREATE TRIGGER reject_stage BEFORE UPDATE ON operation_ledger WHEN NEW.status='applied' BEGIN SELECT RAISE(ABORT,'ledger failure'); END",
    }[stage]
    with DatabaseUnitOfWork(target) as uow:
        uow.execute(sql)
    with pytest.raises(Exception, match=f"{stage} failure"):
        season.app.claim(season.actor, "original", "讨伐")
    titles = rows(season, "title", player=True)
    assert len(titles) == (0 if stage == "source" else 1)
    assert rows(season, "season_reward_claims")[0]["status"] == ("completed" if stage == "ledger" else "prepared")
    with DatabaseUnitOfWork(target) as uow:
        uow.execute("DROP TRIGGER reject_stage")
    season.now = local_time(datetime.fromtimestamp(cycle["expire_at"] + 1, timezone.utc))
    season.enabled = False
    result = season.app.claim(season.actor, "original", "讨伐")
    assert result["status"] == "completed" and result["period_key"] == "2026-11"
    assert len(rows(season, "season_title_sources", player=True)) == 1
    assert len(json.loads(rows(season, "title", player=True)[0]["unlocked"])) == 1
    assert season.app.claim(season.actor, "another-message", "讨伐", "2026-11")["status"] == "completed"


def test_request_rejection_not_sealed_zero_score_insufficient_days_expiry_and_disabled(season):
    assert season.app.claim(season.actor, "not-sealed", "讨伐")["reason"] == "season_not_sealed"
    five_days(season)
    from tests.test_season_reward_cycles import score
    score(season, "trial", "2026-11-01", name="试炼")
    cycle = seal(season)
    assert season.app.claim(season.actor, "no-score", "宗门贡献")["reason"] == "season_score_zero"
    assert season.app.claim(season.actor, "short-days", "试炼")["reason"] == "season_days_insufficient"
    season.enabled = False
    season.now = local_time(datetime.fromtimestamp(cycle["expire_at"] - 1, timezone.utc))
    assert season.app.claim(season.actor, "before-deadline", "讨伐")["status"] == "completed"
    season.now = local_time(datetime.fromtimestamp(cycle["expire_at"], timezone.utc))
    assert season.app.claim(season.actor, "at-deadline", "试炼")["reason"] == "season_claim_expired"
    assert season.app.claim(season.actor, "before-deadline", "讨伐")["status"] == "completed"
    assert rows(season, "season_reward_claims")[0]["reward_key"] != ""


def test_existing_title_gets_month_source_and_recovery_checks_exact_source(season):
    five_days(season)
    seal(season)
    with DatabaseUnitOfWork(season.player) as uow:
        uow.execute("INSERT INTO title(user_id,unlocked,equipped) VALUES('u',?,'')", (json.dumps([reward("讨伐", 1)]),))
    result = season.app.claim(season.actor, "known-title", "讨伐")
    assert result["status"] == "completed"
    assert len(json.loads(rows(season, "title", player=True)[0]["unlocked"])) == 1
    assert len(rows(season, "season_title_sources", player=True)) == 1
    with DatabaseUnitOfWork(season.game) as uow:
        uow.execute("UPDATE season_reward_claims SET status='prepared',result_json=NULL")
    with DatabaseUnitOfWork(season.player) as uow:
        uow.execute("UPDATE season_title_sources SET snapshot_id='wrong-source'")
    with pytest.raises(DomainError) as failure:
        season.app.claim(season.actor, "retry-with-conflict", "讨伐")
    assert failure.value.code == "season_title_source_conflict"
    assert rows(season, "season_reward_claims")[0]["status"] == "prepared"


def test_concurrent_messages_share_one_month_plan_and_player_source(season):
    five_days(season)
    seal(season)
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda operation: season.app.claim(season.actor, operation, "讨伐"), ("concurrent-1", "concurrent-2")))
    assert all(result["status"] == "completed" for result in results)
    assert len(rows(season, "season_reward_claims")) == 1
    assert len(rows(season, "season_title_sources", player=True)) == 1
    assert len(json.loads(rows(season, "title", player=True)[0]["unlocked"])) == 1


def test_background_recovery_finishes_original_plan_after_player_commit(season):
    five_days(season)
    cycle = seal(season)
    with DatabaseUnitOfWork(season.game) as uow:
        uow.execute("CREATE TRIGGER reject_confirm BEFORE UPDATE ON season_reward_claims "
                    "BEGIN SELECT RAISE(ABORT,'confirm failure'); END")
    with pytest.raises(Exception, match="confirm failure"):
        season.app.claim(season.actor, "background", "讨伐")
    with DatabaseUnitOfWork(season.game) as uow:
        uow.execute("DROP TRIGGER reject_confirm")
    season.now = local_time(datetime.fromtimestamp(cycle["expire_at"] + 1, timezone.utc))
    season.enabled = False
    assert season.app.recover()["claims"] == 1
    assert rows(season, "season_reward_claims")[0]["status"] == "completed"
    assert season.app.claim(season.actor, "background", "讨伐")["status"] == "completed"
    assert len(rows(season, "season_title_sources", player=True)) == 1


def test_read_queries_bounded_no_rewards_in_estimates_and_history_page_five(season):
    five_days(season)
    preview = status_message(season.app.status(season.actor))
    from nonebot_plugin_xiuxian_2.adapters.nonebot.text_replies import render_text_reply

    assert "预估" in preview.plain and "已领取" not in preview.plain and "领取赛季奖励" not in render_text_reply(preview)
    seal(season)
    reply = status_message(season.app.status(season.actor))
    links = [unquote(value) for value in re.findall(r"command=([^&)]*)", render_text_reply(reply))]
    assert "领取赛季奖励 讨伐 2026-11" in links
    assert not set(links) & {command for _, command in reply.buttons}
    assert "有效参与5/5天" in reply.plain and "伏魔魁首" in reply.plain
    assert "已领取称号" in claim_message(season.app.claim(season.actor, "read-claim", "讨伐")).plain
    for index in range(6):
        with DatabaseUnitOfWork(season.game) as uow:
            uow.execute("INSERT INTO season_reward_claims VALUES(?,?,?,?,?,?,?,?,?,?)",
                        ("u", f"2026-{index+1:02}", "讨伐", f"history-{index}", "snapshot", reward("讨伐", 1), 1, "completed", "{}", 1))
    view = season.app.history(season.actor)
    assert len(view["entries"]) == 5 and view["has_more"]
    assert len(season.app.history(season.actor, 2)["entries"]) == 2
    view = season.app.snapshot(season.actor, "2026-11")
    assert len(view["entries"]) <= 20 and view["self"]["user_id"] == "u"
    assert "我的名次" in snapshot_message(view).plain
    for invalid in ("2026-13", "2026-1", "2999-01", "2026-11 1", "0000-01"):
        with pytest.raises(DomainError):
            season.app.status(season.actor, invalid)
    for invalid in (0, -1, True, 1.5, 10001):
        with pytest.raises(DomainError):
            season.app.history(season.actor, invalid)


@pytest.fixture(scope="module")
def commands():
    import nonebot
    try:
        driver = nonebot.get_driver()
    except ValueError:
        nonebot.init(command_start={""})
        driver = nonebot.get_driver()
    with patch.object(driver.config, "command_start", {""}):
        from nonebot_plugin_xiuxian_2.features.base.presentation import season_reward_commands as facade
        from nonebot_plugin_xiuxian_2.adapters.nonebot import season_rewards as commands
        from nonebot_plugin_xiuxian_2.adapters.nonebot import matchers
        for name in ("status", "claim", "history", "snapshot"):
            assert getattr(facade, name) is getattr(commands, name)
        matchers.rebuild_on_compat_index()
        yield facade, commands, driver
    configure_season_reward_application(None)


@pytest.mark.parametrize("transport", ("onebot", "qq_full", "qq_at"))
def test_actual_message_arguments_claim_repeat_and_disabled_command(season, commands, transport):
    from nonebot.message import handle_event
    from nonebot_plugin_xiuxian_2.adapters.nonebot.command_control import apply_disable_targets, known_commands
    _, module, driver = commands
    from nonebot_plugin_xiuxian_2.adapters.nonebot import matchers as routing, events
    five_days(season)
    seal(season)
    configure_season_reward_application(season.app)
    if transport == "onebot":
        from nonebot.adapters.onebot.v11 import Adapter, Bot, GroupMessageEvent
        bot = Bot(Adapter(driver), "100")
        def event(text, sequence):
            return GroupMessageEvent(time=1000, self_id=100, post_type="message", message_type="group", sub_type="normal",
                                     group_id=1, user_id=10001, message_id=sequence, message=text, raw_message=text,
                                     font=0, sender={"user_id": 10001, "nickname": "test"})
    else:
        from nonebot.adapters.qq import Adapter, Bot, GroupMessageCreateEvent, GroupAtMessageCreateEvent
        from nonebot.adapters.qq.config import BotInfo
        from nonebot.adapters.qq.models import User
        adapter = Adapter.__new__(Adapter)
        adapter.driver = driver
        bot = Bot(adapter, "fixture-qq", BotInfo(id="fixture-qq", token="fixture", secret="fixture"))
        bot._self_info = User(id="fixture-qq", bot=True)
        event_type = GroupMessageCreateEvent if transport == "qq_full" else GroupAtMessageCreateEvent
        def event(text, sequence):
            return event_type(id=f"{transport}-{sequence}", content=text, author={"id": "user", "member_openid": "user"},
                              group_id="group", group_openid="group")
    sent = AsyncMock()
    async def journey():
        seen_events = []
        async def dispatch(text, sequence):
            current = event(text, sequence)
            seen_events.append(current)
            with patch.object(module, "assign_bot", AsyncMock(return_value=(bot, current))):
                await handle_event(bot, current)
        with patch.object(module, "handle_send", sent), patch.object(module, "check_user", return_value=(True, {"user_id": "u"}, "")), \
             patch.object(routing, "prime_user_blackhouse_status", return_value=False), \
             patch.object(events, "put_bot", []), patch.object(events, "_check_command_ingress_rate_limit", AsyncMock()), \
             patch.object(events._qq_event_deduplicator, "is_duplicate", AsyncMock(return_value=False)):
            await dispatch("赛季奖励 2026-11", 1)
            assert "伏魔魁首" in sent.call_args.kwargs["fallback_msg"]
            await dispatch("领取赛季奖励 讨伐 2026-11", 2)
            assert "已领取称号" in sent.call_args.kwargs["fallback_msg"]
            with DatabaseUnitOfWork(season.game, read_only=True) as uow:
                operation_id = uow.query_one("SELECT operation_id FROM season_reward_claims")['operation_id']
            source_message_id = seen_events[1].message_id if transport == "onebot" else seen_events[1].id
            assert operation_id == f"season:{bot.adapter.get_name()}:{bot.self_id}:u:{source_message_id}"
            assert sent.call_args.args[1] is seen_events[1]
            await dispatch("领取赛季奖励 讨伐 2026-11", 2)
            assert "不会重复授予" in sent.call_args.kwargs["fallback_msg"]
            await dispatch("领取赛季奖励 试炼 2026-11", 2)
            assert "另一项赛季领奖" in sent.call_args.kwargs["fallback_msg"]
            await dispatch("赛季历史 2026-11 试炼", 3)
            assert "没有参赛积分" in sent.call_args.kwargs["fallback_msg"]
            await dispatch("赛季记录 1", 4)
            assert "已领取" in sent.call_args.kwargs["fallback_msg"]
            assert len(rows(season, "season_title_sources", player=True)) == 1
            routing.rebuild_on_compat_index()
            assert "领取赛季奖励" in known_commands()
            assert apply_disable_targets("领取赛季奖励", disabled=True) == (["领取赛季奖励"], [])
            try:
                count = sent.await_count
                await dispatch("领取赛季奖励 讨伐", 5)
                assert sent.await_count == count
            finally:
                apply_disable_targets("领取赛季奖励", disabled=False)
    asyncio.run(journey())


def test_invalid_inputs_stop_before_actor_and_unknown_failure_is_not_silent(commands):
    _, module, _ = commands
    from nonebot.adapters.onebot.v11 import Message
    from nonebot.exception import FinishedException
    sent = AsyncMock()
    with patch.object(module, "assign_bot", side_effect=AssertionError("must stop early")), patch.object(module, "handle_send", sent):
        for text, action in (("讨伐 2026-11 1", "claim"), ("-1", "history"), ("2026-11 1", "status"), ("", "snapshot")):
            asyncio.run(module.execute(None, None, Message(text), action))
        assert sent.await_count == 4
    with patch.object(module, "assign_bot", side_effect=RuntimeError("secret details")), patch.object(module, "handle_send", sent):
        asyncio.run(module.execute(None, None, Message(""), "status"))
        assert "定位号" in sent.call_args.args[2] and "secret details" not in sent.call_args.args[2]
    with patch.object(module, "assign_bot", side_effect=FinishedException()), patch.object(module, "handle_send", sent):
        with pytest.raises(FinishedException):
            asyncio.run(module.execute(None, None, Message(""), "status"))


def test_adapter_does_not_promote_event_id_to_a_claim_message_id(commands):
    from nonebot_plugin_xiuxian_2.adapters.nonebot.season_rewards import _command_context

    bot = SimpleNamespace(self_id="account-1", adapter=None)
    event = SimpleNamespace(event_id="event-only", user_id="actor-raw", group_id="group-1")
    context = _command_context(event, bot, "onebot", "profile-42")

    assert context.message_id is None
    assert context.event_id == "event-only"
    assert context.user_id == "profile-42"


def test_reply_failure_after_claim_preserves_committed_source_and_replay(season, commands):
    _, module, _ = commands
    from nonebot.adapters.onebot.v11 import Message

    five_days(season)
    seal(season)
    configure_season_reward_application(season.app)
    bot = SimpleNamespace(self_id="account", adapter=SimpleNamespace(get_name=lambda: "OneBot V11"))
    event = SimpleNamespace(user_id="raw", group_id="group", message_id="real-id")
    with patch.object(module, "assign_bot", AsyncMock(return_value=(bot, event))), \
         patch.object(module, "check_user", return_value=(True, {"user_id": "u"}, "")):
        with patch.object(module, "handle_send", AsyncMock(side_effect=RuntimeError("fixture delivery down"))):
            with pytest.raises(RuntimeError, match="fixture delivery down"):
                asyncio.run(module.execute(bot, event, Message("讨伐 2026-11"), "claim"))
        assert len(rows(season, "season_title_sources", player=True)) == 1
        sent = AsyncMock(return_value=SimpleNamespace(message_id="sent-real", reference_id="quoted-real"))
        with patch.object(module, "handle_send", sent):
            asyncio.run(module.execute(bot, event, Message("讨伐 2026-11"), "claim"))
            assert "不会重复授予" in sent.call_args.kwargs["fallback_msg"]
            assert sent.call_args.args[1] is event
        assert len(rows(season, "season_title_sources", player=True)) == 1
        assert len(rows(season, "season_reward_claims")) == 1


def test_compatibility_parser_and_sender_keep_original_public_results(commands):
    facade, module, _ = commands
    assert facade.parse("claim", "讨伐 2026-11") == ("讨伐", "2026-11")
    result = SimpleNamespace(message_id="sent-real", reference_id="quoted-real")
    with patch.object(module, "handle_send", AsyncMock(return_value=result)):
        assert asyncio.run(facade.send(object(), object(), module.failure("season_not_sealed", "讨伐"))) is result


def test_runtime_migrations_jobs_binding_config_reload_and_cleanup(runtime, tmp_path):
    from nonebot_plugin_xiuxian_2.features.base.season_reward_binding import season_reward_application
    from nonebot_plugin_xiuxian_2.features.plugin_config.application import PluginConfigApplication
    assert season_reward_application() is runtime.services["season_rewards"]
    assert not runtime.services["season_rewards"].enabled()
    writer = Mock()
    panel = PluginConfigApplication(config_factory=lambda: SimpleNamespace(bot_uin=10), config_file=tmp_path / "main.py",
                                    writer=writer, runtime_context=runtime)
    for value in (True, 6, "1e2", -1):
        ok, _ = panel.save_values({"season_reward_min_active_days": value})
        assert not ok and not writer.called
    ok, _ = panel.save_values({"season_reward_mode": "weekly"})
    assert not ok and not writer.called
    ok, _ = panel.save_values({"season_rewards_enabled": True, "season_reward_close_grace_minutes": 10})
    assert ok and runtime.services["season_rewards"].enabled()
    assert runtime.services["season_rewards"].rule_settings()["grace_seconds"] == 600
    assert json.loads(runtime.paths.config_file.read_text())["season_rewards_enabled"] is True
    for key, required, absent in (("game_db", "season_reward_cycles", "season_title_sources"),
                                  ("player_db", "season_title_sources", "season_reward_cycles")):
        with DatabaseUnitOfWork(runtime.database.path(key), read_only=True) as uow:
            names = {row["name"] for row in uow.query_all("SELECT name FROM sqlite_master WHERE type='table'")}
        assert required in names and absent not in names
    assert "base.season_rewards" in {job.id for job in runtime.jobs.list()}
    asyncio.run(runtime.lifecycle.shutdown())
    with pytest.raises(RuntimeError, match="not configured"):
        season_reward_application()
