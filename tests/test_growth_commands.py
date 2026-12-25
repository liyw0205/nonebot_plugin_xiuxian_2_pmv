import asyncio
import ast
import json
import re
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch
from urllib.parse import unquote

import pytest

from nonebot_plugin_xiuxian_2.features.daily.domain import DailyActor
from nonebot_plugin_xiuxian_2.features.growth.manifest import FEATURE
from nonebot_plugin_xiuxian_2.features.growth.presentation.binding import configure_growth_application
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from tests.test_daily_bootstrap import runtime
from tests.test_growth_guide import growth, publish, balance, counts


def test_every_growth_practice_entry_is_an_existing_command():
    from nonebot_plugin_xiuxian_2.adapters.nonebot.markdown import _get_known_help_commands
    from nonebot_plugin_xiuxian_2.features.growth.domain import GOALS
    registered = _get_known_help_commands()
    source = Path(__file__).resolve().parents[1] / "nonebot_plugin_xiuxian_2/features/work/presentation/work_commands.py"
    patterns = [re.compile(ast.literal_eval(node.args[0])) for node in ast.walk(ast.parse(source.read_text(encoding="utf-8")))
                if isinstance(node, ast.Call) and getattr(node.func, "id", "") == "on_regex"]
    for goal in GOALS:
        assert goal.entry_command.split()[0] in registered or any(pattern.fullmatch(goal.entry_command) for pattern in patterns), goal
        for _, command in goal.related_commands:
            assert command.split()[0] in registered, goal
        if goal.kind != "graduation":
            assert goal.steps, goal


def test_onboarding_focuses_next_step_and_keeps_full_categories(growth):
    from nonebot_plugin_xiuxian_2.features.growth.messages import status_message
    growth.app.initialize(growth.actor, "open")
    initial = counts(growth)
    reply = status_message(growth.app.status(growth.actor), step_reward=5000, graduation_reward=10000)
    assert "当前目标：初次签到" in reply.plain
    assert "修仙签到" in reply.plain and "悬赏历练" not in reply.plain
    basics = status_message(growth.app.status(growth.actor, "basic"), step_reward=5000, graduation_reward=10000)
    assert all(title in basics.plain for title in ("初次签到", "静心修行", "初次出关", "悬赏历练"))
    assert counts(growth) == initial
    assert growth.app.dispatch(publish(growth, "sign_in", "sign").event_id)
    assert growth.app.claim(growth.actor, "sign-claim", "sign_once").state == "applied"
    reply = status_message(growth.app.status(growth.actor), step_reward=5000, graduation_reward=10000)
    assert "当前目标：静心修行" in reply.plain and "实际结算" in reply.plain


def test_onboarding_closing_detail_explains_both_actions_and_clickable_commands(growth):
    from nonebot_plugin_xiuxian_2.features.growth.messages import status_message
    growth.app.initialize(growth.actor, "open")
    reply = status_message(growth.app.status(growth.actor, "closing_once"), step_reward=5000, graduation_reward=10000)
    assert "先进入闭关" in reply.plain and "出关结算成功" in reply.plain
    from nonebot_plugin_xiuxian_2.adapters.nonebot.text_replies import render_text_reply
    commands = [unquote(value) for value in re.findall(r"command=([^&)]*)", render_text_reply(reply))]
    assert {"闭关", "出关", "修行目标 初次签到"} <= set(commands)
    assert "闭关帮助" not in reply.plain
    assert len(commands) == len(set(commands))
    assert not set(commands) & {command for _, command in reply.buttons}


def test_unopened_claim_has_open_button_and_disabled_guide_has_no_open_button(growth):
    from nonebot_plugin_xiuxian_2.features.growth.messages import claim_message, status_message
    result = growth.app.claim(growth.actor, "unopened", "sign_once")
    reply = claim_message(result)
    assert ("开启", "修行目标 开启") in reply.buttons
    growth.app.enabled = lambda: False
    initial = counts(growth)
    reply = status_message(growth.app.status(growth.actor), step_reward=5000, graduation_reward=10000)
    assert "暂未开放" in reply.plain
    assert not any(command == "修行目标 开启" for _, command in reply.buttons)
    assert counts(growth) == initial


@pytest.fixture(scope="module")
def growth_commands():
    import nonebot
    try:
        driver = nonebot.get_driver()
    except ValueError:
        nonebot.init(command_start={""})
        driver = nonebot.get_driver()
    with patch.object(driver.config, "command_start", {""}):
        from nonebot_plugin_xiuxian_2.adapters.nonebot import growth as commands
        from nonebot_plugin_xiuxian_2.adapters.nonebot import matchers as routing
        from nonebot_plugin_xiuxian_2.adapters.nonebot import events
        routing.rebuild_on_compat_index()
        yield commands, routing, events, driver
    configure_growth_application(None)


def test_compatibility_entry_reuses_adapter_matchers_without_registration(growth_commands):
    import importlib
    from nonebot.matcher import matchers
    from nonebot_plugin_xiuxian_2.adapters.nonebot import markdown

    commands, _, _, _ = growth_commands
    before = sum(len(group) for group in matchers.values())
    shim = importlib.import_module("nonebot_plugin_xiuxian_2.features.growth.presentation.growth_commands")
    namespace = {
        "__name__": shim.__name__,
        "__package__": shim.__package__,
        "__file__": shim.__file__,
        "__spec__": shim.__spec__,
    }
    exec(compile(Path(shim.__file__).read_text(encoding="utf-8"), shim.__file__, "exec"), namespace)
    assert sum(len(group) for group in matchers.values()) == before
    for name in ("status", "claim", "help_command", "status_", "claim_", "help_"):
        assert namespace[name] is getattr(commands, name)
    for matcher in (commands.status, commands.claim, commands.help_command):
        assert matcher.priority == 6 and matcher.block is True
        assert sum(group.count(matcher) for group in matchers.values()) == 1
    assert {"修行目标", "新手引导", "领取成长奖励", "修行目标帮助"} <= markdown._get_known_help_commands()


@pytest.mark.parametrize("ids,expected", (
    ({"message_id": "real-message", "id": "alternate"}, "real-message"),
    ({"id": "qq-message"}, "qq-message"),
))
def test_adapter_context_keeps_resolved_actor_and_real_source_ids(growth_commands, ids, expected):
    from nonebot.adapters.onebot.v11 import Message
    from nonebot_plugin_xiuxian_2.features.growth.command_service import growth_help

    commands, _, _, _ = growth_commands
    bot = SimpleNamespace(adapter=SimpleNamespace(get_name=lambda: "OneBot V11"), self_id="account")
    event = SimpleNamespace(user_id="platform-user", group_id="group", event_id="event-only",
                            reference_id="real-reference", **ids)
    with patch.object(commands, "assign_bot", AsyncMock(return_value=(bot, event))), \
         patch.object(commands, "check_user", return_value=(True, {"user_id": "resolved-role"}, "")), \
         patch.object(commands, "growth_application", return_value=Mock()), \
         patch.object(commands.GrowthCommandService, "execute", autospec=True, return_value=growth_help("")) as execute, \
         patch.object(commands, "handle_send", AsyncMock()):
        asyncio.run(commands.execute(bot, event, Message("开启")))
    context = execute.call_args.args[1]
    assert (context.platform, context.account_id, context.user_id) == ("OneBot V11", "account", "resolved-role")
    assert (context.message_id, context.reply_to_message_id, context.event_id) == (expected, "real-reference", "event-only")
    assert not hasattr(context, "bot") and not hasattr(context, "raw_event")


def test_adapter_does_not_use_event_id_as_a_mutation_message_id(growth_commands):
    from nonebot.adapters.onebot.v11 import Message

    commands, _, _, _ = growth_commands
    app = Mock()
    bot = SimpleNamespace(adapter=SimpleNamespace(get_name=lambda: "OneBot V11"), self_id="account")
    event = SimpleNamespace(user_id="platform-user", event_id="not-a-message")
    delivered = AsyncMock()
    with patch.object(commands, "assign_bot", AsyncMock(return_value=(bot, event))), \
         patch.object(commands, "check_user", return_value=(True, {"user_id": "resolved-role"}, "")), \
         patch.object(commands, "growth_application", return_value=app), \
         patch.object(commands, "handle_send", delivered):
        asyncio.run(commands.execute(bot, event, Message("开启")))
    assert not app.mock_calls
    assert "无法识别" in delivered.call_args.kwargs["fallback_msg"]


@pytest.mark.parametrize("transport", ("onebot", "qq_full", "qq_at"))
def test_real_matchers_parameters_financial_replay_and_disable(growth, growth_commands, transport):
    from nonebot.message import handle_event
    from nonebot_plugin_xiuxian_2.adapters.nonebot.command_control import apply_disable_targets, known_commands
    from nonebot_plugin_xiuxian_2.core.command_categories import command_category
    commands, routing, events, driver = growth_commands
    configure_growth_application(growth.app)
    routing.rebuild_on_compat_index()
    if transport == "onebot":
        from nonebot.adapters.onebot.v11 import Adapter, Bot, GroupMessageEvent
        bot = Bot(Adapter(driver), "100")
        def make_event(text, sequence):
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
        def make_event(text, sequence):
            return event_type(id=f"{transport}-{sequence}", content=text, author={"id": "user", "member_openid": "user"},
                              group_id="group", group_openid="group")
    delivered = AsyncMock(return_value=None)
    checked = Mock(return_value=(True, {"user_id": "u"}, ""))
    async def journey():
        sequence = 0
        async def dispatch(text, message_id=None):
            nonlocal sequence
            sequence += 1
            current = make_event(text, message_id or sequence)
            with patch.object(commands, "assign_bot", AsyncMock(return_value=(bot, current))):
                await handle_event(bot, current)
        with patch.object(commands, "handle_send", delivered), patch.object(commands, "check_user", checked), \
             patch.object(routing, "prime_user_blackhouse_status", return_value=False), \
             patch.object(events, "put_bot", []), patch.object(events, "_check_command_ingress_rate_limit", AsyncMock()):
            initial = counts(growth)
            await dispatch("新手引导")
            assert "当前目标" in delivered.call_args.kwargs["fallback_msg"] and balance(growth) == 10  # auto-opens profile, no reward given
            before = checked.call_count
            await dispatch("领取成长奖励 不存在")
            assert "目标名称" in delivered.call_args.args[2] and checked.call_count == before
            await dispatch("修行目标 开启")
            assert growth.app.repository.player_status("u")[0]
            assert balance(growth) == 10
            assert growth.app.dispatch(publish(growth, "sign_in", "sign").event_id)
            await dispatch("修行目标 初次签到")
            assert "可领取" in delivered.call_args.args[2] and "command=" in delivered.call_args.args[2]
            assert delivered.call_args.kwargs["native_markdown"] is True
            await dispatch("领取成长奖励 初次签到", 100)
            assert "5000000" in delivered.call_args.args[2] and balance(growth) == 5000010
            row = growth.app.repository.claims("u")[0]
            original_message_id = "100" if transport == "onebot" else f"{transport}-100"
            assert row["operation_id"] == f"growth:{bot.adapter.get_name()}:{bot.self_id}:u:{original_message_id}"
            await dispatch("领取成长奖励 初次签到", 100)
            assert balance(growth) == 5000010
            await dispatch("领取成长奖励 初次签到", 101)
            assert "不会再次发奖" in delivered.call_args.args[2] and balance(growth) == 5000010
            await dispatch("修行目标 记录")
            assert "初次签到" in delivered.call_args.args[2]
            await dispatch("修行目标帮助")
            assert "修行目标" in delivered.call_args.kwargs["fallback_msg"]
            for source, amount, closing, title in (("cultivation_minute", 30, False, "静心修行"),
                                                   ("out_closing_minute", 0, True, "初次出关"),
                                                   ("work_complete", 1, False, "悬赏历练")):
                assert growth.app.dispatch(publish(growth, source, source, amount, closing).event_id)
                await dispatch("修行目标")
                assert f"当前目标：{title}" in delivered.call_args.kwargs["fallback_msg"]
                await dispatch(f"领取成长奖励 {title}")
                assert "奖励已到账" in delivered.call_args.kwargs["fallback_msg"]
            for source in ("boss_attack", "map_mission_complete", "sect_task_complete", "dungeon_clear"):
                assert growth.app.dispatch(publish(growth, source, source).event_id)
            await dispatch("修行目标")
            assert "还可选择2项" in delivered.call_args.kwargs["fallback_msg"]
            assert all(command == "修行目标" or command == "修行目标 记录" for _, command in delivered.call_args.kwargs["keyboard_rows"][0])
            for title in ("讨伐妖兽", "山河委托"):
                await dispatch(f"修行目标 {title}")
                assert "可领取" in delivered.call_args.kwargs["fallback_msg"]
                await dispatch(f"领取成长奖励 {title}")
                assert "奖励已到账" in delivered.call_args.kwargs["fallback_msg"]
            await dispatch("领取成长奖励 宗门修行")
            assert "自选奖励额度已用完" in delivered.call_args.kwargs["fallback_msg"]
            await dispatch("修行目标")
            assert "当前目标：结业" in delivered.call_args.kwargs["fallback_msg"]
            await dispatch("领取成长奖励 结业")
            assert "10000000" in delivered.call_args.kwargs["fallback_msg"] and balance(growth) == 40000010
            await dispatch("领取成长奖励 结业")
            assert balance(growth) == 40000010
            await dispatch("修行目标")
            assert "已结业" in delivered.call_args.kwargs["fallback_msg"]
            assert len(growth.app.repository.claims("u")) == 7
            routing.rebuild_on_compat_index()
            assert {spec.name for spec in FEATURE.commands} <= set(known_commands())
            assert command_category("xiuxian_growth", "修行目标")[0] == "activity"
            routing.rebuild_on_compat_index()
            assert apply_disable_targets("领取成长奖励", disabled=True) == (["领取成长奖励"], [])
            try:
                previous = delivered.await_count
                await dispatch("领取成长奖励 初次签到")
                assert delivered.await_count == previous
            finally:
                apply_disable_targets("领取成长奖励", disabled=False)
            if transport == "qq_full":
                previous = delivered.await_count
                await dispatch("<@other-user> 领取成长奖励 初次签到")
                assert delivered.await_count == previous
            growth.app.enabled = lambda: False
            await dispatch("修行目标 基础")
            assert "已领取" in delivered.call_args.kwargs["fallback_msg"]
            await dispatch("修行目标 自选")
            assert "暂未开放" in delivered.call_args.kwargs["fallback_msg"]
    asyncio.run(journey())


def test_invalid_arguments_and_missing_actor_do_not_access_business_storage(growth_commands):
    commands, _, _, _ = growth_commands
    from nonebot.adapters.onebot.v11 import Message
    delivered = AsyncMock()
    with patch.object(commands, "assign_bot", side_effect=AssertionError("invalid args must stop early")), \
         patch.object(commands, "handle_send", delivered):
        asyncio.run(commands.execute(None, None, Message("基础 2")))
    assert "目标名称" in delivered.call_args.args[2]
    with patch.object(commands, "assign_bot", AsyncMock(return_value=(None, None))), \
         patch.object(commands, "check_user", return_value=(False, {}, "请先入门")), \
         patch.object(commands, "growth_application", side_effect=AssertionError("unregistered player must not access growth")), \
         patch.object(commands, "handle_send", delivered):
        asyncio.run(commands.execute(None, None, Message("")))
    assert "请先入门" in delivered.call_args.args[2]


def test_unknown_business_errors_have_reference_and_nonebot_flow_propagates(growth, growth_commands):
    commands, _, _, _ = growth_commands
    from nonebot.adapters.onebot.v11 import Message
    from nonebot.exception import FinishedException
    configure_growth_application(growth.app)
    bot = SimpleNamespace(adapter=SimpleNamespace(get_name=lambda: "test"), self_id="bot")
    event = SimpleNamespace(message_id="message")
    delivered = AsyncMock()
    with patch.object(commands, "assign_bot", AsyncMock(return_value=(bot, event))), \
         patch.object(commands, "check_user", return_value=(True, {"user_id": "u"}, "")), \
         patch.object(commands, "handle_send", delivered):
        with patch.object(growth.app, "status", side_effect=RuntimeError("database failure")):
            asyncio.run(commands.execute(bot, event, Message("")))
        assert "定位号：" in delivered.call_args.args[2] and "database failure" not in delivered.call_args.args[2]
        with patch.object(growth.app, "status", side_effect=FinishedException()):
            with pytest.raises(FinishedException):
                asyncio.run(commands.execute(bot, event, Message("")))


@pytest.mark.parametrize("failure_at", ("assign_bot", "check_user", "growth_application"))
def test_actor_and_binding_failures_also_have_safe_reference(growth_commands, failure_at):
    commands, _, _, _ = growth_commands
    from nonebot.adapters.onebot.v11 import Message
    bot = SimpleNamespace(adapter=SimpleNamespace(get_name=lambda: "test"), self_id="bot")
    event = SimpleNamespace(message_id="message")
    delivered = AsyncMock()
    with patch.object(commands, "assign_bot", AsyncMock(return_value=(bot, event))), \
         patch.object(commands, "check_user", return_value=(True, {"user_id": "u"}, "")), \
         patch.object(commands, "handle_send", delivered), \
         patch.object(commands, failure_at, side_effect=RuntimeError("private storage details")):
        asyncio.run(commands.execute(bot, event, Message("")))
    assert "定位号：" in delivered.call_args.args[2]
    assert "private storage details" not in delivered.call_args.args[2]


def test_panel_growth_fields_persist_to_runtime_json_and_validate_before_any_write(runtime, tmp_path):
    from nonebot_plugin_xiuxian_2.features.plugin_config.application import PluginConfigApplication
    writer = Mock(return_value=(True, "配置保存成功"))
    panel = PluginConfigApplication(config_factory=lambda: SimpleNamespace(bot_uin=10), config_file=tmp_path / "main.py",
                                    writer=writer, runtime_context=runtime)
    assert {row["field_name"] for row in panel.config_by_category()["修行目标"]} == {spec.name for spec in FEATURE.config}
    for value in (True, 1.1, "1e20", -1):
        ok, _ = panel.save_values({"bot_uin": "20", "growth_step_stone": value})
        assert not ok and not writer.called
    ok, text = panel.save_values({"growth_guide_enabled": False, "growth_step_stone": str(10**30)})
    assert ok and "已生效" in text and not writer.called
    assert not runtime.services["growth"].enabled()
    assert runtime.services["growth"].step_reward() == 10**30
    assert json.loads(runtime.paths.config_file.read_text())["growth_step_stone"] == 10**30
    assert panel.get_values()["growth_step_stone"] == 10**30


def test_real_lifecycle_registers_growth_callback_and_cleans_binding(runtime):
    from nonebot_plugin_xiuxian_2.features.growth.presentation.binding import growth_application
    assert growth_application() is runtime.services["growth"]
    assert "growth.projection" in runtime.outbox_handlers
    assert runtime.services["sign_in"].growth_projector.__self__ is runtime.services["growth"]
    assert runtime.services["buff"].growth_projector.__self__ is runtime.services["growth"]
    asyncio.run(runtime.lifecycle.shutdown())
    with pytest.raises(RuntimeError, match="not configured"):
        growth_application()
