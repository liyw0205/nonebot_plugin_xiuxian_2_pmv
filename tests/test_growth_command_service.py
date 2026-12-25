from __future__ import annotations

import asyncio
import sqlite3
from dataclasses import FrozenInstanceError, replace
from unittest.mock import Mock, patch

import pytest

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.core.messaging import TextReply
from nonebot_plugin_xiuxian_2.core.ports import CommandContext
from nonebot_plugin_xiuxian_2.core.result import DeliveryResult, ReplyPlan
from nonebot_plugin_xiuxian_2.features.growth.command_service import (
    GrowthCommandService,
    growth_help,
    parse_growth_command,
)
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from tests.test_growth_guide import balance, counts, growth, publish


def context(message_id="message"):
    return CommandContext(
        platform="fake",
        scene="group",
        user_id="u",
        account_id="account",
        group_id="group",
        message_id=message_id,
        reply_to_message_id="reference",
    )


@pytest.mark.parametrize("text,claiming,kind,category", (
    ("", False, "status", None),
    (" 开启 ", False, "initialize", None),
    ("基础", False, "status", "basic"),
    ("自选", False, "status", "optional"),
    ("记录", False, "records", None),
    ("初次签到", False, "status", "sign_once"),
    ("初次签到", True, "claim", "sign_once"),
))
def test_neutral_parser_preserves_existing_arguments(text, claiming, kind, category):
    command = parse_growth_command(text, claiming=claiming)
    assert (command.kind, command.category) == (kind, category)


def test_neutral_command_flow_returns_plans_and_replays_after_failed_delivery(growth):
    service = GrowthCommandService(growth.app)
    before = counts(growth)
    initial = service.execute(context(), parse_growth_command(""))
    assert isinstance(initial, ReplyPlan) and isinstance(initial.content, TextReply)
    assert initial.intent == "markdown" and not initial.reference
    assert "开启" in initial.content.plain and counts(growth) == before
    service.execute(context("open"), parse_growth_command("开启"))
    assert growth.app.dispatch(publish(growth, "sign_in", "source-sign").event_id)

    request = context("claim-original-id")
    command = parse_growth_command("初次签到", claiming=True)
    result = service.execute(request, command)
    assert "5000000" in result.content.plain and balance(growth) == 5000010
    with DatabaseUnitOfWork(growth.game, read_only=True) as unit:
        receipt = unit.query_one("SELECT operation_id FROM growth_claims WHERE user_id='u'")
    assert receipt["operation_id"] == "growth:fake:account:u:claim-original-id"

    class FakeHost:
        def __init__(self):
            self.sent = []

        async def send(self, source, plan):
            self.sent.append((source, plan))
            if len(self.sent) == 1:
                raise ConnectionError("delivery failed after business commit")
            return DeliveryResult("sent", "real-message", "real-reference")

    host = FakeHost()
    with pytest.raises(ConnectionError):
        asyncio.run(host.send(request, result))
    growth.app.enabled = lambda: False
    replay = service.execute(request, command)
    delivery = asyncio.run(host.send(request, replay))
    assert "不会再次发奖" in replay.content.plain and balance(growth) == 5000010
    assert (delivery.message_id, delivery.reference_id) == ("real-message", "real-reference")
    assert host.sent[1][0].message_id == "claim-original-id"
    assert host.sent[1][0].reply_to_message_id == "reference"
    history = service.execute(context(), parse_growth_command("记录"))
    assert "初次签到" in history.content.plain


@pytest.mark.parametrize("field,subject", (
    ("message_id", "operation"),
    ("account_id", "account"),
    ("user_id", "actor"),
))
@pytest.mark.parametrize("text,claiming", (("开启", False), ("初次签到", True)))
def test_missing_identity_refuses_mutation_before_accessing_application(field, subject, text, claiming):
    app = Mock()
    result = GrowthCommandService(app).execute(
        replace(context(), **{field: None}), parse_growth_command(text, claiming=claiming)
    )
    assert result.content.reason == ("user_missing" if field == "user_id" else "operation_invalid")
    assert result.content.subject == subject
    assert not app.mock_calls


def test_known_rejections_keep_reason_and_subject_in_neutral_reply(growth):
    service = GrowthCommandService(growth.app)
    result = service.execute(context(), parse_growth_command("初次签到", claiming=True))
    assert (result.content.reason, result.content.subject) == ("growth_not_initialized", "growth")
    assert ("开启", "修行目标 开启") in result.content.buttons
    service.execute(context("open"), parse_growth_command("开启"))
    assert growth.app.dispatch(publish(growth, "sign_in", "sign").event_id)
    replay = service.execute(context(), parse_growth_command("初次签到", claiming=True))
    assert (replay.content.reason, replay.content.subject) == ("growth_not_initialized", "growth")
    assert balance(growth) == 10
    with patch.object(
        growth.app, "status",
        side_effect=DomainError("conflict", "fixture", details={"operation_id": "old", "subject": "sign_once"}),
    ):
        result = service.execute(context(), parse_growth_command(""))
    assert (result.content.reason, result.content.subject) == ("operation_conflict", "sign_once")


def test_fake_host_complete_growth_guide_has_the_same_reward_and_refusal_contract(growth):
    service = GrowthCommandService(growth.app)
    service.execute(context("open"), parse_growth_command("开启"))
    for source, amount, closing, title in (
        ("sign_in", 1, False, "初次签到"),
        ("cultivation_minute", 30, False, "静心修行"),
        ("out_closing_minute", 0, True, "初次出关"),
        ("work_complete", 1, False, "悬赏历练"),
    ):
        assert growth.app.dispatch(publish(growth, source, source, amount, closing).event_id)
        status = service.execute(context(), parse_growth_command(""))
        assert f"当前目标：{title}" in status.content.plain
        result = service.execute(context(title), parse_growth_command(title, claiming=True))
        assert "奖励已到账" in result.content.plain
    for source in ("boss_attack", "map_mission_complete", "sect_task_complete"):
        assert growth.app.dispatch(publish(growth, source, source).event_id)
    for title in ("讨伐妖兽", "山河委托"):
        result = service.execute(context(title), parse_growth_command(title, claiming=True))
        assert "5000000" in result.content.plain
    refusal = service.execute(context("third"), parse_growth_command("宗门修行", claiming=True))
    assert (refusal.content.reason, refusal.content.subject) == ("growth_optional_limit", "sect_once")
    result = service.execute(context("graduation"), parse_growth_command("结业", claiming=True))
    assert "10000000" in result.content.plain
    assert balance(growth) == 40000010 and len(growth.app.repository.claims("u")) == 7
    assert "已结业" in service.execute(context(), parse_growth_command("")).content.plain
    replay = service.execute(context("graduation"), parse_growth_command("结业", claiming=True))
    assert "不会再次发奖" in replay.content.plain and balance(growth) == 40000010


def test_unknown_error_is_not_disguised_as_known_rejection(growth):
    with patch.object(growth.app, "status", side_effect=RuntimeError("fixture failure")):
        with pytest.raises(RuntimeError, match="fixture failure"):
            GrowthCommandService(growth.app).execute(context(), parse_growth_command(""))


@pytest.mark.parametrize("behavior", ("IGNORE", "ABORT, 'fixture rejection'"))
def test_neutral_claim_keeps_transaction_rollback_and_failure_subject(growth, behavior):
    service = GrowthCommandService(growth.app)
    service.execute(context("open"), parse_growth_command("开启"))
    assert growth.app.dispatch(publish(growth, "sign_in", "source-sign").event_id)
    with DatabaseUnitOfWork(growth.game, immediate=True) as unit:
        unit.execute(
            "CREATE TRIGGER reject_claim BEFORE INSERT ON growth_claims "
            f"BEGIN SELECT RAISE({behavior}); END"
        )
    if behavior == "IGNORE":
        result = service.execute(context("claim"), parse_growth_command("初次签到", claiming=True))
        assert result.content.reason == "growth_write_rejected"
        assert result.content.subject == "claim"
    else:
        with pytest.raises(sqlite3.IntegrityError, match="fixture rejection"):
            service.execute(context("claim"), parse_growth_command("初次签到", claiming=True))
    assert balance(growth) == 10
    with DatabaseUnitOfWork(growth.game, read_only=True) as unit:
        assert unit.query_one("SELECT COUNT(*) AS n FROM growth_claims")["n"] == 0
        assert unit.query_one("SELECT COUNT(*) AS n FROM economy_log")["n"] == 0
        assert unit.query_one("SELECT COUNT(*) AS n FROM operation_ledger")["n"] == 0
        assert unit.query_one("SELECT COUNT(*) AS n FROM growth_claim_plans")["n"] == 1


def test_help_plan_has_semantic_actions_without_platform_markup():
    plan = growth_help("")
    assert isinstance(plan.content, TextReply)
    assert plan.content.links == (("基础", "修行目标 基础"), ("自选", "修行目标 自选"))
    assert "mqqapi" not in plan.content.plain
    assert "不需要参数" in growth_help("extra").content.plain


def test_semantic_reply_freezes_actions_and_keeps_plain_text():
    lines, links, buttons = ["text"], [["link", "command"]], [["button", "action"]]
    reply = TextReply(lines, links, buttons, reason="refused", subject="actor")
    lines.append("later")
    links[0][1] = "changed"
    buttons[0][1] = "changed"
    assert reply.plain == "text\nlink：command\n操作：action"
    assert (reply.reason, reply.subject) == ("refused", "actor")
    with pytest.raises(FrozenInstanceError):
        reply.reason = "changed"


def test_nonebot_gateway_renders_neutral_plan_without_changing_actions_or_result_ids():
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from nonebot_plugin_xiuxian_2.adapters.nonebot.gateway import NoneBotMessageGateway
    from nonebot_plugin_xiuxian_2.core.messaging import SendResult

    delivery = SimpleNamespace(
        reply_enhanced=AsyncMock(return_value=SendResult("sent-id", "sent-reference", {})),
        reply=AsyncMock(),
    )
    source = SimpleNamespace(bot=object(), raw_event=object())
    plan = growth_help("")
    outcome = asyncio.run(NoneBotMessageGateway(delivery).send(source, plan))
    assert (outcome.message_id, outcome.reference_id) == ("sent-id", "sent-reference")
    payload = delivery.reply_enhanced.await_args.kwargs
    assert "mqqapi://aio/inlinecmd" in payload["markdown"]
    assert payload["fallback_text"] == plan.content.plain
    assert payload["keyboard_rows"] == [list(plan.content.buttons)]
    delivery.reply.assert_not_called()


@pytest.mark.parametrize("intent,enhanced_available", (("plain", True), ("markdown", False)))
def test_nonebot_gateway_plain_semantic_reply_keeps_actions_and_reference(intent, enhanced_available):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from nonebot_plugin_xiuxian_2.adapters.nonebot.gateway import NoneBotMessageGateway
    from nonebot_plugin_xiuxian_2.core.messaging import SendResult

    delivery = SimpleNamespace(reply=AsyncMock(return_value=SendResult("sent-id", "reference-id", {})))
    if enhanced_available:
        delivery.reply_enhanced = AsyncMock()
    source = SimpleNamespace(bot=object(), raw_event=object())
    plan = replace(growth_help(""), reference=True, intent=intent)
    result = asyncio.run(NoneBotMessageGateway(delivery).send(source, plan))
    assert (result.message_id, result.reference_id) == ("sent-id", "reference-id")
    delivery.reply.assert_awaited_once_with(source.bot, source.raw_event, plan.content.plain, include_reference=True)
    if enhanced_available:
        delivery.reply_enhanced.assert_not_called()


@pytest.mark.parametrize("scene", ("group", "private"))
@pytest.mark.parametrize("mode", ("markdown", "unsupported", "render_failed"))
def test_semantic_reply_runs_real_delivery_policy_with_ids_and_fallback(scene, mode):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from nonebot_plugin_xiuxian_2.adapters.nonebot.gateway import NoneBotMessageGateway
    from nonebot_plugin_xiuxian_2.core.ports.contracts import MessageTransport
    from nonebot_plugin_xiuxian_2.infrastructure.messaging.delivery import MessageDeliveryService

    transport = Mock(spec=MessageTransport)
    transport.supports.side_effect = lambda bot, capability: mode != "unsupported" and capability in {"markdown", "keyboard"}
    transport.get_chat_scene.return_value = scene
    transport.get_source_message_id.return_value = "source-id"
    transport.get_event_id.return_value = None
    transport.get_group_id.return_value = "group"
    transport.get_user_id.return_value = "user"
    transport.prepare_markdown.side_effect = lambda markdown, rows: (markdown, rows)
    transport.build_markdown_keyboard.return_value = ("markdown", "keyboard")
    if mode == "render_failed":
        transport.build_markdown_keyboard.side_effect = RuntimeError("fixture rendering failed")
    sender = AsyncMock(return_value={"id": "returned-message", "reference": "returned-reference"})
    transport.send_group_message = sender
    transport.send_private_message = sender
    transport.extract_result_message_id.side_effect = lambda raw: raw["id"]
    transport.extract_result_reference_id.side_effect = lambda raw: raw["reference"]
    source = SimpleNamespace(bot=object(), raw_event=object())
    plan = growth_help("")
    result = asyncio.run(NoneBotMessageGateway(MessageDeliveryService(transport=transport)).send(source, plan))
    assert (result.status, result.message_id, result.reference_id) == ("sent", "returned-message", "returned-reference")
    kwargs = sender.await_args.kwargs
    assert kwargs["source_message_id"] == "source-id"
    assert "message_reference_id" not in kwargs
    if mode == "markdown":
        assert kwargs["message"] == ("markdown", "keyboard")
        assert transport.prepare_markdown.call_args.args[1] == [list(plan.content.buttons)]
        assert "mqqapi://aio/inlinecmd" in transport.prepare_markdown.call_args.args[0]
    else:
        assert kwargs["message"] == plan.content.plain
    sender.assert_awaited_once()
