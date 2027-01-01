"""从 NoneBot 运行钩子、实际投递服务到进程内快照。"""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import nonebot
import pytest
from nonebot.exception import FinishedException, PausedException, RejectedException, SkippedException
from nonebot.matcher import Matcher

nonebot.init()

from nonebot_plugin_xiuxian_2.adapters.nonebot import command_guard, events, matchers
from nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport import NoneBotMessageTransport
from nonebot_plugin_xiuxian_2.adapters.nonebot.qq import QQCapabilityRegistry
from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.core.player_reasons import reason_text
from nonebot_plugin_xiuxian_2.infrastructure.messaging.delivery import MessageDeliveryService
from nonebot_plugin_xiuxian_2.infrastructure.messaging.reliability import DeliveryError
from nonebot_plugin_xiuxian_2.infrastructure.observability import battle_metrics


class _Command(Matcher):
    pass


@pytest.fixture(autouse=True)
def isolated(monkeypatch):
    monkeypatch.setattr(battle_metrics, "_metrics", battle_metrics.BattleMetrics())
    monkeypatch.setitem(matchers._PRIMARY_COMMAND_NAMES, _Command, "试炼")


def test_command_counts_only_registered_runs_and_not_framework_failures():
    async def run():
        for end in (None, FinishedException(), PausedException(), RejectedException(), SkippedException()):
            matcher = _Command()
            await events.start_command_observation(matcher)
            await events.log_failed_command(None, None, matcher, end)
        other = Matcher()
        await events.start_command_observation(other)
        await events.log_failed_command(None, None, other, RuntimeError("unrelated"))

    with patch.object(events, "delivery_service") as service:
        asyncio.run(run())
        service.reply.assert_not_called()
    row = battle_metrics.snapshot()["stages"]["command"]
    assert row["count"] == 5 and row["failures"] == 0
    assert row["p95_ms"] >= 0


@pytest.mark.parametrize("guarded", (True, False))
@pytest.mark.parametrize("reason", ("battle_actor_busy", "battle_queue_full", "battle_wait_timeout", "battle_compute_timeout", None))
def test_exception_replies_once_and_preserves_reason_without_exporting_details(guarded, reason):
    private = "private-text-and-token"
    event = SimpleNamespace(get_user_id=lambda: private, raw_message=private)
    bot, matcher, send = object(), _Command(), AsyncMock()
    exc = DomainError("battle_busy", private, {"reason": reason, "subject": "battle"}) if reason else ValueError(private)

    @command_guard.guard_command("试炼", send=send)
    async def handler(bot, event):
        raise exc

    async def run():
        await events.start_command_observation(matcher)
        if guarded:
            with matcher.ensure_context(bot, event):
                await handler(bot, event)
        await events.log_failed_command(bot, event, matcher, None if guarded else exc)

    with patch.object(events, "delivery_service", SimpleNamespace(reply=send)), patch.object(command_guard, "logger") as log:
        asyncio.run(run())
    send.assert_awaited_once()
    reply = send.await_args.args[2]
    assert "试炼" in reply and private not in reply
    if reason:
        assert reason_text(reason) and reason_text(reason) in reply and "定位号" not in reply
        log.opt.assert_not_called()
    else:
        assert "定位号" in reply and log.opt.called
    report = battle_metrics.snapshot()
    assert private not in str(report)
    row = report["stages"]["command"]
    assert row["count"] == 1 and row["errors"] == {reason or "exception": 1}


@pytest.mark.parametrize("scene", ("private", "channel_private", "custom"))
def test_single_send_sample_per_reply_and_one_limit_event(scene):
    private = "credential-and-private-message"
    transport = NoneBotMessageTransport(QQCapabilityRegistry())
    service = MessageDeliveryService(transport=transport)
    event = SimpleNamespace(get_user_id=lambda: private, guild_id=private)
    send = AsyncMock(side_effect=[{"id": "ok"}, RuntimeError("40034128 " + private), FinishedException()])
    bot = SimpleNamespace(self_id="fixture")

    async def run():
        await service.reply(bot, event, private, include_reference=False)
        with pytest.raises(DeliveryError if scene != "custom" else RuntimeError):
            await service.reply(bot, event, private, include_reference=False)
        with pytest.raises(FinishedException):
            await service.reply(bot, event, private, include_reference=False)

    with (patch.object(transport, "get_chat_scene", return_value=scene),
          patch.object(transport, "send_private_message", send),
          patch.object(transport, "send_channel_private_message", send),
          patch.object(transport, "send_event_message", send),
          patch.object(transport, "record_send_message"),
          patch.object(transport, "is_qq_bot", return_value=True)):
        asyncio.run(run())
    assert send.await_count == 3
    stages = battle_metrics.snapshot()["stages"]
    assert stages["send"]["count"] == 3 and stages["send"]["errors"] == {"rate_limited": 1}
    assert stages["qq_rate_limit"]["count"] == 1
    assert private not in str(stages)


@pytest.mark.parametrize("mode", (2, 4))
def test_forwarded_messages_count_each_actual_send(mode):
    from nonebot_plugin_xiuxian_2.adapters.nonebot import message_helpers as helpers

    config = SimpleNamespace(markdown_status=False, merge_forward_send=mode, reference_reply=False)
    event = SimpleNamespace(get_user_id=lambda: "fixture")
    bot = SimpleNamespace(adapter=SimpleNamespace(get_name=lambda: "OneBot V11"), call_api=AsyncMock())
    nodes = [{"data": {"name": "name", "uin": "fixture", "content": "a" * 2400}}] * 2
    with (patch.object(helpers, "XiuConfig", return_value=config),
          patch.object(helpers, "is_group_event", return_value=False),
          patch.object(helpers, "get_chat_scene", return_value="private")):
        asyncio.run(helpers.send_msg_handler(bot, event, nodes))
    assert bot.call_api.await_count == 2
    row = battle_metrics.snapshot()["stages"]["send"]
    assert row["count"] == 2 and row["failures"] == 0
