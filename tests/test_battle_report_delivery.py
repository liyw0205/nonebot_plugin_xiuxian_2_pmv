from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from nonebot.exception import FinishedException

from nonebot_plugin_xiuxian_2.adapters.nonebot import battle_report_delivery as brd


class _RateLimitError(Exception):
    code = 40034128


def test_summary_is_sent_before_report_nodes():
    calls = []

    async def fake_handle_send(bot, event, text, **kwargs):
        calls.append(("summary", text))

    async def fake_send_msg_handler(bot, event, nodes, **kwargs):
        calls.append(("report", list(nodes), kwargs.get("max_messages")))

    nodes = [{"type": "node", "data": {"name": "甲", "uin": "1", "content": "攻击"}}]
    with patch.object(brd, "handle_send", fake_handle_send), patch.object(brd, "send_msg_handler", fake_send_msg_handler):
        asyncio.run(brd.deliver_battle_report(object(), object(), nodes, summary="胜利！获得灵石100"))
    assert calls[0] == ("summary", "胜利！获得灵石100")
    assert calls[1][0] == "report" and calls[1][2] == 3


def test_rate_limit_stops_report_and_points_to_replay_without_raising():
    summaries = []

    async def fake_handle_send(bot, event, text, **kwargs):
        summaries.append(text)

    async def rate_limited_report(*args, **kwargs):
        raise _RateLimitError("40034128 被动回复次数超过限制")

    with patch.object(brd, "handle_send", fake_handle_send), patch.object(brd, "send_msg_handler", rate_limited_report):
        stored = asyncio.run(brd.deliver_battle_report(
            object(), object(), [{"type": "node", "data": {"name": "甲", "uin": "1", "content": "x"}}],
            summary="结算摘要", summary_kwargs={}, report_application=None,
        ))
    assert stored is None
    assert summaries[0] == "结算摘要"
    assert any("战报" in s and ("回放" in s or "额度" in s) for s in summaries[1:])


def test_transport_failure_never_raises_but_control_flow_propagates():
    async def boom(*args, **kwargs):
        raise ConnectionError("offline")

    with patch.object(brd, "handle_send", AsyncMock(side_effect=boom)), patch.object(brd, "send_msg_handler", AsyncMock(side_effect=boom)):
        asyncio.run(brd.deliver_battle_report(object(), object(), [{"type": "node", "data": {"content": "x"}}], summary="s"))

    async def control(*args, **kwargs):
        raise FinishedException()

    with patch.object(brd, "handle_send", AsyncMock(return_value=None)), patch.object(brd, "send_msg_handler", control):
        with pytest.raises(FinishedException):
            asyncio.run(brd.deliver_battle_report(object(), object(), [{"type": "node", "data": {"content": "x"}}], summary="s"))


def test_report_persistence_failure_does_not_block_summary():
    sent = []

    async def fake_handle_send(bot, event, text, **kwargs):
        sent.append(text)

    class BrokenApp:
        def store(self, **kwargs):
            raise RuntimeError("disk full")

    with patch.object(brd, "handle_send", fake_handle_send), patch.object(brd, "send_msg_handler", AsyncMock()):
        asyncio.run(brd.deliver_battle_report(
            object(), object(), [{"type": "node", "data": {"content": "x"}}],
            summary="已结算", report_application=BrokenApp(), owner_id="u1", gameplay="通天塔",
        ))
    assert "已结算" in sent


def test_long_operation_ids_do_not_collide_and_flow_exceptions_escape():
    seen = []

    def store(**kwargs):
        seen.append(kwargs['operation_id'])
        return SimpleNamespace(ok=True, data={'report_id': 'stored'})

    def persist(suffix):
        return brd.persist_only(['出手'], operation_id='x' * 120 + suffix, owner_id='a',
                                gameplay='tower', report_application=SimpleNamespace(store=store))

    assert [persist(key) for key in ('1', '2', '1')] == ['stored'] * 3
    assert seen[0] == seen[2] and seen[0] != seen[1]

    def stop(**kwargs):
        raise FinishedException()

    with pytest.raises(FinishedException):
        brd.persist_only(['出手'], operation_id='m', owner_id='a', gameplay='tower',
                         report_application=SimpleNamespace(store=stop))
