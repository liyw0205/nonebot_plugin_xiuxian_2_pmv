from __future__ import annotations

import ast
import asyncio
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock

from nonebot.adapters.qq import Adapter
from nonebot.adapters.qq.bot import _check_at_me, _check_reply
from nonebot.adapters.qq.event import GroupAtMessageCreateEvent, GroupMessageCreateEvent
from nonebot.adapters.qq.message import Message
from nonebot.adapters.qq.models.payload import Dispatch
from nonebot.exception import IgnoredException


ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "nonebot_plugin_xiuxian_2/adapters/nonebot/events.py"


def load_boundary():
    """Load the real ingress helpers without starting plugins, jobs or databases."""
    tree = ast.parse(SOURCE.read_text(encoding="utf-8"))
    names = {
        "_safe_str", "_get_event_name", "_is_qq_group_message_create",
        "_get_bot_self_ids", "_get_event_to_me_mention_ids", "_is_self_mention_segment",
        "_is_other_bot_mention", "_has_self_mention", "_is_other_bot_at_message",
        "_is_blank_text_segment", "_mention_segment_user_id", "_is_human_user_mention",
        "_is_leading_other_user_at_without_self", "_strip_left_blank_text",
        "_strip_right_blank_text", "_refresh_event_text_cache", "_normalize_qq_group_at_message",
        "do_something",
    }
    nodes = [node for node in tree.body if getattr(node, "name", None) in names]
    for node in nodes:
        node.decorator_list = []
    namespace = {
        "XiuConfig": lambda: SimpleNamespace(),
        "IgnoredException": IgnoredException,
        "is_lifecycle_event": lambda event: False,
        "_check_command_ingress_rate_limit": AsyncMock(),
        "patch_context": lambda bot, event: (bot, event),
        "put_bot": [],
    }
    future = ast.ImportFrom(module="__future__", names=[ast.alias(name="annotations")], level=0)
    module = ast.fix_missing_locations(ast.Module(body=[future, *nodes], type_ignores=[]))
    exec(compile(module, str(SOURCE), "exec"), namespace)
    return SimpleNamespace(**namespace)


def bot_fixture():
    return SimpleNamespace(
        self_id="BOT_SELF", bot_info=SimpleNamespace(id="BOT_SELF"),
        self_info=SimpleNamespace(id="BOT_SELF", username="fixture-bot"),
    )


def mention(user_id="USER_A", *, bot=False, is_you=False):
    return {"scope": "single", "bot": bot, "id": user_id, "is_you": is_you,
            "member_openid": user_id, "username": "anonymous"}


async def parse_event(bot, content, *, mentions=None, reply=False,
                      event_type="GROUP_MESSAGE_CREATE"):
    data = {
        "id": "fixture-message", "content": content,
        "timestamp": "2026-11-29T00:00:00+08:00",
        "author": {"id": "SENDER", "member_openid": "SENDER", "bot": False},
        "group_id": "fixture-group", "group_openid": "fixture-group",
        "mentions": mentions,
    }
    if reply:
        data["msg_elements"] = [{
            "content": "fixture reply", "message_type": 0, "msg_idx": "fixture-reference",
            "author": {"bot": True, "username": "fixture-bot"},
        }]
    event = Adapter.payload_to_event(Dispatch(op=0, t=event_type, d=data, s=1))
    await _check_reply(bot, event)
    _check_at_me(bot, event)
    return event


class FullMessageAtBoundaryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.boundary = load_boundary()
        self.bot = bot_fixture()

    async def test_reply_to_bot_does_not_turn_a_leading_user_mention_into_self(self):
        event = await parse_event(self.bot, '<@USER_A> 双修',
                                  mentions=[mention()], reply=True)
        self.assertIsInstance(event, GroupMessageCreateEvent)
        self.assertNotIsInstance(event, GroupAtMessageCreateEvent)
        self.assertTrue(event.to_me)
        self.assertIsNotNone(event.reply)
        self.assertEqual([seg.type for seg in event.original_message], ['mention_user', 'text'])
        self.assertFalse(self.boundary._is_self_mention_segment(
            event.get_message()[0], self.bot, event))
        with self.assertRaises(IgnoredException):
            await self.boundary.do_something(self.bot, event)
        self.boundary._check_command_ingress_rate_limit.assert_not_awaited()
        self.assertEqual(event.get_message()[0].data['user_id'], 'USER_A')

    async def test_reply_to_bot_keeps_command_target_mentions(self):
        for command in ('双修', '交易', '收徒'):
            with self.subTest(command=command):
                event = await parse_event(self.bot, f'{command} <@USER_A>',
                                          mentions=[mention()], reply=True)
                before = event.get_message().copy()
                await self.boundary.do_something(self.bot, event)
                self.assertEqual(event.get_message(), before)
                self.assertEqual(event.get_message()[-1].data['user_id'], 'USER_A')

    async def test_plain_text_and_command_before_user_remain_allowed(self):
        for content, mentions in (('双修', None), ('双修 <@USER_A>', [mention()])):
            with self.subTest(content=content):
                event = await parse_event(self.bot, content, mentions=mentions)
                self.assertFalse(self.boundary._is_leading_other_user_at_without_self(self.bot, event))
                await self.boundary.do_something(self.bot, event)

    async def test_explicit_self_removed_by_adapter_still_allows_full_event(self):
        for content in ('<@BOT_SELF> 双修 <@USER_A>', '<@USER_A> 双修 <@BOT_SELF>'):
            with self.subTest(content=content):
                event = await parse_event(self.bot, content, mentions=[
                    mention('BOT_SELF', bot=True, is_you=True), mention()])
                self.assertTrue(event.to_me)
                self.assertTrue(any(seg.data.get('user_id') == 'BOT_SELF'
                                    for seg in event.original_message))
                self.assertFalse(any(seg.data.get('user_id') == 'BOT_SELF'
                                     for seg in event.get_message()))
                before = event.get_message().copy()
                await self.boundary.do_something(self.bot, event)
                self.assertEqual(
                    [seg for seg in event.get_message() if seg.type != 'text'],
                    [seg for seg in before if seg.type != 'text'],
                )
                self.assertEqual(event.get_plaintext().rstrip(), before.extract_plain_text().rstrip())
                self.assertTrue(any(seg.data.get('user_id') == 'USER_A'
                                    for seg in event.get_message()))

    async def test_leading_nonself_is_ignored_with_whitespace_and_without_metadata(self):
        for content, mentions in (('<@USER_A> 双修', [mention()]),
                                  (' \xa0<@USER_A> 双修', None)):
            with self.subTest(content=content):
                event = await parse_event(self.bot, content, mentions=mentions)
                with self.assertRaises(IgnoredException):
                    await self.boundary.do_something(self.bot, event)

    async def test_mentions_appended_without_inline_position_are_not_treated_as_prefix(self):
        event = await parse_event(self.bot, '双修', mentions=[mention()])
        self.assertEqual([seg.type for seg in event.original_message], ['text', 'mention_user'])
        before = event.get_message().copy()
        await self.boundary.do_something(self.bot, event)
        self.assertEqual(event.get_message(), before)

    async def test_original_message_retains_leading_nonself_after_another_normalizer(self):
        event = await parse_event(self.bot, '<@USER_A> 双修', mentions=[mention()])
        event.message = Message('双修')
        with self.assertRaises(IgnoredException):
            await self.boundary.do_something(self.bot, event)

    async def test_other_bot_filter_is_preserved(self):
        for reply in (False, True):
            with self.subTest(reply=reply):
                event = await parse_event(self.bot, '<@OTHER_BOT> 双修',
                                          mentions=[mention('OTHER_BOT', bot=True)], reply=reply)
                with self.assertRaises(IgnoredException):
                    await self.boundary.do_something(self.bot, event)

    async def test_explicit_self_is_retained_for_the_other_bot_gate(self):
        event = await parse_event(self.bot, '<@BOT_SELF> 双修 <@OTHER_BOT>', mentions=[
            mention('BOT_SELF', bot=True, is_you=True), mention('OTHER_BOT', bot=True)])
        self.assertFalse(self.boundary._is_other_bot_at_message(self.bot, event))
        before = event.get_message().copy()
        await self.boundary.do_something(self.bot, event)
        self.assertEqual(event.get_message(), before)

    async def test_at_event_remains_outside_the_full_event_gate(self):
        event = await parse_event(self.bot, '双修 <@USER_A>', mentions=[mention()],
                                  event_type='GROUP_AT_MESSAGE_CREATE')
        self.assertIsInstance(event, GroupAtMessageCreateEvent)
        self.assertFalse(self.boundary._is_leading_other_user_at_without_self(self.bot, event))
        before = event.get_message().copy()
        await self.boundary.do_something(self.bot, event)
        self.assertEqual(event.get_message(), before)

    async def test_onebot_remains_outside_the_full_event_gate(self):
        from nonebot.adapters.onebot.v11 import GroupMessageEvent as OBEvent
        event = OBEvent(
            time=0, self_id=100, post_type='message', sub_type='normal', user_id=200,
            message_type='group', message_id=1, group_id=300, font=0,
            message=[{'type': 'at', 'data': {'qq': '400'}},
                     {'type': 'text', 'data': {'text': ' 双修'}}],
            raw_message='[CQ:at,qq=400] 双修', sender={'user_id': 200},
        )
        self.assertFalse(self.boundary._is_leading_other_user_at_without_self(self.bot, event))
        await self.boundary.do_something(self.bot, event)


if __name__ == '__main__':
    unittest.main()
