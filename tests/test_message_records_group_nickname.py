from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import patch

import nonebot
import pytest

nonebot.init()

from nonebot_plugin_xiuxian_2.adapters.nonebot import event_bridge
from nonebot_plugin_xiuxian_2.adapters.nonebot import message_records as module


def _event(*, member_nickname: str, username: str, avatar: str = ""):
    return SimpleNamespace(
        get_type=lambda: "message",
        author=SimpleNamespace(username=username, member_nickname=member_nickname, avatar=avatar),
        sender=None,
        message_id="m-recv-1",
        user_id="OPENID1",
        group_id="GROUP1",
        raw_message="你好",
        content="你好",
        get_message=lambda: [],
    )


BOT = SimpleNamespace(self_id="10001", adapter=SimpleNamespace(get_name=lambda: "QQ"))


def _record(event):
    with (
        patch.object(event_bridge, "get_chat_scene", lambda e: "group"),
        patch.object(event_bridge, "get_group_id", lambda e: "GROUP1"),
        patch.object(event_bridge, "get_user_id", lambda e: "OPENID1"),
        patch.object(module, "_extract_event_reference_id", lambda e: ""),
        patch.object(module, "_extract_quote_preview", lambda e: ("", "")),
        patch.object(module, "_insert_message_record") as insert,
        patch.object(module, "_record_group_user_nickname") as nickname,
    ):
        module.record_recv_message(BOT, event)
    return insert.call_args.kwargs, nickname.call_args.kwargs


def test_group_member_nickname_wins_over_qq_username():
    insert_kwargs, nickname_kwargs = _record(_event(member_nickname="群里的卡名", username="QQ昵称"))
    assert insert_kwargs["username"] == "群里的卡名"
    assert insert_kwargs["nickname"] == "QQ昵称"
    assert nickname_kwargs["username"] == "群里的卡名"


def test_qq_username_used_when_no_member_nickname():
    insert_kwargs, _ = _record(_event(member_nickname="", username="QQ昵称"))
    assert insert_kwargs["username"] == "QQ昵称"
    assert insert_kwargs["nickname"] == "QQ昵称"


def test_event_avatar_recorded():
    insert_kwargs, _ = _record(_event(member_nickname="卡名", username="QQ昵称", avatar="https://avatar.example/a.png"))
    assert insert_kwargs["avatar"] == "https://avatar.example/a.png"
