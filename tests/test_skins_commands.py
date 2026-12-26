from __future__ import annotations

import types
from unittest.mock import AsyncMock

import nonebot
import pytest

nonebot.init(command_start={""})

from nonebot_plugin_xiuxian_2.features.skins.application import SkinApplication
from nonebot_plugin_xiuxian_2.features.skins.migrations import apply_skins
from nonebot_plugin_xiuxian_2.features.skins.presentation import skins_commands as commands
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


class Stop(Exception):
    pass


def unwrap(function):
    while hasattr(function, "__wrapped__"):
        function = function.__wrapped__
    return function


@pytest.fixture
def handler_env(tmp_path, monkeypatch):
    database = tmp_path / "player.db"
    with DatabaseUnitOfWork(database) as uow:
        apply_skins(uow)
        uow.execute("CREATE TABLE boss_limit(user_id TEXT, integral INTEGER)")
        uow.execute("CREATE TABLE tower(user_id TEXT, score INTEGER)")
    app = SkinApplication(database)
    sent = []

    async def fake_send(bot, event, message, **kwargs):
        sent.append(str(message))

    monkeypatch.setattr(commands, "skin_application", app)
    monkeypatch.setattr(commands, "handle_send", fake_send)
    monkeypatch.setattr(commands, "assign_bot", AsyncMock(side_effect=lambda bot, event: (bot, None)))
    monkeypatch.setattr(commands, "check_user", lambda event: (True, {"user_id": event.get_user_id(), "user_name": "道友"}, ""))
    for matcher in (commands.skin_bag_cmd, commands.skin_list_cmd, commands.skin_equip_cmd,
                    commands.skin_default_cmd, commands.skin_exchange_cmd, commands.skin_grant_cmd):
        monkeypatch.setattr(matcher, "finish", AsyncMock(side_effect=Stop))
    return app, sent


def make_event(user_id="u1", message_id="m1"):
    return types.SimpleNamespace(
        get_user_id=lambda: str(user_id),
        message_id=message_id,
        get_message=lambda: "",
    )


def make_args(text):
    return types.SimpleNamespace(extract_plain_text=lambda: text)


async def invoke(handler, matcher, *args):
    with pytest.raises(Stop):
        await unwrap(handler)(*args)
    return matcher.finish


def test_skin_commands_bag_equip_default_and_exchange(handler_env):
    import asyncio

    asyncio.run(_run_bag_equip_default_exchange(handler_env))


async def _run_bag_equip_default_exchange(handler_env):
    app, sent = handler_env
    with DatabaseUnitOfWork(app.database) as uow:
        uow.execute("INSERT INTO boss_limit VALUES('u1', 5000)")

    await invoke(commands.skin_bag_, commands.skin_bag_cmd, None, make_event("u1"))
    assert "皮肤背包" in sent[-1]

    await invoke(commands.skin_exchange_, commands.skin_exchange_cmd, None, make_event("u1", "m2"), make_args("剑心通明"))
    assert "兑换成功" in sent[-1]
    assert app.integral_balances("u1")["boss_integral"] == 2000

    await invoke(commands.skin_equip_, commands.skin_equip_cmd, None, make_event("u1", "m3"), make_args("31001"))
    assert "已使用皮肤" in sent[-1]

    await invoke(commands.skin_default_, commands.skin_default_cmd, None, make_event("u1", "m4"), make_args("修炼"))
    assert "恢复默认" in sent[-1]


def test_skin_grant_accepts_names_with_spaces_or_ids(handler_env, monkeypatch):
    import asyncio

    asyncio.run(_run_grant(handler_env, monkeypatch))


async def _run_grant(handler_env, monkeypatch):
    app, sent = handler_env
    monkeypatch.setattr(commands, "get_at_user_id", lambda args: None)
    monkeypatch.setattr(commands, "_sql_message", lambda: types.SimpleNamespace(
        get_user_info_with_id=lambda uid: {"user_id": str(uid), "user_name": "目标道友"} if str(uid) == "u2" else None,
        get_user_info_with_name=lambda name: None,
    ))
    event = make_event("admin", "g1")
    # permission wrapper is bypassed via __wrapped__ chain; invoke handler body directly
    target = commands.skin_grant_
    while hasattr(target, "__wrapped__"):
        target = target.__wrapped__
    with pytest.raises(Stop):
        await target(None, event, make_args("31006 u2"))
    assert 31006 in app.get_state("u2")["owned"]
