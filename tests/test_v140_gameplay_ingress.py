"""Real NoneBot matcher ingress tests for the four v1.4.0 gameplay commands."""

from __future__ import annotations

import asyncio
from contextlib import AsyncExitStack
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import nonebot
import pytest
from nonebot.adapters import Bot
from nonebot.adapters.qq.event import C2CMessageCreateEvent
from nonebot.rule import TrieRule

from nonebot_plugin_xiuxian_2.adapters.nonebot import v140_gameplay, matchers, player_checks


@pytest.fixture
def ingress(monkeypatch):
    from nonebot_plugin_xiuxian_2.adapters.nonebot import cooldown

    def patch_context(bot, event):
        object.__setattr__(event, "user_id", event.get_user_id())
        return bot, event

    config = Mock()
    config.read_data.return_value = {"private": True}
    config.is_group_xiuxian_disabled.return_value = False
    monkeypatch.setattr(cooldown, "patch_context", patch_context)
    monkeypatch.setattr(cooldown, "JsonConfig", lambda: config)
    monkeypatch.setattr(cooldown, "XiuConfig", lambda: SimpleNamespace(at_response=False, admin_debug=False))
    monkeypatch.setattr(cooldown, "limit_all_data", {})
    monkeypatch.setattr(cooldown, "limit_num", 100)
    monkeypatch.setattr(nonebot.get_driver().config, "superusers", set())
    monkeypatch.setattr(TrieRule, "prefix", type(TrieRule.prefix)())
    for name in ("_MATCHER_ROUTES", "_PRIMARY_COMMAND_NAMES", "_COMMAND_SUBMODULES"):
        monkeypatch.setattr(matchers, name, getattr(matchers, name).copy())

    driver = SimpleNamespace()
    monkeypatch.setattr(player_checks, "check_user", lambda event: (True, {"user_id": "u_v140"}, ""))

    calls = []
    from nonebot_plugin_xiuxian_2.features.build_preset import application as preset_app
    from nonebot_plugin_xiuxian_2.features.equipment_compare import service as compare_svc
    from nonebot_plugin_xiuxian_2.features.growth_coach import service as coach_svc
    from nonebot_plugin_xiuxian_2.features.sect_expedition import service as exp_svc

    def fake_preset(uid, raw, op):
        calls.append(("preset", uid, raw, op))
        return {"ok": True, "text": f"预设处理：{raw or '列表'}", "reason": "", "subject": ""}

    def fake_compare(uid, raw):
        calls.append(("compare", uid, raw))
        return {"ok": True, "text": f"对比处理：{raw or '帮助'}"}

    def fake_coach(uid):
        calls.append(("coach", uid))
        return {"ok": True, "text": "1. 建议修炼\n建议指令：修炼"}

    def fake_exp(uid, raw, op, scene=""):
        calls.append(("exp", uid, raw, scene))
        return {"ok": True, "text": f"远征处理：{raw or '帮助'}"}

    monkeypatch.setattr(preset_app, "execute_build_preset", fake_preset)
    monkeypatch.setattr(compare_svc, "compare_for_user", fake_compare)
    monkeypatch.setattr(coach_svc, "advise_for_user", fake_coach)
    monkeypatch.setattr(exp_svc, "execute_sect_expedition", fake_exp)
    # Switch check bypass (always on)
    import nonebot_plugin_xiuxian_2.infrastructure.config.main as cfg_mod
    monkeypatch.setattr(cfg_mod, "XiuConfig", lambda: SimpleNamespace())

    registered = v140_gameplay.register_v140_matchers(driver, {})
    assert len(registered) == 4
    assert v140_gameplay.register_v140_matchers(driver, {}) == registered

    last_call = {}

    async def invoke(text):
        event = C2CMessageCreateEvent.model_validate({
            "id": "m1", "content": text, "timestamp": "2026-07-10T00:00:00+08:00",
            "author": {"id": "raw", "user_openid": "u_v140"},
        })
        bot, state = Mock(spec=Bot), {}
        bot.self_id = "bot-test"
        send = AsyncMock()
        from nonebot_plugin_xiuxian_2.adapters.nonebot import message_helpers
        monkeypatch.setattr(v140_gameplay, "handle_send", send)
        TrieRule.get_value(bot, event, state)
        for m in registered:
            if await m.check_rule(bot, event, state, AsyncExitStack(), {}):
                async with AsyncExitStack() as stack:
                    # Fresh check on fresh stack
                    if not await m.check_rule(bot, event, state, stack, {}):
                        continue
                    await m().run(bot, event, state, stack, {})
                break
        if not send.await_args_list:
            pytest.fail(f"No handler replied to {text!r}")
        args, kwargs = send.await_args_list[-1]
        reply = args[2]
        last_call.clear()
        last_call.update({"text": reply, "kwargs": kwargs})
        if kwargs.get("native_markdown") is True:
            assert "mqqapi://" not in (kwargs.get("fallback_msg") or "")
        else:
            assert "mqqapi://" not in reply
        return reply

    try:
        yield SimpleNamespace(invoke=lambda text: asyncio.run(invoke(text)), last=last_call), calls
    finally:
        for m in registered:
            m.destroy()


def test_all_four_matchers_dispatch_aliases_and_parameters(ingress):
    harness, calls = ingress
    invoke = harness.invoke
    assert "预设处理：保存 剑修" in invoke("流派预设 保存 剑修")
    assert "预设处理：切换 剑修" in invoke("搭配预设 切换 剑修")
    assert "对比处理：精铁符剑 桃木符剑" in invoke("装备对比 精铁符剑 桃木符剑")
    assert "对比处理：" in invoke("属性对比")
    assert "建议指令：修炼" in invoke("修仙建议")
    assert "建议指令：修炼" in invoke("成长建议")
    assert "远征处理：出发" in invoke("宗门副本 出发")
    kinds = {c[0] for c in calls}
    assert kinds == {"preset", "compare", "coach", "exp"}


def test_textreply_result_sends_native_markdown_with_keyboard(ingress, monkeypatch):
    harness, _ = ingress
    from nonebot_plugin_xiuxian_2.core.messaging import TextReply
    from nonebot_plugin_xiuxian_2.features.build_preset import application as preset_app

    reply = TextReply(
        lines=("【流派预设】", "---", ["已整套换上「剑修」。", ("  查看预设", "流派预设")]),
        links=(("再对比一次", "流派预设 对比 剑修"),),
        buttons=(("帮助", "流派预设 帮助"),),
    )
    monkeypatch.setattr(
        preset_app, "execute_build_preset",
        lambda uid, raw, op: {"ok": True, "reply": reply, "text": reply.plain},
    )
    text = harness.invoke("流派预设 切换 剑修")
    call = harness.last
    assert call["kwargs"].get("native_markdown") is True
    assert call["kwargs"].get("fallback_msg") == reply.plain
    assert call["kwargs"].get("keyboard_rows") == [[("帮助", "流派预设 帮助")]]
    # Native markdown carries QQ blue command links; fallback text must never.
    assert "mqqapi://aio/inlinecmd" in call["text"]
    assert "再对比一次" in call["text"] and "流派预设 对比 剑修" in call["kwargs"]["fallback_msg"]
    assert "mqqapi://" not in call["kwargs"]["fallback_msg"]
    assert "已整套换上「剑修」" in text
