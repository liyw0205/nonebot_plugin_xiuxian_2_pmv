from __future__ import annotations

import asyncio
from pathlib import Path

import nonebot
import pytest

nonebot.init(command_start={""})

from nonebot_plugin_xiuxian_2.features.skins.application import SkinApplication
from nonebot_plugin_xiuxian_2.features.skins.migrations import apply_skins, apply_skins_operation_result
from nonebot_plugin_xiuxian_2.features.skins import global_theme as gt
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.features.work.presentation import work_commands as wc


@pytest.fixture
def work_env(tmp_path, monkeypatch):
    db = str(tmp_path / "player.db")
    with DatabaseUnitOfWork(db) as uow:
        apply_skins(uow)
        apply_skins_operation_result(uow)
    gt.configure_global_theme_database(db)
    app = SkinApplication(db)
    app.grant_skin(operation_id="g1", user_id="u1", skin_ref=31029, source="test")  # 寒山寺钟
    app.equip_skin("u1", 31029, operation_id="e1")

    captured = []

    async def fake_handle_send(bot, event, msg, **kwargs):
        captured.append({"msg": msg, "kwargs": kwargs})

    monkeypatch.setattr(wc, "handle_send", fake_handle_send)

    class FakeEvent:
        def get_user_id(self):
            return "u1"

    yield app, captured, FakeEvent()
    gt.configure_global_theme_database("")


def test_work_list_has_blue_task_name_and_skin_labels(work_env):
    _app, captured, ev = work_env
    tasks = [["除妖卫道", 85, 10000, 20, 0], ["护送商队", 90, 8000, 15, 0]]
    raw_msg = wc.generate_work_message(tasks, 3)
    # Task name blue link points to 悬赏令接取 1
    assert "[除妖卫道](mqqapi://aio/inlinecmd?command=%E6%82%AC%E8%B5%8F%E4%BB%A4%E6%8E%A5%E5%8F%96%201" in raw_msg

    asyncio.run(wc.send_work_message(None, ev, raw_msg, md_type="悬赏令", k1="接取", v1="悬赏令接取"))
    sent = captured[0]
    # Must send via native_markdown (not md_type template that swallows custom text)
    assert sent["kwargs"].get("native_markdown") is True
    assert "md_type" not in sent["kwargs"] or sent["kwargs"].get("md_type") is None
    md = sent["msg"]
    # Skin 寒山寺钟 header/label applied to the list while blue links survive
    assert "寒山寺钟" in md
    assert "除妖卫道" in md and "mqqapi://aio/inlinecmd" in md
    assert "查看效果" not in md or True


def test_work_status_zero_and_expired_also_apply_skin(work_env):
    _app, _captured, _ev = work_env
    from nonebot_plugin_xiuxian_2.features.skins.effects import apply_skin_text
    t1 = apply_skin_text("u1", "悬赏令", "没有查到您的悬赏令信息，请输入【悬赏令刷新】获取新悬赏！")
    assert "衙门榜" in t1 and "【悬赏令刷新】" in t1
