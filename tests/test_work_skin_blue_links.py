from __future__ import annotations

import asyncio
from types import SimpleNamespace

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
    assert "mqqapi://" not in sent["kwargs"]["fallback_msg"]


def test_available_offer_links_task_and_known_reward_without_fallback_urls(work_env, monkeypatch):
    _, captured, ev = work_env
    monkeypatch.setattr(wc.items, "get_data_by_item_id", lambda item_id: {
        "name": "灵草&水/火", "level": "一品", "type": "药材",
    } if item_id == 9 else None)
    work = {
        "refresh_time": "2026-12-26 15:00:00",
        "tasks": {"除妖卫道": {"time": 20, "item_id": 9, "rate": 85, "award": 10000}},
        "task_order": ["除妖卫道"],
    }
    msg = asyncio.run(wc.get_work_status_message(
        "u1", work, status_result=(3, work), user_info={"work_num": 2},
    ))
    asyncio.run(wc.send_work_message(None, ev, msg))
    sent = captured[0]
    assert "[除妖卫道](mqqapi://aio/inlinecmd?command=%E6%82%AC%E8%B5%8F%E4%BB%A4%E6%8E%A5%E5%8F%96%201&" in sent["msg"]
    assert "一品:[灵草&水/火](mqqapi://aio/inlinecmd?command=%E6%9F%A5%E7%9C%8B%E6%95%88%E6%9E%9C%20%E7%81%B5%E8%8D%89%26%E6%B0%B4%2F%E7%81%AB&" in sent["msg"]
    assert "请输入【悬赏令接取+编号】领公文" in sent["kwargs"]["fallback_msg"]
    assert "一品:灵草&水/火" in sent["kwargs"]["fallback_msg"]
    assert "mqqapi://" not in sent["kwargs"]["fallback_msg"]


def test_completed_work_links_to_settlement_after_skin(work_env):
    _, captured, ev = work_env
    work = {"scheduled_time": "除妖卫道"}
    msg = asyncio.run(wc.get_work_status_message("u1", work, status_result=(2, work)))
    asyncio.run(wc.send_work_message(None, ev, msg))
    sent = captured[0]
    assert "[【悬赏令结算】](mqqapi://aio/inlinecmd?command=%E6%82%AC%E8%B5%8F%E4%BB%A4%E7%BB%93%E7%AE%97&" in sent["msg"]
    assert "【悬赏令结算】" in sent["kwargs"]["fallback_msg"]
    assert "mqqapi://" not in sent["kwargs"]["fallback_msg"]


@pytest.mark.parametrize("reward", ["一品:灵草&水/火", "", "一品:未知物品", "一品:无", "历史奖励"])
def test_replay_links_only_named_rewards_and_keeps_plain_receipt(work_env, monkeypatch, reward):
    _, captured, ev = work_env
    receipt = SimpleNamespace(ok=True, message="", data={
        "scheduled_time": "除妖卫道", "item_awarded": True, "item_msg": reward,
    })
    monkeypatch.setattr(wc.work_settlement_application, "replay", lambda *_: receipt)
    result = asyncio.run(wc.settle_work(None, ev, "u1", {}))
    sent = captured[0]
    if reward == "一品:灵草&水/火":
        assert "[灵草&水/火](mqqapi://aio/inlinecmd?command=%E6%9F%A5%E7%9C%8B%E6%95%88%E6%9E%9C%20%E7%81%B5%E8%8D%89%26%E6%B0%B4%2F%E7%81%AB&" in sent["msg"]
    else:
        assert "%E6%9F%A5%E7%9C%8B%E6%95%88%E6%9E%9C" not in sent["msg"]
    assert "[除妖卫道]" not in sent["msg"]
    assert sent["kwargs"]["native_markdown"] is True
    assert (reward or "历史奖励") in sent["kwargs"]["fallback_msg"]
    assert "mqqapi://" not in result + sent["kwargs"]["fallback_msg"]


def test_work_status_zero_and_expired_also_apply_skin(work_env):
    _app, _captured, _ev = work_env
    from nonebot_plugin_xiuxian_2.features.skins.effects import apply_skin_text
    t1 = apply_skin_text("u1", "悬赏令", "没有查到您的悬赏令信息，请输入【悬赏令刷新】获取新悬赏！")
    assert "衙门榜" in t1 and "【悬赏令刷新】" in t1
