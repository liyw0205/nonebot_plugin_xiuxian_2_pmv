from __future__ import annotations

import asyncio

import nonebot
import pytest

nonebot.init(command_start={""})

from nonebot_plugin_xiuxian_2.features.skins import global_theme as gt
from nonebot_plugin_xiuxian_2.features.skins.application import SkinApplication
from nonebot_plugin_xiuxian_2.features.skins.effects import apply_skin_text, send_skinned_text
from nonebot_plugin_xiuxian_2.features.skins.migrations import apply_skins
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


@pytest.fixture
def skin_db(tmp_path):
    db = str(tmp_path / "p.db")
    with DatabaseUnitOfWork(db) as uow:
        apply_skins(uow)
    gt.configure_global_theme_database(db)
    app = SkinApplication(db)
    for sid in (31029, 31005, 31024, 31015):  # 寒山寺钟, 青云志, 幽冥鬼帝, 中秋拜月
        app.grant_skin(operation_id=f"g{sid}", user_id="u", skin_ref=sid, source="test")
    yield app
    gt.configure_global_theme_database("")


def test_sect_template_standalone_labels_icons_and_badges(skin_db):
    skin_db.equip_skin("u", 31029)  # 寒山寺钟
    msg = (
        "**木仙所在宗门**\n---\n宗门名讳\n> 青云宗\n宗门编号\n> 12\n宗主\n> 张三\n道友职位\n> 宗主\n"
        "宗门状态\n> 开放加入\n宗门人数\n> 12/50\n宗门建设度\n> 10000\n炼体堂\n> 未建设\n"
        "宗门排名\n> 第1\n宗门拥有资材\n> 5000\n宗门贡献度\n> 500\n宗门战力\n> 99999\n宗门丹房\n> 青木丹房\n"
        "宗门储备：888枚灵石"
    )
    out = apply_skin_text("u", "宗门", msg)
    # Standalone labels replaced and icon-prefixed
    assert "宗门名讳\n" not in out and "道友职位\n" not in out
    # Real status text untouched
    assert "开放加入" in out and "青云宗" in out
    # Role badge applied with hierarchy suffix （宗主） and original role noted
    assert "宗主）" in out or "（宗主）" in out


def test_daily_and_rift_render_properly(skin_db):
    skin_db.equip_skin("u", 31015)  # 中秋拜月
    daily_in = "**日常中心**\n---\n修仙签到\n> ✅ 今日已签到\n灵田状态\n> 🌱 可收获"
    d_out = apply_skin_text("u", "日常", daily_in)
    assert "中秋拜月" in d_out and "✅ 今日已签到" in d_out and d_out.splitlines()[0].startswith("**中秋拜月·")

    r_out = apply_skin_text("u", "秘境", "道友当前秘境完成次数：6/10\n再完成 4 次即可获得秘境奖励")
    assert "6/10" in r_out and "秘境结算" in r_out


def test_compact_quoted_label_value_supports_skin_labels_and_poem_quotes(skin_db):
    skin_db.equip_skin("u", 31029)  # 寒山寺钟
    msg = "**木仙所在宗门**\n---\n> 宗门名讳：青云宗\n> 道友职位：宗主\n> 宗主：张三\n"
    out = apply_skin_text("u", "宗门", msg)
    # compact `> 标签：值` rows stay quoted small-font after label rename, icons and badges
    assert "> " in out
    assert "宗门名讳：" not in out
    assert "青云宗" in out and "宗主）" in out
    # poem lines are blockquoted small font
    poem_lines = [ln for ln in out.splitlines() if "云" in ln and ln.startswith(">")]
    assert poem_lines

    daily_in = "**日常中心**\n---\n> 修仙签到：✅ 今日已签到\n> 灵田状态：🌱 可收获"
    d_out = apply_skin_text("u", "日常", daily_in)
    assert "> " in d_out and "修仙签到：✅ 今日已签到" in d_out
    # poem/footer of daily skin are quoted small font
    tail_lines = [ln for ln in d_out.splitlines() if ln.startswith(">")][-2:]
    assert len(tail_lines) == 2


def test_send_skinned_text_never_uses_md_type_template(monkeypatch):
    from nonebot_plugin_xiuxian_2.adapters.nonebot import message_helpers as mh
    captured = {}

    async def fake_send(bot, event, msg, **kwargs):
        captured["msg"] = msg
        captured["kwargs"] = kwargs

    monkeypatch.setattr(mh, "handle_send", fake_send)
    asyncio.run(send_skinned_text(None, None, "皮肤测试内容", buttons=[("按钮1", "指令1")]))
    assert captured["kwargs"].get("native_markdown") is True
    assert "md_type" not in captured["kwargs"]
    assert "皮肤测试内容" in captured["msg"] and "mqqapi://" in captured["msg"]
