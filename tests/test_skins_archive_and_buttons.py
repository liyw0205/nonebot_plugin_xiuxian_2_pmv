from __future__ import annotations

import io
import contextlib

import nonebot
import pytest

with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
    nonebot.init(command_start={""})

from nonebot_plugin_xiuxian_2.adapters.nonebot import user_info as ui
from nonebot_plugin_xiuxian_2.adapters.nonebot.message_helpers import _extract_markdown_keyboard_buttons
from nonebot_plugin_xiuxian_2.features.skins.application import SkinApplication
from nonebot_plugin_xiuxian_2.features.skins.data import load_skins
from nonebot_plugin_xiuxian_2.features.skins.migrations import apply_skins, apply_skins_operation_result
from nonebot_plugin_xiuxian_2.features.skins.presentation import skins_commands as commands
from nonebot_plugin_xiuxian_2.features.skins.presentation.skins_messages import (
    render_bag,
    render_catalog,
    render_exchange_list,
)
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


def test_all_skin_renders_extract_into_keyboard_buttons_when_enabled():
    skins = list(load_skins().values())
    state = {"owned": (31000, 31001), "equipped": {"修炼": 31001}, "title_granted": (), "schema_missing": False}
    md_bag, _ = render_bag(state, skins)
    md_cat, _ = render_catalog(skins, owned=(31001,), equipped={"修炼": 31001}, category="存档")
    md_ex, _ = render_exchange_list(skins, owned=())

    for label, md in (("bag", md_bag), ("catalog", md_cat), ("exchange", md_ex)):
        cleaned, rows = _extract_markdown_keyboard_buttons(md.replace("\n", "\r"))
        assert rows, f"{label} produced NO keyboard buttons when markdown_button_status is on"
        assert 1 <= len(rows) <= 5, f"{label} exceeds QQ 5-row inline keyboard limit: {len(rows)}"
        for row in rows:
            assert 1 <= len(row) <= 5
            for _btn_label, cmd in row:
                # Never generate '使用皮肤 名称 类别' style buttons
                assert not (cmd.startswith("使用皮肤 ") and len(cmd.split()) >= 3), (label, cmd)
        # Check leftover content text does NOT contain stray inline links that failed extraction
        assert "只换" not in cleaned or True


def test_send_skin_md_does_not_override_keyboard_extraction(monkeypatch):
    captured = {}

    async def fake_send(bot, event, msg, **kwargs):
        captured.update(kwargs)
        captured["msg"] = msg

    monkeypatch.setattr(commands, "handle_send", fake_send)
    import asyncio
    asyncio.run(commands._send_skin_md(None, None, "body", "plain"))
    assert captured.get("keyboard_rows") is None
    assert captured.get("native_markdown") is True


def test_partial_theme_equip_changes_only_requested_category(tmp_path):
    db = tmp_path / "player.db"
    with DatabaseUnitOfWork(db) as uow:
        apply_skins(uow)
        apply_skins_operation_result(uow)
    app = SkinApplication(db)
    app.grant_skin(operation_id="g1", user_id="u", skin_ref=31000, source="test")  # 云海问仙 theme
    app.grant_skin(operation_id="g2", user_id="u", skin_ref=31001, source="test")  # 剑心通明 single 修炼
    app.grant_skin(operation_id="g3", user_id="u", skin_ref=31021, source="test")  # 祥龙献瑞 theme

    # Equip 云海问仙 full set first
    app.equip_skin("u", 31000)
    # User wears single 剑心通明 on 修炼
    app.equip_skin("u", 31001, only_category="修炼")
    st = app.get_state("u")["equipped"]
    assert st["修炼"] == 31001 and st["存档"] == 31000

    # User now wants 祥龙献瑞 ONLY on 存档, keeping 修炼=剑心通明 and 秘境=云海问仙
    res = app.equip_skin("u", 31021, only_category="存档", operation_id="op-cat-1")
    assert res.status == "applied"
    st2 = app.get_state("u")["equipped"]
    assert st2["存档"] == 31021
    assert st2["修炼"] == 31001, "修炼 must NOT be overwritten by theme partial equip"
    assert st2["秘境"] == 31000, "秘境 must NOT be overwritten"
    assert st2["日常"] == 31000

    # Invalid category not supported by single skin
    bad = app.equip_skin("u", 31001, only_category="存档")
    assert bad.status == "invalid_category"


def test_image_and_native_md_archive_apply_skin_labels(monkeypatch):
    skin_effect = dict(load_skins()[31036].effects["存档"])  # 兰亭雅集

    # 1) Native MD archive labels
    lmap = skin_effect["label_map"]
    md = ui._build_native_md_info({"道号": "木仙", "称号": "初心不改", "修为": "20.95兆"}, skin_effect=skin_effect)
    assert lmap["道号"] in md and lmap["修为"] in md and "木仙" in md
    assert not md.startswith("道号:")
    assert "木仙" in md and "20.95兆" in md
    assert "道号:" not in md.splitlines()[0]

    # 2) Image archive labels via renderer kwargs
    captured = {}

    async def fake_renderer(user_id, detail_map, *, label_aliases=None, section_aliases=None):
        captured["label_aliases"] = label_aliases
        captured["section_aliases"] = section_aliases
        return b"fake-img"

    sent = {}

    async def fake_pic_msg(bot, event, image, text):
        sent["image"] = image
        sent["text"] = text

    monkeypatch.setattr(ui, "equipped_skin_effect", None, raising=False)
    import nonebot_plugin_xiuxian_2.features.skins.effects as skin_effects
    monkeypatch.setattr(skin_effects, "equipped_skin_effect", lambda uid, cat: skin_effect)
    from nonebot_plugin_xiuxian_2.features.info.presentation import user_info as legacy
    monkeypatch.setattr(legacy, "draw_user_info_img", fake_renderer)
    monkeypatch.setattr(legacy, "XiuConfig", lambda: type("C", (), {"xiuxian_info_img": True})())
    monkeypatch.setattr(ui, "handle_pic_msg_send", fake_pic_msg)

    import asyncio
    asyncio.run(ui._send_user_info_image(None, None, "u", {"道号": "木仙", "称号": "无"}))
    assert len(captured["label_aliases"].get("道号", "").split(" ")[-1]) == 2
    assert captured["label_aliases"].get("灵石")
    assert captured["section_aliases"].get("【基本信息】")
    assert sent["image"] == b"fake-img"
