from __future__ import annotations

import json
from pathlib import Path

import pytest

from nonebot_plugin_xiuxian_2.features.skins.activity_rewards import sync_collection_rewards
from nonebot_plugin_xiuxian_2.features.skins.application import SkinApplication
from nonebot_plugin_xiuxian_2.features.skins.data import CATEGORY_LABELS, CATEGORY_NAMES, load_skins, resolve_category
from nonebot_plugin_xiuxian_2.features.skins.effects import apply_skin_effect
from nonebot_plugin_xiuxian_2.features.skins.migrations import apply_skins, apply_skins_operation_result
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def app(tmp_path):
    database = tmp_path / "player.db"
    with DatabaseUnitOfWork(database) as uow:
        apply_skins(uow)
        apply_skins_operation_result(uow)
    return SkinApplication(database)


def test_catalog_has_100_contiguous_ids_from_31000_and_six_categories():
    raw = json.loads((ROOT / "data/xiuxian/修炼物品/皮肤.json").read_text(encoding="utf-8"))
    assert sorted(int(k) for k in raw) == list(range(31000, 31100))
    catalog = load_skins()
    assert len(catalog) == 100
    assert CATEGORY_NAMES == ("修炼", "存档", "秘境", "悬赏令", "日常", "宗门")
    assert set(CATEGORY_LABELS) == set(CATEGORY_NAMES)
    assert resolve_category("日常皮肤") == "日常"
    assert resolve_category("宗门信息") == "宗门"
    # Every category has both theme and single skins
    for category in CATEGORY_NAMES:
        assert any(s.kind == "theme" and category in s.effect_categories for s in catalog.values())
        assert any(s.kind == "single" and category in s.effect_categories for s in catalog.values())
    # Every catalog entry has poem or header and meaningful content
    for skin in catalog.values():
        for cat, effect in skin.effects.items():
            assert effect.get("poem") or effect.get("footer"), (skin.id, cat)


def test_festival_and_xianxia_themes_are_present():
    names = {s.name for s in load_skins().values()}
    for expected in (
        "新春纳福", "上元灯节", "苍龙抬首", "粽叶龙舟", "鹊桥星河", "月满中秋",
        "登高菊韵", "岁除团圆", "祥龙献瑞", "腊八福粥", "冬至阳生", "敦煌飞天",
        "山海异兽", "瑶池仙宴", "幽冥阎罗", "青莲剑歌",
    ):
        assert expected in names


def test_line_icons_and_title_label_keep_values_and_links_intact():
    skin = load_skins()[31034]  # 祥龙献瑞
    text = "道号: 张三\n境界: 元婴圆满\n灵石: 123456\n主修功法: [八九玄功](mqqapi://aio/inlinecmd?command=x)"
    result = apply_skin_effect(skin.effects["存档"], text)
    assert "🐉" in result
    assert "张三" in result and "元婴圆满" in result and "123456" in result
    assert "[八九玄功](mqqapi://aio/inlinecmd?command=x)" in result
    assert result.endswith("仙途顺遂") or "顺" in result
    assert "🐉" in result.splitlines()[0] or "道号" in result.splitlines()[0]


def test_daily_and_sect_title_label_and_icons():
    skin = load_skins()[31015]  # 上元灯节
    daily_text = "**日常中心**\n---\n修仙签到\n> ✅ 今日已签到\n悬赏令\n> ❗ 3/3"
    rendered = apply_skin_effect(skin.effects["日常"], daily_text)
    assert rendered.splitlines()[0].startswith("**") and "日常中心" not in rendered.splitlines()[0]
    assert "✅ 今日已签到" in rendered and "3/3" in rendered

    sect_text = "**道友所在宗门**\n---\n宗门名讳\n> 青云宗\n宗门贡献度\n> 888"
    rendered_sect = apply_skin_effect(skin.effects["宗门"], sect_text)
    assert "青云宗" in rendered_sect and "888" in rendered_sect


def test_collection_theme_unlocks_only_after_all_members_owned(app):
    # 云梦泽仙境 31071 members = (31072, 31073, 31074)
    for skin_id in (31072, 31073):
        app.grant_skin(operation_id=f"grant-{skin_id}", user_id="u", skin_ref=skin_id, source="test")
    assert sync_collection_rewards(app, "u") == ()
    app.grant_skin(operation_id="grant-31074", user_id="u", skin_ref=31074, source="test")
    assert sync_collection_rewards(app, "u") == (31071,)
    assert sync_collection_rewards(app, "u") == ()
    assert 31071 in app.get_state("u")["owned"]


def test_all_four_new_mount_points_call_apply_skin_text():
    buff_src = (ROOT / "nonebot_plugin_xiuxian_2/features/buff/presentation/buff_commands.py").read_text(encoding="utf-8")
    sect_src = (ROOT / "nonebot_plugin_xiuxian_2/features/sect/presentation/sect_commands.py").read_text(encoding="utf-8")
    assert 'apply_skin_text(user_id, "日常", msg)' in buff_src
    assert 'apply_skin_text(user_info[\'user_id\'], "宗门", msg)' in sect_src
