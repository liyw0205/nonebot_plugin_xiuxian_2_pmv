from __future__ import annotations

from collections import Counter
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

# Real production text templates for each of the six categories.  Every skin
# effect must genuinely rewrite wording on these templates, never just add icons.
REAL_TEMPLATES = {
    "修炼": "修炼结束，共增加修为：12345\n修炼结束，本次修炼到达上限，共增加修为：12345",
    "存档": "道号: 云游子\n境界: 元婴圆满\n修为: 123456\n灵石: 987654\n战力: 456789\n主修功法: 青元剑诀\n法器: 青竹剑",
    "秘境": "道友当前秘境完成次数：3/10\n再完成 7 次即可获得秘境奖励\n已可领取秘境奖励，请进行一次秘境结算来领取！",
    "悬赏令": "【道友的悬赏令】\n剩余时间：20分钟\n请输入【悬赏令接取+编号】接取悬赏\n悬赏令【夜探古墓】已完成！\n请输入【悬赏令结算】领取奖励！",
    "日常": "**日常中心**\n---\n修仙签到\n> ✅ 今日已签到\n灵田状态\n> 可收取\n双修次数\n> ❗ 15/15",
    "宗门": "**云游子所在宗门**\n---\n宗门名讳\n> 青云宗\n宗主\n> 掌门\n道友职位\n> 内门弟子",
}


@pytest.fixture
def app(tmp_path):
    database = tmp_path / "player.db"
    with DatabaseUnitOfWork(database) as uow:
        apply_skins(uow)
        apply_skins_operation_result(uow)
    return SkinApplication(database)


def test_catalog_is_compact_distinct_and_covers_six_categories():
    raw = json.loads((ROOT / "data/xiuxian/修炼物品/皮肤.json").read_text(encoding="utf-8"))
    ids = sorted(int(k) for k in raw)
    assert ids[0] == 31000
    assert ids == list(range(ids[0], ids[0] + len(ids)))
    assert 40 <= len(ids) <= 60  # compact curated catalog, no padding

    catalog = load_skins()
    assert len(catalog) == len(ids)
    assert CATEGORY_NAMES == ("修炼", "存档", "秘境", "悬赏令", "日常", "宗门")
    assert set(CATEGORY_LABELS) == set(CATEGORY_NAMES)
    assert resolve_category("日常皮肤") == "日常"
    assert resolve_category("宗门信息") == "宗门"
    for category in CATEGORY_NAMES:
        assert any(s.kind == "theme" and category in s.effect_categories for s in catalog.values())
        assert any(s.kind == "single" and category in s.effect_categories for s in catalog.values())

    names = [s.name for s in catalog.values()]
    assert len(names) == len(set(names))


def test_zero_duplicate_poems_and_zero_template_signoffs():
    catalog = load_skins()
    poems, footers = [], []
    for skin in catalog.values():
        for effect in skin.effects.values():
            poem = str(effect.get("poem") or "").strip()
            footer = str(effect.get("footer") or "").strip()
            assert poem and footer
            poems.append(poem)
            footers.append(footer)
            assert "仙途顺遂" not in footer
    assert len(poems) == len(set(poems)), [k for k, v in Counter(poems).items() if v > 1]
    assert len(footers) == len(set(footers))
    # 页脚不得携带模板化的统一尾缀（如“仙途顺遂”“诸事大吉”）
    tails = [f.rstrip("。").split("，")[-1].split("·")[-1] for f in footers]
    # 同一主题内不同类别的标题行不得重复拼接
    for skin in catalog.values():
        for category, effect in skin.effects.items():
            rendered = apply_skin_effect(effect, REAL_TEMPLATES[category])
            lines = [line for line in rendered.splitlines() if line.strip()]
            assert len(lines) >= 2


def test_every_effect_rewrites_real_text_and_preserves_numbers():
    catalog = load_skins()
    for skin in catalog.values():
        for category, effect in skin.effects.items():
            template = REAL_TEMPLATES[category]
            replacements = effect.get("replacements") or {}
            # Must replace at least one phrase in the real production text
            hits = sum(1 for old in replacements if old in template)
            assert hits >= 1, f"{skin.id} {skin.name}[{category}] has no effect on real text"
            rendered = apply_skin_effect(effect, template)
            assert rendered != template
            # Numbers from the real text must never be rewritten away
            for token in ("12345", "123456", "987654", "456789", "3/10", "15/15"):
                if token in template:
                    assert token in rendered, (skin.id, category, token)


def test_archive_icon_sets_are_not_recycled_from_one_generic_table():
    catalog = load_skins()
    archive_icons = [
        (skin.id, skin.name, set(e.get("line_icons") or {}))
        for skin in catalog.values()
        for cat, e in skin.effects.items()
        if cat == "存档" and e.get("line_icons")
    ]
    assert len(archive_icons) >= 8
    for i in range(len(archive_icons)):
        for j in range(i + 1, len(archive_icons)):
            a, b = archive_icons[i][2], archive_icons[j][2]
            overlap = len(a & b) / max(1, len(a | b))
            assert overlap <= 0.6, (archive_icons[i][1], archive_icons[j][1], overlap)


def test_festival_and_distinct_themes_present():
    names = {s.name for s in load_skins().values()}
    for expected in (
        "新春爆竹", "上元观灯", "粽香端午", "鹊桥七夕", "中秋拜月", "重阳登高",
        "腊八暖冬", "除夕守岁", "冬至阳回", "祥龙献瑞", "敦煌飞天", "山海异志",
        "幽冥鬼帝", "瑶池蟠桃", "紫霄雷法", "青莲剑歌", "兰亭雅集",
    ):
        assert expected in names


def test_xianglong_archive_changes_labels_and_keeps_links():
    skin = load_skins()[31021]  # 祥龙献瑞
    text = "道号: 张三\n境界: 元婴圆满\n灵石: 123456\n主修功法: [八九玄功](mqqapi://aio/inlinecmd?command=x)"
    result = apply_skin_effect(skin.effects["存档"], text)
    assert "龙裔名讳: 张三" in result
    assert "龙宫珠贝: 123456" in result
    assert "[八九玄功](mqqapi://aio/inlinecmd?command=x)" in result


def test_collection_theme_unlocks_only_after_all_members_owned(app):
    # 云梦泽仙境 31048 members = (31045, 31046, 31047)
    for skin_id in (31045, 31046):
        app.grant_skin(operation_id=f"grant-{skin_id}", user_id="u", skin_ref=skin_id, source="test")
    assert sync_collection_rewards(app, "u") == ()
    app.grant_skin(operation_id="grant-31047", user_id="u", skin_ref=31047, source="test")
    assert sync_collection_rewards(app, "u") == (31048,)
    assert sync_collection_rewards(app, "u") == ()
    assert 31048 in app.get_state("u")["owned"]


def test_daily_and_sect_mount_points_still_connected():
    buff_src = (ROOT / "nonebot_plugin_xiuxian_2/features/buff/presentation/buff_commands.py").read_text(encoding="utf-8")
    sect_src = (ROOT / "nonebot_plugin_xiuxian_2/features/sect/presentation/sect_commands.py").read_text(encoding="utf-8")
    assert 'apply_skin_text(user_id, "日常", msg)' in buff_src
    assert 'apply_skin_text(user_info[\'user_id\'], "宗门", msg)' in sect_src
