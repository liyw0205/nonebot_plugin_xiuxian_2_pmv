from __future__ import annotations

from collections import Counter
import json
from pathlib import Path

import pytest

from nonebot_plugin_xiuxian_2.features.skins.activity_rewards import sync_collection_rewards
from nonebot_plugin_xiuxian_2.features.skins.application import SkinApplication
from nonebot_plugin_xiuxian_2.features.skins.data import CATEGORY_LABELS, CATEGORY_NAMES, load_skins, resolve_category
from nonebot_plugin_xiuxian_2.features.skins.effects import apply_daily_skin, apply_skin_effect
from nonebot_plugin_xiuxian_2.features.skins.migrations import apply_skins, apply_skins_operation_result
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


ROOT = Path(__file__).resolve().parents[1]

RANKS = ["宗主", "副宗主", "长老", "护法", "执事", "亲传弟子", "大师兄", "大师姐", "二师兄", "小师弟", "小师妹", "内门弟子", "外门弟子", "守山弟子", "记名弟子", "杂役"]

ARCHIVE_ALL_LABELS = [
    "道号", "称号", "境界", "修为", "灵石", "战力", "灵根", "突破状态", "攻击力",
    "攻修等级", "元血等级", "灵海等级", "所在宗门", "宗门职位", "主修功法", "辅修功法",
    "副修神通", "身法", "瞳术", "法器", "防具", "关系", "本命法宝", "注册位数", "修为排行", "灵石排行",
]
SECT_LABELS = ["宗门名讳", "宗门编号", "宗主", "道友职位", "宗门状态", "宗门人数", "宗门建设度", "炼体堂", "宗门排名", "宗门拥有资材", "宗门贡献度", "宗门战力", "宗门丹房"]
DAILY_LABELS = ["修仙签到", "灵田状态", "秘境状态", "宗门任务", "宗门丹药", "悬赏令", "讨伐次数", "双修次数", "虚神界对决", "虚神界探索", "历练状态", "幻境寻心", "副本状态"]
WORK_LABELS = ["剩余时间", "今日剩余刷新次数", "悬赏编号", "悬赏名称", "完成概率", "基础报酬", "预计耗时", "额外奖励"]


def archive_sample(rank="内门弟子"):
    return f"""道号: 云游子
称号: 初心不改
境界: 元婴圆满
修为: 123456
灵石: 987654
战力: 456789
灵根: 天灵根(变异+120%)
突破状态: 还需12345修为可突破！概率：85%
攻击力: 88888
攻修等级: 50级
元血等级: 48级
灵海等级: 49级
所在宗门: 青云宗
宗门职位: {rank}
主修功法: 青元剑诀
辅修功法: 明王诀
副修神通: 大庚剑阵
身法: 神行千里
瞳术: 紫极魔瞳
法器: 青竹剑
防具: 玄铁甲
关系：道侣：无；师父：张三；徒弟：李四、王五
本命法宝: 乾坤鼎
注册位数: 第1234位
修为排行: 第56位
灵石排行: 第78位"""


def sect_sample(rank="内门弟子"):
    extra = "\n宗门储备：888888枚灵石" if rank == "宗主" else ""
    return f"""**云游子所在宗门**
---
宗门名讳
> 青云宗
宗门编号
> 12
宗主
> 张三
道友职位
> {rank}
宗门状态
> 开放加入
宗门人数
> 12/50
宗门建设度
> 10000
炼体堂
> 暂无
宗门排名
> 第1
宗门拥有资材
> 5000
宗门贡献度
> 500
宗门战力
> 999999
宗门丹房
> 青木丹房{extra}"""


DAILY_SAMPLE = "**日常中心**\n---\n" + "\n".join(f"{l}\n> ✅ 正常" for l in DAILY_LABELS)

WORK_SAMPLE = "【道友的悬赏令】\n剩余时间：20分钟\n今日剩余刷新次数：3次\n悬赏编号：1\n悬赏名称：夜探古墓\n完成概率：85%\n基础报酬：50000修为\n预计耗时：10分钟\n额外奖励：灵石x1000\n\n请输入【悬赏令接取+编号】接取悬赏"


@pytest.fixture
def app(tmp_path):
    database = tmp_path / "player.db"
    with DatabaseUnitOfWork(database) as uow:
        apply_skins(uow)
        apply_skins_operation_result(uow)
    return SkinApplication(database)


def test_all_themes_cover_all_six_categories_and_singles_cover_one():
    catalog = load_skins()
    assert CATEGORY_NAMES == ("修炼", "存档", "秘境", "悬赏令", "日常", "宗门")
    for skin in catalog.values():
        if skin.kind in ("theme", "collection"):
            assert set(skin.effects) == set(CATEGORY_NAMES), f"{skin.name} theme missing categories: {set(CATEGORY_NAMES) - set(skin.effects)}"
        else:
            assert len(skin.effects) == 1


def test_title_reward_skins_bind_only_auto_unlockable_unique_titles():
    raw = json.loads((ROOT / "data/xiuxian/修炼物品/皮肤.json").read_text(encoding="utf-8"))
    titles = json.loads((ROOT / "data/xiuxian/修炼物品/称号.json").read_text(encoding="utf-8"))
    claimed_titles: dict[str, str] = {}
    for entry in raw.values():
        if entry.get("source_type") != "title":
            continue
        tids = entry.get("title_rewards") or []
        assert tids, entry["name"]
        for tid in tids:
            assert tid in titles, (entry["name"], tid)
            condition = str(titles[tid].get("condition") or "").strip()
            # Empty-condition titles (e.g. 见证者/开服元老) are only manually granted by admins
            # and never auto-unlock, so binding a skin's auto source to them strands players.
            assert condition, f"{entry['name']} bound to non-auto title {tid} ({titles[tid]['name']})"
            assert tid not in claimed_titles, (entry["name"], claimed_titles.get(tid), tid)
            claimed_titles[tid] = entry["name"]
            tname = titles[tid]["name"]
            assert entry["source"] == f"称号奖励：解锁称号「{tname}」后自动获得"


def test_thematic_icons_follow_each_skin_style_not_one_shared_set():
    from nonebot_plugin_xiuxian_2.features.skins.effects import apply_skin_effect

    cat = load_skins()
    sample = "道号: 木仙\n境界: 化神\n修为: 100\n灵石: 200"
    # Each of these has its own distinct thematic emoji set
    moons = apply_skin_effect(cat[31015].effects["存档"], sample)  # 中秋拜月
    ghosts = apply_skin_effect(cat[31024].effects["存档"], sample)  # 幽冥鬼帝
    fire = apply_skin_effect(cat[31011].effects["存档"], sample)  # 新春爆竹
    ink = apply_skin_effect(cat[31036].effects["存档"], sample)  # 兰亭雅集

    from collections import Counter
    for rendered in (moons, ghosts, fire, ink):
        for line in [l for l in rendered.splitlines() if ":" in l]:
            lbl = line.split(":")[0].split(" ")[-1].strip()
            assert len(lbl) == 2, f"label must be clean 2 chars: {lbl}"
    # Distinct icons and distinct word sets across themes, no first-char spam
    from nonebot_plugin_xiuxian_2.features.skins.effects import skin_label_aliases_with_icons
    assert skin_label_aliases_with_icons(cat[31015].effects["存档"]) != skin_label_aliases_with_icons(cat[31024].effects["存档"])
    # Distinct themes must not reuse the exact same icon sequence on their first 4 archive lines
    seqs = set()
    for skin in cat.values():
        if "存档" not in skin.effects:
            continue
        icons = skin.effects["存档"].get("line_icons") or {}
        seq = tuple(icons.get(l) for l in (skin.effects["存档"].get("label_map") or {}).values())[:6]
        seqs.add(seq)
    assert len(seqs) >= 15  # semantic icons stay meaningful yet themes differ


def test_exchange_prices_and_source_text_match():
    import re

    raw = json.loads((ROOT / "data/xiuxian/修炼物品/皮肤.json").read_text(encoding="utf-8"))
    count = 0
    for entry in raw.values():
        if "exchange" not in entry:
            continue
        count += 1
        cost = entry["exchange"]["cost"]
        assert entry["source"] == f"玩法商店兑换：{'世界BOSS积分' if entry['exchange']['currency'] == 'boss_integral' else '通天塔积分'}{cost}"
    assert count == 20
    assert raw["31001"]["exchange"]["cost"] == 3000


def test_desc_and_source_are_player_friendly_without_internal_ids():
    import re

    raw = json.loads((ROOT / "data/xiuxian/修炼物品/皮肤.json").read_text(encoding="utf-8"))
    catalog = load_skins()
    for sid, entry in raw.items():
        desc = str(entry.get("desc", ""))
        source = str(entry.get("source", ""))
        assert not re.search(r"\b\d{4,}\b", desc), f"{sid} desc leaks number: {desc}"
        assert "ID" not in desc, desc
        assert "ID " not in source and "（ID" not in source, f"{sid} source leaks ID: {source}"
        # Title IDs must not appear even bare in source
        assert not re.search(r"\b30\d{3}\b|\b31\d{3}\b", source), f"{sid} source leaks ID: {source}"
        # Clean prose, no dev scaffolding phrases
        assert "全字段标签与分支文案焕新" not in desc
    for skin in catalog.values():
        # Rendered catalog entries must not show raw skin IDs like 🆔 31000
        assert skin.name
    from nonebot_plugin_xiuxian_2.features.skins.presentation.skins_messages import render_catalog
    text, _plain = render_catalog(list(catalog.values()), owned=(31001,), equipped={"修炼": 31001})
    assert "🆔" not in text
    assert not re.search(r"（31\d{3}）", text)


def test_zero_duplicate_poems_and_footers():
    catalog = load_skins()
    poems = [e["poem"] for s in catalog.values() for e in s.effects.values()]
    footers = [e["footer"] for s in catalog.values() for e in s.effects.values()]
    non_empty_footers = [f for f in footers if f]
    assert len(poems) == len(set(poems))
    assert len(non_empty_footers) == len(set(non_empty_footers))
    assert all("仙途顺遂" not in f for f in footers)


def test_archive_full_26_labels_renamed_and_number_values_preserved():
    catalog = load_skins()
    seen_label_sets = []
    for skin in catalog.values():
        if "存档" not in skin.effects:
            continue
        eff = skin.effects["存档"]
        lmap = eff.get("label_map") or {}
        # All 26 archive labels must be renamed
        assert set(ARCHIVE_ALL_LABELS).issubset(lmap.keys()), f"{skin.name} archive labels missing {set(ARCHIVE_ALL_LABELS) - set(lmap.keys())}"
        assert len(set(lmap[l] for l in ARCHIVE_ALL_LABELS)) == len(ARCHIVE_ALL_LABELS)

        for rank in ("宗主", "内门弟子", "杂役"):
            rendered = apply_skin_effect(eff, archive_sample(rank))
            # Check exact leading label token of each line (after stripping optional leading emoji)
            out_labels = []
            for line in rendered.splitlines():
                s = line.strip()
                for sep in (":", "："):
                    if sep in s and not s.startswith(">"):
                        lbl = s.split(sep)[0].strip()
                        parts = lbl.split(" ")
                        lbl = parts[-1] if len(parts) >= 2 else lbl
                        out_labels.append(lbl)
                        break
            # Every label is clean 2-char and meaning-preserved; all 26 rows still rendered
            assert len(out_labels) == 26
            assert all(len(x) == 2 for x in out_labels), out_labels
            # Numbers and names intact
            for token in ("云游子", "123456", "987654", "456789", "青竹剑", "玄铁甲", "乾坤鼎"):
                assert token in rendered, (skin.name, token)
        seen_label_sets.append((skin.name, set(lmap[l] for l in ARCHIVE_ALL_LABELS)))

    # Cross-skin uniqueness: archive labels shouldn't be recycled across skins
    for i in range(len(seen_label_sets)):
        for j in range(i + 1, len(seen_label_sets)):
            a, b = seen_label_sets[i][1], seen_label_sets[j][1]
            overlap = len(a & b) / len(a | b)
            assert overlap <= 0.45, (seen_label_sets[i][0], seen_label_sets[j][0], overlap)


def test_position_rank_badges_differ_for_all_16_positions():
    catalog = load_skins()
    for skin in catalog.values():
        if "宗门" not in skin.effects:
            continue
        eff = skin.effects["宗门"]
        outputs = {apply_skin_effect(eff, sect_sample(r)).split("\n") for r in []}
        rendered_by_rank = {}
        for rank in RANKS:
            rendered = apply_skin_effect(eff, sect_sample(rank))
            assert f"（{rank}）" in rendered, (skin.name, rank)
            # The > line showing position value
            val_lines = [l for l in rendered.splitlines() if f"（{rank}）" in l]
            rendered_by_rank[rank] = val_lines[0].strip()
        # Owner, elder, inner, outer must render differently for the viewer
        assert len({rendered_by_rank[r] for r in ("宗主", "副宗主", "长老", "内门弟子", "外门弟子")}) == 5

        # All sect labels renamed; solo branch personalized; owner-only reserve line covered
        solo_rendered = apply_skin_effect(eff, "一介散修，莫要再问。")
        assert solo_rendered != "一介散修，莫要再问。" and "散" in solo_rendered
        owner_out = apply_skin_effect(eff, sect_sample("宗主"))
        assert "888888" in owner_out and "宗门储备" not in owner_out


def test_daily_skin_keeps_real_labels_and_status_values_untouched():
    from nonebot_plugin_xiuxian_2.features.skins.effects import apply_daily_skin

    real_daily = (
        "**日常中心**\n---\n修仙签到\n> ❗ 今日未签到\n灵田状态\n> ⬜ 未开启\n"
        "宗门任务\n> ⬜ 未加入宗门\n宗门丹药\n> ⬜ 无丹房\n悬赏令\n> ❗ 3/3\n双修次数\n> ✅ 已用尽 0/15"
    )
    for skin in load_skins().values():
        if "日常" not in skin.effects:
            continue
        eff = skin.effects["日常"]
        # JSON itself must not carry text-replacing rules for daily
        for k in ("replacements", "label_map", "standalone_map", "field_value_map"):
            assert not eff.get(k), (skin.name, k)
        out = apply_daily_skin(eff, real_daily)
        for orig_label in DAILY_LABELS:
            if orig_label in real_daily:
                assert orig_label in out, (skin.name, orig_label)
        for status in ("今日未签到", "⬜ 未开启", "⬜ 未加入宗门", "⬜ 无丹房", "❗ 3/3", "已用尽 0/15"):
            assert status in out, (skin.name, status)
        assert out != real_daily  # still decorated (icons / poem)


def test_daily_and_work_full_labels_and_status_values():
    catalog = load_skins()
    for skin in catalog.values():
        if "日常" in skin.effects:
            out = apply_daily_skin(skin.effects["日常"], DAILY_SAMPLE)
            for orig in DAILY_LABELS:
                assert orig in out, (skin.name, orig)
        if "悬赏令" in skin.effects:
            out = apply_skin_effect(skin.effects["悬赏令"], WORK_SAMPLE)
            out_labels = []
            for line in out.splitlines():
                s = line.strip()
                for sep in (":", "："):
                    if sep in s:
                        lbl = s.split(sep)[0].strip()
                        parts = lbl.split(" ")
                        lbl = parts[-1] if len(parts) >= 2 else lbl
                        out_labels.append(lbl)
                        break
            for orig in WORK_LABELS:
                assert orig not in out_labels, (skin.name, orig)
            expired = apply_skin_effect(skin.effects["悬赏令"], "悬赏令已过期，请重新刷新获取新悬赏！")
            missing = apply_skin_effect(skin.effects["悬赏令"], "没有查到您的悬赏令信息，请输入【悬赏令刷新】获取新悬赏！")
            assert expired != "悬赏令已过期，请重新刷新获取新悬赏！"
            assert missing != "没有查到您的悬赏令信息，请输入【悬赏令刷新】获取新悬赏！"


def test_cultivation_and_rift_all_branches_changed():
    catalog = load_skins()
    cult_branches = [
        "【云游子开始修炼】\n盘膝而坐，五心朝天，闭目凝神，渐入空明之境...",
        "修炼结束，增加修为：12345,回复气血：500,回复真元：800",
        "修炼结束，本次修炼到达上限，共增加修为：12345",
        "修炼结束，共增加修为：12345,消耗灵石：1000",
    ]
    rift_branches = [
        "道友当前秘境完成次数：3/10\n再完成 7 次即可获得秘境奖励",
        "道友当前秘境完成次数：10/10\n已可领取秘境奖励，请进行一次秘境结算来领取！",
    ]
    for skin in catalog.values():
        if "修炼" in skin.effects:
            for t in cult_branches:
                out = apply_skin_effect(skin.effects["修炼"], t)
                assert out != t, (skin.name, t)
                if "12345" in t:
                    assert "12345" in out
        if "秘境" in skin.effects:
            for t in rift_branches:
                out = apply_skin_effect(skin.effects["秘境"], t)
                assert out != t
                assert "3/10" in out or "10/10" in out


def test_work_expired_and_missing_branches_wired_in_source():
    work_src = (ROOT / "nonebot_plugin_xiuxian_2/features/work/presentation/work_commands.py").read_text(encoding="utf-8")
    assert 'apply_skin_text(user_id, "悬赏令", "悬赏令已过期，请重新刷新获取新悬赏！")' in work_src
    assert 'apply_skin_text(user_id, "悬赏令", "没有查到您的悬赏令信息，请输入【悬赏令刷新】获取新悬赏！")' in work_src


def test_collection_theme_unlocks_only_after_all_members_owned(app):
    for skin_id in (31045, 31046):
        app.grant_skin(operation_id=f"grant-{skin_id}", user_id="u", skin_ref=skin_id, source="test")
    assert sync_collection_rewards(app, "u") == ()
    app.grant_skin(operation_id="grant-31047", user_id="u", skin_ref=31047, source="test")
    assert sync_collection_rewards(app, "u") == (31048,)



def test_archive_and_sect_labels_never_spam_single_prefix_or_mix_meaning():
    from collections import Counter
    for skin in load_skins().values():
        for cat in ("存档", "宗门", "悬赏令"):
            eff = skin.effects.get(cat) or {}
            lm = eff.get("label_map") or {}
            if not lm:
                continue
            vals = list(lm.values())
            # No more '云xxx' x 15 spam and no '山门战力' hybrid labels
            assert all(len(v) == 2 for v in vals), (skin.name, cat, vals)
            firsts = Counter(v[0] for v in vals)
            assert max(firsts.values()) <= (2 if cat == "存档" else 3), (skin.name, cat, firsts)
            # Meaning-preserving words: core stat words like 战力 must not become food/items
            for k, v in lm.items():
                if k in ("战力", "宗门战力"):
                    assert v in ("战力", "武力", "实力", "威能", "战威", "力威"), (skin.name, k, v)
                if k == "灵根":
                    assert v in ("灵根", "根骨", "资质", "禀赋", "道根", "仙骨", "灵骨", "慧根", "天赋", "骨相"), (skin.name, k, v)



def test_thematic_icon_grouping_allows_motifs_without_clutter():
    from collections import Counter
    for skin in load_skins().values():
        eff = skin.effects.get("存档")
        if not eff:
            continue
        lm = eff["label_map"]
        seq = [eff["line_icons"][lm[k]] for k in lm.keys()]
        # Motif icons may repeat in thematic pairs, but never >3 times and never on adjacent lines
        assert max(Counter(seq).values()) <= 3, (skin.name, Counter(seq).most_common(2))
        for a, b in zip(seq, seq[1:]):
            assert a != b, (skin.name, "adjacent duplicate icons", seq)



def test_every_icon_matches_its_own_field_meaning_never_cross_domain():
    """Icons must belong to their own field semantic pool (法器 never uses 💰, 灵石 never uses ⚔️)."""
    strict_rules = {
        "灵石": {"💰", "🪙", "💎", "🧧", "🏺", "💵"},
        "灵石排行": {"🪙", "💰", "💎", "🥇"},
        "灵根": {"🌱", "🌿", "🍃", "🌼", "🎋", "💎", "🔮"},
        "身法": {"💨", "🦶", "👟", "🏃", "🪶", "🦢", "🕊️", "🦅", "🐫", "🚶"},
        "防具": {"🛡️", "🧥", "👘", "🪖", "🧤"},
        "所在宗门": {"🏯", "⛩️", "🛕", "🏛️", "🏠", "🏜️", "🏡"},
        "法器": {"⚱️", "🗡️", "⚔️", "🔱", "🪄", "🏹", "🔨", "🔔", "🪕", "🔮", "📌", "🥣"},
        "本命法宝": {"💎", "🔮", "💠", "🔱", "🪬", "👑"},
    }
    for skin in load_skins().values():
        eff = skin.effects.get("存档")
        if not eff:
            continue
        lm = eff["label_map"]
        for k, allowed in strict_rules.items():
            lbl = lm.get(k)
            ic = eff["line_icons"].get(lbl)
            assert ic in allowed, (skin.name, k, lbl, ic)



def test_other_categories_have_theme_specific_prose_and_keep_real_status():
    skins = load_skins().values()
    # Cultivation opening lines & insufficient stone messages must NOT be a single shared template
    open_l1 = set()
    no_stone_msgs = set()
    work_titles = set()
    daily_tails = set()
    for s in skins:
        c = s.effects.get("修炼")
        if c:
            r = c.get("replacements") or {}
            open_l1.add(r.get("盘膝而坐，五心朝天，闭目凝神，渐入空明之境...", ""))
            no_stone_msgs.add(r.get("你的灵石还不够呢，快去赚点灵石吧！", ""))
            assert "沉心于" not in r.get("盘膝而坐，五心朝天，闭目凝神，渐入空明之境...", "")
        w = s.effects.get("悬赏令")
        if w:
            wt = (w.get("replacements") or {}).get("【道友的悬赏令】", "")
            work_titles.add(wt)
            # Command names inside prompts must remain executable
            assert "【悬赏令结算】" in (w.get("replacements") or {}).get("请输入【悬赏令结算】领取奖励！", "")
        d_eff = s.effects.get("日常")
        if d_eff:
            daily_tails.add(d_eff.get("footer") or "")

        se = s.effects.get("宗门")
        if se:
            # Status values like 开放加入 must remain untouched
            assert not se.get("field_value_map")
            # 16 role badges must have distinct, hierarchy-preserving titles
            titles = list((se.get("role_badges") or {}).values())
            assert len({t["title"] for t in titles}) == 16

    assert len(open_l1) >= 25, len(open_l1)
    assert len(no_stone_msgs) >= 25, len(no_stone_msgs)
    assert len(work_titles) >= 25, len(work_titles)
    assert len(daily_tails) >= 25, len(daily_tails)
