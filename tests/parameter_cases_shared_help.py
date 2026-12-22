"""Read-only help paths through real matchers, renderers and delivery."""

import html
import importlib
import re
from contextlib import nullcontext
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import patch


HELP_GROUPS = {
    "foundation": (
        ("base.presentation.base_commands", ("修仙帮助", "修行记录帮助", "灵根帮助", "品阶帮助", "境界帮助")),
        ("base.presentation.xiangyuan", ("仙缘帮助",)),
        ("buff.presentation.buff_commands", ("功法帮助",)),
        ("buff.presentation.partner", ("关系帮助",)),
        ("beg.presentation.beg_commands", ("仙途奇缘帮助",)),
        ("status.presentation.status_commands", ("插件帮助",)),
        ("lunhui.presentation.lunhui_commands", ("轮回重修帮助",)),
        ("past_life.presentation.past_life_commands", ("前尘帮助",)),
    ),
    "inventory": (
        ("back.presentation.back_commands", ("背包帮助",)),
        ("back.presentation.accessory", ("饰品帮助", "饰品基础帮助", "饰品成长帮助", "饰品整理帮助")),
        ("pet.presentation.pet_commands", ("宠物帮助", "宠物入门帮助", "宠物成长帮助", "宠物背包帮助", "宠物游历帮助")),
        ("natal_treasure.presentation.natal_treasure_commands", ("本命法宝帮助", "本命法宝操作帮助", "本命法宝道纹帮助", "本命法宝战斗帮助")),
        ("fusion.presentation.fusion_commands", ("合成帮助",)),
    ),
    "adventure": (
        ("world_events.presentation.world_events_commands", ("世界事件帮助",)),
        ("dungeon.presentation.dungeon_commands", ("队伍帮助", "副本帮助")),
        ("puppet.presentation.puppet_commands", ("傀儡帮助",)),
        ("boss.presentation.boss_commands", ("世界BOSS帮助", "世界BOSS管理")),
        ("tower.presentation.tower_commands", ("通天塔帮助",)),
        ("training.presentation.training_commands", ("历练帮助",)),
        ("mixelixir.presentation.mixelixir_commands", ("炼丹帮助", "炼丹配方帮助")),
        ("map.presentation.map_commands", ("地图帮助",)),
        ("impart.presentation.impart_commands", ("传承帮助", "虚神界帮助")),
        ("arena.presentation.arena_commands", ("竞技场帮助",)),
        ("dufang.presentation.dufang_commands", ("鉴石帮助",)),
        ("tianti.presentation.tianti_commands", ("炼体帮助",)),
        ("title.presentation.title_commands", ("称号帮助",)),
        ("dongfu.presentation.dongfu_commands", ("洞府帮助",)),
    ),
    "admin": (
        ("compensation.presentation.compensation", ("补偿帮助", "补偿管理")),
        ("compensation.presentation.gift_package", ("礼包帮助", "礼包管理")),
        ("compensation.presentation.redeem_code", ("兑换码帮助", "兑换码管理")),
        ("compensation.presentation.invitation", ("邀请帮助", "邀请管理")),
        ("activity.presentation.activity_commands", ("活动帮助", "活动管理")),
        ("admin.presentation.admin_commands", ("广播帮助", "修仙手册")),
    ),
    "entertainment": (
        ("entertainment.presentation.entertainment_commands", ("娱乐帮助", "小游戏帮助")),
        ("entertainment.presentation.mod.music", ("点歌帮助",)),
        ("entertainment.presentation.mod.half_ten", ("十点半帮助",)),
        ("entertainment.presentation.mod.gomoku", ("五子棋帮助",)),
        ("entertainment.presentation.mod.minesweeper", ("扫雷帮助",)),
        ("entertainment.presentation.mod.guess_number", ("猜数字帮助",)),
        ("entertainment.presentation.mod.anime_reaction", ("二次元帮助",)),
        ("entertainment.presentation.mod.random_anime_box", ("番剧盲盒帮助",)),
    ),
    "sect-trade": (
        ("sect.presentation.sect_commands", ("宗门帮助", "宗门管理", "宗门职位帮助")),
        ("trade.presentation.trade_help", ("交易帮助",)),
    ),
}


def load_help_group(group):
    for module, _ in HELP_GROUPS[group]:
        if module == "trade.presentation.trade_help":
            importlib.import_module("nonebot_plugin_xiuxian_2.features.trade.presentation.trade_commands")
        importlib.import_module("nonebot_plugin_xiuxian_2.features." + module)


def _body(text):
    from nonebot_plugin_xiuxian_2.adapters.nonebot.markdown import strip_md_command_links

    return re.sub(r"\[CQ:[^\]]+\]", "", html.unescape(strip_md_command_links(text))).replace("\r", "").strip()


async def _help_entry(probe, module_name, command):
    from tests.parameter_cases_map_help import _database_projection

    module = importlib.import_module("nonebot_plugin_xiuxian_2.features." + module_name)
    # These public queries retain their legacy text/provider but dispatch and
    # send from the migrated adapter. Observe that receiver, not a dead binding.
    owner = {
        "队伍帮助": "adapters.nonebot.dungeon_queries",
        "副本帮助": "adapters.nonebot.dungeon_queries",
        "活动帮助": "adapters.nonebot.activity_queries",
        "活动管理": "adapters.nonebot.activity_queries",
    }.get(command)
    receiver = importlib.import_module("nonebot_plugin_xiuxian_2." + owner) if owner else module
    entry, = [entry for entry in probe.entries if entry["command"] == command]
    assert entry["module"] == receiver.__name__, entry
    actor = "900003" if command.endswith("管理") or command in {"修仙手册", "广播帮助", "插件帮助"} else "900001"
    before = _database_projection(probe)
    original_send = receiver.send_help_message
    captured = []

    async def observe(bot, event, msg, **kwargs):
        captured.append(str(msg))
        return await original_send(bot, event, msg, **kwargs)

    async def request(name, text=None, *, event_type="group"):
        probe.clear_cooldowns()
        count = len(captured)
        reply = await probe.command(name, text, actor=actor, event_type=event_type, timeout=30)
        assert len(captured) == count + 1, (name, text, reply)
        expected = _body(captured[-1])
        assert len(expected) >= 20 and expected in _body(reply), (name, expected, reply)
        return expected

    clock = (patch.object(module.beg_command_application, "clock",
                          SimpleNamespace(now=lambda: datetime(2026, 12, 1, 0, 0)))
             if command == "仙途奇缘帮助" else nullcontext())
    with patch.object(receiver, "send_help_message", observe), clock:
        first = await request(command)
        assert await request(command, event_type="private") == first
        for alias in entry["aliases"]:
            result = await request(alias)
            if command != "交易帮助":
                assert result == first, (command, alias)

        if command in {"宗门帮助", "修仙手册", "娱乐帮助"}:
            # Visit every advertised page, then verify parser/clamping boundaries.
            match = re.search(r"第\s*(\d+)\s*/\s*(\d+)\s*页", first)
            assert match, first
            total = int(match[2])
            pages = [first]
            for page in range(2, total + 1):
                pages.append(await request(command, f"{command} {page}"))
            assert len(set(pages)) == total
            if command == "修仙手册":
                spellings = {name for route in probe.entries for name in (route["command"], *route["aliases"])}
                assert "修仙适配" not in spellings
                manual = "\n".join(pages)
                assert "修仙适配" not in manual
                assert all(name in manual and name in spellings for name in ("清空仙缘", "重置新手礼包"))
            assert await request(command, f"{command} 999999") == pages[-1]
            for invalid in ("0", "-1", "abc"):
                assert await request(command, f"{command} {invalid}") == first
            for alias in entry["aliases"]:
                assert await request(alias, f"{alias} {total}") == pages[-1]
            probe.evidence["pages"] = total
        if command == "交易帮助":
            for suffix, expected in (("仙肆", "仙肆帮助"), ("鬼市", "鬼市帮助"),
                                     ("拍卖", "拍卖帮助"), ("拍卖会", "拍卖帮助"),
                                     ("交易", "交易帮助"), ("全部", "仙肆帮助")):
                result = await request(command, command + suffix)
                assert expected in result, (suffix, result)
                if suffix == "全部":
                    assert "鬼市帮助" in result and "拍卖帮助" in result

    after = _database_projection(probe)
    for key in ("game_db", "player_db", "trade_db", "impart_db"):
        assert before[key] == after[key], (command, key)
    probe.evidence.update(real_help_deliveries=len(captured), aliases=entry["aliases"],
                          group_private_equal=True, business_databases_unchanged=True)


def register(case):
    for group, modules in HELP_GROUPS.items():
        for module, commands in modules:
            for command in commands:
                async def run(probe, module=module, command=command):
                    await _help_entry(probe, module, command)

                case("shared-help-" + command, command, "菜单/全部别名/群聊私聊/分页与分类",
                     "真实注册入口、隔离已迁移业务库；仅发送端mock",
                     "真实帮助正文完整投递，别名与分页有效，业务数据库不变",
                     group="shared-help-" + group)(run)
