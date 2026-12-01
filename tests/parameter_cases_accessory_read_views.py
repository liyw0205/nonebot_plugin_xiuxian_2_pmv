"""Real accessory display paths, including request freshness and read budgets."""

import json
import re
from unittest.mock import patch

from tests.parameter_cases_assets import balances, backpack
from tests.parameter_cases_remaining import seed_accessory_document


def state(probe):
    return (
        probe.rows(probe.context.paths.player_db,
                   "SELECT * FROM player_accessory ORDER BY user_id"),
        balances(probe), backpack(probe),
        probe.rows(probe.context.paths.game_db,
                   "SELECT * FROM accessory_transaction_operations ORDER BY operation_id"),
    )


async def single_read(probe, command, text=None):
    from nonebot_plugin_xiuxian_2.infrastructure.database.backend import SQLiteCursor

    queries = []
    execute = SQLiteCursor.execute

    def observed(cursor, query, params=None):
        if re.search(r'\bFROM\s+["`]?player_accessory\b', query, re.IGNORECASE):
            queries.append(query)
        return execute(cursor, query, params)

    before = state(probe)
    probe.clear_cooldowns()
    with patch.object(SQLiteCursor, "execute", observed):
        reply = await probe.command(command, text)
    assert len(queries) == 1, (command, queries)
    assert not re.search(r"SELECT\s+\*", queries[0], re.IGNORECASE), queries
    assert state(probe) == before, (command, "display changed business state")
    probe.evidence.setdefault("single_document_reads", []).append({
        "command": command, "input": text or command, "query": queries[0],
    })
    return reply


def register(case):
    @case("accessory-effects-request-freshness", "我的饰品", "四件套、词条和下一请求装备变化",
          "四件真实烈阳饰品，攻击/速度词条，真实SQLite", "一次文档读取且套装/词条加成正确，下一请求展示新装备",
          group="accessory-read-views")
    async def effects(probe):
        slots = ("手镯", "戒指", "手环", "项链")
        items = seed_accessory_document(probe, range(19001, 19005), equipped_slots=slots)
        items[0]["affixes"] = [{"type": "攻击", "value": 0.12}, {"type": "速度", "value": 20}]
        equipped = dict(zip(slots, items))
        probe.seed(probe.context.paths.player_db,
                   "UPDATE player_accessory SET equipped=? WHERE user_id='900001'",
                   (json.dumps(equipped, ensure_ascii=False),))
        first = await single_read(probe, "我的饰品")
        assert "攻击 +12.00%" in first and "速度 +20点" in first, first
        assert "烈阳：4件" in first and "烈阳4件" in first, first
        seed_accessory_document(probe, [19101], equipped_slots=("手镯",))
        second = await single_read(probe, "我的饰品")
        assert "玄渊手镯" in second and "玄渊：1件" in second, second
        assert "烈阳：4件" not in second and "攻击 +12.00%" not in second, second
        probe.evidence.update(fresh_next_request=True, affixes=True, four_piece_set=True)

    @case("accessory-collection-and-bag-read-views", "饰品图鉴", "总览、套装别名、关键词分页、空和未匹配",
          "20件真实饰品和4件已装备，下一请求只保留已装备", "所有只读路径单次文档读取并保留筛选、分页、容量与新鲜度",
          group="accessory-read-views")
    async def collection_and_bag(probe):
        slots = ("手镯", "戒指", "手环", "项链")
        seed_accessory_document(probe, list(range(19001, 19005)) * 5, equipped_slots=slots)
        overview = await single_read(probe, "饰品图鉴", "饰品图鉴 总览")
        assert "当前持有：20件" in overview, overview
        aliases = next(entry["aliases"] for entry in probe.entries if entry["command"] == "饰品图鉴")
        for alias in aliases:
            direct_set = next((name for name in ("烈阳", "玄渊", "天衡", "星痕", "龙魄", "踏风")
                               if alias.startswith(name)), None)
            reply = await single_read(probe, alias, alias if direct_set else f"{alias} 烈阳")
            assert f"【{direct_set or '烈阳'}套装图鉴】" in reply, (alias, reply)
        for suffix in ("烈阳 2", "烈阳 999"):
            reply = await single_read(probe, "饰品背包", f"饰品背包 {suffix}")
            assert "容量：20/" in reply and "烈阳" in reply and "第 2/2 页" in reply, reply
        for suffix in ("烈阳 -1", "烈阳 0"):
            reply = await single_read(probe, "饰品背包", f"饰品背包 {suffix}")
            assert f"「{suffix}」" in reply and "没有包含" in reply, reply
        seed_accessory_document(probe, range(19001, 19005), equipped_slots=slots)
        equipped_only = await single_read(probe, "饰品背包", "饰品背包 手镯")
        assert "烈阳手镯" in equipped_only and "容量：4/" in equipped_only, equipped_only
        empty = await single_read(probe, "饰品背包", "饰品背包 不存在饰品")
        assert "不存在饰品" in empty and "UID:" not in empty, empty
        seed_accessory_document(probe, [])
        overview = await single_read(probe, "饰品图鉴")
        assert "当前持有：0件" in overview and "暂无饰品记录" in overview, overview
        probe.evidence.update(collection_aliases=len(aliases), equipped_only=True, empty=True,
                              fresh_next_request=True, readonly=True)

    @case("accessory-preset-read-view-invalid-legacy", "饰品预设", "空/非法结构、失效UID、背包和装备UID",
          "真实预设列含列表/残缺字典/失效UID，下一请求替换饰品", "一次文档读取展示三预设，失效项仅展示为空、不持久化清理",
          group="accessory-read-views")
    async def presets(probe):
        items = seed_accessory_document(probe, [19001, 19002], equipped_slots=("手镯",))
        player = probe.context.paths.player_db
        probe.seed(player, "UPDATE player_accessory SET preset_1=?,preset_2=?,preset_3=? WHERE user_id='900001'",
                   (json.dumps(["legacy-invalid"]), json.dumps({"手镯": "expired-uid"}),
                    json.dumps({"手镯": items[0]["uid"], "戒指": items[1]["uid"]}, ensure_ascii=False)))
        first = await single_read(probe, "饰品预设")
        assert first.count("当前预设为空") == 2, first
        assert all(item["name"] in first for item in items) and "expired-uid" not in first, first
        seed_accessory_document(probe, [])
        second = await single_read(probe, "预设饰品")
        assert second.count("当前预设为空") == 3, second
        assert all(item["name"] not in second for item in items), second
        probe.evidence.update(invalid_structure=True, stale_uid=True, readonly=True, fresh_next_request=True)
