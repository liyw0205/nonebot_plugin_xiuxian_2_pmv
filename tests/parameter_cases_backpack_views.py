"""Backpack views with catalog items, live SQL and real message dispatch."""

from types import SimpleNamespace
from unittest.mock import patch

from tests.parameter_cases_buff_display import clear_cooldown, deny_read


def load_backpack_views(context):
    from nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport import (
        configure_default_delivery_transport,
    )
    from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
    from nonebot_plugin_xiuxian_2.infrastructure.database.economy import apply_economy_log

    configure_default_delivery_transport()
    with DatabaseUnitOfWork(context.paths.game_db) as uow:
        apply_economy_log(uow)
    from nonebot_plugin_xiuxian_2.features.back.presentation import back_commands  # noqa: F401


def seed(probe):
    from nonebot_plugin_xiuxian_2.infrastructure.config.item_catalog import Items

    result = {}
    catalog = Items()
    for kind in ("法器", "丹药", "药材"):
        candidates = list(catalog.get_data_by_item_type(kind).items())[:18]
        assert len(candidates) == 18, kind
        result[kind] = [(int(key), info["name"]) for key, info in candidates]
        for key, info in candidates:
            probe.grant_item(int(key), 5)
    probe.seed(probe.context.paths.game_db,
               "UPDATE back SET state=1,bind_num=2 WHERE user_id='900001' AND goods_id=?",
               (result["法器"][0][0],))
    return result


def state(probe):
    game = probe.context.paths.game_db
    return (probe.rows(game, "SELECT user_id,stone,exp FROM user_xiuxian ORDER BY user_id"),
            probe.rows(game, "SELECT user_id,goods_id,goods_num,bind_num,state FROM back ORDER BY user_id,goods_id"))


async def command(probe, name, argument="", **kwargs):
    clear_cooldown(probe)
    return await probe.command(name, name + (" " + argument if argument else ""), **kwargs)


def register(case):
    @case("backpack-repair-rollback", "背包检测", "ignored inventory update, retry and replay",
          "one dirty inventory row and registered players", "specific refusal, atomic retry and cached receipt",
          group="backpack-repair", outcome="recovery")
    async def repair(probe):
        game = probe.context.paths.game_db
        from nonebot_plugin_xiuxian_2.infrastructure.config.item_catalog import Items

        item, info = next(iter(Items().get_data_by_item_type("丹药").items()))
        probe.grant_item(int(item), 2)
        probe.seed(game, "UPDATE back SET goods_name='old' WHERE user_id='900001' AND goods_id=?", (int(item),))
        probe.seed(game, "CREATE TRIGGER reject_repair BEFORE UPDATE ON back WHEN OLD.goods_name='old' "
                   "BEGIN SELECT RAISE(IGNORE); END")
        async def run():
            return await command(probe, "背包检测", actor="900003", number=1007101)

        reply = await run()
        assert "inventory_write_rejected" in reply and f"900001:{item}" in reply and "背包检测完成" not in reply, reply
        assert probe.rows(game, "SELECT COUNT(*) FROM backpack_repair_tasks") == [(0,)]
        assert probe.rows(game, "SELECT COUNT(*) FROM backpack_repair_targets") == [(0,)]
        probe.seed(game, "DROP TRIGGER reject_repair")
        for _ in range(2):
            reply = await run()
            assert "背包检测完成" in reply, reply
            assert probe.rows(game, "SELECT goods_name FROM back WHERE user_id='900001' AND goods_id=?", (int(item),)) == [(info["name"],)]
            assert probe.rows(game, "SELECT status,next_index,total FROM backpack_repair_tasks") == [("completed", 3, 3)]
        probe.evidence.update(rollback=True, replay=True, reason="inventory_write_rejected", subject=f"900001:{item}")

    views = (("我的背包", "法器"), ("丹药背包", "丹药"), ("药材背包", "药材"),
             ("我的装备", "法器"), ("药材背包详细", "药材"))
    for index, (name, kind) in enumerate(views):
        for markdown in (False, True):
            def build(name=name, kind=kind, markdown=markdown):
                async def run(probe):
                    from nonebot_plugin_xiuxian_2.features.back.presentation import back_commands as module

                    items = seed(probe)
                    before = state(probe)
                    config = SimpleNamespace(markdown_status=markdown)
                    with patch.object(module, "XiuConfig", return_value=config):
                        first = await command(probe, name)
                        second = await command(probe, name, "2", event_type="private")
                        assert "第 1/" in first and "第 2/" in second, (first, second)
                        target = items[kind][0][1]
                        filtered = await command(probe, name, target + " 999")
                        assert target in filtered and "第 1/1 页" in filtered, filtered
                        assert items[kind][-1][1] not in filtered, filtered
                        missing = await command(probe, name, "fixture-no-such-item")
                        assert "没有包含" in missing and "fixture-no-such-item" in missing, missing
                        entry, = [entry for entry in probe.entries if entry["command"] == name]
                        for spelling in (*entry["aliases"], "/" + name):
                            clear_cooldown(probe)
                            reply = await probe.command(name, spelling + " " + target)
                            assert target in reply, reply
                    assert state(probe) == before
                    probe.evidence.update(markdown=markdown, target=target, assets_unchanged=True)
                return run
            case(f"backpack-view-{index}-{'md' if markdown else 'plain'}", name,
                 "populated pages, name filter, clamp, empty filter, aliases, private and slash",
                 "18 real items per category and equipped/bound weapon", "live inventory and unchanged assets",
                 group="backpack-views")(build())

    @case("backpack-type-search", "我的背包", "category filters in plain and Markdown",
          "real weapons, pills and herbs", "type filters retain actual item rows",
          group="backpack-views")
    async def type_search(probe):
        from nonebot_plugin_xiuxian_2.features.back.presentation import back_commands as module

        items = seed(probe)
        for markdown in (False, True):
            with patch.object(module, "XiuConfig", return_value=SimpleNamespace(markdown_status=markdown)):
                for name, kind in views:
                    reply = await command(probe, name, kind)
                    assert any(target in reply for _, target in items[kind]), (markdown, name, reply)
                    assert "没有包含" not in reply, reply
        game = probe.context.paths.game_db
        item_id = items["法器"][0][0]
        for field, value, fragment in (("goods_num", 1.5, "物品数量不是有效整数"),
                                       ("bind_num", float(2**63), "绑定数量的历史浮点记录")):
            probe.seed(game, f"UPDATE back SET {field}=? WHERE user_id='900001' AND goods_id=?", (value, item_id))
            before = state(probe)
            with patch.object(module, "XiuConfig", return_value=SimpleNamespace(markdown_status=True)):
                reply = await command(probe, "我的背包", allow_exception=True)
            assert fragment in reply and "管理员" in reply and "空空如也" not in reply, reply
            assert state(probe) == before
            probe.seed(game, f"UPDATE back SET {field}=? WHERE user_id='900001' AND goods_id=?",
                       (5 if field == "goods_num" else 2, item_id))
        before = state(probe)
        with patch.object(module, "XiuConfig", return_value=SimpleNamespace(markdown_status=True)):
            reply = await command(probe, "我的背包", items["法器"][0][1])
        assert items["法器"][0][1] in reply and "数量:5 绑定:2" in reply, reply
        assert state(probe) == before

    @case("backpack-flow-owner", "我的物品流水", "all aliases with positive/negative JSON and another id",
          "owner gain/spend and unrelated player's ledger", "accurate owner-only aggregate and no writes",
          group="backpack-views")
    async def flow(probe):
        from datetime import datetime
        import json

        game = probe.context.paths.game_db
        now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        for uid, amount, name in (("900001", 7, "fixture-gained"), ("900001", -3, "fixture-spent"),
                                  ("900002", 99, "fixture-other")):
            probe.seed(game, "INSERT INTO economy_log(user_id,source,action,item_delta,created_at) VALUES(?,'back','item_add',?,?)",
                       (uid, json.dumps([dict(id=7001, name=name, type="装备", amount=amount)]), now))
        before = probe.rows(game, "SELECT * FROM economy_log ORDER BY id")
        for spelling in ("我的物品流水", "物品流水", "道具流水", "/我的物品流水"):
            clear_cooldown(probe)
            reply = await probe.command("我的物品流水", spelling + " 900002")
            assert "获得：7" in reply and "消耗：3" in reply and "fixture-other" not in reply, reply
        assert probe.rows(game, "SELECT * FROM economy_log ORDER BY id") == before

    @case("backpack-capacity-owner", "背包容量", "all aliases and another id as ignored argument",
          "owner inventory and another player's full inventory", "capacity belongs to the session owner",
          group="backpack-views")
    async def capacity(probe):
        from nonebot_plugin_xiuxian_2.features.back.presentation import back_commands as module

        name = probe.grant_item(7001, 5)
        probe.grant_item(7001, 99, uid="900002")
        before = state(probe)
        with patch.object(module, "backpack_capacity_application",
                          module.BackpackCapacityApplication(probe.context.paths.game_db, 100)):
            for spelling in ("背包容量", "我的背包容量", "背包空间", "/背包容量"):
                clear_cooldown(probe)
                reply = await probe.command("背包容量", spelling + " 900002")
                assert name in reply and "5/100" in reply and "99/100" not in reply, reply
        reply = await command(probe, "背包帮助")
        assert "背包容量" in reply and "单件物品上限占用与快满的条目" in reply, reply
        assert state(probe) == before

    @case("backpack-stones-live", "灵石", "next request after wallet update and private/slash",
          "registered player", "live wallet with no asset mutation", group="backpack-views")
    async def stones(probe):
        for amount in (123456, 654321):
            probe.player(stone=amount)
            before = state(probe)
            clear_cooldown(probe)
            reply = await probe.command("灵石", "/灵石", event_type="private")
            assert str(amount) in reply, reply
            assert state(probe) == before

    @case("backpack-profile-denied", "我的背包", "profile SELECT denied for all eight views",
          "registered owner and valid inventory", "specific profile failure and unchanged assets",
          group="backpack-views", outcome="recovery")
    async def profile_denied(probe):
        from nonebot_plugin_xiuxian_2.features.info import profile_repository

        seed(probe)
        before = state(probe)
        for name in ("灵石", "我的背包", "丹药背包", "药材背包", "我的装备", "药材背包详细", "背包容量", "我的物品流水"):
            with deny_read(profile_repository, "user_xiuxian"):
                reply = await command(probe, name, allow_exception=True)
            assert "玩家档案读取失败" in reply and "未踏入仙途" not in reply, reply
        assert state(probe) == before

    @case("backpack-sql-denied", "我的背包", "real inventory and ledger SELECT authorization denied",
          "registered owner and valid SQL data", "explicit read failure without empty-inventory success",
          group="backpack-views", outcome="recovery")
    async def sql_denied(probe):
        import sqlite3
        from nonebot_plugin_xiuxian_2.features.back import capacity_view
        from nonebot_plugin_xiuxian_2.features.economy_ledger import item_flow
        from nonebot_plugin_xiuxian_2.features.back.presentation import back_commands as module
        from nonebot_plugin_xiuxian_2.infrastructure.database.backend import SQLiteCursor

        seed(probe)
        before = state(probe)
        original = SQLiteCursor.execute

        def denied(cursor, query, params=None):
            raw = cursor.connection._raw
            raw.set_authorizer(lambda action, table, *_: sqlite3.SQLITE_DENY
                               if action == sqlite3.SQLITE_READ and table == "back" else sqlite3.SQLITE_OK)
            try:
                return original(cursor, query, params)
            finally:
                raw.set_authorizer(None)

        for markdown in (False, True):
            with patch.object(module, "XiuConfig", return_value=SimpleNamespace(markdown_status=markdown)):
                for name, _ in views:
                    with patch.object(SQLiteCursor, "execute", denied):
                        reply = await command(probe, name, allow_exception=True)
                    assert "背包物品读取失败" in reply and "空空如也" not in reply, reply
        for name, owner, table, reason in (("背包容量", capacity_view, "back", "inventory_read_failed"),
                                           ("我的物品流水", item_flow, "economy_log", "item_flow_read_failed")):
            application = module.backpack_capacity_application if name == "背包容量" else module.item_flow_application
            with deny_read(owner, table):
                payload = application.capacity("900001") if name == "背包容量" else application.summary("900001")
                if name == "背包容量":
                    captured = []
                    original = application.capacity

                    def capacity(actor):
                        result = original(actor)
                        captured.append(result)
                        return result

                    with patch.object(application, "capacity", side_effect=capacity):
                        reply = await command(probe, name, allow_exception=True)
                    assert captured[-1]["diagnostic_id"] in reply, reply
                else:
                    reply = await command(probe, name, allow_exception=True)
            assert payload.get("reason") == reason and payload.get("subject"), payload
            assert "无法读取" in reply and "空空如也" not in reply and "没有物品收支" not in reply, reply
        assert state(probe) == before

    @case("backpack-unknown-failure", "背包容量", "unknown reader and sender errors",
          "registered owner", "safe reference with traceback log and unchanged assets",
          group="backpack-views", outcome="recovery")
    async def unknown(probe):
        from nonebot_plugin_xiuxian_2.features.back import capacity_view
        from nonebot_plugin_xiuxian_2.features.economy_ledger import item_flow
        from nonebot_plugin_xiuxian_2.features.back.presentation import back_commands as module

        before = state(probe)
        for name, owner in (("背包容量", capacity_view), ("我的物品流水", item_flow)):
            with patch.object(owner, "DatabaseUnitOfWork", side_effect=RuntimeError("fixture-private-reader")):
                reply = await command(probe, name, allow_exception=True)
            assert "定位号" in reply and "fixture-private-reader" not in reply, reply
        with patch.object(module, "handle_send", side_effect=RuntimeError("fixture-private-delivery")):
            reply = await command(probe, "灵石", allow_exception=True)
        assert "定位号" in reply and "fixture-private-delivery" not in reply, reply
        assert state(probe) == before
