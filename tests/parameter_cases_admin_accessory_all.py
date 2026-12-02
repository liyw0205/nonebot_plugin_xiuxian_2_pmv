"""Full-roster accessory commands with real permissions, SQL and background jobs."""

import json
from unittest.mock import patch


def load_admin_batches(context):
    from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
    from nonebot_plugin_xiuxian_2.features.accessory_package.repository import AccessoryPackagePlayerRepository
    from nonebot_plugin_xiuxian_2.plugin import build_migrations
    from nonebot_plugin_xiuxian_2.features.impart.migrations import (
        apply_impart_base_schema, apply_impart_exact_crystal_balances, apply_impart_exact_crystal_game_receipts,
    )

    with DatabaseUnitOfWork(context.paths.game_db) as uow:
        for migration in build_migrations():
            if migration.version.startswith("admin_asset."):
                migration.apply(uow)
        apply_impart_exact_crystal_game_receipts(uow)
    with DatabaseUnitOfWork(context.paths.impart_db) as uow:
        apply_impart_base_schema(uow)
        apply_impart_exact_crystal_balances(uow)
    with DatabaseUnitOfWork(context.paths.player_db) as uow:
        AccessoryPackagePlayerRepository().ensure_schema(uow)
    from nonebot_plugin_xiuxian_2.features.admin.presentation import admin_commands  # noqa: F401


def bag_rows(probe):
    return probe.rows(probe.context.paths.player_db, "SELECT user_id,bag FROM player_accessory ORDER BY user_id")


def register(case):
    @case("admin-item-all-lifecycle", "创造力量", "ordinary item all grant/destroy and exact message replay",
          "three registered users and a real medicine catalog entry", "all three receive two and lose one, replays change nothing",
          group="admin-item-ingress")
    async def ordinary_item(probe):
        from nonebot_plugin_xiuxian_2.features.admin.presentation import admin_commands as module

        name = module.items.get_data_by_item_id(7001)["name"]
        for number, command, quantity, expected in ((1006300, "创造力量", 2, 2), (1006301, "毁灭力量", 1, 1)):
            text = f"{command} {name} {quantity} all"
            probe.clear_cooldowns()
            reply = await probe.command(command, text, actor="900003", number=number)
            assert "完成" in reply and "3/3" in reply, reply
            query = "SELECT user_id,goods_num FROM back WHERE goods_id=7001 ORDER BY user_id"
            rows = probe.rows(probe.context.paths.game_db, query)
            assert rows == [(uid, expected) for uid in ("900001", "900002", "900003")], rows
            probe.clear_cooldowns()
            repeated = await probe.command(command, text, actor="900003", number=number)
            assert "完成" in repeated, repeated
            assert probe.rows(probe.context.paths.game_db, query) == rows
        probe.evidence.update(actual_background=True, ordinary_item_id=7001, replay_zero_write=True)

    @case("admin-crystal-all-lifecycle", "传承力量", "all positive/negative exact amounts and message replay",
          "three registered users with live crystal balances", "exact whole-roster deltas and idempotent replay",
          group="admin-crystal-ingress")
    async def crystal(probe):
        for uid, amount in (("900001", 5), ("900002", 1), ("900003", 0)):
            probe.impart(uid, stone_num=amount)
        initial = {"900001": 5, "900002": 1, "900003": 0}
        huge = 10**45 + 123
        for number, amount, expected in ((1006200, huge, huge), (1006201, -2, huge - 2)):
            text = f"传承力量 {amount} all"
            probe.clear_cooldowns()
            reply = await probe.command("传承力量", text, actor="900003", number=number)
            assert "完成" in reply and "3/3" in reply, reply
            rows = probe.rows(probe.context.paths.impart_db, "SELECT user_id,stone_num_exact FROM xiuxian_impart ORDER BY user_id")
            assert [(str(uid), int(value)) for uid, value in rows] == [(uid, initial[uid]+expected) for uid in sorted(initial)], rows
            prior = rows
            probe.clear_cooldowns()
            repeated = await probe.command("传承力量", text, actor="900003", number=number)
            assert "完成" in repeated, repeated
            assert probe.rows(probe.context.paths.impart_db, "SELECT user_id,stone_num_exact FROM xiuxian_impart ORDER BY user_id") == prior
        probe.evidence.update(exact_large_integer=True, actual_background=True, replay_zero_write=True)

    @case("admin-accessory-all-lifecycle", "创造力量", "grant/destroy all and exact message replay",
          "three real registered users, real accessory catalog and persisted batch targets",
          "full roster gets two, replay adds none, destroy removes one per user",
          group="admin-accessory-ingress")
    async def lifecycle(probe):
        from nonebot_plugin_xiuxian_2.features.admin.presentation import admin_commands as module
        from nonebot_plugin_xiuxian_2.infrastructure.database.game_storage import XiuxianDateManage

        catalog = module.items.get_data_by_item_type("饰品")
        item_id, item = next(iter(catalog.items()))
        observed = []
        original = XiuxianDateManage.get_all_user_id

        def roster(manager):
            rows = original(manager)
            observed.append(len(rows or ()))
            return rows

        with patch.object(XiuxianDateManage, "get_all_user_id", roster):
            for number, name, amount in ((1006100, "创造力量", 2), (1006101, "毁灭力量", 1)):
                text = f"{name} {item['name']} {amount} all"
                probe.clear_cooldowns()
                reply = await probe.command(name, text, actor="900003", number=number)
                assert "完成" in reply and "3/3" in reply, reply
                rows = bag_rows(probe)
                assert len(rows) == 3 and all(len(json.loads(row[1])) == (2 if amount == 2 else 1) for row in rows), rows
                prior = rows
                probe.clear_cooldowns()
                repeated = await probe.command(name, text, actor="900003", number=number)
                assert "完成" in repeated and bag_rows(probe) == prior, repeated
        assert not observed, observed
        probe.evidence.update(roster_reads=observed, actual_background=True, persisted_targets=True,
                              item_id=item_id, replay_zero_write=True)

    @case("admin-accessory-all-empty", "创造力量", "both all actions on empty roster",
          "empty isolated user table", "specific empty message without starting an asset batch",
          group="admin-accessory-ingress")
    async def empty(probe):
        from nonebot_plugin_xiuxian_2.features.admin.presentation import admin_commands as module

        item = next(iter(module.items.get_data_by_item_type("饰品").values()))
        probe.seed(probe.context.paths.game_db, "DELETE FROM user_xiuxian")
        for name, phrase in (("创造力量", "没有可发放"), ("毁灭力量", "没有可扣除")):
            probe.clear_cooldowns()
            reply = await probe.command(name, f"{name} {item['name']} 1 all", actor="900003")
            assert phrase in reply, reply
        assert probe.rows(probe.context.paths.game_db, "SELECT COUNT(*) FROM admin_accessory_batch_operations") == [(0,)]
        probe.evidence.update(empty_roster=True, zero_operations=True)
