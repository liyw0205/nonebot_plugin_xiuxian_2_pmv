from __future__ import annotations

import asyncio
import json
import re
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import nonebot

nonebot.init()

from nonebot_plugin_xiuxian_2.features.combat_settlement.application import CombatSettlementApplication
from nonebot_plugin_xiuxian_2.features.combat_settlement.migrations import apply_combat_settlement_operations
from nonebot_plugin_xiuxian_2.features.map.application import MapApplication, combat_confirmation
from nonebot_plugin_xiuxian_2.core.result import OperationOutcome
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.infrastructure.database.ledger import request_hash
from nonebot_plugin_xiuxian_2.plugin import apply_platform_schema
from nonebot_plugin_xiuxian_2.features.map.transaction_service import (
    MapCombatLifecycleService,
)
from nonebot_plugin_xiuxian_2.features.map.transaction_service import (
    MapCombatSettlementService,
)
from tests.test_db_backend import db_backend


class MapCombatLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        root = Path(self.temp_dir.name)
        self.game = root / "game.sqlite3"
        self.player = root / "player.sqlite3"
        with db_backend.transaction(self.game) as conn:
            conn.execute(
                "CREATE TABLE user_xiuxian("
                "user_id TEXT PRIMARY KEY,user_stamina INTEGER,stone INTEGER)"
            )
            conn.execute("INSERT INTO user_xiuxian VALUES('u',12,10)")
            conn.execute(
                "CREATE TABLE back("
                "user_id TEXT,goods_id INTEGER,goods_name TEXT,goods_type TEXT,"
                "goods_num INTEGER,create_time TEXT,update_time TEXT,bind_num INTEGER,"
                "UNIQUE(user_id,goods_id))"
            )
        with db_backend.transaction(self.player) as conn:
            conn.execute(
                "CREATE TABLE map_status("
                "user_id TEXT PRIMARY KEY,realm TEXT,heaven TEXT,node_id TEXT)"
            )
            conn.execute("INSERT INTO map_status VALUES('u','凡界','一重天','n1')")
            conn.execute(
                "CREATE TABLE map_daily_limit("
                "user_id TEXT PRIMARY KEY,date TEXT,combat_count INTEGER,"
                "resource_total_count INTEGER)"
            )
            conn.execute(
                "INSERT INTO map_daily_limit VALUES('u','2026-07-14',2,5)"
            )
            conn.execute(
                "CREATE TABLE map_cooldown("
                "user_id TEXT PRIMARY KEY,combat_cd_until TEXT)"
            )
            conn.execute("INSERT INTO map_cooldown VALUES('u','')")
            conn.execute(
                "CREATE TABLE map_combat_settlement("
                "user_id TEXT PRIMARY KEY,snapshot TEXT)"
            )
            conn.execute("INSERT INTO map_combat_settlement VALUES('u','')")
        self.service = MapCombatLifecycleService(self.game, self.player)
        self.settlement_service = MapCombatSettlementService(
            self.game, self.player
        )
        self.position = {
            "realm": "凡界",
            "heaven": "一重天",
            "node_id": "n1",
        }
        self.daily = {
            "date": "2026-07-14",
            "combat_count": 2,
            "resource_total_count": 5,
        }

    def tearDown(self):
        self.temp_dir.cleanup()

    def task(self, operation_id="start", **changes):
        value = {
            "task_id": operation_id,
            "status": "running",
            "started_at": "2026-07-14 10:00:00",
            "cooldown_until": "2026-07-14 10:00:30",
            "daily": self.daily,
            "decay": 1.0,
            "enemy": {"name": "守关石傀", "气血": 1000, "攻击": 200},
            "node_name": "试炼台",
            "node_type": "试炼",
        }
        value.update(changes)
        return value

    def start(self, operation_id="start", **changes):
        values = {
            "stamina": 12,
            "cost": 8,
            "position": self.position,
            "daily": self.daily,
            "limit": 7,
            "cooldown": "",
            "task": self.task(operation_id),
        }
        values.update(changes)
        return self.service.start(
            operation_id,
            "u",
            values["stamina"],
            values["cost"],
            values["position"],
            values["daily"],
            values["limit"],
            values["cooldown"],
            values["task"],
        )

    def state(self):
        with db_backend.connection(self.game) as conn:
            stamina = int(
                conn.execute(
                    "SELECT user_stamina FROM user_xiuxian WHERE user_id='u'"
                ).fetchone()[0]
            )
        with db_backend.connection(self.player) as conn:
            cooldown = str(
                conn.execute(
                    "SELECT combat_cd_until FROM map_cooldown WHERE user_id='u'"
                ).fetchone()[0]
                or ""
            )
            snapshot = str(
                conn.execute(
                    "SELECT snapshot FROM map_combat_settlement WHERE user_id='u'"
                ).fetchone()[0]
                or ""
            )
        return stamina, cooldown, snapshot

    def test_start_atomically_spends_stamina_sets_cooldown_and_saves_task(self):
        result = self.start()

        self.assertEqual(("applied", 4), (result.status, result.stamina))
        self.assertEqual("running", result.task["status"])
        stamina, cooldown, snapshot = self.state()
        self.assertEqual((4, "2026-07-14 10:00:30"), (stamina, cooldown))
        self.assertEqual(result.snapshot, snapshot)

    def test_start_event_replays_fixed_enemy_without_second_cost(self):
        first = self.start("event")

        replayed = self.service.replay_start("event", "u")
        duplicate = self.start(
            "event", task=self.task("event", enemy={"name": "另一只怪"})
        )

        self.assertEqual("duplicate", replayed.status)
        self.assertEqual(first.task["enemy"], replayed.task["enemy"])
        self.assertEqual("duplicate", duplicate.status)
        self.assertEqual(first.task["enemy"], duplicate.task["enemy"])
        self.assertEqual(4, self.state()[0])

    def test_limit_rejection_replays_after_daily_state_changes(self):
        limited = self.start("limit", limit=2)
        with db_backend.transaction(self.player) as conn:
            conn.execute(
                "UPDATE map_daily_limit SET combat_count=0 WHERE user_id='u'"
            )

        replayed = self.service.replay_start("limit", "u")

        self.assertEqual("limit_reached", limited.status)
        self.assertEqual("limit_reached", replayed.status)
        self.assertEqual((12, "", ""), self.state())

    def test_start_operation_failure_rolls_back_cost_cooldown_and_task(self):
        with db_backend.transaction(self.game) as conn:
            conn.execute(
                "CREATE TABLE map_combat_start_operations("
                "operation_id TEXT PRIMARY KEY,payload TEXT NOT NULL,"
                "result_status TEXT NOT NULL,stamina INTEGER NOT NULL DEFAULT 0,"
                "task_json TEXT NOT NULL DEFAULT '{}',created_at TIMESTAMP)"
            )
            conn.execute(
                "CREATE TRIGGER fail_combat_start "
                "BEFORE INSERT ON map_combat_start_operations "
                "BEGIN SELECT RAISE(ABORT,'forced failure'); END"
            )

        with self.assertRaises(Exception):
            self.start("rollback")

        self.assertEqual((12, "", ""), self.state())

    def test_running_task_is_recoverable_and_first_plan_wins(self):
        self.start("recover")
        recovered = self.service.get_pending("u")
        plan = dict(recovered.task)
        plan.update(
            {
                "status": "planned",
                "items": [],
                "rewards": [],
                "stone": 0,
                "title": "战败",
                "won": False,
            }
        )

        saved = self.service.save_plan("u", "recover", plan)
        changed = dict(plan, title="另一结果")
        duplicate = self.service.save_plan("u", "recover", changed)

        self.assertEqual("applied", saved.status)
        self.assertEqual("duplicate", duplicate.status)
        self.assertEqual("战败", duplicate.task["title"])
        self.assertEqual(saved.snapshot, self.state()[2])

    def test_planned_task_settles_rewards_and_clears_snapshot(self):
        self.start("reward")
        pending = self.service.get_pending("u")
        items = [{"id": 1, "name": "材料", "type": "材料", "amount": 2}]
        plan = dict(pending.task)
        plan.update(
            {
                "status": "planned",
                "items": items,
                "rewards": ["材料x2"],
                "stone": 7,
                "title": "战而胜之",
                "won": True,
            }
        )
        planned = self.service.save_plan("u", "reward", plan)

        result = self.settlement_service.settle(
            "map-combat-settle:reward",
            "u",
            self.daily,
            planned.snapshot,
            7,
            7,
            items,
            99,
        )

        self.assertEqual("applied", result.status)
        self.assertEqual("", self.state()[2])
        with db_backend.connection(self.game) as conn:
            user = conn.execute(
                "SELECT stone FROM user_xiuxian WHERE user_id='u'"
            ).fetchone()
            item = conn.execute(
                "SELECT goods_num FROM back WHERE user_id='u' AND goods_id=1"
            ).fetchone()
        self.assertEqual((17, 2), (int(user[0]), int(item[0])))

    def test_inventory_failure_preserves_planned_task(self):
        self.start("full")
        pending = self.service.get_pending("u")
        items = [{"id": 1, "name": "材料", "type": "材料", "amount": 2}]
        plan = dict(pending.task)
        plan.update(
            {
                "status": "planned",
                "items": items,
                "rewards": ["材料x2"],
                "stone": 7,
                "title": "战而胜之",
                "won": True,
            }
        )
        planned = self.service.save_plan("u", "full", plan)
        with db_backend.transaction(self.game) as conn:
            conn.execute(
                "INSERT INTO back VALUES('u',1,'材料','材料',99,'','',99)"
            )

        result = self.settlement_service.settle(
            "map-combat-settle:full",
            "u",
            self.daily,
            planned.snapshot,
            7,
            7,
            items,
            99,
        )

        self.assertEqual("inventory_full", result.status)
        self.assertEqual(planned.snapshot, self.state()[2])

    def full_bag_plan(self):
        with DatabaseUnitOfWork(self.game, immediate=True) as uow:
            apply_platform_schema(uow)
            apply_combat_settlement_operations(uow)
            uow.execute("ALTER TABLE user_xiuxian ADD COLUMN hp INTEGER DEFAULT 80")
            uow.execute("ALTER TABLE user_xiuxian ADD COLUMN mp INTEGER DEFAULT 40")
            uow.execute("INSERT INTO back VALUES('u',1,'回春丹','丹药',99,'','',99)")
        self.assertEqual("running", self.start("recover").task["status"])
        pending = self.service.get_pending("u")
        plan = dict(
            pending.task, status="planned", stone=7, won=True, title="战而胜之",
            items=[{"id": 1, "name": "回春丹", "type": "丹药", "amount": 1}],
            rewards=["回春丹x1"],
            final_vitals={"u": {"hp": 50, "mp": 20, "expected_hp": 80, "expected_mp": 40}},
        )
        saved = self.service.save_plan("u", "recover", plan)
        self.assertEqual("planned", saved.task["status"])
        request = dict(
            operation_id="map-combat-settle:recover", user_id="u", expected_daily=self.daily,
            snapshot=saved.snapshot, daily_limit=7, stone=7, items=plan["items"],
            max_goods_num=99, final_vitals=plan["final_vitals"],
        )
        full = CombatSettlementApplication(self.game, self.player).settle(**request)
        self.assertEqual("inventory_full", full.data["reason"])
        self.assertEqual(saved.snapshot, self.service.get_pending("u").snapshot)
        return request

    def test_frozen_plan_after_potion_requires_review_without_overwriting_vitals(self):
        request = self.full_bag_plan()
        with db_backend.transaction(self.game) as conn:
            conn.execute("UPDATE back SET goods_num=98,bind_num=98 WHERE user_id='u'")
            conn.execute("UPDATE user_xiuxian SET hp=95,mp=45 WHERE user_id='u'")
        for _ in range(2):
            retry = CombatSettlementApplication(self.game, self.player).settle(**request)
            self.assertEqual((False, "hp_changed", "actor"), (retry.ok, retry.data["reason"], retry.data["subject"]))
            self.assertEqual(request["snapshot"], self.service.get_pending("u").snapshot)
        with db_backend.connection(self.game) as conn:
            self.assertEqual((4, 95, 45, 10), tuple(conn.execute("SELECT user_stamina,hp,mp,stone FROM user_xiuxian").fetchone()))
            self.assertEqual(98, conn.execute("SELECT goods_num FROM back").fetchone()[0])
            self.assertEqual(0, conn.execute("SELECT count(*) FROM map_combat_settlement_operations").fetchone()[0])
        self.assertIn("核对", retry.message)
        self.assertIn("体力", retry.message)

    def test_legacy_planned_without_vitals_routes_to_review_not_silent_grant(self):
        from nonebot_plugin_xiuxian_2.features.map.presentation import map_commands as commands

        with DatabaseUnitOfWork(self.game, immediate=True) as uow:
            apply_platform_schema(uow)
            apply_combat_settlement_operations(uow)
            uow.execute("ALTER TABLE user_xiuxian ADD COLUMN hp INTEGER DEFAULT 80")
            uow.execute("ALTER TABLE user_xiuxian ADD COLUMN mp INTEGER DEFAULT 40")
        legacy = dict(self.task("legacy"), status="planned", stone=7, won=True,
                      title="战而胜之",
                      items=[{"id": 1, "name": "回春丹", "type": "丹药", "amount": 1}],
                      rewards=["回春丹x1"])
        snapshot = json.dumps(legacy, ensure_ascii=False, sort_keys=True)
        with DatabaseUnitOfWork(self.player, immediate=True) as uow:
            uow.execute(
                "INSERT INTO map_combat_settlement(user_id,snapshot) VALUES('u',?) "
                "ON CONFLICT(user_id) DO UPDATE SET snapshot=excluded.snapshot",
                (snapshot,),
            )
        app = CombatSettlementApplication(self.game, self.player)
        rejected = app.settle(
            operation_id="map-combat-settle:legacy", user_id="u", expected_daily=self.daily,
            snapshot=snapshot, daily_limit=7, stone=7, items=legacy["items"], max_goods_num=99)
        self.assertFalse(rejected.ok)
        self.assertEqual(("combat_status_invalid", "actor"),
                         (rejected.data["reason"], rejected.data["subject"]))
        self.assertEqual(snapshot, self.service.get_pending("u").snapshot)

        sends = AsyncMock()

        def command(text=""):
            asyncio.run(commands._process_node_combat(SimpleNamespace(self_id="bot"), object(), text))
            return sends.await_args.args[2]

        with (
            patch.object(commands, "map_application", MapApplication(self.game, self.player)),
            patch.object(commands, "combat_settlement_application", app),
            patch.object(commands, "check_user", return_value=(True, {"user_id": "u"}, "")),
            patch.object(commands, "handle_send", sends),
            patch.object(commands, "XiuConfig", return_value=SimpleNamespace(max_goods_num=99)),
        ):
            message = command()
            self.assertIn("核对", message)
            self.assertIn("放弃", message)
            code = re.search(r"节点战斗 放弃 ([0-9a-f]+)", message).group(1)
            self.assertIn("已放弃", command("放弃 " + code))
        self.assertEqual("", self.state()[2])
        with db_backend.connection(self.game) as conn:
            self.assertEqual(0, conn.execute("SELECT count(*) FROM map_combat_settlement_operations").fetchone()[0])

    def test_frozen_plan_after_rollover_keeps_new_daily_counters_and_grants_once(self):
        request = self.full_bag_plan()
        with db_backend.transaction(self.game) as conn:
            conn.execute("UPDATE back SET goods_num=98,bind_num=98 WHERE user_id='u'")
        with db_backend.transaction(self.player) as conn:
            conn.execute("UPDATE map_daily_limit SET date='2026-07-15',combat_count=0,resource_total_count=1")
        retry = CombatSettlementApplication(self.game, self.player).settle(**request)
        self.assertTrue(retry.ok, retry.data)
        replay = CombatSettlementApplication(self.game, self.player).settle(**request)
        self.assertTrue(replay.ok and replay.replayed)
        self.assertEqual("", self.state()[2])
        with db_backend.connection(self.game) as conn:
            self.assertEqual((4, 50, 20, 17), tuple(conn.execute("SELECT user_stamina,hp,mp,stone FROM user_xiuxian").fetchone()))
            self.assertEqual(99, conn.execute("SELECT goods_num FROM back").fetchone()[0])
            self.assertEqual(1, conn.execute("SELECT count(*) FROM map_combat_settlement_operations").fetchone()[0])
        with db_backend.connection(self.player) as conn:
            self.assertEqual(("2026-07-15", 0, 1), tuple(conn.execute("SELECT date,combat_count,resource_total_count FROM map_daily_limit").fetchone()))

    def test_frozen_plan_forfeit_is_bound_to_actor_and_snapshot_and_replay_safe(self):
        from nonebot_plugin_xiuxian_2.features.map.presentation import map_commands as commands

        request = self.full_bag_plan()
        with db_backend.transaction(self.game) as conn:
            conn.execute("UPDATE back SET goods_num=98,bind_num=98")
            conn.execute("UPDATE user_xiuxian SET mp=45")
        actor = {"user_id": "u"}
        app = MapApplication(self.game, self.player)
        sends = AsyncMock()

        def command(text=""):
            asyncio.run(commands._process_node_combat(SimpleNamespace(self_id="bot"), object(), text))
            return sends.await_args.args[2]

        with (
            patch.object(commands, "map_application", app),
            patch.object(commands, "combat_settlement_application", CombatSettlementApplication(self.game, self.player)),
            patch.object(commands, "check_user", return_value=(True, actor, "")),
            patch.object(commands, "handle_send", sends),
            patch.object(commands, "XiuConfig", return_value=SimpleNamespace(max_goods_num=99)),
        ):
            message = command()
            self.assertIn("真元", message)
            self.assertIn("体力不退", message)
            confirmation = re.search(r"节点战斗 放弃 ([0-9a-f]+)", message).group(1)
            for bad_code in (combat_confirmation("other", request["snapshot"]), combat_confirmation("u", "older")):
                self.assertIn("确认码无效", command("放弃 " + bad_code))
                self.assertEqual(request["snapshot"], self.state()[2])
            self.assertIn("已放弃", command("放弃 " + confirmation))
            self.assertIn("没有可放弃", command("放弃 " + confirmation))
        self.assertEqual((4, "2026-07-14 10:00:30", ""), self.state())
        self.assertFalse(CombatSettlementApplication(self.game, self.player).settle(**request).ok)
        with db_backend.connection(self.game) as conn:
            self.assertEqual((80, 45, 10), tuple(conn.execute("SELECT hp,mp,stone FROM user_xiuxian").fetchone()))
            self.assertEqual(98, conn.execute("SELECT goods_num FROM back").fetchone()[0])
            receipt = conn.execute("SELECT result_json FROM operation_ledger WHERE action='map.combat_forfeit'").fetchone()
            self.assertEqual(request["snapshot"], json.loads(receipt[0])["data"]["forfeited"])
            self.assertEqual(1, conn.execute("SELECT count(*) FROM map_combat_start_operations").fetchone()[0])

    def test_legacy_rejection_recovers_without_erasing_the_original_hash_or_receipt(self):
        request = self.full_bag_plan()
        app = CombatSettlementApplication(self.game, self.player)
        old_payload = {k: v for k, v in request.items() if k not in {"operation_id", "final_vitals"}}
        op = request["operation_id"]
        with DatabaseUnitOfWork(self.game, immediate=True) as uow:
            app.ledger.begin(uow, op, app.action, old_payload)
            app.ledger.finish(uow, OperationOutcome.rejected(
                op, app.action, "旧的资源数变化拒绝", data={"reason": "combat_resource_count_changed"},
            ))
            uow.execute("UPDATE back SET goods_num=98,bind_num=98")
        with db_backend.transaction(self.player) as conn:
            conn.execute("UPDATE map_daily_limit SET resource_total_count=8")
        self.assertTrue(app.settle(**request).ok)
        self.assertTrue(app.settle(**request).replayed)
        with DatabaseUnitOfWork(self.game) as uow:
            old = app.ledger.get(uow, op, app.action)
            self.assertEqual(("rejected", request_hash(old_payload)), (old.status, old.request_hash))
            self.assertEqual("旧的资源数变化拒绝", old.outcome().message)
            self.assertEqual(17, uow.query_one("SELECT stone FROM user_xiuxian")["stone"])
        with db_backend.connection(self.player) as conn:
            self.assertEqual((3, 9), tuple(conn.execute("SELECT combat_count,resource_total_count FROM map_daily_limit").fetchone()))

    def test_missing_or_wrong_actor_status_never_rolls_or_repeats_battle(self):
        from nonebot_plugin_xiuxian_2.features.map.presentation import map_commands as commands
        from nonebot_plugin_xiuxian_2.adapters.nonebot import player_checks

        with DatabaseUnitOfWork(self.game, immediate=True) as uow:
            apply_platform_schema(uow)
        self.start("incomplete")
        actor = {"user_id": "u", "hp": 80, "mp": 40}
        battle = AsyncMock(return_value=([], "群友赢了", {}, [
            {"me": {"user_id": "u", "hp": 25}}, {"other": {"user_id": "v", "hp": 25, "mp": 9}},
        ]))
        sends = AsyncMock()
        with (
            patch.object(commands, "check_user", return_value=(True, actor, "")),
            patch.object(commands, "handle_send", sends),
            patch.object(player_checks, "get_user_profile", return_value=actor),
            patch.object(commands.map_reward_resolver, "roll_rewards") as roll,
        ):
            for _ in range(2):
                app = MapApplication(self.game, self.player, combat_runner=battle)
                with patch.object(commands, "map_application", app):
                    asyncio.run(commands._process_node_combat(SimpleNamespace(self_id="bot"), object()))
                self.assertIn("节点战斗 放弃", sends.await_args.args[2])
                self.assertNotIn("战利品", sends.await_args.args[2])
        self.assertEqual(1, battle.await_count)
        roll.assert_not_called()
        self.assertEqual("running", self.service.get_pending("u").task["status"])
        self.assertEqual(4, self.state()[0])


if __name__ == "__main__":
    unittest.main()
