from __future__ import annotations

import asyncio
import inspect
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

    def _resume_command(self, message):
        from nonebot_plugin_xiuxian_2.features.map.presentation import map_commands as commands

        bot = SimpleNamespace(self_id='bot')
        event = SimpleNamespace(message_id=' ', id=message)
        send = AsyncMock()
        battle = AsyncMock(side_effect=AssertionError('冻结的任务不可重打'))
        with (
            patch.object(commands, 'assign_bot', AsyncMock(return_value=(bot, None))),
            patch.object(commands, 'check_user', return_value=(True, {'user_id': 'u'}, '')),
            patch.object(commands, 'XiuConfig', return_value=SimpleNamespace(max_goods_num=99)),
            patch.object(commands, 'map_application', MapApplication(self.game, self.player, combat_runner=battle)),
            patch.object(commands, 'combat_settlement_application', CombatSettlementApplication(self.game, self.player)),
            patch.object(commands, 'handle_send', send),
            patch.object(commands, 'send_msg_handler', AsyncMock()) as details,
        ):
            handler = inspect.unwrap(commands.node_combat_cmd.handlers[0].call)
            asyncio.run(handler(bot, event, SimpleNamespace(extract_plain_text=lambda: '')))
        send.assert_awaited_once()
        details.assert_not_awaited()
        battle.assert_not_awaited()
        return send.await_args.args[2]

    def test_resume_registration_faults_keep_plan_and_only_verified_retry_grants(self):
        request = self.full_bag_plan()
        with db_backend.transaction(self.game) as conn:
            conn.execute('UPDATE back SET goods_num=98,bind_num=98')
        for label, when, fault in (
            ('ignore', 'BEFORE', 'SELECT RAISE(IGNORE)'),
            ('abort', 'BEFORE', "SELECT RAISE(ABORT,'registration failed')"),
            ('actor', 'AFTER', "UPDATE map_combat_start_operations SET payload='[\"other\"]' WHERE operation_id=NEW.operation_id"),
            ('task', 'AFTER', "UPDATE map_combat_start_operations SET task_json='{\"task_id\":\"other\"}' WHERE operation_id=NEW.operation_id"),
            ('status', 'AFTER', "UPDATE map_combat_start_operations SET result_status='cooldown' WHERE operation_id=NEW.operation_id"),
        ):
            with self.subTest(label=label):
                with db_backend.transaction(self.game) as conn:
                    conn.execute(f"CREATE TRIGGER reject_resume {when} INSERT ON map_combat_start_operations "
                                 f"WHEN NEW.result_status='recovered' BEGIN {fault}; END")
                try:
                    reply = self._resume_command('resume')
                    self.assertIn('续结登记', reply)
                    if label == 'abort':
                        self.assertRegex(reply, r'定位号：[0-9a-f]{12}')
                        self.assertNotIn('registration failed', reply)
                        self.assertNotIn('未能保存', reply)
                    else:
                        self.assertIn('未能保存', reply)
                        self.assertNotIn('定位号', reply)
                    self.assertNotIn('战利品', reply)
                    self.assertEqual(request['snapshot'], self.state()[2])
                    with db_backend.connection(self.game) as conn:
                        self.assertEqual((4, 80, 40, 10), tuple(conn.execute('SELECT user_stamina,hp,mp,stone FROM user_xiuxian').fetchone()))
                        self.assertEqual(98, conn.execute('SELECT goods_num FROM back').fetchone()[0])
                        self.assertEqual(0, conn.execute('SELECT count(*) FROM map_combat_settlement_operations').fetchone()[0])
                        self.assertIsNone(conn.execute("SELECT 1 FROM map_combat_start_operations WHERE operation_id='map-combat-start:resume:u'").fetchone())
                finally:
                    with db_backend.transaction(self.game) as conn:
                        conn.execute('DROP TRIGGER reject_resume')
        self.assertIn('战利品', self._resume_command('resume'))
        self.assertIn('已经处理', self._resume_command('resume'))
        with db_backend.connection(self.game) as conn:
            self.assertEqual((4, 50, 20, 17), tuple(conn.execute('SELECT user_stamina,hp,mp,stone FROM user_xiuxian').fetchone()))
            self.assertEqual(99, conn.execute('SELECT goods_num FROM back').fetchone()[0])
            self.assertEqual(1, conn.execute('SELECT count(*) FROM map_combat_settlement_operations').fetchone()[0])

    def test_old_rejections_and_resume_messages_cannot_claim_another_task(self):
        self.full_bag_plan()
        cooldown = '2026-07-14 10:00:30'
        for message, options in (
            ('limit_reached', {'limit': 2}),
            ('cooldown', {}),
            ('already_running', {'started_at': '2026-07-14 10:01:00'}),
        ):
            op = f'map-combat-start:{message}:u'
            task = self.task(op, started_at=options.get('started_at', '2026-07-14 10:00:00'),
                             cooldown_until='2026-07-14 10:01:30')
            old = self.start(op, stamina=4, cost=4, cooldown=cooldown, task=task, limit=options.get('limit', 7))
            self.assertEqual(message, old.status)
        self.assertIn('背包物品已达上限', self._resume_command('first-retry'))
        with db_backend.transaction(self.game) as conn:
            conn.execute('UPDATE back SET goods_num=98,bind_num=98')
        self.assertIn('战利品', self._resume_command('second-retry'))

        daily = dict(self.daily, combat_count=3, resource_total_count=6)
        op = 'map-combat-start:new:u'
        running = self.start(op, stamina=4, cost=4, daily=daily, cooldown=cooldown,
                             task=self.task(op, daily=daily, started_at='2026-07-14 10:02:00',
                                            cooldown_until='2026-07-14 10:02:30'))
        self.assertEqual('applied', running.status)
        plan = dict(running.task, status='planned', stone=9, items=[], rewards=['灵石x9'],
                    title='战而胜之', won=True, final_vitals={'u': {'hp': 10, 'mp': 9, 'expected_hp': 50, 'expected_mp': 20}})
        saved = self.service.save_plan('u', op, plan)
        self.assertEqual('applied', saved.status)
        for old in ('first-retry', 'second-retry', 'cooldown', 'limit_reached', 'already_running'):
            with self.subTest(message=old):
                self.assertIn('已经处理', self._resume_command(old))
                self.assertEqual(saved.snapshot, self.state()[2])
                with db_backend.connection(self.game) as conn:
                    self.assertEqual((0, 50, 20, 17), tuple(conn.execute('SELECT user_stamina,hp,mp,stone FROM user_xiuxian').fetchone()))
                    self.assertEqual(1, conn.execute('SELECT count(*) FROM map_combat_settlement_operations').fetchone()[0])
        self.assertIn('战利品', self._resume_command('new'))
        self.assertEqual('', self.state()[2])
        with db_backend.connection(self.game) as conn:
            self.assertEqual((0, 10, 9, 26), tuple(conn.execute('SELECT user_stamina,hp,mp,stone FROM user_xiuxian').fetchone()))

    def test_late_computation_cannot_retain_abandoned_report(self):
        with DatabaseUnitOfWork(self.game, immediate=True) as uow:
            apply_platform_schema(uow)
            apply_combat_settlement_operations(uow)
        app = MapApplication(self.game, self.player)
        running = self.start('abandon')
        args = dict(operation_id='map-combat-compute:abandon', user_id='u', snapshot=running.snapshot)
        self.assertIsNone(app.combat_reserve(**args))
        abandoned = app.combat_forfeit(
            operation_id='map-combat-forfeit:abandon', user_id='u', snapshot=running.snapshot,
            confirmation=combat_confirmation('u', running.snapshot),
        )
        self.assertTrue(abandoned.ok)
        plan = dict(running.task, status='planned', won=False)
        app.combat_freeze(**args, plan=plan, report_nodes=['不应留存'], report_policy=(100, 5, 1))
        with DatabaseUnitOfWork(self.game, read_only=True) as uow:
            record = app.ledger.get(uow, args['operation_id'], 'map.combat_compute')
        self.assertEqual(plan, record.outcome().data)
        self.assertEqual('', self.state()[2])

    def test_temporary_report_obeys_switch_node_cap_and_expiry(self):
        with DatabaseUnitOfWork(self.game, immediate=True) as uow:
            apply_platform_schema(uow)
        app = MapApplication(self.game, self.player)
        for task_id, policy, at_retry, expected in (
            ('off', None, (101, 10, 2), []),
            ('disabled_during_retry', (100, 1, 1), None, []),
            ('expired', (100, 1, 1), (3700, 10, 2), []),
            ('shortened', (100, 1, 2), (3700, 10, 1), []),
            ('valid', (100, 1, 1), (3699, 10, 2), ['首条']),
        ):
            with self.subTest(task_id=task_id):
                op = f'map-combat-compute:{task_id}'
                snapshot = json.dumps(self.task(task_id))
                args = dict(operation_id=op, user_id='u', snapshot=snapshot)
                self.assertIsNone(app.combat_reserve(**args))
                plan = self.task(task_id, status='planned', won=False)
                app.combat_freeze(**args, plan=plan, report_nodes=['首条', '次条'], report_policy=policy)
                with DatabaseUnitOfWork(self.game, read_only=True) as uow:
                    frozen = app.ledger.get(uow, op, 'map.combat_compute').outcome().data
                if policy is None:
                    self.assertEqual(plan, frozen)
                else:
                    self.assertEqual(['首条'], frozen['_pending_report']['nodes'])
                    self.assertEqual(100 + policy[2] * 3600, frozen['_pending_report']['expires_at'])
                self.assertEqual(plan, app.combat_reserve(**args))
                take = dict(operation_id=op, task_id=task_id, user_id='u', report_policy=at_retry)
                self.assertEqual([], app.take_combat_report(**take, pending=True))
                self.assertEqual(expected, app.take_combat_report(**take))
                with DatabaseUnitOfWork(self.game, read_only=True) as uow:
                    self.assertEqual(plan, app.ledger.get(uow, op, 'map.combat_compute').outcome().data)

    def test_disabled_reports_clear_pending_nodes_even_if_bag_remains_full(self):
        from nonebot_plugin_xiuxian_2.adapters.nonebot import battle_report_delivery

        request = self.full_bag_plan()
        app = MapApplication(self.game, self.player)
        raw = self.service.replay_start('recover', 'u').snapshot
        args = dict(operation_id='map-combat-compute:recover', user_id='u', snapshot=raw)
        self.assertIsNone(app.combat_reserve(**args))
        plan = json.loads(request['snapshot'])
        app.combat_freeze(**args, plan=plan, report_nodes=['待清理'], report_policy=(100, 3, 2))
        with DatabaseUnitOfWork(self.game, read_only=True) as uow:
            record = app.ledger.get(uow, args['operation_id'], 'map.combat_compute')
            self.assertIn('_pending_report', record.outcome().data)
        with patch.object(battle_report_delivery, '_report_application', None):
            self.assertIn('背包物品已达上限', self._resume_command('retry-disabled'))
        with DatabaseUnitOfWork(self.game, read_only=True) as uow:
            record = app.ledger.get(uow, args['operation_id'], 'map.combat_compute')
            self.assertEqual(plan, record.outcome().data)
        self.assertEqual(request['snapshot'], self.state()[2])

    def test_unknown_plan_exception_reports_reference_without_claiming_a_rollback(self):
        from nonebot_plugin_xiuxian_2.features.map.presentation import map_commands as commands

        with DatabaseUnitOfWork(self.game, immediate=True) as uow:
            apply_platform_schema(uow)
        running = self.start('fault')
        app = MapApplication(self.game, self.player)
        args = dict(operation_id='map-combat-compute:fault', user_id='u', snapshot=running.snapshot)
        self.assertIsNone(app.combat_reserve(**args))
        app.combat_freeze(**args, plan=dict(running.task, status='planned'))
        bot = SimpleNamespace(self_id='bot')
        send = AsyncMock()
        with (
            patch.object(commands, 'assign_bot', AsyncMock(return_value=(bot, None))),
            patch.object(commands, 'check_user', return_value=(True, {'user_id': 'u'}, '')),
            patch.object(commands, 'map_application', app),
            patch.object(app, 'combat_save_plan', side_effect=RuntimeError('private database details')),
            patch.object(commands, 'handle_send', send),
            self.assertRaisesRegex(RuntimeError, 'private database details'),
        ):
            handler = inspect.unwrap(commands.node_combat_cmd.handlers[0].call)
            asyncio.run(handler(bot, SimpleNamespace(message_id='retry'), SimpleNamespace(extract_plain_text=lambda: '')))
        send.assert_awaited_once()
        reply = send.await_args.args[2]
        self.assertRegex(reply, r'定位号：[0-9a-f]{12}')
        self.assertNotIn('private database details', reply)
        self.assertNotIn('未能保存', reply)
        self.assertNotIn('已撤销', reply)
        self.assertEqual(running.snapshot, self.state()[2])

    def test_command_recovers_frozen_report_after_plan_failure_then_full_bag(self):
        from nonebot_plugin_xiuxian_2.adapters.nonebot import battle_report_delivery, player_checks
        from nonebot_plugin_xiuxian_2.features.battle_report.application import BattleReportApplication
        from nonebot_plugin_xiuxian_2.features.battle_report.migrations import MIGRATIONS
        from nonebot_plugin_xiuxian_2.features.map.migrations import apply_map_combat_plan
        from nonebot_plugin_xiuxian_2.features.map.presentation import map_commands as commands

        with DatabaseUnitOfWork(self.game, immediate=True) as uow:
            apply_platform_schema(uow)
            apply_combat_settlement_operations(uow)
            uow.execute('ALTER TABLE user_xiuxian ADD COLUMN hp INTEGER DEFAULT 80')
            uow.execute('ALTER TABLE user_xiuxian ADD COLUMN mp INTEGER DEFAULT 40')
            uow.execute("INSERT INTO back VALUES('u',1,'回春丹','丹药',99,'','',99)")
        with DatabaseUnitOfWork(self.player, immediate=True) as uow:
            apply_map_combat_plan(uow)
            for migration in MIGRATIONS:
                migration.apply(uow)
        running = self.start('report')
        with db_backend.transaction(self.player) as conn:
            conn.execute('CREATE TRIGGER fail_plan BEFORE INSERT ON map_combat_plan_operations BEGIN SELECT RAISE(IGNORE); END')
        actor = {'user_id': 'u', 'hp': 80, 'mp': 40}
        bot = SimpleNamespace(self_id='bot')
        nodes = [{'type': 'node', 'data': {'name': '测试', 'uin': 'u', 'content': '原始战斗节点'}}]
        battle = AsyncMock(return_value=(nodes, '群友赢了', {'群友': {'剩余气血': 50}}, [
            {'me': {'user_id': 'u', 'hp': 50, 'mp': 20}},
        ]))
        rewards = (['回春丹x1'], 7, [{'id': 1, 'name': '回春丹', 'type': '丹药', 'amount': 1}])
        reports = BattleReportApplication(self.player)
        order = []

        def invoke():
            handler = inspect.unwrap(commands.node_combat_cmd.handlers[0].call)
            app = MapApplication(self.game, self.player, combat_runner=battle)
            with patch.object(commands, 'map_application', app):
                asyncio.run(handler(bot, SimpleNamespace(message_id='retry'), SimpleNamespace(extract_plain_text=lambda: '')))

        def computation():
            with db_backend.connection(self.game) as conn:
                row = conn.execute("SELECT request_hash,result_json FROM operation_ledger WHERE action='map.combat_compute'").fetchone()
            return row[0], json.loads(row[1])

        def store(**kwargs):
            order.append(('store', self.state()[2], kwargs['owner_user_id']))
            return real_store(**kwargs)

        real_store = reports.store
        with (
            patch.object(commands, 'assign_bot', AsyncMock(return_value=(bot, None))),
            patch.object(commands, 'check_user', return_value=(True, actor, '')),
            patch.object(player_checks, 'get_user_profile', return_value=actor),
            patch.object(commands, 'XiuConfig', return_value=SimpleNamespace(max_goods_num=99)),
            patch.object(commands.map_reward_resolver, 'roll_rewards', return_value=rewards) as roll,
            patch.object(commands.map_reward_resolver, 'roll_skill_equip_drop', return_value=('', None)),
            patch.object(commands.map_reward_resolver, 'roll_dongfu_material', return_value=([], 0, [])),
            patch.object(commands, 'combat_settlement_application', CombatSettlementApplication(self.game, self.player)),
            patch.object(battle_report_delivery, '_report_application', reports),
            patch.object(reports, 'store', side_effect=store),
            patch.object(commands, 'handle_send', AsyncMock(side_effect=lambda *a, **kw: order.append(('summary', a[2])))),
            patch.object(commands, 'send_msg_handler', AsyncMock(side_effect=lambda *a, **kw: order.append(('detail', a[2], kw)))),
        ):
            invoke()
            self.assertEqual(running.snapshot, self.state()[2])
            digest, frozen = computation()
            self.assertEqual(request_hash({'user_id': 'u', 'snapshot': running.snapshot}), digest)
            self.assertEqual(nodes, frozen['data']['_pending_report']['nodes'])
            app = MapApplication(self.game, self.player)
            self.assertEqual([], app.take_combat_report(operation_id='map-combat-compute:report', user_id='other', task_id='report'))
            with db_backend.transaction(self.player) as conn:
                conn.execute('DROP TRIGGER fail_plan')
            invoke()
            self.assertEqual(['summary', 'summary'], [row[0] for row in order])
            self.assertIn('背包物品已达上限', order[-1][1])
            self.assertEqual([], reports.list_reports('u').data['reports'])
            self.assertEqual((digest, frozen), computation())
            del frozen['data']['_pending_report']
            self.assertEqual(frozen['data'], json.loads(self.state()[2]))
            with db_backend.transaction(self.game) as conn:
                conn.execute('UPDATE back SET goods_num=98,bind_num=98')
            invoke()
            self.assertEqual(('store', '', 'u'), order[2])
            self.assertEqual('summary', order[3][0])
            self.assertIn('战利品', order[3][1])
            report, = reports.list_reports('u').data['reports']
            self.assertIn(f"战报 回放 {report['report_id']}", order[3][1])
            self.assertEqual(('detail', nodes, {'max_messages': 2}), order[4])
            self.assertEqual((digest, frozen), computation())
            self.assertEqual('原始战斗节点', reports.read('u', report['report_id']).data['nodes'][0]['content'])
            invoke()
            self.assertEqual(6, len(order))
            self.assertIn('已经处理', order[-1][1])
            battle.assert_awaited_once()
            roll.assert_called_once()
        with db_backend.connection(self.game) as conn:
            self.assertEqual((4, 50, 20, 17), tuple(conn.execute('SELECT user_stamina,hp,mp,stone FROM user_xiuxian').fetchone()))
            self.assertEqual(99, conn.execute('SELECT goods_num FROM back').fetchone()[0])


if __name__ == "__main__":
    unittest.main()
