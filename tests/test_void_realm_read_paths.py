import json
import os
import sqlite3
import unittest
from copy import deepcopy
from pathlib import Path
from unittest.mock import patch

from PIL import ImageFont

import tests.test_void_realm_commands as fixtures
from nonebot_plugin_xiuxian_2.features.void_realm.names import DisplayNames
from nonebot_plugin_xiuxian_2.features.void_realm.battle import new_battle
from nonebot_plugin_xiuxian_2.features.void_realm.content import CONTENT_VERSION, RULES_VERSION
from nonebot_plugin_xiuxian_2.features.void_realm.pvp import build_actor
from nonebot_plugin_xiuxian_2.features.void_realm.randomness import RandomStreams
from nonebot_plugin_xiuxian_2.features.void_realm.read_migration import MIGRATION, apply_read_indexes
from nonebot_plugin_xiuxian_2.features.void_realm.repository import owner_namespace_filter
from nonebot_plugin_xiuxian_2.features.void_realm.route_image import RouteImageRenderer
from nonebot_plugin_xiuxian_2.features.void_realm.route_map import project_route_map
from nonebot_plugin_xiuxian_2.features.void_realm.run import new_run
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.paths import get_paths
from nonebot_plugin_xiuxian_2.plugin import build_migrations, migrations_for_database


class ReadPathTests(unittest.TestCase):
    def setUp(self):
        self.f = fixtures.CommandTests()
        self.f.setUp()
        self.addCleanup(self.f.doCleanups)

    def test_additive_indexes_preserve_existing_rows_and_live_pvp_results(self):
        f = self.f
        owner = f.owner
        f.call("开始")
        f.call("PVP 保存")
        build = f.pvp.build(owner)[0]
        with sqlite3.connect(f.db) as conn:
            for i, (left, right, result) in enumerate(((owner, "other", "won"), ("other", owner, "loss"),
                                                     (owner, owner, "draw"), (owner, "other", ""),
                                                     ("qq:else:10001", "other", "won"))):
                battle = new_battle(str(i), build_actor(build, "0", "甲"), build_actor(build, "1", "乙"),
                                    RandomStreams("index-fixture"), mode="pvp").to_dict()
                state = {"owners": [left, right], "result": result, "builds": [build, build],
                         "content_version": CONTENT_VERSION, "rules_version": RULES_VERSION,
                         "initial_battle": battle, "battle": battle, "end_reason": "battle" if result else ""}
                conn.execute("INSERT INTO void_realm_matches VALUES(?,?,?,?)", (str(i), 1, json.dumps(state), i))
            for i, (inviter, target, expiry, phase) in enumerate(((owner, "other", 1000, "invited"),
                    ("other", owner, 1001, "accepted"), (owner, owner, 1002, "invited"),
                    (owner, "other", 999, "invited"), (owner, "other", 2000, "declined"))):
                conn.execute("INSERT INTO void_realm_invites VALUES(?,?,?,?,?,?)", (str(i), inviter, target, 1, expiry, json.dumps({"phase": phase})))
            rows_before = {table: conn.execute(f"SELECT * FROM {table} ORDER BY rowid").fetchall()
                           for table in ("void_realm_matches", "void_realm_invites")}
        before = (f.pvp.records(owner), f.pvp.leaderboard("onebot:bot:"), f.pvp.invitations(owner))
        with DatabaseUnitOfWork(f.db) as uow:
            apply_read_indexes(uow)
            apply_read_indexes(uow)
            uow.commit()
        self.assertEqual((f.pvp.records(owner), f.pvp.leaderboard("onebot:bot:"), f.pvp.invitations(owner)), before)
        self.assertEqual([row["id"] for row in before[0]], ["2", "1", "0"])
        self.assertEqual([row["id"] for row in before[2]], ["2", "1", "0"])
        self.assertEqual(before[1], [{"owner": owner, "wins": 2, "draws": 2, "games": 4, "rank": 1}])
        with sqlite3.connect(f.db) as conn:
            for table, expected in rows_before.items():
                self.assertEqual(conn.execute(f"SELECT * FROM {table} ORDER BY rowid").fetchall(), expected)
            conn.execute("UPDATE void_realm_matches SET state_json=json_set(state_json,'$.result','draw') WHERE match_id='0'")
        self.assertEqual(f.pvp.leaderboard("onebot:bot:")[0]["wins"], 1)
        self.assertIn(MIGRATION, migrations_for_database(build_migrations(), "game_db"))
        for database in ("player_db", "trade_db", "impart_db", "message_db"):
            self.assertNotIn(MIGRATION, migrations_for_database(build_migrations(), database))

    def test_prefix_ranges_are_literal_for_unicode_wildcards_and_prefix_neighbors(self):
        with sqlite3.connect(self.f.db) as conn:
            conn.execute("CREATE TABLE names(owner TEXT PRIMARY KEY)")
            values = ("", "a", "a%", "a%:x", "ab:x", "a_:x", "a_:y", "a[1]:x", "中文:x", "中文:y", "中:x", "\U0010ffff", "\U0010ffffx")
            conn.executemany("INSERT INTO names VALUES(?)", ((v,) for v in values))
            for prefix in ("", "a%", "a_:", "a[1]:", "中文:", "\U0010ffff"):
                where, args = owner_namespace_filter("owner", prefix)
                self.assertEqual([r[0] for r in conn.execute("SELECT owner FROM names WHERE " + where + " ORDER BY owner", args)],
                                 sorted(value for value in values if value.startswith(prefix)))

    def test_invitation_ties_keep_legacy_row_order_and_bounded_union_deduplicates(self):
        owner = self.f.owner
        with sqlite3.connect(self.f.db) as conn:
            for number in range(45):
                conn.execute("INSERT INTO void_realm_invites VALUES(?,?,?,?,?,?)", (
                    str(number), owner if number % 2 else "other", owner, 1, 1000,
                    json.dumps({"phase": "invited"})))
            expected = [row[0] for row in conn.execute("SELECT invite_id FROM void_realm_invites WHERE (inviter=? OR target=?) AND expires_at>=? AND json_extract(state_json,'$.phase') IN ('invited','accepted') ORDER BY expires_at DESC LIMIT 20", (owner, owner, 1000))]
        with DatabaseUnitOfWork(self.f.db) as uow:
            apply_read_indexes(uow)
            uow.commit()
        self.assertEqual([row["id"] for row in self.f.pvp.invitations(owner)], expected)

    def test_pending_only_visits_active_matches_and_keeps_order_limit_and_versions(self):
        with sqlite3.connect(self.f.db) as conn:
            conn.executemany("INSERT INTO void_realm_matches VALUES(?,?,?,?)", (
                (f"history-{i}", 1, json.dumps({"owners": [f"old-{i}", "other"], "result": "won"}), i)
                for i in range(500)))
            for match_id, updated, version in (("b", 10, 2), ("a", 10, 3), ("c", 20, 4)):
                owners = [f"left-{match_id}", f"right-{match_id}"]
                conn.execute("INSERT INTO void_realm_matches VALUES(?,?,?,?)", (match_id, version, json.dumps({"owners": owners}), updated))
                conn.executemany("INSERT INTO void_realm_pvp_active VALUES(?,?)", ((owner, match_id) for owner in owners))
        query_all = DatabaseUnitOfWork.query_all
        work = []
        def measured_query(uow, sql, params=()):
            if "void_realm_pvp_active" not in sql:
                return query_all(uow, sql, params)
            steps = []
            uow.connection.set_progress_handler(lambda: steps.append(1) or 0, 100)
            try:
                return query_all(uow, sql, params)
            finally:
                uow.connection.set_progress_handler(None, 0)
                work.append(len(steps) * 100)
        with patch.object(DatabaseUnitOfWork, "query_all", measured_query):
            self.assertEqual(self.f.pvp.pending(), [
                {"id": "a", "version": 3, "owner": "left-a"},
                {"id": "b", "version": 2, "owner": "left-b"},
                {"id": "c", "version": 4, "owner": "left-c"}])
            self.assertEqual([row["id"] for row in self.f.pvp.pending(0)], ["a"])
            with sqlite3.connect(self.f.db) as conn:
                conn.execute("DELETE FROM void_realm_pvp_active")
            self.assertEqual(self.f.pvp.pending(), [])
        self.assertEqual(len(work), 3)
        self.assertLess(max(work), 1000)

    def test_pve_score_partition_keeps_best_score_ties_dimensions_and_namespace(self):
        dimensions = dict(content_version="vr_1", rules_version="vr_1", map_profile="map", difficulty="normal", identity="identity", risk_stages=0)
        with sqlite3.connect(self.f.db) as conn:
            for i, (owner, score, overrides) in enumerate((("onebot:bot:a", 100, {}), ("onebot:bot:a", 200, {}),
                    ("onebot:bot:b", 200, {}), ("onebot:bot:c", 150, {}), ("onebot:bot:c", None, {}),
                    ("onebot:bot:a", 999, {"difficulty": "hard"}), ("onebot:other:a", 999, {}))):
                state = {"phase": "terminal", "summary": {**dimensions, **overrides, "score": score}}
                conn.execute("INSERT INTO void_realm_runs VALUES(?,?,?,?,?,?)", (str(i), owner, 1, json.dumps(state), i, i))
        before = self.f.repo.leaderboard(dimensions, namespace="onebot:bot:")
        self.assertEqual(before, [{"owner": "onebot:bot:a", "score": 200, "rank": 1},
                                  {"owner": "onebot:bot:b", "score": 200, "rank": 1},
                                  {"owner": "onebot:bot:c", "score": 150, "rank": 3}])
        with DatabaseUnitOfWork(self.f.db) as uow:
            apply_read_indexes(uow)
            uow.commit()
        self.assertEqual(self.f.repo.leaderboard(dimensions, namespace="onebot:bot:"), before)
        self.assertEqual(self.f.repo.leaderboard(dimensions, limit=1, namespace="onebot:bot:"), before[:1])

    def test_bulk_names_preserve_first_row_fallback_truncation_and_page_clamping(self):
        f = self.f
        with sqlite3.connect(f.db) as conn:
            conn.execute("CREATE TABLE user_xiuxian(user_id TEXT,user_name TEXT)")
            conn.executemany("INSERT INTO user_xiuxian VALUES(?,?)", (("1", "first"), ("1", "later"), ("2", ""), ("3", "x" * 90)))
        names = DisplayNames(f.db)
        owners = ["onebot:bot:" + str(i) for i in (1, 2, 3, 4, 1)]
        self.assertEqual(names.many(owners), {owner: names(owner) for owner in owners})
        f.commands.names = names
        f.call("开始")
        f.call("PVP 保存")
        with sqlite3.connect(f.db) as conn:
            build = conn.execute("SELECT build_json FROM void_realm_builds WHERE owner=?", (f.owner,)).fetchone()[0]
            conn.executemany("INSERT INTO void_realm_builds VALUES(?,?,?)", (("onebot:bot:" + str(i), 1, build) for i in range(1, 10)))
        with patch.object(f.pvp, "build", wraps=f.pvp.build) as build_read, patch.object(names, "many", wraps=names.many) as name_read:
            screen = f.call("PVP 道友 999")
            self.assertIn("第3/3页", screen.lines[0])
            self.assertEqual(build_read.call_count, 1)
            self.assertEqual(name_read.call_count, 1)
            self.assertEqual(len(name_read.call_args.args[0]), 1)
        with sqlite3.connect(f.db) as conn:
            conn.execute("DROP TABLE user_xiuxian")
        self.assertEqual(names.many(owners), {owner: names(owner) for owner in owners})

    def test_dispatch_reuses_receipt_but_transaction_still_checks_fresh_state(self):
        f = self.f
        f.call("开始")
        with patch.object(f.repo, "receipt", wraps=f.repo.receipt) as receipt:
            f.call("选线 A", operation="route")
            self.assertEqual(receipt.call_count, 1)
        with patch.object(f.repo, "receipt", wraps=f.repo.receipt) as receipt:
            f.call("选线 A", operation="route")
            self.assertEqual(receipt.call_count, 1)
        f.assert_rejection("operation_conflict", "选线 B", operation="route")
        f.call("PVP 保存", operation="build")
        with patch.object(f.repo, "receipt", wraps=f.repo.receipt) as receipt:
            f.call("PVP 保存", operation="build")
            self.assertEqual(receipt.call_count, 1)
        f.assert_rejection("operation_conflict", "PVP 策略 防守", operation="build")
        other = "onebot:bot:concurrent"
        f.call("开始", owner=other)
        original = f.repo.operate
        def concurrent_commit(owner, operation, request, now, callback, verify=None):
            original(owner, operation, request, now, callback, verify)
            return original(owner, operation, request, now, callback, verify)
        with patch.object(f.repo, "operate", side_effect=concurrent_commit):
            screen = f.call("选线 A", owner=other, operation="concurrent")
        self.assertIn("未重复执行", screen.lines[0])
        self.assertEqual(f.repo.active(other)[1], 2)

    def test_font_reuse_keeps_encoded_pixels_and_reloads_replaced_font(self):
        font = Path(os.environ.get("VOID_ROUTE_TEST_FONT", get_paths().data / "font/SarasaMonoSC-Bold.ttf"))
        if not font.is_file():
            self.skipTest("trusted data font is not installed in this fixture")
        run, _ = new_run("font-test", "owner", "seed")
        view = project_route_map(run)
        renderer = RouteImageRenderer()
        with patch.object(ImageFont, "truetype", wraps=ImageFont.truetype) as loaded:
            first = renderer.render(view, font, "jpeg")
            cold_loads = loaded.call_count
            second = renderer.render(deepcopy(view), font, "jpeg")
            self.assertEqual(first, second)
            self.assertEqual(loaded.call_count, cold_loads)
            self.assertLessEqual(cold_loads, 18)
        fresh = RouteImageRenderer(max_entries=0)
        self.assertEqual(fresh.render(view, font, "webp"), renderer.render(view, font, "webp"))
        self.assertLessEqual(len(renderer._fonts), 18)
        old_stat = Path.stat
        def changed_stat(path, *args, **kwargs):
            value = old_stat(path, *args, **kwargs)
            if path == font:
                from types import SimpleNamespace
                return SimpleNamespace(st_dev=value.st_dev, st_ino=value.st_ino + 1, st_size=value.st_size,
                                       st_mtime_ns=value.st_mtime_ns, st_ctime_ns=value.st_ctime_ns)
            return value
        with patch.object(Path, "stat", changed_stat), patch.object(ImageFont, "truetype", wraps=ImageFont.truetype) as loaded:
            self.assertEqual(renderer.render(view, font, "jpeg"), first)
            self.assertGreater(loaded.call_count, 0)


if __name__ == "__main__":
    unittest.main()
