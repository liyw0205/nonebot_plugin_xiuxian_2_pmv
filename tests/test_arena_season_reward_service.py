from __future__ import annotations

import asyncio
import tempfile
import unittest
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

import nonebot

nonebot.init(command_start={"", "/"})

from nonebot_plugin_xiuxian_2.features.arena.season_reward_application import (
    ArenaSeasonRewardApplication,
)
from nonebot_plugin_xiuxian_2.features.arena.migrations import (
    apply_arena_season_reward,
)
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from tests.test_db_backend import db_backend
from nonebot_plugin_xiuxian_2.features.arena.season_reward_repository import ArenaSeasonRewardRepository
from nonebot_plugin_xiuxian_2.features.arena.season_reward_application import ArenaSeasonRewardResetError


class ArenaSeasonRewardServiceTests(unittest.TestCase):
    def test_arena_scheduler_uses_feature_season_reward_application(self):
        from nonebot_plugin_xiuxian_2.features.arena.presentation import arena_commands as xiuxian_arena

        source = Path(xiuxian_arena.__file__).read_text(encoding="utf-8")
        start = source.index("async def reset_arena_daily_challenges")
        handler = source[start:source.index("async def reduce_arena_rank", start)]
        self.assertIn("arena_season_reward_application.reset_daily()", handler)
        self.assertNotIn("_arena_season_reward_service().claim(", handler)
        self.assertNotIn("ArenaSeasonRewardService", source)
        self.assertNotIn("_player_data_manager().get_all_field_data", handler)
        self.assertNotIn("arena_limit.get_user_arena_info", handler)

    reset = {"daily_challenges_used": 3, "daily_extra_challenges": 1, "daily_challenge_buys": 1, "last_reset_date": "old", "last_buy_date": "old"}

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        root = Path(self.temp.name)
        self.game, self.player = root / "game.db", root / "player.db"
        with db_backend.transaction(self.game) as conn:
            conn.execute("CREATE TABLE user_xiuxian (user_id TEXT PRIMARY KEY)")
            conn.execute("INSERT INTO user_xiuxian VALUES (%s)", ("user",))
            conn.execute("CREATE TABLE back (user_id TEXT,goods_id INTEGER,goods_name TEXT,goods_type TEXT,goods_num INTEGER,create_time TEXT,update_time TEXT,bind_num INTEGER,UNIQUE(user_id,goods_id))")
        with db_backend.transaction(self.player) as conn:
            conn.execute("CREATE TABLE arena (user_id TEXT PRIMARY KEY,score INTEGER,rank TEXT,honor_points INTEGER,total_honor_earned INTEGER,daily_challenges_used INTEGER,daily_extra_challenges INTEGER,daily_challenge_buys INTEGER,last_reset_date TEXT,last_buy_date TEXT)")
            conn.execute("INSERT INTO arena VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)", ("user", 2000, "黄金", 10, 20, 3, 1, 1, "old", "old"))
        with DatabaseUnitOfWork(self.game) as uow:
            apply_arena_season_reward(uow)
        self.service = ArenaSeasonRewardApplication(self.game, self.player)

    def tearDown(self):
        self.temp.cleanup()

    def claim(self, operation="reward", **overrides):
        values = dict(score=2000, rank="黄金", position=1, honor=10, total=20, reset=self.reset)
        values.update(overrides)
        return self.service.claim(operation, "user", "2026-07-13", values["score"], values["rank"], values["position"], values["honor"], values["total"], 300, 500, [{"id": 1, "name": "item", "type": "type", "amount": 2}], 99, expected_reset=values["reset"])

    def state(self):
        with db_backend.connection(self.player) as conn:
            arena = conn.execute("SELECT honor_points,total_honor_earned,daily_challenges_used,daily_extra_challenges,daily_challenge_buys,last_reset_date,last_buy_date FROM arena WHERE user_id=%s", ("user",)).fetchone()
        with db_backend.connection(self.game) as conn:
            item = conn.execute("SELECT goods_num,bind_num FROM back WHERE user_id=%s AND goods_id=%s", ("user", 1)).fetchone()
        return tuple(arena), tuple(item) if item else None

    def test_claim_grants_reward_marks_claimed_and_resets_together(self):
        result = self.claim()
        self.assertEqual((result.status, result.honor, result.honor_points, result.total_honor_earned), ("applied", 800, 810, 820))
        self.assertEqual(self.state(), ((810, 820, 0, 0, 0, "2026-07-13", "2026-07-13"), (2, 2)))

    def test_claim_uses_validated_exact_index_and_replay_remains_idempotent(self):
        from nonebot_plugin_xiuxian_2.features.arena.migrations import apply_arena_exact_rank_indexes

        with DatabaseUnitOfWork(self.player) as db:
            db.executemany("INSERT INTO arena(user_id,score) VALUES(?,?)", (
                ("huge", b"10000000000000000000000000000000000000000001"),
                ("tie", 2000), ("lower", 1999), ("invalid", "Infinity"), ("null", None),
            ))
            apply_arena_exact_rank_indexes(db)
        original = DatabaseUnitOfWork.query_one
        plans = []

        def observed(uow, sql, params=()):
            if "COUNT(*)+1 AS position FROM player_data.arena" in sql:
                plans.extend(dict(row) for row in uow.execute("EXPLAIN QUERY PLAN " + sql, params))
            return original(uow, sql, params)

        with patch.object(DatabaseUnitOfWork, "query_one", observed):
            result = self.claim(position=2)
            self.assertEqual("applied", result.status)
            self.assertEqual("duplicate", self.claim(position=2).status)
        self.assertIn("SEARCH", str(plans))
        self.assertIn("arena_score_exact_rank_v1", str(plans))
        self.assertEqual(self.state()[0][:2], (810, 820))

    def test_claim_live_index_rejects_new_higher_player_then_accepts_current_position(self):
        from nonebot_plugin_xiuxian_2.features.arena.migrations import apply_arena_exact_rank_indexes

        with DatabaseUnitOfWork(self.player) as db:
            apply_arena_exact_rank_indexes(db)
        # Warm only schema evidence, then change live data between operations.
        self.assertEqual(1, self.service.repository.daily_candidates()[0]["position"])
        with DatabaseUnitOfWork(self.player) as db:
            db.execute("INSERT INTO arena(user_id,score) VALUES('higher',2001)")
        before = self.snapshot()
        self.assertEqual("state_changed", self.claim("changed-position", position=1).status)
        self.assertEqual(before, self.snapshot())
        self.assertEqual("applied", self.claim("changed-position", position=2).status)

    def test_claim_missing_or_impostor_rank_index_uses_legacy_numeric_guard(self):
        from nonebot_plugin_xiuxian_2.features.arena.migrations import apply_arena_exact_rank_indexes

        with DatabaseUnitOfWork(self.player) as db:
            db.execute("INSERT INTO arena(user_id,score) VALUES('higher',2001)")
            apply_arena_exact_rank_indexes(db)
            db.execute("DROP INDEX arena_score_exact_rank_v1")
            db.execute("CREATE INDEX arena_score_exact_rank_v1 ON arena(user_id)")
        original = DatabaseUnitOfWork.query_one
        rank_sql = []

        def observed(uow, sql, params=()):
            if "COUNT(*)+1 AS position FROM player_data.arena" in sql:
                rank_sql.append(sql)
            return original(uow, sql, params)

        with patch.object(DatabaseUnitOfWork, "query_one", observed):
            self.assertEqual("state_changed", self.claim(position=1).status)
            self.assertEqual("applied", self.claim(position=2).status)
        self.assertTrue(rank_sql)
        self.assertTrue(all("xiuxian_int_cmp(COALESCE(score,0),?)>0" in sql for sql in rank_sql))

    def test_daily_reset_uses_injected_clock_and_feature_candidates(self):
        class FixedClock:
            def now(self):
                return datetime(2026, 7, 13, 20, 0, tzinfo=timezone.utc)

        application = ArenaSeasonRewardApplication(self.game, self.player, clock=FixedClock())
        settled = application.reset_daily()

        self.assertEqual(settled, ({"user_id": "user", "total": 800, "base": 300, "bonus": 500, "status": "applied"},))
        self.assertEqual(self.state(), ((810, 820, 0, 0, 0, "2026-07-13", "2026-07-13"), None))

    def test_daily_reset_matches_legacy_text_counter_columns(self):
        with DatabaseUnitOfWork(self.player) as uow:
            uow.execute("DROP TABLE arena")
            uow.execute(
                "CREATE TABLE arena (user_id TEXT PRIMARY KEY,score NUMERIC,rank TEXT,"
                "honor_points NUMERIC,total_honor_earned NUMERIC,daily_challenges_used NUMERIC,"
                "daily_extra_challenges TEXT,daily_challenge_buys TEXT,last_reset_date TEXT,last_buy_date TEXT)"
            )
            uow.execute(
                "INSERT INTO arena VALUES('user',2000,'黄金',10,20,8,'0','0','2026-11-19','2026-11-23')"
            )

        class FixedClock:
            def now(self):
                return datetime(2026, 11, 24, 0, 1, tzinfo=timezone.utc)

        application = ArenaSeasonRewardApplication(self.game, self.player, clock=FixedClock())
        settled = application.reset_daily()

        self.assertEqual(
            settled,
            ({"user_id": "user", "total": 800, "base": 300, "bonus": 500, "status": "applied"},),
        )
        replayed = application.reset_daily()
        self.assertEqual(replayed[0]["status"], "duplicate")
        with DatabaseUnitOfWork(self.player, read_only=True) as uow:
            arena = uow.query_one(
                "SELECT honor_points,total_honor_earned,daily_challenges_used,daily_extra_challenges,"
                "daily_challenge_buys,last_reset_date,last_buy_date FROM arena WHERE user_id='user'"
            )
            self.assertEqual(
                arena,
                {
                    "honor_points": 810,
                    "total_honor_earned": 820,
                    "daily_challenges_used": 0,
                    "daily_extra_challenges": "0",
                    "daily_challenge_buys": "0",
                    "last_reset_date": "2026-11-24",
                    "last_buy_date": "2026-11-24",
                },
            )
        with DatabaseUnitOfWork(self.game, read_only=True) as uow:
            receipt = uow.query_one(
                "SELECT season_key,user_id,honor FROM arena_season_reward_operations"
            )
            self.assertEqual(
                receipt,
                {"season_key": "2026-11-24", "user_id": "user", "honor": 800},
            )

    def test_same_business_day_scheduler_replay_is_duplicate(self):
        class FixedClock:
            def now(self):
                return datetime(2026, 7, 13, 20, 0, tzinfo=timezone.utc)

        application = ArenaSeasonRewardApplication(self.game, self.player, clock=FixedClock())
        first = application.reset_daily()
        second = application.reset_daily()

        self.assertEqual(first[0]["status"], "applied")
        self.assertEqual(second[0]["status"], "duplicate")
        self.assertEqual(self.state(), ((810, 820, 0, 0, 0, "2026-07-13", "2026-07-13"), None))

    def test_duplicate_conflict_and_other_operation_cannot_double_claim(self):
        first, duplicate = self.claim("same"), self.claim("same")
        conflict = self.claim("same", score=1999)
        another = self.claim("other", honor=810, total=820, reset={**self.reset, "daily_challenges_used": 0})
        self.assertEqual((first.status, duplicate.status, conflict.status, another.status), ("applied", "duplicate", "state_changed", "already_claimed"))
        self.assertEqual(self.state()[1], (2, 2))

    def test_stale_snapshot_and_operation_failure_roll_back(self):
        self.assertEqual(self.claim("stale", honor=9).status, "state_changed")
        with db_backend.transaction(self.game) as conn:
            conn.execute("CREATE TRIGGER fail_reward BEFORE INSERT ON arena_season_reward_operations BEGIN SELECT RAISE(ABORT,'failed'); END")
        with self.assertRaises(db_backend.IntegrityError):
            self.claim("rollback")
        self.assertEqual(self.state(), ((10, 20, 3, 1, 1, "old", "old"), None))

    def test_honor_write_rejection_rolls_back_and_retries(self):
        with db_backend.transaction(self.player) as conn:
            conn.execute(
                "CREATE TRIGGER rewrite_reward_honor AFTER UPDATE OF honor_points ON arena "
                "BEGIN UPDATE arena SET total_honor_earned=total_honor_earned+1 WHERE user_id='user'; END"
            )
        before = self.snapshot()
        failed = self.claim("honor-retry")
        self.assertEqual((failed.status, failed.reason, failed.subject), (
            "state_changed", "arena_season_reward_honor_write_rejected", "user"
        ))
        self.assertEqual(before, self.snapshot())
        with db_backend.transaction(self.player) as conn:
            conn.execute("DROP TRIGGER rewrite_reward_honor")
        self.assertEqual("applied", self.claim("honor-retry").status)
        self.assertEqual("duplicate", self.claim("honor-retry").status)

    def test_daily_reset_write_rejection_rolls_back_and_retries(self):
        class FixedClock:
            def now(self):
                return datetime(2026, 7, 13, 20, 0, tzinfo=timezone.utc)

        application = ArenaSeasonRewardApplication(self.game, self.player, clock=FixedClock())
        with db_backend.transaction(self.player) as conn:
            conn.execute(
                "CREATE TRIGGER rewrite_reward_reset AFTER UPDATE OF daily_challenges_used ON arena "
                "BEGIN UPDATE arena SET daily_extra_challenges=7 WHERE user_id='user'; END"
            )
        before = self.snapshot()
        with self.assertRaisesRegex(ArenaSeasonRewardResetError, "arena_season_reward_reset_write_rejected: user"):
            application.reset_daily()
        self.assertEqual(before, self.snapshot())
        with db_backend.transaction(self.player) as conn:
            conn.execute("DROP TRIGGER rewrite_reward_reset")
        self.assertEqual(("user",), tuple(row["user_id"] for row in application.reset_daily()))
        self.assertEqual(self.state(), ((810, 820, 0, 0, 0, "2026-07-13", "2026-07-13"), None))

    def test_inventory_write_rejection_rolls_back_and_retries(self):
        with db_backend.transaction(self.game) as conn:
            conn.execute(
                "CREATE TRIGGER rewrite_reward_inventory AFTER INSERT ON back "
                "BEGIN UPDATE back SET goods_num=goods_num+1 WHERE user_id='user' AND goods_id=1; END"
            )
        before = self.snapshot()
        failed = self.claim("inventory-retry")
        self.assertEqual((failed.status, failed.reason, failed.subject), (
            "state_changed", "arena_season_reward_inventory_write_rejected", "user:1"
        ))
        self.assertEqual(before, self.snapshot())
        with db_backend.transaction(self.game) as conn:
            conn.execute("DROP TRIGGER rewrite_reward_inventory")
        self.assertEqual("applied", self.claim("inventory-retry").status)
        self.assertEqual("duplicate", self.claim("inventory-retry").status)

    def test_receipt_ignore_is_visible_to_scheduler_and_retries(self):
        with db_backend.transaction(self.game) as conn:
            conn.execute(
                "CREATE TRIGGER refuse_reward_receipt BEFORE INSERT ON arena_season_reward_operations "
                "BEGIN SELECT RAISE(IGNORE); END"
            )
        before = self.snapshot()
        failed = self.claim("receipt-retry")
        self.assertEqual((failed.status, failed.reason, failed.subject), (
            "state_changed", "arena_season_reward_receipt_write_rejected", "receipt"
        ))
        self.assertEqual(before, self.snapshot())
        from nonebot_plugin_xiuxian_2.features.arena.presentation import arena_commands as xiuxian_arena

        with patch.object(xiuxian_arena, "arena_season_reward_application", self.service):
            with self.assertRaisesRegex(ArenaSeasonRewardResetError, "arena_season_reward_receipt_write_rejected: receipt"):
                asyncio.run(xiuxian_arena.reset_arena_daily_challenges())
        with db_backend.transaction(self.game) as conn:
            conn.execute("DROP TRIGGER refuse_reward_receipt")
        self.assertEqual("applied", self.claim("receipt-retry").status)
        self.assertEqual("duplicate", self.claim("receipt-retry").status)

    def test_receipt_after_rewrite_is_rejected_without_partial_state(self):
        with db_backend.transaction(self.game) as conn:
            conn.execute(
                "CREATE TRIGGER rewrite_reward_receipt AFTER INSERT ON arena_season_reward_operations "
                "BEGIN UPDATE arena_season_reward_operations SET total_honor_earned=total_honor_earned+1 WHERE operation_id='receipt-rewrite'; END"
            )
        before = self.snapshot()
        failed = self.claim("receipt-rewrite")
        self.assertEqual((failed.status, failed.reason, failed.subject), (
            "state_changed", "arena_season_reward_receipt_write_rejected", "receipt"
        ))
        self.assertEqual(before, self.snapshot())

    def test_ignore_rejections_for_each_write_are_specific_and_atomic(self):
        cases = (
            (self.player, "CREATE TRIGGER ignore_reward_honor BEFORE UPDATE OF honor_points ON arena BEGIN SELECT RAISE(IGNORE); END", "DROP TRIGGER ignore_reward_honor", "arena_season_reward_honor_write_rejected"),
            (self.player, "CREATE TRIGGER ignore_reward_reset BEFORE UPDATE OF daily_challenges_used ON arena BEGIN SELECT RAISE(IGNORE); END", "DROP TRIGGER ignore_reward_reset", "arena_season_reward_reset_write_rejected"),
            (self.game, "CREATE TRIGGER ignore_reward_inventory BEFORE INSERT ON back BEGIN SELECT RAISE(IGNORE); END", "DROP TRIGGER ignore_reward_inventory", "arena_season_reward_inventory_write_rejected"),
            (self.game, "CREATE TRIGGER ignore_reward_receipt BEFORE INSERT ON arena_season_reward_operations BEGIN SELECT RAISE(IGNORE); END", "DROP TRIGGER ignore_reward_receipt", "arena_season_reward_receipt_write_rejected"),
        )
        for index, (database, create_trigger, drop_trigger, reason) in enumerate(cases):
            with self.subTest(reason=reason):
                with db_backend.transaction(database) as conn:
                    conn.execute(create_trigger)
                before = self.snapshot()
                result = self.claim(f"ignore-{index}")
                self.assertEqual((result.status, result.reason), ("state_changed", reason))
                self.assertEqual(before, self.snapshot())
                with db_backend.transaction(database) as conn:
                    conn.execute(drop_trigger)
                with db_backend.transaction(self.player) as conn:
                    conn.execute(
                        "UPDATE arena SET honor_points=10,total_honor_earned=20,daily_challenges_used=3,"
                        "daily_extra_challenges=1,daily_challenge_buys=1,last_reset_date='old',last_buy_date='old' WHERE user_id='user'"
                    )
                with db_backend.transaction(self.game) as conn:
                    conn.execute("DELETE FROM back WHERE user_id='user' AND goods_id=1")
                    conn.execute("DELETE FROM arena_season_reward_operations")

    def test_aborted_asset_write_preserves_original_sqlite_exception(self):
        with db_backend.transaction(self.player) as conn:
            conn.execute(
                "CREATE TRIGGER abort_reward_reset BEFORE UPDATE OF daily_challenges_used ON arena "
                "BEGIN SELECT RAISE(ABORT,'isolated arena reset abort'); END"
            )
        before = self.snapshot()
        with self.assertRaisesRegex(db_backend.IntegrityError, "isolated arena reset abort"):
            self.claim("abort-reset")
        self.assertEqual(before, self.snapshot())

    def legacy_text(self):
        with db_backend.transaction(self.player) as conn:
            conn.execute('DROP TABLE arena')
            conn.execute('CREATE TABLE arena(user_id TEXT PRIMARY KEY,score TEXT,rank TEXT,honor_points TEXT,total_honor_earned TEXT,daily_challenges_used INTEGER,daily_extra_challenges INTEGER,daily_challenge_buys INTEGER,last_reset_date TEXT,last_buy_date TEXT)')
            conn.execute("INSERT INTO arena VALUES('user','2e3','黄金','1e1','2e1',3,1,1,'old','old')")
            conn.execute("INSERT INTO arena VALUES('lower','900','黄金','0','0',0,0,0,'old','old')")

    def snapshot(self):
        result = []
        for path in (self.game, self.player):
            with sqlite3.connect(path) as conn:
                result.append(list(conn.iterdump()))
        return result

    def test_legacy_score_ranking_claim_and_replay_agree(self):
        self.legacy_text()
        candidates = ArenaSeasonRewardRepository(self.game, self.player).daily_candidates()
        self.assertEqual([('user', 1), ('lower', 2)], [(row['user_id'], row['position']) for row in candidates])
        self.assertEqual('applied', self.claim().status)
        before = self.snapshot()
        self.assertEqual('duplicate', self.claim().status)
        self.assertEqual(before, self.snapshot())

    def test_legacy_score_real_changes_and_full_rollback(self):
        self.legacy_text()
        with db_backend.transaction(self.player) as conn:
            conn.execute("UPDATE arena SET honor_points='11' WHERE user_id='user'")
        before = self.snapshot()
        self.assertEqual('state_changed', self.claim().status)
        self.assertEqual(before, self.snapshot())

        with db_backend.transaction(self.player) as conn:
            conn.execute("UPDATE arena SET honor_points='1e1' WHERE user_id='user'")
        with db_backend.transaction(self.game) as conn:
            conn.execute("CREATE TRIGGER refuse_legacy_reward BEFORE INSERT ON arena_season_reward_operations BEGIN SELECT RAISE(ABORT,'receipt refused'); END")
        before = self.snapshot()
        with self.assertRaisesRegex(db_backend.IntegrityError, 'receipt refused'):
            self.claim()
        self.assertEqual(before, self.snapshot())

    def test_compatibility_season_claim_keeps_numeric_snapshot_contract(self):
        from nonebot_plugin_xiuxian_2.compatibility.legacy_arena_transactions import ArenaSeasonRewardService
        self.legacy_text()
        self.service = ArenaSeasonRewardService(self.game, self.player)
        with db_backend.transaction(self.player) as conn:
            conn.execute("UPDATE arena SET score='2001' WHERE user_id='user'")
        before = self.snapshot()
        self.assertEqual('state_changed', self.claim().status)
        self.assertEqual(before, self.snapshot())
        with db_backend.transaction(self.player) as conn:
            conn.execute("UPDATE arena SET score='2e3' WHERE user_id='user'")
        with db_backend.transaction(self.game) as conn:
            conn.execute("CREATE TRIGGER refuse_compat_reward BEFORE INSERT ON arena_season_reward_operations BEGIN SELECT RAISE(ABORT,'compat receipt refused'); END")
        before = self.snapshot()
        with self.assertRaisesRegex(db_backend.IntegrityError, 'compat receipt refused'):
            self.claim()
        self.assertEqual(before, self.snapshot())
        with db_backend.transaction(self.game) as conn:
            conn.execute('DROP TRIGGER refuse_compat_reward')
        self.assertEqual('applied', self.claim().status)
        before = self.snapshot()
        self.assertEqual('duplicate', self.claim().status)
        self.assertEqual(before, self.snapshot())


if __name__ == "__main__":
    unittest.main()
