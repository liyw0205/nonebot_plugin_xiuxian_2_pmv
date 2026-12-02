"""Daily ranking keeps legacy comparisons and one stable streaming snapshot."""
from contextlib import closing
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from nonebot_plugin_xiuxian_2.core import numeric
from nonebot_plugin_xiuxian_2.features.arena.migrations import apply_arena_state
from nonebot_plugin_xiuxian_2.features.arena.season_reward_repository import ArenaSeasonRewardRepository
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


class ArenaDailyCandidateRankingTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.player = Path(self.temp.name) / "player.db"
        self.repository = ArenaSeasonRewardRepository(Path(self.temp.name) / "game.db", self.player)
        with DatabaseUnitOfWork(self.player) as db:
            apply_arena_state(db)

    def seed(self, scores):
        with DatabaseUnitOfWork(self.player) as db:
            db.executemany("INSERT INTO arena(user_id,score,rank) VALUES(?,?,?)",
                           ((str(index), score, "黄金") for index, score in enumerate(scores)))

    def test_rank_and_order_equal_legacy_correlated_count_for_mixed_scores(self):
        huge = 10**45 + 123
        self.seed([huge.to_bytes(20, "big"), str(huge).encode("ascii"), str(huge + 1).encode("ascii"),
                   str(huge).encode("ascii"), 2000, 2000, -1, None, 0, "invalid", "1e999", b"\xff"])
        with DatabaseUnitOfWork(self.player) as db:
            # TEXT affinity remains a supported historical layout.
            db.execute("UPDATE arena SET score='2e3' WHERE user_id='4'")
            expected = db.query_all(
                "SELECT a.user_id,1+(SELECT COUNT(*) FROM arena higher "
                "WHERE xiuxian_int_cmp(COALESCE(higher.score,0),COALESCE(a.score,0))>0) AS position "
                "FROM arena a ORDER BY xiuxian_int_text(COALESCE(a.score,0)) COLLATE xiuxian_integer DESC,a.user_id"
            )
        actual = self.repository.daily_candidates()
        self.assertEqual([(row["user_id"], row["position"]) for row in expected],
                         [(row["user_id"], row["position"]) for row in actual])
        self.assertEqual(huge + 1, actual[0]["score"])
        self.assertEqual([2, 2], [row["position"] for row in actual if row["score"] == huge])

    def test_candidate_sql_uses_linear_validation_without_correlated_scan(self):
        self.seed([index % 17 for index in range(300)])
        original_compare, original_execute = numeric.sqlite_int_compare, DatabaseUnitOfWork.execute
        comparisons, plans = [], []

        def compare(*args):
            comparisons.append(None)
            return original_compare(*args)

        def observe(uow, sql, params=()):
            if "FROM arena AS a" in sql:
                plans.extend(dict(row) for row in original_execute(uow, "EXPLAIN QUERY PLAN " + sql, params))
            return original_execute(uow, sql, params)

        with patch.object(numeric, "sqlite_int_compare", compare), patch.object(DatabaseUnitOfWork, "execute", observe):
            rows = self.repository.daily_candidates()
        self.assertEqual(300, len(rows))
        self.assertLessEqual(len(comparisons), 900)
        self.assertNotIn("CORRELATED", str(plans))

    def test_iterator_keeps_original_population_and_state_across_writer_changes(self):
        self.seed([3300, 2000, 1000])
        with closing(self.repository.iter_daily_candidates()) as candidates:
            self.assertEqual("0", next(candidates)["user_id"])
            with DatabaseUnitOfWork(self.player, immediate=True) as writer:
                writer.execute("UPDATE arena SET score=9000 WHERE user_id='1'")
                writer.execute("DELETE FROM arena WHERE user_id='2'")
                writer.execute("INSERT INTO arena(user_id,score,rank) VALUES('new',9999,'王者')")
            remaining = [(row["user_id"], row["score"], row["position"]) for row in candidates]
        self.assertEqual([("1", 2000, 2), ("2", 1000, 3)], remaining)
        self.assertEqual("new", self.repository.daily_candidates()[0]["user_id"])

    def test_early_close_releases_snapshot_and_empty_arena_is_compatible(self):
        self.assertEqual((), self.repository.daily_candidates())
        self.seed([3300, 2000])
        candidates = self.repository.iter_daily_candidates()
        next(candidates)
        candidates.close()
        with DatabaseUnitOfWork(self.player) as db:
            checkpoint = db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
            self.assertEqual(0, checkpoint[0])


if __name__ == "__main__":
    unittest.main()
