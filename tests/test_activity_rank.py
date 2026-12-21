"""Activity rank feature: config, board queries, claim, views, help.

Written as ``unittest.TestCase`` because the CI quality job collects tests with
``python -m unittest discover``.
"""

from __future__ import annotations

import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from .activity_claim_fixture import seed_claim_assets, claim_balance
from unittest.mock import patch

import nonebot

nonebot.init()

from nonebot_plugin_xiuxian_2.features.activity.migrations import (
    apply_activity_rank_indexes,
    apply_activity_state_schema,
)
from nonebot_plugin_xiuxian_2.features.activity.rank import (
    board_by_query,
    board_labels,
    position_text,
    rewards_for_board,
    tier_for_position,
    value_text,
)
from nonebot_plugin_xiuxian_2.features.activity.rank_claim_application import (
    ActivityRankClaimApplication,
)
from nonebot_plugin_xiuxian_2.features.activity.rank_claim_repository import (
    ActivityRankClaimRepository,
)
from nonebot_plugin_xiuxian_2.features.activity.read_model_application import (
    ActivityReadModelApplication,
)
from nonebot_plugin_xiuxian_2.features.activity.read_model_repository import (
    ActivityReadModelSqlRepository,
)
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.features.activity.presentation.activity_config import (
    DEFAULT_RANK_BOARDS,
    activity_rank_config,
)
from nonebot_plugin_xiuxian_2.adapters.nonebot.markdown import (
    strip_md_command_links,
)

NOW = datetime(2026, 10, 15, 12)
ROOT = Path(__file__).resolve().parents[1]
ACTIVITY_MODULE = (
    (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/adapters/nonebot/activity_queries.py'
)
ACTIVITY_COMPAT_MODULE = (
    (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/activity/presentation/activity_commands.py'
)

BOARDS = [
    {"key": "sign", "label": "签到榜", "source": "sign", "limit": 10},
    {"key": "points", "label": "积分榜", "source": "points", "limit": 2},
]
REWARDS = [
    {
        "board": "points",
        "rank_min": 1,
        "rank_max": 1,
        "key": "champion",
        "name": "榜首",
        "reward": "灵石x1000",
    },
    {
        "board": "points",
        "rank_min": 2,
        "rank_max": 3,
        "key": "top3",
        "name": "前三",
        "reward": "灵石x500",
    },
]


def _config(rank=None, *, enabled: bool = True) -> dict:
    extensions: dict = {}
    if rank is not None:
        extensions["rank"] = rank
    return {
        "template_key": "spring",
        "enabled": enabled,
        "name": "春日庆典",
        "start_time": "0",
        "end_time": "无限",
        "extensions": extensions,
    }


class ActivityRankTests(unittest.TestCase):
    def _database(self, *, with_names: bool = False) -> Path:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        database = Path(tmp.name) / "game.db"
        with DatabaseUnitOfWork(database, immediate=True) as uow:
            apply_activity_state_schema(uow)
            if with_names:
                uow.execute(
                    "CREATE TABLE IF NOT EXISTS user_xiuxian "
                    "(user_id TEXT PRIMARY KEY,user_name TEXT)"
                )
        return database

    @staticmethod
    def _seed_points(database: Path, rows) -> None:
        with DatabaseUnitOfWork(database, immediate=True) as uow:
            for user_id, points, total in rows:
                uow.execute(
                    "INSERT INTO activity_point_balance"
                    "(activity_key,user_id,points,total_points,update_time) "
                    "VALUES('spring',?,?,?,'')",
                    (user_id, points, total),
                )

    def test_empty_identity_never_claims_sign_or_boss_records(self) -> None:
        database = self._database()
        with DatabaseUnitOfWork(database, immediate=True) as uow:
            uow.executemany(
                "INSERT INTO activity_user(user_id,sign_days,total_sign_days) VALUES(?,?,?)",
                (("", 10, 10), ("player", 5, 5)),
            )
            uow.executemany(
                "INSERT INTO activity_boss_damage(activity_key,user_id,total_damage) "
                "VALUES('spring',?,?)",
                (("", 100), ("player", 50)),
            )
        repository = ActivityReadModelSqlRepository(database)
        for dirty_value in (10, "legacy-invalid"):
            with DatabaseUnitOfWork(database) as uow:
                uow.execute("UPDATE activity_user SET sign_days=? WHERE user_id=''", (dirty_value,))
                uow.execute(
                    "UPDATE activity_boss_damage SET total_damage=? WHERE user_id=''",
                    (dirty_value,),
                )
            for user_id in ("", "  ", None):
                with self.subTest(user_id=user_id, dirty_value=dirty_value):
                    self.assertEqual(
                        {"sign": (0, 2, 0), "boss": (0, 2, 0)},
                        repository.board_standings(("sign", "boss"), "spring", user_id),
                    )
                    self.assertEqual(
                        (0, 2, 0), repository.board_standing("sign", "spring", user_id)
                    )
                    self.assertEqual(
                        (0, 2, 0), repository.board_standing("boss", "spring", user_id)
                    )

    def test_combined_standings_keep_uid_ties_and_nonpositive_users_out_of_rank(self):
        database = self._database()
        self._seed_points(database, (("a", 5, 10), ("b", 5, 10), ("zero", 0, 0), ("negative", -1, -1)))
        with DatabaseUnitOfWork(database) as uow:
            uow.executemany(
                "INSERT INTO activity_pass_balance(activity_key,user_id,level,total_exp) "
                "VALUES('spring',?,?,?)",
                (("a", 5, 10), ("b", 5, 10), ("zero", 0, 0), ("negative", -1, -1)),
            )
            uow.executemany(
                "INSERT INTO activity_collect_inventory(activity_key,user_id,word_char,count) "
                "VALUES(?,?,?,?)",
                (
                    ("spring", "a", "one", 5), ("spring", "b", "one", 5),
                    ("spring", "zero", "one", 5), ("spring", "zero", "two", -5),
                    ("spring", "negative", "one", 5), ("spring", "negative", "two", -6),
                    ("other", "outsider", "one", 100),
                ),
            )
        repository = ActivityReadModelSqlRepository(database)
        sources = ("points", "pass", "collect")
        for user_id, rank in (("a", 1), ("b", 2)):
            with self.subTest(user_id=user_id):
                result = repository.board_standings(sources, "spring", user_id)
                self.assertEqual((rank, 2, 10), result["points"])
                self.assertEqual((rank, 2, 5), result["pass"])
                self.assertEqual((rank, 2, 5), result["collect"])
        for user_id in ("zero", "negative", "missing", ""):
            with self.subTest(user_id=user_id):
                self.assertEqual(
                    {source: (0, 2, 0) for source in sources},
                    repository.board_standings(sources, "spring", user_id),
                )

    # --- 阶段一：配置与数据 ---------------------------------------------

    def test_rank_config_defaults_to_sign_board_without_rewards(self) -> None:
        rank = activity_rank_config(_config())
        self.assertEqual(rank["boards"], DEFAULT_RANK_BOARDS)
        self.assertEqual(rank["rewards"], [])

    def test_rank_config_normalizes_boards_and_rewards(self) -> None:
        rank = activity_rank_config(
            _config(
                {
                    "boards": [
                        {"source": "points", "limit": 0},
                        {"source": "points"},
                        {"source": "unknown"},
                        "not-a-row",
                        {
                            "key": "collect_key",
                            "source": "collect",
                            "label": "字牌榜",
                            "limit": 500,
                        },
                    ],
                    "rewards": [
                        {"board": "unknown", "rank_min": 1, "reward": "灵石x1"},
                        {"board": "points", "rank_min": 2, "rank_max": 1, "reward": "灵石x2"},
                        {"board": "points", "rank_min": 2, "rank_max": 1, "reward": "灵石x9"},
                        {"board": "points", "rank_min": 5, "reward": ""},
                        {
                            "board": "points",
                            "rank_min": 5,
                            "rank_max": 5,
                            "name": "第五",
                            "reward": "灵石x5",
                        },
                    ],
                }
            )
        )
        self.assertEqual(
            rank["boards"],
            [
                {"key": "points", "label": "积分榜", "source": "points", "limit": 1},
                {
                    "key": "collect_key",
                    "label": "字牌榜",
                    "source": "collect",
                    "limit": 100,
                },
            ],
        )
        self.assertEqual(
            rank["rewards"],
            [
                {
                    "board": "points",
                    "rank_min": 2,
                    "rank_max": 2,
                    "key": "points_2_2",
                    "name": "第2-2名",
                    "reward": "灵石x2",
                },
                {
                    "board": "points",
                    "rank_min": 5,
                    "rank_max": 5,
                    "key": "points_5_5",
                    "name": "第五",
                    "reward": "灵石x5",
                },
            ],
        )

    # --- 阶段二：榜单数据层（纯逻辑） -----------------------------------

    def test_board_resolution_and_tier_matching(self) -> None:
        boards = activity_rank_config(_config({"boards": BOARDS}))["boards"]
        self.assertEqual(board_by_query(boards, "积分榜")["source"], "points")
        self.assertEqual(board_by_query(boards, "points")["key"], "points")
        self.assertEqual(board_by_query(boards, "sign")["key"], "sign")
        self.assertIsNone(board_by_query(boards, "不存在"))
        self.assertIsNone(board_by_query(boards, ""))
        self.assertEqual(board_labels(boards), "签到榜、积分榜")

        tiers = rewards_for_board(REWARDS, {"key": "points", "source": "points"})
        self.assertEqual([tier["key"] for tier in tiers], ["champion", "top3"])
        self.assertEqual(
            rewards_for_board(REWARDS, {"key": "sign", "source": "sign"}), []
        )
        self.assertEqual(tier_for_position(tiers, 1)["key"], "champion")
        self.assertEqual(tier_for_position(tiers, 3)["key"], "top3")
        self.assertIsNone(tier_for_position(tiers, 4))
        self.assertIsNone(tier_for_position(tiers, 0))

        self.assertEqual(value_text("points", 12), "累计积分 12分")
        self.assertEqual(position_text(2, 10), "第 2 名 / 共 10 人")
        self.assertEqual(position_text(0, 10), "尚未上榜")

    def test_board_rank_position_and_total(self) -> None:
        database = self._database(with_names=True)
        self._seed_points(database, [("u1", 5, 100), ("u2", 40, 40), ("u3", 10, 60)])
        repository = ActivityReadModelSqlRepository(database)

        rows = repository.board_rank("points", "spring", 10)
        self.assertEqual([row["user_id"] for row in rows], ["u1", "u3", "u2"])
        self.assertEqual(rows[0]["value"], 100)
        self.assertEqual(repository.board_rank("points", "spring", 2), rows[:2])
        self.assertEqual(repository.board_position("points", "spring", "u3"), (2, 60))
        self.assertEqual(repository.board_position("points", "spring", "u9"), (0, 0))
        self.assertEqual(repository.board_total("points", "spring"), 3)
        self.assertEqual(repository.board_standing("points", "spring", "u3"), (2, 3, 60))
        self.assertEqual(
            {"points": (2, 3, 60)},
            repository.board_standings(("points", "points"), "spring", "u3"),
        )

        # 集字榜按字牌总数排名。
        with DatabaseUnitOfWork(database, immediate=True) as uow:
            for char, count in (("春", 2), ("节", 3)):
                uow.execute(
                    "INSERT INTO activity_collect_inventory"
                    "(activity_key,user_id,word_char,count,update_time) "
                    "VALUES('spring','u2',?,?,'')",
                    (char, count),
                )
            uow.execute(
                "INSERT INTO activity_collect_inventory"
                "(activity_key,user_id,word_char,count,update_time) "
                "VALUES('spring','u1','春',1,'')"
            )
        self.assertEqual(
            repository.board_rank("collect", "spring", 10)[0]["user_id"], "u2"
        )
        self.assertEqual(repository.board_position("collect", "spring", "u2"), (1, 5))
        self.assertEqual(repository.board_total("collect", "spring"), 2)
        self.assertEqual(repository.board_standing("collect", "spring", "u2"), (1, 2, 5))

        # 签到榜同分时早签在前。
        with DatabaseUnitOfWork(database, immediate=True) as uow:
            uow.execute(
                "INSERT INTO activity_user"
                "(user_id,sign_days,total_sign_days,last_sign_date) "
                "VALUES('u1',3,9,'2026-10-01')"
            )
            uow.execute(
                "INSERT INTO activity_user"
                "(user_id,sign_days,total_sign_days,last_sign_date) "
                "VALUES('u2',3,9,'2026-09-01')"
            )
            uow.execute(
                "INSERT INTO user_xiuxian(user_id,user_name) VALUES('u1','甲')"
            )
            uow.execute(
                "INSERT INTO user_xiuxian(user_id,user_name) VALUES('u2','乙')"
            )
        self.assertEqual(
            [row["user_id"] for row in repository.board_rank("sign", "spring", 10)],
            ["u2", "u1"],
        )
        self.assertEqual(repository.board_position("sign", "spring", "u1"), (2, 3))
        self.assertEqual(repository.board_total("sign", "spring"), 2)
        self.assertEqual(repository.board_rank("sign", "spring", 10)[0]["user_name"], "乙")

        # 空表与未知榜单不报错。
        self.assertEqual(repository.board_rank("pass", "spring", 10), [])
        self.assertEqual(repository.board_position("pass", "spring", "u1"), (0, 0))
        self.assertEqual(repository.board_total("pass", "spring"), 0)
        self.assertEqual(repository.board_rank("nope", "spring", 10), [])
        self.assertEqual(repository.board_rank("points", "spring", 0), [])

        with DatabaseUnitOfWork(database, immediate=True) as uow:
            uow.executemany(
                "INSERT INTO activity_pass_balance"
                "(activity_key,user_id,exp,total_exp,level,update_time) VALUES(?,?,?,?,?,?)",
                (
                    ("spring", "u1", 100, 100, 10, ""),
                    ("spring", "u2", 100, 200, 10, ""),
                    ("spring", "u3", 80, 300, 9, ""),
                ),
            )
        self.assertEqual(repository.board_standing("pass", "spring", "u1"), (2, 3, 10))

    def test_public_board_rows_are_snapshots_but_viewer_position_stays_live(self) -> None:
        from nonebot_plugin_xiuxian_2.infrastructure.cache.shared_read_cache import (
            process_read_cache,
        )

        database = self._database(with_names=True)
        self._seed_points(database, [("u1", 100, 100), ("u2", 80, 80)])
        repository = ActivityReadModelSqlRepository(database)

        first = repository.board_rank("points", "spring", 2)
        self.assertEqual(["u1", "u2"], [row["user_id"] for row in first])
        self.assertEqual(first, repository.board_rank("points", "spring", 2))

        with DatabaseUnitOfWork(database, immediate=True) as uow:
            uow.execute(
                "UPDATE activity_point_balance SET total_points=120 WHERE user_id='u2'"
            )
        self.assertEqual(first, repository.board_rank("points", "spring", 2))
        self.assertEqual((1, 120), repository.board_position("points", "spring", "u2"))
        app = ActivityReadModelApplication(
            database,
            config_loader=lambda: _config(
                {
                    "boards": [
                        {"key": "points", "label": "积分榜", "source": "points", "limit": 2}
                    ],
                    "rewards": [
                        {
                            "board": "points",
                            "rank_min": 1,
                            "rank_max": 1,
                            "key": "top1",
                            "name": "榜首",
                            "reward": "灵石x1000",
                        }
                    ],
                }
            ),
            clock=SimpleNamespace(now=lambda: NOW),
        )
        live_text = app.rank_board_text("u1", "积分榜")
        self.assertIn("我的名次：第 2 名 / 共 2 人", live_text)
        self.assertIn("当前名次没有可领取的排行奖励", live_text)
        process_read_cache.invalidate_snapshot_database(database)
        refreshed = repository.board_rank("points", "spring", 2)
        self.assertEqual(["u2", "u1"], [row["user_id"] for row in refreshed])

    def test_cached_public_rows_are_labeled_while_sign_standing_is_one_live_read(self) -> None:
        from nonebot_plugin_xiuxian_2.infrastructure.cache.shared_read_cache import (
            process_read_cache,
        )

        process_read_cache.clear()
        self.addCleanup(process_read_cache.clear)
        database = self._database(with_names=True)
        with DatabaseUnitOfWork(database, immediate=True) as uow:
            uow.executemany(
                "INSERT INTO activity_user"
                "(user_id,sign_days,total_sign_days,last_sign_date) VALUES(?,?,?,?)",
                (("u1", 3, 8, "2026-10-02"), ("u2", 2, 7, "2026-10-03")),
            )
        repository = ActivityReadModelSqlRepository(database)
        first = repository.board_rank_snapshot("sign", "spring", 10)

        with DatabaseUnitOfWork(database, immediate=True) as uow:
            uow.execute(
                "UPDATE activity_user SET sign_days=4 WHERE user_id='u2'"
            )

        self.assertEqual(first, repository.board_rank_snapshot("sign", "spring", 10))
        self.assertEqual((2, 2, 3), repository.board_standing("sign", "spring", "u1"))
        config = _config(
            {"boards": [{"key": "sign", "label": "签到榜", "source": "sign", "limit": 10}]}
        )
        text = ActivityReadModelApplication(
            database,
            config_loader=lambda: config,
            clock=SimpleNamespace(now=lambda: NOW),
        ).rank_board_text("u1", "签到榜")
        self.assertIn("公共榜单快照截至", text)
        self.assertIn("我的名次：第 2 名 / 共 2 人", text)

    def test_rank_indexes_serve_exact_standings_and_both_display_orders(self) -> None:
        from nonebot_plugin_xiuxian_2.infrastructure.cache.shared_read_cache import (
            process_read_cache,
        )

        database = self._database(with_names=True)
        self.addCleanup(process_read_cache.clear)
        with DatabaseUnitOfWork(database, immediate=True) as uow:
            uow.executemany(
                "INSERT INTO activity_user"
                "(user_id,sign_days,total_sign_days,last_sign_date) VALUES(?,?,?,?)",
                (("b", 5, 8, "2026-10-01"), ("a", 5, 8, "2026-10-01"),
                 ("zero", 0, 0, "")),
            )
            uow.executemany(
                "INSERT INTO activity_boss_damage"
                "(activity_key,user_id,total_damage) VALUES('spring',?,?)",
                (("boss-b", 100), ("boss-a", 100), ("boss-zero", 0)),
            )
            apply_activity_rank_indexes(uow)

            sign_plan = [
                str(row["detail"])
                for row in uow.query_all(
                    "EXPLAIN QUERY PLAN SELECT a.user_id,a.sign_days,a.total_sign_days,"
                    "a.last_sign_date,u.user_name FROM activity_user a "
                    "LEFT JOIN user_xiuxian u ON u.user_id=a.user_id "
                    "ORDER BY a.sign_days DESC,a.total_sign_days DESC,"
                    "a.last_sign_date ASC,a.user_id ASC LIMIT ?",
                    (10,),
                )
            ]
            boss_plan = [
                str(row["detail"])
                for row in uow.query_all(
                    "EXPLAIN QUERY PLAN SELECT d.user_id,d.total_damage,u.user_name "
                    "FROM activity_boss_damage d LEFT JOIN user_xiuxian u "
                    "ON u.user_id=d.user_id WHERE d.activity_key=? AND d.total_damage>0 "
                    "ORDER BY d.total_damage DESC,d.user_id ASC LIMIT ?",
                    ("spring", 10),
                )
            ]

        self.assertTrue(any("idx_activity_user_sign_rank" in row for row in sign_plan), sign_plan)
        self.assertFalse(any("TEMP B-TREE FOR ORDER BY" in row for row in sign_plan), sign_plan)
        self.assertTrue(any("idx_activity_boss_damage_rank" in row for row in boss_plan), boss_plan)
        self.assertFalse(any("TEMP B-TREE FOR ORDER BY" in row for row in boss_plan), boss_plan)

        captured_standing_plans = []

        class ExplainStandingUnitOfWork(DatabaseUnitOfWork):
            def query_one(inner_self, sql, params=()):
                if "own.sign_days" in sql or "own.total_damage" in sql:
                    captured_standing_plans.extend(
                        str(row["detail"])
                        for row in inner_self.query_all("EXPLAIN QUERY PLAN " + sql, params)
                    )
                return super().query_one(sql, params)

        with patch(
            "nonebot_plugin_xiuxian_2.features.activity.read_model_repository.DatabaseUnitOfWork",
            ExplainStandingUnitOfWork,
        ):
            repository = ActivityReadModelSqlRepository(database)
            self.assertEqual((1, 2, 5), repository.board_standing("sign", "spring", "a"))
            self.assertEqual((2, 2, 5), repository.board_standing("sign", "spring", "b"))
            self.assertEqual((1, 2, 100), repository.board_standing("boss", "spring", "boss-a"))
            self.assertEqual((2, 2, 100), repository.board_standing("boss", "spring", "boss-b"))

        self.assertTrue(any("idx_activity_user_sign_rank" in row for row in captured_standing_plans),
                        captured_standing_plans)
        self.assertTrue(any("idx_activity_boss_damage_rank" in row for row in captured_standing_plans),
                        captured_standing_plans)
        self.assertFalse(any("SCAN activity_user" in row or "SCAN activity_boss_damage" in row
                             for row in captured_standing_plans), captured_standing_plans)
        self.assertTrue(any("sign_days>?" in row for row in captured_standing_plans),
                        captured_standing_plans)
        self.assertTrue(any("total_damage>?" in row for row in captured_standing_plans),
                        captured_standing_plans)
        display = repository.board_rank("sign", "spring", 10)
        self.assertEqual(["a", "b"], [row["user_id"] for row in display[:2]])
        repository.board_rank("boss", "spring", 10)
        with DatabaseUnitOfWork(database, immediate=True) as uow:
            uow.execute("UPDATE activity_user SET sign_days=6 WHERE user_id='b'")
            uow.execute("UPDATE activity_boss_damage SET total_damage=101 "
                        "WHERE activity_key='spring' AND user_id='boss-b'")
        self.assertEqual((2, 2, 5), repository.board_standing("sign", "spring", "a"))
        self.assertEqual((1, 2, 6), repository.board_standing("sign", "spring", "b"))
        self.assertEqual((2, 2, 100), repository.board_standing("boss", "spring", "boss-a"))
        self.assertEqual((1, 2, 101), repository.board_standing("boss", "spring", "boss-b"))
        self.assertEqual((0, 2, 0), repository.board_standing("sign", "spring", "zero"))
        self.assertEqual((0, 2, 0), repository.board_standing("boss", "spring", "boss-zero"))

    def test_indexed_standings_match_independent_full_sort_across_all_tie_fields(self):
        database = self._database()
        signs = {f"user{index:03d}": (index % 9 - 1, index % 7,
                                    f"2026-10-{index % 3 + 1:02d}")
                 for index in range(128)}
        bosses = {user_id: (index % 11 - 1) * 100
                  for index, user_id in enumerate(signs)}
        with DatabaseUnitOfWork(database) as uow:
            apply_activity_rank_indexes(uow)
            uow.executemany("INSERT INTO activity_user"
                            "(user_id,sign_days,total_sign_days,last_sign_date) VALUES(?,?,?,?)",
                            ((user_id, *values) for user_id, values in signs.items()))
            uow.executemany("INSERT INTO activity_boss_damage"
                            "(activity_key,user_id,total_damage) VALUES('spring',?,?)",
                            bosses.items())
            uow.execute("INSERT INTO activity_boss_damage VALUES('other','outsider',999999,'')")
        repository = ActivityReadModelSqlRepository(database)
        for updated in (False, True):
            if updated:
                signs["user001"] = (99, 99, "2026-01-01")
                bosses["user001"] = 9999
                with DatabaseUnitOfWork(database) as uow:
                    uow.execute("UPDATE activity_user SET sign_days=?,total_sign_days=?,"
                                "last_sign_date=? WHERE user_id='user001'", signs["user001"])
                    uow.execute("UPDATE activity_boss_damage SET total_damage=? "
                                "WHERE activity_key='spring' AND user_id='user001'", (9999,))
            sign_order = sorted((uid for uid, values in signs.items() if values[0] > 0),
                                key=lambda uid: (-signs[uid][0], -signs[uid][1],
                                                 signs[uid][2], uid))
            boss_order = sorted((uid for uid, value in bosses.items() if value > 0),
                                key=lambda uid: (-bosses[uid], uid))
            for uid in (*signs, "missing", ""):
                with self.subTest(updated=updated, uid=uid):
                    actual = repository.board_standings(("sign", "boss"), "spring", uid)
                    for source, order, value in (
                        ("sign", sign_order, max(0, signs.get(uid, (0,))[0])),
                        ("boss", boss_order, max(0, bosses.get(uid, 0))),
                    ):
                        self.assertEqual((order.index(uid) + 1 if uid in order else 0,
                                          len(order), value), actual[source])

    # --- 阶段四：结算与领取 ---------------------------------------------

    def test_claim_delivers_once_and_repeat_is_a_noop(self) -> None:
        database = self._database()
        self._seed_points(database, [("u1", 5, 100), ("u2", 40, 40)])
        config = _config({"boards": BOARDS, "rewards": REWARDS})
        seed_claim_assets(database)
        app = ActivityRankClaimApplication(
            database,
            clock=SimpleNamespace(now=lambda: NOW),
            config_loader=lambda: config,
            max_goods_num=999,
        )
        ok, text = app.claim("u1")
        self.assertTrue(ok, text)
        self.assertIn("活动排行奖励领取成功", text)
        self.assertIn("积分榜｜榜首", text)
        self.assertEqual(claim_balance(database), 1000)
        self.assertEqual(
            ActivityRankClaimRepository(database).claimed_tiers("u1", "spring"),
            {("points", "champion")},
        )
        # 重复领取不重复发放。
        ok, text = app.claim("u1")
        self.assertFalse(ok)
        self.assertIn("排行奖励已领取", text)
        self.assertEqual(claim_balance(database), 1000)

    def test_claim_failure_boundaries(self) -> None:
        database = self._database()
        config = _config({"boards": BOARDS, "rewards": REWARDS})

        def app_for(cfg):
            return ActivityRankClaimApplication(
                database,
                clock=SimpleNamespace(now=lambda: NOW),
                config_loader=lambda: cfg,
            )

        # 活动未开启。
        ok, text = app_for(
            _config({"boards": BOARDS, "rewards": REWARDS}, enabled=False)
        ).claim("u1")
        self.assertFalse(ok)
        self.assertIn("活动未开启", text)
        # 未配置排行奖励。
        ok, text = app_for(_config({"boards": BOARDS})).claim("u1")
        self.assertFalse(ok)
        self.assertEqual(text, "当前活动未配置排行奖励")
        # 未知榜单。
        ok, text = app_for(config).claim("u1", query="不存在")
        self.assertFalse(ok)
        self.assertIn("未找到榜单【不存在】", text)
        self.assertIn("签到榜、积分榜", text)
        # 未上榜。
        ok, text = app_for(config).claim("u1")
        self.assertFalse(ok)
        self.assertIn("你尚未上榜", text)
        # 上榜但未达到奖励名次（只有榜首与前三档）。
        self._seed_points(
            database, [("u1", 5, 100), ("u2", 40, 80), ("u3", 30, 60), ("u4", 20, 40)]
        )
        ok, text = app_for(config).claim("u4")
        self.assertFalse(ok)
        self.assertIn("未达到排行奖励名次", text)
        # 榜单没有配置档位。
        ok, text = app_for(config).claim("u1", query="签到榜")
        self.assertFalse(ok)
        self.assertIn("该榜单未配置排行奖励", text)

    # --- 阶段三/五：玩家入口、呈现与帮助 --------------------------------

    def test_rank_views_report_boards_and_position(self) -> None:
        database = self._database()
        self._seed_points(database, [("u1", 5, 100), ("u2", 40, 40)])
        config = _config({"boards": BOARDS, "rewards": REWARDS})
        app = ActivityReadModelApplication(
            database,
            config_loader=lambda: config,
            clock=SimpleNamespace(now=lambda: NOW),
        )
        with patch.object(
            app.repository,
            "_table_names",
            wraps=app.repository._table_names,
        ) as table_catalog:
            overview = app.rank_overview_text("u1")
        self.assertEqual(1, table_catalog.call_count)
        self.assertIn("排行榜", overview)
        self.assertIn("积分榜：第 1 名 / 共 2 人（累计积分 100分）", overview)
        self.assertIn("活动排行领取", overview)

        board = app.rank_board_text("u1", "积分榜")
        self.assertIn("【春日庆典 · 积分榜】", board)
        self.assertIn("我的名次：第 1 名 / 共 2 人（累计积分 100分）", board)
        self.assertIn("可领取：榜首（灵石x1000）", board)
        self.assertIn("活动排行领取", board)

        unknown = app.rank_board_text("u1", "不存在")
        self.assertIn("未找到榜单【不存在】", unknown)

        # 未上榜时给出确定文案。
        self.assertIn("尚未上榜", app.rank_board_text("u9", "积分榜"))

        # 默认配置只保留签到榜且无奖励。
        default_app = ActivityReadModelApplication(
            database,
            config_loader=lambda: _config(),
            clock=SimpleNamespace(now=lambda: NOW),
        )
        default_overview = default_app.rank_overview_text("u1")
        self.assertIn("签到榜", default_overview)
        self.assertNotIn("活动排行领取", default_overview)

        # 纯文本降级不泄漏 markdown 或蓝字 URL。
        plain = strip_md_command_links(board)
        self.assertNotIn("mqqapi", plain)
        self.assertNotIn("**", plain)

    def test_help_and_command_wiring_document_rank_commands(self) -> None:
        source = ACTIVITY_COMPAT_MODULE.read_text(encoding="utf-8")
        start = source.index('ACTIVITY_HELP = """') + len('ACTIVITY_HELP = """')
        help_text = source[start : source.index('"""', start)]
        self.assertIn("活动排行", help_text)
        self.assertIn("活动排行领取", help_text)
        self.assertIn("领取排行奖励", help_text)

        mutation_adapter = ACTIVITY_MODULE.with_name("activity_mutations.py").read_text(encoding="utf-8")
        self.assertIn('on_command("活动排行领取", aliases={"领取排行奖励"}', mutation_adapter)
        self.assertIn('"rank_claim"', mutation_adapter)
        adapter = ACTIVITY_MODULE.read_text(encoding="utf-8")
        service = (ACTIVITY_MODULE.parents[2] / "features/activity/query_command_service.py").read_text(encoding="utf-8")
        self.assertIn('await execute(bot, event, "rank", args.extract_plain_text()', adapter)
        self.assertIn("rank_board_text(uid, query)", service)
        self.assertIn("rank_overview_text(uid)", service)


if __name__ == "__main__":
    unittest.main()
