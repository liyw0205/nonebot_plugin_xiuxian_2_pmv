from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import nonebot

nonebot.init()

from nonebot_plugin_xiuxian_2.features.activity.migrations import (
    apply_activity_event_receipts,
    apply_activity_state_schema,
)
from nonebot_plugin_xiuxian_2.features.activity.read_model_application import (
    ActivityReadModelApplication,
)
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.features.activity import activity_boss
from nonebot_plugin_xiuxian_2.features.activity.presentation import activity_config
from nonebot_plugin_xiuxian_2.features.activity import service
from nonebot_plugin_xiuxian_2.features.activity.activity_views import (
    _format_activity_task,
)
from nonebot_plugin_xiuxian_2.features.activity.activity_storage import (
    resolve_daohao_batch,
)


class ActivityReadModelTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.database = Path(self.temp.name) / "game.db"
        self.config = activity_config._migrate_config(
            activity_config._load_default_config()
        )[0]
        with DatabaseUnitOfWork(self.database) as uow:
            apply_activity_state_schema(uow)
            apply_activity_event_receipts(uow)
            uow.execute(
                "INSERT INTO activity_user(user_id,sign_days,total_sign_days,last_sign_date) "
                "VALUES('user-1',4,9,'2026-10-05')"
            )
            activity_key = activity_config._activity_config_key(self.config)
            task = service.get_activity_tasks(self.config, "daily")[0]
            uow.execute(
                "INSERT INTO activity_task_progress(activity_key,user_id,scope_type,scope_key,"
                "task_key,progress,target,claimed) VALUES(?,?,?,?,?,?,?,0)",
                (
                    activity_key,
                    "user-1",
                    "daily",
                    service._task_scope_key("daily"),
                    task["key"],
                    task["target"],
                    task["target"],
                ),
            )
            uow.execute(
                "INSERT INTO activity_pass_balance(activity_key,user_id,exp,total_exp,level) "
                "VALUES(?,?,0,100,1)",
                (activity_key, "user-1"),
            )

    def tearDown(self) -> None:
        self.temp.cleanup()

    def test_activity_task_without_reward_uses_user_facing_empty_state(self) -> None:
        text = _format_activity_task({"name": "签到", "target": 1})
        self.assertIn("奖励：暂无奖励", text)
        self.assertNotIn("待补", text)

    def test_table_catalog_snapshot_reuses_reads_and_tracks_schema_version(self) -> None:
        from nonebot_plugin_xiuxian_2.features.activity.read_model_repository import (
            ActivityReadModelSqlRepository,
        )
        from nonebot_plugin_xiuxian_2.features.base.schema_catalog import (
            sqlite_table_names,
        )
        from nonebot_plugin_xiuxian_2.infrastructure.cache.shared_read_cache import (
            process_read_cache,
        )

        process_read_cache.clear()
        self.addCleanup(process_read_cache.clear)
        repository = ActivityReadModelSqlRepository(self.database)
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            first = repository._table_names(uow)
            second = sqlite_table_names(uow, self.database)

        self.assertEqual(first, set(second))
        self.assertIn("activity_user", first)
        self.assertEqual(1, process_read_cache.stats()["misses"])
        self.assertEqual(1, process_read_cache.stats()["hits"])

        with DatabaseUnitOfWork(self.database) as uow:
            uow.execute("CREATE TABLE activity_catalog_probe(id INTEGER)")
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            updated = sqlite_table_names(uow, self.database)

        self.assertIn("activity_catalog_probe", updated)
        self.assertEqual(2, process_read_cache.stats()["misses"])

    def test_table_column_snapshot_reuses_reads_and_tracks_schema_version(self) -> None:
        from nonebot_plugin_xiuxian_2.features.base.schema_catalog import (
            sqlite_table_columns,
        )
        from nonebot_plugin_xiuxian_2.infrastructure.cache.shared_read_cache import (
            process_read_cache,
        )

        process_read_cache.clear()
        self.addCleanup(process_read_cache.clear)
        statements = []
        original_execute = DatabaseUnitOfWork.execute

        def capture_execute(uow, sql, params=()):
            statements.append(sql)
            return original_execute(uow, sql, params)

        with patch.object(DatabaseUnitOfWork, "execute", capture_execute):
            with DatabaseUnitOfWork(self.database, read_only=True) as uow:
                first = sqlite_table_columns(uow, self.database, "activity_user")
            with DatabaseUnitOfWork(self.database, read_only=True) as uow:
                second = sqlite_table_columns(uow, self.database, "activity_user")

        self.assertIn("user_id", first)
        self.assertEqual(first, second)
        self.assertEqual(
            1,
            sum('table_info("activity_user")' in sql for sql in statements),
        )

        with DatabaseUnitOfWork(self.database) as uow:
            uow.execute("ALTER TABLE activity_user ADD COLUMN schema_probe TEXT")
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            updated = sqlite_table_columns(uow, self.database, "activity_user")

        self.assertIn("schema_probe", updated)

    def test_overview_reuses_one_connection_and_batched_user_progress(self) -> None:
        statements = []
        connections = []
        real_connect = service.db_backend.connect_readonly

        def connect(*args, **kwargs):
            conn = real_connect(*args, **kwargs)
            conn._raw.set_trace_callback(statements.append)
            connections.append(conn)
            return conn

        with (
            patch.object(service, "load_config", return_value=self.config),
            patch.object(service, "DB_PATH", self.database),
            patch.object(service.db_backend, "connect_readonly", side_effect=connect),
        ):
            text = service.build_activity_info("user-1")

        normalized = [statement.lower() for statement in statements]
        task_reads = [
            statement for statement in normalized
            if statement.lstrip().startswith("select")
            and "from activity_task_progress" in statement
        ]
        pass_balance_reads = [
            statement for statement in normalized
            if statement.lstrip().startswith("select")
            and "select exp, total_exp, level" in statement
        ]
        self.assertEqual(len(connections), 1)
        self.assertEqual(len(task_reads), 1)
        self.assertEqual(len(pass_balance_reads), 1)
        self.assertIn("我的累计签到：4 天", text)
        self.assertIn("1个任务奖励可领", text)
        self.assertIn("等级 1/12", text)

    def test_pass_summary_reads_balance_once_for_catchup(self) -> None:
        statements = []
        real_connect = service.db_backend.connect_readonly

        def connect(*args, **kwargs):
            conn = real_connect(*args, **kwargs)
            conn._raw.set_trace_callback(statements.append)
            return conn

        with (
            patch.object(service, "load_config", return_value=self.config),
            patch.object(service, "DB_PATH", self.database),
            patch.object(service.db_backend, "connect_readonly", side_effect=connect),
        ):
            text = service.build_activity_pass_text("user-1")

        balance_reads = [
            sql for sql in statements
            if "SELECT exp, total_exp, level" in sql
        ]
        self.assertEqual(len(balance_reads), 1)
        self.assertIn("等级：1/12", text)

    def test_read_model_application_preserves_task_and_pass_output(self) -> None:
        application = ActivityReadModelApplication(
            self.database,
            config_loader=lambda: self.config,
        )
        with (
            patch.object(service, "load_config", return_value=self.config),
            patch.object(service, "DB_PATH", self.database),
        ):
            self.assertEqual(
                application.task_progress_text("user-1"),
                service.build_activity_task_progress_text("user-1"),
            )
            self.assertEqual(
                application.task_catalog_text(),
                service.build_activity_tasks_text(),
            )
            self.assertEqual(
                application.pass_text("user-1"),
                service.build_activity_pass_text("user-1"),
            )

    def test_overview_rewards_and_gameplay_match_legacy_text(self) -> None:
        application = ActivityReadModelApplication(
            self.database,
            config_loader=lambda: self.config,
        )
        with (
            patch.object(service, "load_config", return_value=self.config),
            patch.object(service, "DB_PATH", self.database),
        ):
            self.assertEqual(
                service.build_activity_rewards_text(), application.rewards_text()
            )
            self.assertEqual(
                service.build_activity_gameplay_text(), application.gameplay_text()
            )

        for mode in ("brief", "full"):
            config = activity_config._migrate_config(self.config)[0]
            config.setdefault("extensions", {})["activity_info_mode"] = mode
            application = ActivityReadModelApplication(
                self.database,
                config_loader=lambda config=config: config,
            )
            with (
                patch.object(service, "load_config", return_value=config),
                patch.object(service, "DB_PATH", self.database),
            ):
                self.assertEqual(
                    service.build_activity_info(),
                    application.activity_info_text(),
                )
                self.assertEqual(
                    service.build_activity_info("user-1"),
                    application.activity_info_text("user-1"),
                )

    def test_overview_uses_one_read_only_snapshot_without_writes(self) -> None:
        from nonebot_plugin_xiuxian_2.features.activity.read_model_repository import (
            ActivityReadModelSqlRepository,
        )

        statements = []
        units = []

        class TracedUnitOfWork(DatabaseUnitOfWork):
            def __enter__(inner_self):
                result = super().__enter__()
                units.append(inner_self)
                result.connection.set_trace_callback(statements.append)
                return result

        application = ActivityReadModelApplication(
            self.database,
            repository=ActivityReadModelSqlRepository(self.database),
            config_loader=lambda: self.config,
        )
        with patch(
            "nonebot_plugin_xiuxian_2.features.activity.read_model_repository.DatabaseUnitOfWork",
            TracedUnitOfWork,
        ):
            application.activity_info_text("user-1")

        writes = [
            sql for sql in statements
            if sql.lstrip().lower().startswith(
                ("insert", "update", "delete", "create", "drop", "alter")
            )
        ]
        self.assertEqual(1, len(units))
        self.assertTrue(units[0].read_only)
        self.assertEqual([], writes)

    def test_overview_does_not_create_missing_database(self) -> None:
        missing_database = Path(self.temp.name) / "missing-overview.db"
        application = ActivityReadModelApplication(
            missing_database,
            config_loader=lambda: self.config,
        )

        text = application.activity_info_text("user-1")

        self.assertIn("我的累计签到：0 天", text)
        self.assertFalse(missing_database.exists())

    def test_sign_rank_uses_one_read_only_join_and_preserves_display(self) -> None:
        with DatabaseUnitOfWork(self.database) as uow:
            uow.execute(
                "CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,user_name TEXT)"
            )
            uow.executemany(
                "INSERT INTO user_xiuxian(user_id,user_name) VALUES(?,?)",
                (("user-1", "甲"), ("user-2", "乙")),
            )
            uow.execute(
                "UPDATE activity_user SET sign_days=6,total_sign_days=6,last_sign_date=? "
                "WHERE user_id='user-1'",
                ("2026-10-05",),
            )
            uow.executemany(
                "INSERT INTO activity_user(user_id,sign_days,total_sign_days,last_sign_date) "
                "VALUES(?,?,?,?)",
                (
                    ("user-2", 6, 8, "2026-10-04"),
                    ("member-0003", 5, 7, "2026-10-03"),
                ),
            )
        statements = []
        from nonebot_plugin_xiuxian_2.features.activity.read_model_repository import (
            ActivityReadModelSqlRepository,
        )

        class TracedUnitOfWork(DatabaseUnitOfWork):
            def __enter__(inner_self):
                result = super().__enter__()
                result.connection.set_trace_callback(statements.append)
                return result

        application = ActivityReadModelApplication(
            self.database,
            repository=ActivityReadModelSqlRepository(self.database),
            config_loader=lambda: {"name": "测试活动"},
        )
        with patch(
            "nonebot_plugin_xiuxian_2.features.activity.read_model_repository.DatabaseUnitOfWork",
            TracedUnitOfWork,
        ):
            text = application.sign_rank_text()

        rank_reads = [
            sql for sql in statements
            if sql.lstrip().lower().startswith("select")
            and "left join user_xiuxian" in sql.lower()
        ]
        writes = [
            sql for sql in statements
            if sql.lstrip().lower().startswith(("insert", "update", "delete"))
        ]
        self.assertEqual(1, len(rank_reads))
        self.assertEqual([], writes)
        self.assertIn("【测试活动排行】", text)
        self.assertIn("1. 乙 累计签到 6 天", text)
        self.assertIn("2. 甲 累计签到 6 天", text)
        self.assertIn("3. 修士·0003 累计签到 5 天", text)

    def test_collect_bag_read_model_matches_legacy_text_and_uses_three_read_queries(self) -> None:
        from nonebot_plugin_xiuxian_2.features.activity.read_model_repository import (
            ActivityReadModelSqlRepository,
        )

        activity = next(
            activity
            for activity in service.get_gameplay_activities(self.config)
            if activity.get("type") == "collect_words"
        )
        phrases = service._collect_phrases(activity)
        letters = service._collect_letters(activity, phrases)
        with DatabaseUnitOfWork(self.database) as uow:
            for letter in letters:
                uow.execute(
                    "INSERT INTO activity_collect_inventory(activity_key,user_id,word_char,count) "
                    "VALUES(?,?,?,?)",
                    (activity["key"], "user-1", letter["char"], 2),
                )
            uow.execute(
                "INSERT INTO activity_collect_claim(activity_key,user_id,phrase,count) "
                "VALUES(?,?,?,?)",
                (activity["key"], "user-1", phrases[0]["phrase"], 2),
            )
            uow.execute(
                "INSERT INTO activity_collect_pity_state(activity_key,user_id,event_key,miss_count) "
                "VALUES(?,?,?,?)",
                (activity["key"], "user-1", "sign_in", 4),
            )

        statements = []
        units = []

        class TracedUnitOfWork(DatabaseUnitOfWork):
            def __enter__(inner_self):
                result = super().__enter__()
                units.append(inner_self)
                result.connection.set_trace_callback(statements.append)
                return result

        application = ActivityReadModelApplication(
            self.database,
            repository=ActivityReadModelSqlRepository(self.database),
            config_loader=lambda: self.config,
        )
        with (
            patch.object(service, "load_config", return_value=self.config),
            patch.object(service, "DB_PATH", self.database),
            patch(
                "nonebot_plugin_xiuxian_2.features.activity.read_model_repository.DatabaseUnitOfWork",
                TracedUnitOfWork,
            ),
        ):
            text = application.collect_bag_text("user-1")

        with (
            patch.object(service, "load_config", return_value=self.config),
            patch.object(service, "DB_PATH", self.database),
        ):
            legacy_text = service.build_collect_bag_text("user-1")

        collect_selects = [
            sql.lower()
            for sql in statements
            if sql.lstrip().lower().startswith("select")
            and any(
                table in sql.lower()
                for table in (
                    "activity_collect_inventory",
                    "activity_collect_claim",
                    "activity_collect_pity_state",
                )
            )
        ]
        writes = [
            sql.lower().lstrip()
            for sql in statements
            if sql.lower().lstrip().startswith(("insert", "update", "delete", "create", "drop"))
        ]
        self.assertEqual(legacy_text, text)
        self.assertEqual(1, len(units))
        self.assertTrue(units[0].read_only)
        self.assertEqual(3, len(collect_selects))
        self.assertEqual([], writes)

    def test_collect_bag_read_model_does_not_create_missing_database(self) -> None:
        from nonebot_plugin_xiuxian_2.features.activity.read_model_repository import (
            ActivityReadModelSqlRepository,
        )

        missing_database = Path(self.temp.name) / "missing-game.db"
        application = ActivityReadModelApplication(
            missing_database,
            repository=ActivityReadModelSqlRepository(missing_database),
            config_loader=lambda: self.config,
        )

        text = application.collect_bag_text("user-1")

        self.assertIn("【活动背包】", text)
        self.assertFalse(missing_database.exists())

    def test_point_and_shop_read_models_preserve_text_with_bounded_reads(self) -> None:
        from nonebot_plugin_xiuxian_2.features.activity.read_model_repository import (
            ActivityReadModelSqlRepository,
        )

        activity = next(
            activity
            for activity in service.get_gameplay_activities(self.config)
            if activity.get("type") == "event_points"
        )
        item = activity["shop"][0]
        activity_key = str(activity["key"])
        with DatabaseUnitOfWork(self.database) as uow:
            uow.execute(
                "INSERT INTO activity_point_balance(activity_key,user_id,points,total_points) "
                "VALUES(?,?,?,?)",
                (activity_key, "user-1", 27, 83),
            )
            uow.execute(
                "INSERT INTO activity_point_purchase(activity_key,user_id,item_key,count) "
                "VALUES(?,?,?,?)",
                (activity_key, "user-1", str(item["item_key"]), 1),
            )

        statements = []
        units = []

        class TracedUnitOfWork(DatabaseUnitOfWork):
            def __enter__(inner_self):
                result = super().__enter__()
                units.append(inner_self)
                result.connection.set_trace_callback(statements.append)
                return result

        application = ActivityReadModelApplication(
            self.database,
            repository=ActivityReadModelSqlRepository(self.database),
            config_loader=lambda: self.config,
        )
        with (
            patch.object(service, "load_config", return_value=self.config),
            patch.object(service, "DB_PATH", self.database),
            patch(
                "nonebot_plugin_xiuxian_2.features.activity.read_model_repository.DatabaseUnitOfWork",
                TracedUnitOfWork,
            ),
        ):
            points_text = application.points_text("user-1")
            shop_text = application.point_shop_text("user-1")

        with (
            patch.object(service, "load_config", return_value=self.config),
            patch.object(service, "DB_PATH", self.database),
        ):
            self.assertEqual(
                service.build_activity_points_text("user-1"), points_text
            )
            self.assertEqual(service.build_activity_shop_text("user-1"), shop_text)

        reads = [
            sql.lower()
            for sql in statements
            if sql.lstrip().lower().startswith("select")
            and any(
                table in sql.lower()
                for table in ("activity_point_balance", "activity_point_purchase")
            )
        ]
        writes = [
            sql.lower().lstrip()
            for sql in statements
            if sql.lower().lstrip().startswith(("insert", "update", "delete", "create", "drop"))
        ]
        self.assertEqual(2, len(units))
        self.assertTrue(all(unit.read_only for unit in units))
        self.assertEqual(4, len(reads))
        self.assertEqual([], writes)
        self.assertIn("当前庆典积分：27，累计获得：83", points_text)
        self.assertIn("已兑换 1/", shop_text)

    def test_point_shop_read_models_do_not_create_missing_database(self) -> None:
        from nonebot_plugin_xiuxian_2.features.activity.read_model_repository import (
            ActivityReadModelSqlRepository,
        )

        missing_database = Path(self.temp.name) / "missing-points.db"
        application = ActivityReadModelApplication(
            missing_database,
            repository=ActivityReadModelSqlRepository(missing_database),
            config_loader=lambda: self.config,
        )

        self.assertIn("活动积分", application.points_text("user-1"))
        self.assertIn("活动商店", application.point_shop_text("user-1"))
        self.assertFalse(missing_database.exists())

    def test_limited_shop_stock_is_aggregated_per_activity(self) -> None:
        statements = []
        real_connect = service.db_backend.connect_readonly

        def connect(*args, **kwargs):
            conn = real_connect(*args, **kwargs)
            conn._raw.set_trace_callback(statements.append)
            return conn

        with (
            patch.object(service, "load_config", return_value=self.config),
            patch.object(service, "DB_PATH", self.database),
            patch.object(service.db_backend, "connect_readonly", side_effect=connect),
        ):
            text = service.build_activity_shop_text("user-1")

        stock_reads = [
            sql for sql in statements
            if "GROUP BY item_key" in sql
        ]
        self.assertEqual(len(stock_reads), 1)
        self.assertIn("全服库存", text)

    def test_boss_status_is_read_only_and_does_not_initialize_hp(self) -> None:
        activity = next(
            activity for activity in service.get_gameplay_activities(self.config)
            if activity.get("type") == "activity_boss"
        )
        statements = []
        real_connect = activity_boss.db_backend.connect_readonly

        def connect(*args, **kwargs):
            conn = real_connect(*args, **kwargs)
            conn._raw.set_trace_callback(statements.append)
            return conn

        with (
            patch.object(activity_boss, "load_config", return_value=self.config),
            patch.object(
                activity_boss, "get_gameplay_activities", return_value=[activity]
            ),
            patch.object(activity_boss, "DB_PATH", self.database),
            patch.object(
                activity_boss.db_backend, "connect_readonly", side_effect=connect
            ),
        ):
            text = activity_boss.build_boss_status_text(
                "user-1", activity["boss_name"]
            )

        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            state_count = uow.query_one(
                "SELECT COUNT(*) AS count FROM activity_boss_state"
            )["count"]
        writes = [
            statement.lower().lstrip()
            for statement in statements
            if statement.lower().lstrip().startswith(("insert", "update", "delete"))
        ]
        self.assertIn("全服血量", text)
        self.assertEqual(state_count, 0)
        self.assertEqual(writes, [])

    def test_boss_rank_uses_one_batched_display_name_lookup(self) -> None:
        activity = next(
            activity for activity in service.get_gameplay_activities(self.config)
            if activity.get("type") == "activity_boss"
        )
        with DatabaseUnitOfWork(self.database) as uow:
            uow.executemany(
                "INSERT INTO activity_boss_damage(activity_key,user_id,total_damage) "
                "VALUES(?,?,?)",
                ((activity["key"], "user-1", 20), (activity["key"], "user-2", 10)),
            )
        with (
            patch.object(activity_boss, "load_config", return_value=self.config),
            patch.object(
                activity_boss, "get_gameplay_activities", return_value=[activity]
            ),
            patch.object(activity_boss, "DB_PATH", self.database),
            patch.object(
                activity_boss,
                "resolve_daohao_batch",
                return_value={"user-1": "甲", "user-2": "乙"},
            ) as resolve_batch,
            patch.object(activity_boss, "resolve_daohao", side_effect=AssertionError),
        ):
            text = activity_boss.build_boss_rank_text(activity["boss_name"])

        resolve_batch.assert_called_once_with(["user-1", "user-2"])
        self.assertIn("甲 伤害 20", text)
        self.assertIn("乙 伤害 10", text)

    def test_batch_daohao_lookup_does_not_query_each_missing_user(self) -> None:
        class MessageStore:
            def __init__(self):
                self.calls = []

            def _read_query(self, sql, params, *, dict_row):
                self.calls.append((sql, params, dict_row))
                return [{"user_id": "user-1", "user_name": "甲"}]

        store = MessageStore()
        with patch(
            "nonebot_plugin_xiuxian_2.features.activity.activity_storage._sql_message",
            return_value=store,
        ):
            names = resolve_daohao_batch(["user-1", "user-2", "user-1"])

        self.assertEqual(names, {"user-1": "甲", "user-2": "user-2"})
        self.assertEqual(len(store.calls), 1)


    def test_personal_gameplay_uses_one_snapshot_for_all_progress(self) -> None:
        from nonebot_plugin_xiuxian_2.features.activity.activity_rules import (
            get_gameplay_activities,
        )

        application = ActivityReadModelApplication(self.database, config_loader=lambda: self.config)
        activities = {a["type"]: a for a in get_gameplay_activities(self.config)}
        collect = activities["collect_words"]
        points = activities["event_points"]
        boss = activities["activity_boss"]
        point_rule = next(r for r in points["event_rules"] if r.get("daily_limit") and r.get("event") == "work")
        now = application.clock.now().astimezone().replace(tzinfo=None)
        today = now.strftime("%Y-%m-%d")
        with DatabaseUnitOfWork(self.database) as uow:
            uow.execute("INSERT INTO activity_collect_pity_state(activity_key,user_id,event_key,miss_count) VALUES(?,?,?,?)", (collect["key"], "user-1", collect["drop_events"][0], 5))
            uow.execute(
                "INSERT INTO activity_collect_inventory(activity_key,user_id,word_char,count) VALUES(?,?,?,?)",
                (collect["key"], "user-1", "福", 2),
            )
            uow.execute("INSERT INTO activity_point_balance(activity_key,user_id,points,total_points) VALUES(?,?,?,?)", (points["key"], "user-1", 35, 50))
            uow.execute("INSERT INTO activity_point_event_log(activity_key,user_id,event_key,points,record_date) VALUES(?,?,?,?,?)", (points["key"], "user-1", point_rule["event"], 30, today))
            uow.execute("INSERT INTO activity_boss_state(activity_key,hp_left,max_hp) VALUES(?,?,?)", (boss["key"], 750, 1000))
            uow.execute("INSERT INTO activity_boss_damage(activity_key,user_id,total_damage) VALUES(?,?,?)", (boss["key"], "user-1", 1234))
            uow.execute("INSERT INTO activity_boss_fight_log(activity_key,user_id,damage,fight_date,source) VALUES(?,?,?,?,?)", (boss["key"], "user-1", 100, today, "coop"))
        with patch.object(application.repository, "overview_snapshot", wraps=application.repository.overview_snapshot) as snapshot:
            text = application.gameplay_personal_text("user-1")
        self.assertEqual(snapshot.call_count, 1)
        self.assertIn("福×2（共2张）", text)
        self.assertIn(f"保底 5/{collect['pity_threshold']}", text)
        self.assertIn(f"{points['point_name']} 35", text)
        self.assertIn(f"今日 30/{point_rule['daily_limit']}", text)
        self.assertIn("我的伤害 1234", text)
        self.assertIn("今日挑战 1/3", text)

    def test_personal_gameplay_ignores_missing_legacy_inventory_table(self) -> None:
        from nonebot_plugin_xiuxian_2.features.activity.read_model_repository import (
            ActivityReadModelSqlRepository,
        )

        database = Path(self.temp.name) / "legacy.db"
        with DatabaseUnitOfWork(database) as uow:
            uow.execute(
                "CREATE TABLE activity_user(user_id TEXT PRIMARY KEY,sign_days INTEGER,"
                "last_sign_date TEXT,total_sign_days INTEGER)"
            )
        repository = ActivityReadModelSqlRepository(database)
        snapshot = repository.overview_snapshot(
            "user-1",
            "activity-1",
            include_tasks=False,
            include_pass=False,
            collect_activity_keys=[],
            collect_inventory_activity_keys=["collect-1"],
        )
        self.assertEqual(snapshot["collect_inventory"], {})

if __name__ == "__main__":
    unittest.main()
