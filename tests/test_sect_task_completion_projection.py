from __future__ import annotations

import json
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

from nonebot_plugin_xiuxian_2.features.game_events.migrations import (
    apply_game_event_statistics_player, apply_daily_source_statistics_player,
)
from nonebot_plugin_xiuxian_2.features.sect.application import SectApplication
from nonebot_plugin_xiuxian_2.features.sect.migrations import (
    apply_sect_task_state, apply_sect_task_settlement_operations,
    apply_sect_task_weekly_event_status, apply_sect_weekly,
)
from nonebot_plugin_xiuxian_2.features.title.migrations import apply_title_schema
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger, OutboxStore
from nonebot_plugin_xiuxian_2.infrastructure.database.economy import apply_economy_log
from nonebot_plugin_xiuxian_2.infrastructure.database.message_store import apply_season_rank_schema
from tests.test_daily_history_evidence import history_context


def test_explicit_task_completion_projects_frozen_event_and_recovers_without_host(history_context):
    context = history_context
    moment = datetime(2026, 12, 13, 16, tzinfo=timezone.utc)  # Monday in Shanghai.
    clock = SimpleNamespace(now=lambda: moment)
    period = "2026-12-14"
    exp_reward = 10**25 + 1
    with DatabaseUnitOfWork(context.game) as uow:
        for column, value in (("stone", 1000), ("hp", 500), ("exp", 2000),
                              ("sect_task", 0), ("sect_contribution", 20)):
            uow.execute(f"ALTER TABLE user_xiuxian ADD COLUMN {column} INTEGER DEFAULT {value}")
        for column, value in (("sect_used_stone", 50), ("sect_scale", 100), ("sect_materials", 200)):
            uow.execute(f"ALTER TABLE sects ADD COLUMN {column} INTEGER DEFAULT {value}")
        for migration in (apply_sect_task_state, apply_sect_task_settlement_operations,
                          apply_sect_task_weekly_event_status, apply_sect_weekly,
                          apply_economy_log, apply_season_rank_schema):
            migration(uow)
        OutboxStore().ensure_schema(uow)
        uow.execute("CREATE TABLE season_rank_event_receipts(event_id TEXT PRIMARY KEY,payload_hash TEXT NOT NULL,created_at TEXT NOT NULL)")
        uow.execute("INSERT INTO sect_task_state(user_id,sect_id,task_key,task_data,period,accepted_at,updated_at) "
                    "VALUES('u',1,'trial','{}',?,'now','now')", (period,))
    with DatabaseUnitOfWork(context.player) as uow:
        apply_game_event_statistics_player(uow)
        apply_daily_source_statistics_player(uow)
        apply_title_schema(uow)
        OperationLedger().ensure_schema(uow)
    context.capture.availability_reader = lambda uow, namespace: dict(work=True, sect=True, map=True)
    application = SectApplication(context.game, clock=clock, history_capture=context.capture)
    result = application.settle_task("message-7", "u", 1, period, "stone", 100, exp_reward, 7)
    assert result["status"] == "settled" and result["effects_pending"]
    event_id = result["effects_event_id"]
    with DatabaseUnitOfWork(context.game) as uow:
        frozen = OutboxStore().get(uow, event_id)["payload_json"]
        uow.execute("CREATE TRIGGER refuse_economy BEFORE INSERT ON economy_log BEGIN SELECT RAISE(IGNORE); END")

    # Every retry starts with an empty module cache, so legacy imports cannot hide.
    script = """
import sys, types
from pathlib import Path
package = types.ModuleType('nonebot_plugin_xiuxian_2')
package.__path__ = [str(Path.cwd() / 'nonebot_plugin_xiuxian_2')]
sys.modules[package.__name__] = package
class BlockHostImports:
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in {'nonebot', 'astrbot'} or fullname in {
            'nonebot_plugin_xiuxian_2.paths',
            'nonebot_plugin_xiuxian_2.features.tasks.task_data',
            'nonebot_plugin_xiuxian_2.features.info.statistics_service',
            'nonebot_plugin_xiuxian_2.infrastructure.database.player_data_access',
            'nonebot_plugin_xiuxian_2.infrastructure.database.game_storage',
            'nonebot_plugin_xiuxian_2.infrastructure.observability.economy_log',
        } or fullname.startswith('nonebot_plugin_xiuxian_2.features.activity'):
            raise AssertionError(fullname)
sys.meta_path.insert(0, BlockHostImports())
from nonebot_plugin_xiuxian_2.compatibility.game_event_effects import LegacyGameEventEffects
from nonebot_plugin_xiuxian_2.features.sect.application import SectApplication
from nonebot_plugin_xiuxian_2.features.tasks.application import TaskProgressApplication
from nonebot_plugin_xiuxian_2.features.title.auto_unlock import TitleAutoUnlockApplication
from nonebot_plugin_xiuxian_2.features.title.application import TitleApplication
from nonebot_plugin_xiuxian_2.features.title.eligibility import TitleEligibilityApplication
game, player, event_id, expected = sys.argv[1:]
titles = TitleAutoUnlockApplication(
    title_catalog={'90': {'name': 'Task', 'condition': '宗门任务完成>=1'}}, levels=(),
    eligibility_application=TitleEligibilityApplication(game, player),
    title_application=TitleApplication(player), formatter=lambda titles: '',
)
tasks = TaskProgressApplication(player)
effects = LegacyGameEventEffects(
    game, player, tasks=tasks, sect_application=SectApplication(game),
    title_auto_unlock=titles, season_database=game, explicit_paths=True,
)
assert effects.dispatch(event_id) is (expected == 'sent')
if expected == 'sent':
    assert effects.dispatch(event_id)
"""

    def dispatch(expected):
        completed = subprocess.run(
            [sys.executable, "-c", script, str(context.game), str(context.player), event_id, expected],
            cwd=Path(__file__).resolve().parents[1], capture_output=True, text=True, timeout=30,
        )
        assert completed.returncode == 0, completed.stdout + completed.stderr

    dispatch("pending")
    with DatabaseUnitOfWork(context.game) as uow:
        assert OutboxStore().get(uow, event_id)["status"] == "pending"
        assert uow.query_one("SELECT COUNT(*) AS n FROM economy_log")["n"] == 0
        uow.execute("DROP TRIGGER refuse_economy")
        uow.execute("CREATE TRIGGER refuse_ack BEFORE UPDATE OF status ON domain_outbox "
                    "WHEN NEW.status='sent' BEGIN SELECT RAISE(IGNORE); END")
    dispatch("pending")
    with DatabaseUnitOfWork(context.game) as uow:
        assert OutboxStore().get(uow, event_id)["status"] == "pending"
        assert uow.query_one("SELECT weekly_event_status FROM sect_task_settlement_operations")["weekly_event_status"] == "recorded"
        assert uow.query_one("SELECT created_at FROM economy_log")["created_at"] == "2026-12-14T00:00:00+08:00"
        # Old exact ledger rows retain their time spelling when projection resumes.
        uow.execute("UPDATE economy_log SET created_at='2026-12-14 00:00:00'")
        uow.execute("DROP TRIGGER refuse_ack")
    dispatch("sent")

    with DatabaseUnitOfWork(context.game, read_only=True) as uow:
        event = OutboxStore().get(uow, event_id)
        assert event["status"] == "sent" and event["payload_json"] == frozen
        assert tuple(int(value) for value in uow.query_one(
            "SELECT stone,exp,sect_task,sect_contribution FROM user_xiuxian",
        ).values()) == (900, 2000 + exp_reward, 1, 27)
        economy = uow.query_all("SELECT * FROM economy_log")
        assert len(economy) == 1
        assert (economy[0]["event_id"], economy[0]["created_at"], economy[0]["stone_delta"],
                int(economy[0]["exp_delta"]), economy[0]["sect_contribution_delta"]) == (
                    event_id, "2026-12-14 00:00:00", -100, exp_reward, 7,
                )
        weekly = uow.query_one("SELECT week_key,progress,participants FROM sect_weekly_goal WHERE goal_key='sect_diligence'")
        assert (weekly["week_key"], weekly["progress"], json.loads(weekly["participants"])) == ("2026-W51", 1, {"u": 1})
        assert [(row["mode"], row["score"]) for row in uow.query_all("SELECT mode,score FROM season_rank ORDER BY mode")] == [
            ("monthly", 7), ("quarterly", 7), ("weekly", 7),
        ]
    with DatabaseUnitOfWork(context.player, read_only=True) as uow:
        assert tuple(uow.query_one('SELECT "宗门任务","宗门任务完成" FROM statistics').values()) == (1, 1)
        tasks = uow.query_one("SELECT * FROM xiuxian_tasks WHERE user_id='u'")
        assert (tasks["daily_period"], tasks["weekly_period"]) == (period, "2026-W51")
        assert json.loads(tasks["daily_progress"]) == {"daily_sect_task_complete": 1}
        assert json.loads(tasks["weekly_progress"]) == {"weekly_sect_task_complete": 1}
        assert uow.query_one("SELECT COUNT(*) AS n FROM task_progress_event_operations")["n"] == 1
        assert uow.query_one("SELECT COUNT(*) AS n FROM daily_history_projection_receipts")["n"] == 1
        assert json.loads(uow.query_one("SELECT unlocked FROM title WHERE user_id='u'")["unlocked"]) == ["90"]
