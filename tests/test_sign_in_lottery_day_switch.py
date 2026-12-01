import ast
import asyncio
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

from nonebot_plugin_xiuxian_2.features.sign_in.lottery_application import LotteryApplication
from nonebot_plugin_xiuxian_2.features.sign_in.migrations import apply_lottery
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


def test_actual_lottery_scheduler_switches_view_day_without_deleting_participants(tmp_path):
    database = tmp_path / "lottery.db"
    moment = [datetime(2026, 11, 12, 8, 30)]
    clock = SimpleNamespace(now=lambda: moment[0])
    with DatabaseUnitOfWork(database) as uow:
        uow.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,user_name TEXT,stone INTEGER)")
        uow.execute("INSERT INTO user_xiuxian VALUES('u1','fixture',100)")
        apply_lottery(uow)
    application = LotteryApplication(str(database), clock=clock, random_source=SimpleNamespace(randint=lambda *args: 12345))
    application.settle(operation_id="first", user_id="u1", user_name="fixture", business_date="2026-11-12")
    root = Path(__file__).resolve().parents[1] / "nonebot_plugin_xiuxian_2/features"
    base_source = root / "base/presentation/base_commands.py"
    switch, = [node for node in ast.parse(base_source.read_text()).body
               if isinstance(node, ast.AsyncFunctionDef) and node.name == "reset_lottery_participants"]
    logger = Mock()
    namespace = {"runtime_clock": clock, "_lottery_application": lambda: application, "logger": logger}
    exec(compile(ast.Module(body=[switch], type_ignores=[]), str(base_source), "exec"), namespace)
    scheduler_source = root / "scheduler/presentation/scheduler_commands.py"
    selected = [node for node in ast.parse(scheduler_source.read_text()).body
                if isinstance(node, ast.AsyncFunctionDef) and node.name in {"_run_job", "daily_reset_lottery"}]
    assert len(selected) == 2
    for node in selected:
        node.decorator_list = []
    exec(compile(ast.Module(body=selected, type_ignores=[]), str(scheduler_source), "exec"), namespace)
    with DatabaseUnitOfWork(database) as uow:
        original = uow.query_all("SELECT * FROM lottery_participants")
    moment[0] += timedelta(days=1)
    asyncio.run(namespace["daily_reset_lottery"]())
    assert application.snapshot("2026-11-13").participants == 0
    assert application.snapshot("2026-11-13").pool == 1000000
    asyncio.run(namespace["daily_reset_lottery"]())
    with DatabaseUnitOfWork(database) as uow:
        assert uow.query_all("SELECT * FROM lottery_participants") == original
    assert application.settle(operation_id="second", user_id="u1", user_name="fixture", business_date="2026-11-13").status == "settled"
    assert application.snapshot("2026-11-12").participants == application.snapshot("2026-11-13").participants == 1
