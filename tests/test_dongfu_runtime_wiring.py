from __future__ import annotations

import asyncio
from pathlib import Path

from nonebot_plugin_xiuxian_2.bootstrap import build_runtime_context
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.plugin import build_lifecycle
from tests.bootstrap import copy_static_data


def test_dongfu_runtime_keeps_player_database_and_distinguishes_new_user(tmp_path):
    data_dir = tmp_path / "data"
    copy_static_data(Path(__file__).resolve().parents[1] / "data" / "xiuxian", data_dir)
    context = build_runtime_context(data_dir=data_dir, legacy_startup=False)
    lifecycle, _, context = build_lifecycle(context)
    state = asyncio.run(lifecycle.start())
    try:
        assert state.phase.value == "ready", state.error
        application = context.services["dongfu"]
        assert application.repository.player_database == str(context.database.path("player_db"))

        # A user with no projection is a genuine new user and remains absent.
        assert application.status("new-user") is None

        with DatabaseUnitOfWork(context.database.path("player_db"), immediate=True) as uow:
            uow.execute(
                "INSERT INTO dongfu_status(user_id,built) VALUES(?,?)",
                ("existing-user", 1),
            )
        assert application.status("existing-user")["built"] == 1
    finally:
        asyncio.run(lifecycle.shutdown())
