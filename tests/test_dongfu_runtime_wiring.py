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
        game = str(context.database.path("game_db"))
        player = str(context.database.path("player_db"))
        impart = str(context.database.path("impart_db"))
        for key in ("dongfu", "dufang", "past_life", "impart", "impart_pk"):
            assert context.services[key].repository.player_database == player, key
        assert context.services["dufang"].repository.player_stats is not None
        draw = context.services["impart"].repository
        assert (draw.game_database, draw.database) == (game, impart)
        assert context.services["impart_pk"].repository.impart_database == impart
        assert context.services["lunhui"].repository.databases == (player, impart)

        # A user with no projection is a genuine new user and remains absent.
        application = context.services["dongfu"]
        assert application.status("new-user") is None

        with DatabaseUnitOfWork(context.database.path("player_db"), immediate=True) as uow:
            uow.execute(
                "INSERT INTO dongfu_status(user_id,built) VALUES(?,?)",
                ("existing-user", 1),
            )
        assert application.status("existing-user")["built"] == 1
    finally:
        asyncio.run(lifecycle.shutdown())
