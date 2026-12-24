from __future__ import annotations

import pytest

from nonebot_plugin_xiuxian_2.features.skins.activity_rewards import sync_activity_rewards
from nonebot_plugin_xiuxian_2.features.skins.application import SkinApplication
from nonebot_plugin_xiuxian_2.features.skins.effects import apply_skin_effect
from nonebot_plugin_xiuxian_2.features.skins.migrations import apply_skins
from nonebot_plugin_xiuxian_2.features.skins.presentation.skins_messages import (
    default_skin_result_message,
    equip_result_message,
    render_catalog,
)
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


@pytest.fixture
def app(tmp_path):
    database = tmp_path / "player.db"
    with DatabaseUnitOfWork(database) as uow:
        apply_skins(uow)
        uow.execute("CREATE TABLE boss_limit(user_id TEXT, integral INTEGER)")
        uow.execute("CREATE TABLE tower(user_id TEXT, score INTEGER)")
        uow.execute("CREATE TABLE title(user_id TEXT, unlocked TEXT)")
    return SkinApplication(database)


def execute_sql(app, statement, params=()):
    with DatabaseUnitOfWork(app.database) as uow:
        return uow.query_all(statement, params)


def test_theme_equips_multiple_categories_and_default_restores_only_one(app):
    app.grant_skin(operation_id="g-31000", user_id="u", skin_ref=31000, source="title:30001")
    assert app.grant_skin(operation_id="g2", user_id="u", skin_ref=31000, source="title:30001").status == "already_owned"

    equipped = app.equip_skin("u", "云海问仙")
    assert equipped.status == "applied"
    assert app.get_state("u")["equipped"] == {"修炼": 31000, "存档": 31000, "秘境": 31000, "悬赏令": 31000, "日常": 31000, "宗门": 31000}

    effect = apply_skin_effect({"header": "☁️ 云海", "replacements": {"修炼结束": "☁️ 云海吐纳结束"}}, "修炼结束，增加修为：100")
    assert "☁️" in effect and "100" in effect

    reset = app.use_default_skin("u", "修炼皮肤")
    assert reset.status == "applied"
    assert "修炼" not in app.get_state("u")["equipped"]
    assert app.get_state("u")["equipped"]["存档"] == 31000

    cleared = app.use_default_skin("u")
    assert cleared.status == "applied"
    assert app.get_state("u")["equipped"] == {}
    assert default_skin_result_message(app.use_default_skin("u"))


def test_unowned_single_skin_cannot_be_equipped(app):
    result = app.equip_skin("u", 31001)
    assert result.status == "not_owned"
    assert "还没有获得" in equip_result_message(result)


def test_exchange_spends_once_and_keeps_balance_on_repeated_attempt(app):
    execute_sql(app, "INSERT INTO boss_limit VALUES('u', 5000)")
    first = app.exchange_skin(operation_id="e1", user_id="u", skin_ref=31001)
    assert first.status == "applied"
    assert first.data["balance"] == 2000
    assert app.integral_balances("u")["boss_integral"] == 2000

    again = app.exchange_skin(operation_id="e2", user_id="u", skin_ref=31001)
    assert again.status == "already_owned"
    assert app.integral_balances("u")["boss_integral"] == 2000

    poor = app.exchange_skin(operation_id="e3", user_id="u", skin_ref=31032)
    assert poor.status == "insufficient"
    assert app.integral_balances("u")["boss_integral"] == 2000


def test_activity_sign_in_reward_is_granted_only_at_seven_successful_days(app, tmp_path):
    game = tmp_path / "game.db"
    with DatabaseUnitOfWork(game) as uow:
        uow.execute("CREATE TABLE activity_sign_log(user_id TEXT, sign_date TEXT, reward_status TEXT)")
        for day in range(1, 7):
            uow.execute("INSERT INTO activity_sign_log VALUES(?,?,?)", ("u", f"2026-01-{day:02d}", "success"))
        uow.execute("INSERT INTO activity_sign_log VALUES('u','2026-01-07','failed')")

    assert sync_activity_rewards(app, "u", game_database=game) == ()
    with DatabaseUnitOfWork(game) as uow:
        uow.execute("INSERT INTO activity_sign_log VALUES('u','2026-01-07','success')")
    granted = sync_activity_rewards(app, "u", game_database=game)
    assert 31006 in granted
    assert sync_activity_rewards(app, "u", game_database=game) == ()
    assert 31006 in app.get_state("u")["owned"]


def test_render_catalog_uses_natural_labels(app):
    md_text, plain_text = render_catalog(app.catalog(), owned=(31001,), equipped={"修炼": 31001})
    assert "剑心通明" in md_text and "修炼皮肤" not in md_text
    assert "剑心通明" in plain_text and "修炼" in plain_text


def test_skin_migration_is_registered_for_player_db_only():
    import nonebot_plugin_xiuxian_2.plugin as plugin

    assert any(m.version == "skins.001" for m in plugin.build_migrations())
    player_set = plugin._PLAYER_DATABASE_MIGRATION_VERSIONS
    game_excluded = plugin._GAME_DATABASE_EXCLUDED_MIGRATION_VERSIONS
    assert "skins.001" in player_set
    assert "skins.001" in game_excluded
