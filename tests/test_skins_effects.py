from __future__ import annotations

from nonebot_plugin_xiuxian_2.features.skins.application import SkinApplication
from nonebot_plugin_xiuxian_2.features.skins.effects import apply_skin_text
from nonebot_plugin_xiuxian_2.features.skins.migrations import apply_skins
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


def test_all_four_categories_change_player_text_only_while_equipped(tmp_path, monkeypatch):
    database = tmp_path / "player.db"
    with DatabaseUnitOfWork(database) as uow:
        apply_skins(uow)
    app = SkinApplication(database)
    from nonebot_plugin_xiuxian_2.features.skins.global_theme import (
        configure_global_theme_database,
        clear_global_theme_cache,
    )
    configure_global_theme_database(str(database))
    clear_global_theme_cache()

    original = {
        "修炼": "修炼结束，共增加修为：100",
        "存档": "道号：云游子",
        "秘境": "秘境完成次数：3\n秘境奖励已发放",
        "悬赏令": "【道友的悬赏令】\n剩余时间：10分钟",
    }
    for category, text in original.items():
        assert apply_skin_text("u", category, text) == text

    app.grant_skin(operation_id="theme-g", user_id="u", skin_ref=31009, source="activity:test")
    assert app.equip_skin("u", 31009).status == "applied"
    for category, text in original.items():
        rendered = apply_skin_text("u", category, text)
        assert rendered != text, category
        assert "🗡️" in rendered or "万剑" in rendered, category

    app.use_default_skin("u")
    for category, text in original.items():
        assert apply_skin_text("u", category, text) == text
    from nonebot_plugin_xiuxian_2.features.skins.global_theme import configure_global_theme_database, clear_global_theme_cache
    configure_global_theme_database("")
    clear_global_theme_cache()
