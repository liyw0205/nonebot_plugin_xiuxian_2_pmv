from __future__ import annotations

from datetime import date, timedelta

import nonebot
import pytest

nonebot.init(command_start={""})

from nonebot_plugin_xiuxian_2.features.skins import global_theme as gt
from nonebot_plugin_xiuxian_2.features.skins.application import SkinApplication
from nonebot_plugin_xiuxian_2.features.skins.effects import apply_rank_skin_text, apply_skin_text
from nonebot_plugin_xiuxian_2.features.skins.migrations import (
    apply_skins,
    apply_skins_global_overrides,
    apply_skins_operation_result,
)
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


@pytest.fixture
def env(tmp_path, monkeypatch):
    player_db = tmp_path / "player.db"
    with DatabaseUnitOfWork(player_db) as uow:
        apply_skins(uow)
        apply_skins_operation_result(uow)
        apply_skins_global_overrides(uow)
    gt.configure_global_theme_database(str(player_db))
    gt.set_today_provider_for_tests(date(2026, 12, 24))
    app = SkinApplication(player_db)
    app.grant_skin(operation_id="g1", user_id="u", skin_ref=31001, source="test")  # 剑心通明 single 修炼
    app.grant_skin(operation_id="g2", user_id="u", skin_ref=31000, source="test")  # 云海问仙 theme
    app.equip_skin("u", 31001)
    yield player_db, app
    gt.set_today_provider_for_tests(None)
    gt.configure_global_theme_database("")
    gt.clear_global_theme_cache()


def test_default_empty_means_no_rank_theme_and_personal_skin_used(env):
    _db, _app = env
    rank_text = "【位面境界排行榜 前五十】\n第1位：张三 元婴，修为100万\n"
    assert apply_rank_skin_text(rank_text) == rank_text  # unchanged by default
    # Personal 修炼 skin 剑心通明 applies
    personal_out = apply_skin_text("u", "修炼", "修炼结束，增加修为：100")
    assert "剑心" in personal_out or "剑" in personal_out


def test_day_based_expiry_and_midnight_boundary(env):
    _db, _app = env
    # Setting 3 days on Dec 24 -> end_date Dec 27 (expires at 00:00 on Dec 27)
    res = gt.apply_theme_to_slots(theme_name="新春爆竹", slots=["修炼", "rank"], days=3, batch_id="b-newyear")
    assert res["success"] is True
    assert res["end_date"] == "2026-12-27"
    ov = gt.get_active_override("修炼", use_cache=False)
    assert ov is not None and ov.skin_id == 31011  # 新春爆竹 skin id

    # Dec 26 (one day before end_date): still active
    gt.set_today_provider_for_tests(date(2026, 12, 26))
    assert gt.get_active_override("修炼", use_cache=False) is not None

    # Dec 27 (on end_date): expired at 00:00 immediately, even BEFORE 00:05 job runs
    gt.set_today_provider_for_tests(date(2026, 12, 27))
    assert gt.get_active_override("修炼", use_cache=False) is None
    assert apply_rank_skin_text("【位面境界排行榜 前五十】") == "【位面境界排行榜 前五十】"


def test_global_override_does_not_modify_personal_equipment_and_restores_after_clear(env):
    _db, app = env
    # Personal is 剑心通明 (31001) on 修炼
    personal_before = apply_skin_text("u", "修炼", "修炼结束，增加修为：100")
    # Set global 紫霄雷法? Use 青云志 (31005) covering 修炼
    r = gt.set_slot_override("修炼", "青云志", 5)
    assert r["success"] is True
    global_out = apply_skin_text("u", "修炼", "修炼结束，增加修为：100")
    assert global_out != personal_before and "青云" in global_out

    # Personal DB row is untouched!
    assert app.get_state("u")["equipped"]["修炼"] == 31001

    # Clear override -> personal skin comes right back
    res = gt.clear_overrides(slot="修炼")
    assert res["success"] is True
    assert apply_skin_text("u", "修炼", "修炼结束，增加修为：100") == personal_before


def test_rank_theme_replaces_banner_keeps_names_and_scores(env):
    gt.set_slot_override("rank", "中秋拜月", 2)
    text = "【位面境界排行榜 前五十】\n第1位：张三 化神境，修为999亿\n第2位：李四 元婴，修为88亿\n"
    out = apply_rank_skin_text(text)
    assert "中秋拜月" in out
    assert "张三" in out and "李四" in out and "999" in out or "999亿" in out


def test_daily_cleanup_removes_only_expired(env):
    gt.apply_theme_to_slots(theme_name="中秋拜月", slots=["存档"], days=1, batch_id="b1")
    gt.apply_theme_to_slots(theme_name="新春爆竹", slots=["日常"], days=5, batch_id="b2")
    # Move forward to next day: end_date of b1 is Dec 25, today Dec 25 -> expired
    gt.set_today_provider_for_tests(date(2026, 12, 25))
    removed = gt.cleanup_expired_overrides()
    assert removed == 1
    assert "存档" not in gt.list_active_overrides()
    assert "日常" in gt.list_active_overrides()


def test_per_day_validation_and_slot_category_matching(env):
    assert gt.compute_end_date(date(2026, 12, 24), 1) == "2026-12-25"
    with pytest.raises(ValueError):
        gt.compute_end_date(date(2026, 12, 24), 0)
    # 剑心通明 only covers 修炼, cannot be assigned to 宗门
    bad = gt.set_slot_override("宗门", "剑心通明", 2)
    assert bad["success"] is False
    # Theme batch applying to a personal slot not covered by that theme fails cleanly
    bad2 = gt.apply_theme_to_slots(theme_name="剑心通明", slots=["宗门"], days=2, batch_id="x")
    assert bad2["success"] is False


def test_migration_registered_in_player_db_only():
    import nonebot_plugin_xiuxian_2.plugin as plugin
    assert any(m.version == "skins.003" for m in plugin.build_migrations())
    assert "skins.003" in plugin._PLAYER_DATABASE_MIGRATION_VERSIONS
    assert "skins.003" in plugin._GAME_DATABASE_EXCLUDED_MIGRATION_VERSIONS
