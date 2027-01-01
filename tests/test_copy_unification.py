from __future__ import annotations

import asyncio
from pathlib import Path
from unittest.mock import AsyncMock, patch

import nonebot

nonebot.init()

import pytest

from nonebot_plugin_xiuxian_2.core.player_reasons import REASONS, reason_text
from nonebot_plugin_xiuxian_2.adapters.nonebot.command_guard import GENERIC_FAILURE_TEXT
from nonebot_plugin_xiuxian_2.core.number_format import number_to


ROOT = Path(__file__).resolve().parents[1] / "nonebot_plugin_xiuxian_2"


def _read(rel: str) -> str:
    return (ROOT / rel).read_text(encoding="utf-8")


class TestD1ReasonCatalog:
    def test_supplemental_reasons_are_present_and_clean(self) -> None:
        for code in ("not_unlocked", "permission_denied", "max_level", "mp_insufficient", "sect_not_found"):
            text = reason_text(code)
            assert text and code not in text
            assert "SELECT" not in text and "定位号" not in text

    def test_state_changed_stays_out_of_reasons_for_context_hints(self) -> None:
        assert "state_changed" not in REASONS


class TestD2CommonRejectionWording:
    def test_stone_insufficient_and_user_missing_unified_with_next_steps(self) -> None:
        stone = reason_text("stone_insufficient")
        assert stone.startswith("灵石不足") and ("签到" in stone or "悬赏" in stone)
        missing = reason_text("user_missing")
        assert "【我要修仙】" in missing and "user_missing" not in missing

    def test_dialect_sites_route_through_reason_text(self) -> None:
        base = _read("features/base/presentation/base_commands.py")
        tianti = _read("features/tianti/presentation/tianti_commands.py")
        assert 'msg = reason_text("stone_insufficient")' in base
        assert 'reason_text("stone_insufficient")' in tianti


class TestD4NoInternalCodeLeak:
    def test_player_failure_templates_do_not_interpolate_raw_status(self) -> None:
        for rel in (
            "features/activity_reward/boss_milestone_claim_application.py",
            "features/activity_reward/boss_rank_claim_application.py",
            "features/activity/activity_boss.py",
            "features/sect/presentation/sect_commands.py",
            "features/admin/presentation/admin_commands.py",
        ):
            src = _read(rel)
            assert "领取失败（{result.status}）" not in src
            assert "加入失败（{result.status}）" not in src
            assert "小黑屋操作失败：{status}" not in src

    def test_boss_milestone_unknown_status_has_chinese_fallback(self) -> None:
        from nonebot_plugin_xiuxian_2.features.activity_reward.boss_milestone_claim_application import (
            ActivityBossMilestoneClaimApplication,
            ActivityBossMilestoneClaimResult,
        )

        outcome = ActivityBossMilestoneClaimApplication._outcome(
            "op-copy", ActivityBossMilestoneClaimResult("weird_internal_state")
        )
        assert "weird_internal_state" not in outcome.message
        assert outcome.message


class TestD5UnifiedFallbackWithReference:
    def test_cooperative_and_growth_share_generic_failure_text(self) -> None:
        for rel in ("adapters/nonebot/cooperative.py", "adapters/nonebot/growth.py"):
            src = _read(rel)
            assert "GENERIC_FAILURE_TEXT" in src
            assert "（定位号：{reference}）" in src

    def test_cooperative_exception_reply_has_reference_without_leak(self) -> None:
        from nonebot_plugin_xiuxian_2.adapters.nonebot import cooperative

        sent = []
        async def fake_send(bot, event, plan):
            sent.append(plan)

        with patch.object(cooperative, "assign_bot", side_effect=RuntimeError("secret sql detail")), patch.object(cooperative, "send", fake_send):
            asyncio.run(cooperative.execute(None, object(), "选择"))
        text = sent[0].content.plain if hasattr(sent[0], "content") else str(sent[0])
        assert GENERIC_FAILURE_TEXT in text and "定位号" in text
        assert "secret sql detail" not in text


class TestD9NumberFormatting:
    def test_sign_in_stone_uses_number_to(self) -> None:
        assert "{number_to(sign_result.stone)}块灵石" in _read("features/base/presentation/base_commands.py")
        assert "{number_to(stone)}块灵石" in _read("features/sign_in/application.py")
        assert number_to(123456) != "123456" and "万" in number_to(123456)


class TestC8IconSubset:
    def test_base_template_uses_subset_css_and_all_used_icons_are_covered(self) -> None:
        import re

        web = ROOT / "adapters/web"
        base = (web / "panel_templates/base.html").read_text(encoding="utf-8")
        assert "assets/fontawesome/css/icons.min.css" in base
        mini = (web / "panel_static/assets/fontawesome/css/icons.min.css").read_text(encoding="utf-8")
        assert mini_path_size(web) < 30_000  # down from ~102KB
        missing = []
        for folder in ("panel_templates", "panel_static"):
            for path in (web / folder).rglob("*"):
                if not path.is_file() or path.suffix not in {".html", ".js"}:
                    continue
                text = path.read_text(encoding="utf-8", errors="ignore")
                for name in set(re.findall(r"\bfa-([a-z0-9-]+)\b", text)):
                    if name in {"spin", "pulse", "fw"}:
                        continue
                    if f".fa-{name}:" not in mini:
                        # only flag names that are real icons in all.min.css
                        all_css = (web / "panel_static/assets/fontawesome/css/all.min.css").read_text(encoding="utf-8")
                        if f".fa-{name}:" in all_css:
                            missing.append((str(path.relative_to(web)), name))
        assert missing == []


def mini_path_size(web: Path) -> int:
    return (web / "panel_static/assets/fontawesome/css/icons.min.css").stat().st_size
