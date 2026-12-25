from __future__ import annotations

import unittest
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import patch

import nonebot

from nonebot_plugin_xiuxian_2.features.work.reward_application import WorkRewardApplication


nonebot.init()


class WorkRewardApplicationTests(unittest.TestCase):
    def test_both_offer_generators_work_without_top_level_clock_module(self):
        from nonebot_plugin_xiuxian_2.features.work import work_handle

        clock = SimpleNamespace(now=lambda: datetime(2026, 10, 9, 20, tzinfo=timezone.utc))
        # A plugin loaded under src.plugins has no top-level clock module.
        with (
            patch("nonebot_plugin_xiuxian_2.features.work.workmake.workmake", return_value={}),
            patch.object(work_handle, "workmake", return_value={}),
            patch.dict("sys.modules", {"nonebot_plugin_xiuxian_2.infrastructure.clock_parsing": None}),
        ):
            _, offer = WorkRewardApplication().generate_offer(
                user_id="u", user_level="筑基", exp=100, clock=clock, random_source=SimpleNamespace(),
            )
            _, legacy = work_handle.workhandle().do_work(0, persist=False, clock=clock)

        for snapshot in (offer, legacy):
            self.assertEqual(snapshot["refresh_time"], "2026-10-10 04:00:00.000000")

    def test_generation_uses_supplied_profile_and_builds_stable_snapshot(self):
        app = WorkRewardApplication()
        clock = SimpleNamespace(now=lambda: datetime(2026, 10, 9, 12, tzinfo=timezone.utc))
        random_source = SimpleNamespace()
        with patch(
            "nonebot_plugin_xiuxian_2.features.work.workmake.workmake",
            return_value={"采药": [80, 12, 5, 101, "成功", "失败"]},
        ) as workmake:
            task_list, offer = app.generate_offer(
                user_id="u",
                user_level="筑基",
                exp=100,
                clock=clock,
                random_source=random_source,
            )

        workmake.assert_called_once_with("筑基", 100, "筑基", random_source=random_source)
        self.assertEqual(task_list[0][:5], ["采药", 80, 12, 5, 101])
        self.assertEqual(offer["task_order"], ["采药"])
        self.assertEqual(offer["tasks"]["采药"]["award"], 12)

    def test_capture_generation_draws_multiplier_after_offer(self):
        app = WorkRewardApplication()
        clock = SimpleNamespace(now=lambda: datetime(2026, 10, 9, 12, tzinfo=timezone.utc))
        draws = []

        class Random:
            def randint(self, low, high):
                draws.append((low, high))
                return 3

        with patch(
            "nonebot_plugin_xiuxian_2.features.work.workmake.workmake",
            return_value={"采药": [80, 12, 5, 101, "成功", "失败"]},
        ):
            task_list, offer, multiplier = app.generate_capture_offer(
                user_id="u",
                user_level="筑基",
                exp=100,
                clock=clock,
                random_source=Random(),
            )

        self.assertEqual((multiplier, draws), (3, [(2, 5)]))
        self.assertEqual((task_list[0][2], offer["tasks"]["采药"]["award"]), (36, 36))

    def test_settlement_decision_freezes_roll_and_big_success_multiplier(self):
        class Random:
            def randint(self, low, high):
                return 1

            def uniform(self, low, high):
                return 2.0

        decision = WorkRewardApplication().resolve_settlement(
            offer_snapshot={
                "status": 2,
                "tasks": {"采药": {"rate": 100, "award": 10, "item_id": 7}},
            },
            work_name="采药",
            random_source=Random(),
        )
        self.assertEqual(
            (decision.exp_gain, decision.success_kind, decision.item_id),
            (20, "big", 7),
        )


    def test_offer_uses_relative_format_cd_time_without_absolute_package_import(self):
        import ast
        from pathlib import Path
        root = Path(__file__).resolve().parents[1] / "nonebot_plugin_xiuxian_2/features/work"
        for name in ("reward_application.py", "work_handle.py"):
            tree = ast.parse((root / name).read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "__import__":
                    arg = node.args[0]
                    assert not (isinstance(arg, ast.Constant) and str(arg.value).startswith("nonebot_plugin_xiuxian_2"))


if __name__ == "__main__":
    unittest.main()
