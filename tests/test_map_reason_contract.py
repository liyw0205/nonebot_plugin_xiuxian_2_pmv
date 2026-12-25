import unittest

import nonebot

nonebot.init()

from nonebot_plugin_xiuxian_2.features.map.schemas import (
    MapExploreSettlementResult,
    MapInteractiveActionResult,
    MapMissionClaimResult,
)
from nonebot_plugin_xiuxian_2.adapters.nonebot.command_guard import result_failure
from nonebot_plugin_xiuxian_2.features.map.presentation.map_commands import _interactive_start_message


class MapReasonContractTests(unittest.TestCase):
    def test_interactive_consumer_uses_reason_instead_of_generic_state_message(self):
        result = MapInteractiveActionResult(
            "state_changed", stamina=8, reason="daily_changed", subject="actor"
        )
        message = _interactive_start_message(result, "采集")
        self.assertIn("今日行动计数与发起时不一致", message)
        self.assertNotIn("节点资源状态已更新", message)

    def test_operation_conflict_and_reward_rejections_are_player_safe(self):
        from nonebot_plugin_xiuxian_2.core.player_reasons import reason_text

        conflict = result_failure(
            "资源结算",
            MapInteractiveActionResult(
                "state_changed", reason="operation_conflict", subject="actor"
            ),
        )
        full = result_failure(
            "探索结算",
            MapExploreSettlementResult(
                "inventory_full", 0, (), reason="inventory_full", subject="actor"
            ),
        )
        incomplete = result_failure(
            "领取地图委托",
            MapMissionClaimResult(
                "not_completed", 0, (), reason="not_completed", subject="actor"
            ),
        )
        self.assertIn(reason_text("operation_conflict"), conflict)
        self.assertIn("背包容量不足", full)
        self.assertIn("尚未完成", incomplete)
        for message in (conflict, full, incomplete):
            self.assertNotIn("SQL", message)
            self.assertNotIn("traceback", message.lower())

    def test_interactive_write_rejections_keep_specific_recovery_reasons(self):
        cases = (
            ("map_interactive_start_receipt_write_rejected", "资源行动记录未能保存", "服务恢复后可重试原指令"),
            ("map_interactive_terminal_cooldown_projection_mismatch", "资源行动冷却与操作不一致", "联系管理员"),
            ("map_interactive_settlement_write_rejected", "资源行动奖励记录未能保存", "行动仍保留"),
            ("map_resource_reward_receipt_projection_mismatch", "奖励记录与本次操作不一致", "本次奖励已撤销"),
        )
        for reason, specific, recovery in cases:
            with self.subTest(reason=reason):
                message = result_failure(
                    "资源行动",
                    MapInteractiveActionResult("state_changed", reason=reason, subject="receipt"),
                )
                self.assertIn(specific, message)
                self.assertIn(recovery, message)
                self.assertNotIn("unmapped result", message)
                self.assertNotIn("SQL", message)


if __name__ == "__main__":
    unittest.main()
