"""Real activity matchers must expose structured rejection reasons to players."""

from __future__ import annotations

import asyncio
import json
import sqlite3
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

import nonebot

nonebot.init()

from nonebot_plugin_xiuxian_2.adapters.nonebot import activity_mutations as commands
from nonebot_plugin_xiuxian_2.core.messaging import TextReply
from nonebot_plugin_xiuxian_2.core.result import ReplyPlan
from nonebot_plugin_xiuxian_2.features.activity.application import ActivityApplication
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger
from nonebot_plugin_xiuxian_2.features.activity import service


class ActivityFailureReplyContractTests(unittest.TestCase):
    def _invoke(self, matcher, *, has_args: bool):
        handler = matcher.handlers[0].call
        event = SimpleNamespace(message_id="failure-reason")
        send = AsyncMock()
        args = SimpleNamespace(extract_plain_text=lambda: "不存在的目标")
        reply = ReplyPlan(TextReply(
            ("活动记录保存失败，本次奖励已撤销",),
            reason="activity_redemption_receipt_write_rejected",
            subject="actor",
        ))
        with (
            patch.object(commands, "assign_bot", AsyncMock()),
            patch.object(commands, "_ensure_user", AsyncMock(return_value=(True, {"user_id": "u"}, ""))),
            patch.object(commands, "_mutation_service", return_value=SimpleNamespace(execute=lambda *args: reply)),
            patch.object(commands, "handle_send", send),
        ):
            if has_args:
                asyncio.run(handler("bot", event, args))
            else:
                asyncio.run(handler("bot", event))
        return send.call_args.args[2]

    def test_all_mutating_activity_claim_matchers_keep_reason_and_subject(self):
        for matcher, has_args in (
            (commands.activity_lottery_cmd, True),
            (commands.activity_community_claim_cmd, True),
            (commands.activity_claim_cmd, False),
            (commands.activity_task_claim_cmd, True),
            (commands.activity_pass_claim_cmd, True),
            (commands.activity_sign_cmd, False),
            (commands.activity_stage_claim_cmd, True),
            (commands.activity_rank_claim_cmd, True),
            (commands.activity_exchange_cmd, True),
            (commands.activity_buy_cmd, True),
        ):
            with self.subTest(command=matcher):
                text = self._invoke(matcher, has_args=has_args)
                self.assertIn("活动兑换记录保存失败，本次兑换已撤销", text)
                self.assertNotIn("发起方", text)
                self.assertNotIn("未知错误", text)

    def test_community_rejection_uses_chinese_action_label(self):
        event = SimpleNamespace(message_id="community-rejection")
        send = AsyncMock()
        reply = ReplyPlan(TextReply(
            ("活动期次已变更。",),
            reason="activity_instance_expired",
            subject="activity",
        ))
        with (
            patch.object(commands, "handle_send", send),
        ):
            asyncio.run(commands.send("bot", event, reply, "community"))
        self.assertIn("共建领奖失败：活动期次已变更。", send.call_args.args[2])

    def test_community_matcher_keeps_guarded_exception_reply(self):
        event = SimpleNamespace(message_id="community-guard")
        send = AsyncMock()
        args = SimpleNamespace(extract_plain_text=lambda: "")
        with (
            patch.object(commands, "assign_bot", AsyncMock()),
            patch.object(commands, "_ensure_user", AsyncMock(side_effect=RuntimeError("/private/path/db.sqlite"))),
            patch("nonebot_plugin_xiuxian_2.adapters.nonebot.message_helpers.handle_send", send),
        ):
            asyncio.run(commands.activity_community_claim_cmd.handlers[0].call("bot", event, args))
        text = send.call_args.args[2]
        self.assertIn("共建领奖：", text)
        self.assertNotIn("/private/path", text)

    def test_detailed_service_result_keeps_activity_gate_reason(self):
        with (
            patch.object(service, "load_config", return_value={}),
            patch.object(
                service,
                "activity_runtime_state",
                return_value={"ok": False, "reason": "活动已结束"},
            ),
        ):
            result = service.claim_activity_tasks("u", detailed_result=True)
        self.assertEqual(
            {
                "status": "rejected",
                "reason": "activity_unavailable",
                "subject": "actor",
                "message": "活动已结束",
            },
            result,
        )

    def test_legacy_service_tuple_remains_compatible(self):
        with (
            patch.object(service, "load_config", return_value={}),
            patch.object(
                service,
                "activity_runtime_state",
                return_value={"ok": False, "reason": "活动已结束"},
            ),
        ):
            result = service.claim_activity_tasks("u")
        self.assertEqual((False, "活动已结束"), result)

    def test_application_ledger_replays_the_structured_rejection(self):
        class Repository:
            precision_atomic_actions = frozenset()

            def execute(self, operation_id, user_id, action, request):
                return {
                    "status": "rejected",
                    "reason": "inventory_full",
                    "subject": "actor",
                    "message": "背包空间不足，奖励未领取",
                }

        with tempfile.TemporaryDirectory(prefix="activity-reason-ledger-") as directory:
            database = f"{directory}/activity.db"
            with DatabaseUnitOfWork(database, immediate=True) as uow:
                OperationLedger().ensure_schema(uow)
            application = ActivityApplication(database, repository=Repository())
            first = application.execute(
                operation_id="activity:reason:1",
                user_id="u",
                payload={"action": "claim_activity_tasks", "query": "任务"},
            )
            second = application.execute(
                operation_id="activity:reason:1",
                user_id="u",
                payload={"action": "claim_activity_tasks", "query": "任务"},
            )
            self.assertFalse(first.ok)
            self.assertFalse(second.ok)
            self.assertTrue(second.replayed)
            self.assertEqual(first.data, second.data)
            with sqlite3.connect(database) as connection:
                raw = json.loads(
                    connection.execute(
                        "SELECT result_json FROM operation_ledger"
                    ).fetchone()[0]
                )
            self.assertEqual("inventory_full", raw["data"]["reason"])
            self.assertEqual("actor", raw["data"]["subject"])


if __name__ == "__main__":
    unittest.main()
