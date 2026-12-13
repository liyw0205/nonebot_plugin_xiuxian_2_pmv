from __future__ import annotations

import asyncio
import unittest

from nonebot_plugin_xiuxian_2.core.result import DeliveryResult, ReplyPlan
from nonebot_plugin_xiuxian_2.infrastructure.messaging.reliability import DeliveryError
from nonebot_plugin_xiuxian_2.infrastructure.messaging import DeliveryOutcome, MessageGatewayAdapter
from nonebot_plugin_xiuxian_2.infrastructure.observability import trace_context


class MessageGatewayTests(unittest.TestCase):
    def test_legacy_delivery_outcome_is_a_delivery_result_view(self) -> None:
        outcome = DeliveryOutcome(True, "m-0", request_id="req")

        self.assertIsInstance(outcome, DeliveryResult)
        self.assertEqual(outcome.status, "sent")
        self.assertEqual(outcome.message_id, "m-0")
        self.assertEqual(outcome.to_dict()["request_id"], "req")

    def test_delivery_result_carries_trace_context(self) -> None:
        async def run():
            async def sender(_context, _reply):
                return type("Sent", (), {"message_id": "m-1"})()

            gateway = MessageGatewayAdapter(sender)
            with trace_context(request_id="req-1", operation_id="op-1", job_id="job-1", user_scope="user-1234"):
                outcome = await gateway.send(object(), ReplyPlan("ok"))
            self.assertIsInstance(outcome, DeliveryResult)
            self.assertEqual(outcome.status, "sent")
            self.assertTrue(outcome.ok)
            self.assertEqual(outcome.message_id, "m-1")
            self.assertEqual(outcome.operation_id, "op-1")
            self.assertEqual(outcome.job_id, "job-1")
            self.assertEqual(outcome.user_scope, "us***34")

        asyncio.run(run())

    def test_pending_audit_and_reference_ids_survive_mapping(self) -> None:
        async def run():
            async def sender(_context, _reply):
                return type(
                    "Pending",
                    (),
                    {
                        "status": "pending_audit",
                        "message_id": None,
                        "reference_id": "source-1",
                        "audit_id": "audit-1",
                    },
                )()

            outcome = await MessageGatewayAdapter(sender).send(object(), ReplyPlan("ok"))

            self.assertEqual(outcome.status, "pending_audit")
            self.assertFalse(outcome.ok)
            self.assertEqual(outcome.reference_id, "source-1")
            self.assertEqual(outcome.audit_id, "audit-1")

        asyncio.run(run())

    def test_known_audit_rejection_keeps_reason_and_subject(self) -> None:
        async def run():
            async def sender(_context, _reply):
                raise DeliveryError("audit_rejected", False, RuntimeError("private audit detail"))

            outcome = await MessageGatewayAdapter(sender).send(object(), ReplyPlan("ok"))

            self.assertEqual(outcome.status, "rejected")
            self.assertEqual(outcome.reason, "message failed content audit")
            self.assertEqual(outcome.subject, "message")
            self.assertEqual(outcome.error_code, "audit_rejected")

        asyncio.run(run())

    def test_missing_gateway_and_send_failure_are_explicit(self) -> None:
        async def run():
            unavailable = await MessageGatewayAdapter().send(object(), ReplyPlan("ok"))

            async def failing_sender(_context, _reply):
                raise ConnectionError("transport unavailable")

            failed = await MessageGatewayAdapter(failing_sender).send(object(), ReplyPlan("ok"))

            self.assertEqual(unavailable.status, "failed")
            self.assertEqual(unavailable.error_code, "gateway_unavailable")
            self.assertEqual(failed.status, "failed")
            self.assertEqual(failed.error_code, "ConnectionError")

    def test_gateway_can_propagate_errors_for_existing_failure_contracts(self) -> None:
        async def run():
            async def failing_sender(_context, _reply):
                raise RuntimeError("delivery failed")

            gateway = MessageGatewayAdapter(failing_sender, propagate_errors=True)
            with self.assertRaisesRegex(RuntimeError, "delivery failed"):
                await gateway.send(object(), ReplyPlan("notify"))

        asyncio.run(run())

    def test_delivery_result_keeps_observability_and_diagnostic_details(self) -> None:
        result = DeliveryResult(
            status="sent",
            message_id="m-9",
            elapsed_ms=12,
            request_id="req",
            operation_id="op",
            job_id="job",
            user_scope="us***34",
        )
        failed = DeliveryResult(
            status="failed",
            reason="send_failed",
            subject="send",
            diagnostic_id="diag-123",
        )

        self.assertEqual(
            {key: result.to_dict()[key] for key in ("ok", "message_id", "elapsed_ms", "request_id", "operation_id", "job_id", "user_scope")},
            {
                "ok": True,
                "message_id": "m-9",
                "elapsed_ms": 12,
                "request_id": "req",
                "operation_id": "op",
                "job_id": "job",
                "user_scope": "us***34",
            },
        )
        self.assertEqual(failed.diagnostic_id, "diag-123")
        self.assertEqual(failed.to_dict()["diagnostic_id"], "diag-123")


if __name__ == "__main__":
    unittest.main()
