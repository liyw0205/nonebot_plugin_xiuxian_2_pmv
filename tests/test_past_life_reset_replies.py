import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import nonebot
import pytest
from nonebot.exception import FinishedException, StopPropagation

nonebot.init()

from nonebot_plugin_xiuxian_2.adapters.nonebot import command_guard, message_helpers
from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.features.past_life.presentation import past_life_commands as past


def invoke(application, send):
    handler = past.reset_past_life_cmd.handlers[0].call
    event = SimpleNamespace(user_id="admin", message_id=1032000, get_user_id=lambda: "admin")
    with patch.object(past, "assign_bot", AsyncMock(return_value=(None, None))), \
            patch.object(past, "past_life_application", application), \
            patch.object(past, "handle_send", send), patch.object(message_helpers, "handle_send", send):
        asyncio.run(handler(None, event, SimpleNamespace(extract_plain_text=lambda: "all")))


@pytest.mark.parametrize("kind", ["operation", "target"])
def test_freeze_reason_and_subject_reach_reply(kind):
    reason = f"past_life_reset_freeze_{kind}_write_rejected"
    application = SimpleNamespace(reset_all_pending=Mock(return_value=None),
                                  reset_all_create=Mock(side_effect=DomainError(reason, "refused", {
                                      "reason": reason, "subject": "fixture-subject"})))
    send = AsyncMock()
    invoke(application, send)
    send.assert_awaited_once()
    reply = send.call_args.args[2]
    assert reason in reply and "fixture-subject" in reply
    assert "成功" not in reply


def test_unknown_create_fault_has_locator_and_original_log():
    fault, send = RuntimeError("isolated freeze fault"), AsyncMock()
    application = SimpleNamespace(reset_all_pending=Mock(return_value=None), reset_all_create=Mock(side_effect=fault))
    with patch.object(command_guard, "report_exception", return_value="reference=freeze-test") as report:
        invoke(application, send)
    assert report.call_args.args[1] is fault
    assert "reference=freeze-test" in send.call_args.args[2]


@pytest.mark.parametrize("flow", [FinishedException(), StopPropagation()])
def test_normal_nonebot_flow_is_not_saved_as_interruption(flow):
    pending = SimpleNamespace(clear_history=False, operation_id="pending", succeeded=True, complete=False)
    application = SimpleNamespace(reset_all_pending=Mock(return_value=pending),
                                  reset_all_batch=Mock(side_effect=flow))
    send = AsyncMock()
    with pytest.raises(type(flow)) as failure:
        invoke(application, send)
    assert failure.value is flow
    send.assert_not_called()


def test_unknown_batch_fault_logs_and_keeps_saved_progress_in_reply():
    pending = SimpleNamespace(clear_history=False, operation_id="pending", succeeded=True, complete=False,
                              processed=1, total=2)
    fault, send = RuntimeError("isolated batch fault"), AsyncMock()
    application = SimpleNamespace(reset_all_pending=Mock(return_value=pending), reset_all_batch=Mock(side_effect=fault))
    with patch.object(past, "report_exception", return_value="reference=batch-test") as report:
        invoke(application, send)
    assert report.call_args.args[1] is fault
    assert "reference=batch-test" in send.call_args.args[2] and "1/2" in send.call_args.args[2]
