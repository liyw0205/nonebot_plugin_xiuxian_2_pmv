from __future__ import annotations

import json
import asyncio
import subprocess
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import nonebot
from tests.parameter_assertions import parameter_suite_passed

nonebot.init()


def test_real_array_upgrade_parameters_reach_isolated_database_writes():
    with tempfile.TemporaryDirectory(prefix="xiuxian-dongfu-array-") as directory:
        report = Path(directory) / "report.json"
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "tests.parameter_probe",
                "--group",
                "dongfu-array",
                "--limit-per-group", "2", "--report",
                str(report),
            ],
            cwd=Path(__file__).resolve().parents[1],
            text=True,
            capture_output=True,
            timeout=120,
        )
        payload = json.loads(report.read_text(encoding="utf-8")) if report.exists() else {}
        failures = [row for row in payload.get("results", []) if row["status"] != "pass"]
        assert result.returncode == 0, result.stdout + result.stderr + json.dumps(
            failures, ensure_ascii=False, indent=2
        )
        assert parameter_suite_passed(payload), payload["results"]


def test_array_rejection_reason_and_subject_survive_onebot_and_qq_formatters():
    from nonebot_plugin_xiuxian_2.core.player_reasons import reason_text
    from nonebot_plugin_xiuxian_2.features.dongfu.presentation import dongfu_commands as module
    from nonebot_plugin_xiuxian_2.adapters.nonebot import message_helpers as utils
    from tests.command_probe import make_event

    event = make_event("洞府布阵", "900001", 972170)
    config = SimpleNamespace(
        markdown_status=False, merge_forward_send=1, reference_reply=False,
        message_optimization=False, img=False, at_sender=False,
    )
    markdown_config = SimpleNamespace(
        markdown_status=True, merge_forward_send=4, markdown_id="",
        markdown_button_status=False, reference_reply=False,
        message_optimization=False, img=False, at_sender=False,
    )
    onebot = SimpleNamespace(adapter=SimpleNamespace(get_name=lambda: "OneBot V11"))
    qq = SimpleNamespace(adapter=SimpleNamespace(get_name=lambda: "QQ"))
    expected_reason = "dongfu_array_inventory_write_rejected"
    result = SimpleNamespace(
        status="state_changed", succeeded=False, reason=expected_reason,
        subject="item:21007",
    )
    capture = AsyncMock()
    handler = module.dongfu_array.handlers[0].call
    with (
        patch.object(module, "assign_bot", AsyncMock(return_value=(onebot, "900000"))),
        patch.object(module, "check_user", return_value=(True, {"user_id": "900001"}, "")),
        patch.object(module, "_has_dongfu", return_value=(True, {"built": 1, "array_level": 4, "node_type": "矿脉"})),
        patch.object(module.dongfu_application, "operation_receipt", return_value=None),
        patch.object(module.dongfu_application, "array_upgrade", return_value=result),
        patch.object(module, "handle_send", capture),
    ):
        asyncio.run(handler(bot=onebot, event=event))
    message = capture.await_args.args[2]
    assert "洞府布阵：" in message and reason_text(expected_reason) in message, message
    assert "玄铁阵石" in message, message
    assert "洞府巡山" not in message, message

    for bot, selected_config, use_markdown, fallback in (
        (onebot, config, False, False),
        (qq, config, False, False),
        (qq, markdown_config, True, False),
        (qq, markdown_config, True, True),
    ):
        plain, markdown = AsyncMock(), AsyncMock()
        if fallback:
            markdown.side_effect = RuntimeError("isolated array Markdown failure")
        with (
            patch.object(utils, "XiuConfig", return_value=selected_config),
            patch.object(utils, "handle_send2", plain),
            patch.object(utils, "handle_send_markdown", markdown),
        ):
            asyncio.run(utils.send_msg_handler(bot, event, "洞府布阵", "900000", [message]))
        delivered = markdown if use_markdown and not fallback else plain
        delivered.assert_awaited_once()
        assert reason_text(expected_reason) in delivered.await_args.args[2]
        assert "玄铁阵石" in delivered.await_args.args[2]
