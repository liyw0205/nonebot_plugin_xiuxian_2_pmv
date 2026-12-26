from __future__ import annotations

import asyncio
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import nonebot
from tests.parameter_assertions import parameter_suite_passed

nonebot.init()


class DongfuPlantParameterDispatchTests(unittest.TestCase):
    def test_real_planting_parameters_data_recovery_replay_and_clock_offset(self):
        with tempfile.TemporaryDirectory(prefix="xiuxian-dongfu-plant-") as directory:
            report = Path(directory) / "report.json"
            result = subprocess.run(
                [sys.executable, "-m", "tests.parameter_probe", "--group", "dongfu-plant", "--limit-per-group", "2", "--report", str(report)],
                cwd=Path(__file__).resolve().parents[1], text=True, capture_output=True, timeout=180,
            )
            payload = json.loads(report.read_text(encoding="utf-8")) if report.exists() else {}
            failures = [row for row in payload.get("results", []) if row["status"] != "pass"]
            assert result.returncode == 0, result.stdout + result.stderr + json.dumps(failures, ensure_ascii=False, indent=2)
            assert parameter_suite_passed(payload), payload["results"]

    def test_specific_seed_plot_receipt_reasons_reach_message_adapters(self):
        from nonebot_plugin_xiuxian_2.core.errors import DomainError
        from nonebot_plugin_xiuxian_2.core.player_reasons import reason_text
        from nonebot_plugin_xiuxian_2.features.dongfu.presentation import dongfu_commands as module
        from nonebot_plugin_xiuxian_2.adapters.nonebot import message_helpers as utils
        from tests.command_probe import make_event

        event = make_event("洞府种植 1 青灵草种", "900001", 970799)
        handler = module.dongfu_plant.handlers[0].call
        plain_config = SimpleNamespace(markdown_status=False, merge_forward_send=1,
                                       reference_reply=False, message_optimization=False, img=False, at_sender=False)
        markdown_config = SimpleNamespace(markdown_status=True, merge_forward_send=4, markdown_id="",
                                          markdown_button_status=False, reference_reply=False,
                                          message_optimization=False, img=False, at_sender=False)
        onebot = SimpleNamespace(adapter=SimpleNamespace(get_name=lambda: "OneBot V11"))
        qq = SimpleNamespace(adapter=SimpleNamespace(get_name=lambda: "QQ"))
        subjects = [("inventory", f"item:{seed_id}", config["name"]) for seed_id, config in module.SEED_CONFIG.items()]
        subjects.extend((("state", "plot:1", "1号灵田"), ("receipt", "receipt", "种植记录")))
        for part, subject, label in subjects:
            for suffix in ("write_rejected",):
                reason = f"dongfu_plant_{part}_{suffix}"
                capture = AsyncMock()
                with (patch.object(module, "assign_bot", AsyncMock(return_value=(onebot, "900000"))),
                      patch.object(module, "check_user", return_value=(True, {"user_id": "900001"}, "")),
                      patch.object(module.dongfu_application, "operation_receipt",
                                   side_effect=DomainError(reason, reason, {"reason": reason, "subject": subject})),
                      patch.object(utils, "handle_send", capture)):
                    asyncio.run(handler(bot=onebot, event=event))
                capture.assert_awaited_once()
                message = capture.await_args.args[2]
                assert reason_text(reason) in message and label in message
                for bot, config, markdown, fallback in (
                    (onebot, plain_config, False, False), (qq, plain_config, False, False),
                    (qq, markdown_config, True, False), (qq, markdown_config, True, True),
                ):
                    plain, md = AsyncMock(), AsyncMock()
                    if fallback:
                        md.side_effect = RuntimeError("isolated planting Markdown failure")
                    with (patch.object(utils, "XiuConfig", return_value=config),
                          patch.object(utils, "handle_send2", plain),
                          patch.object(utils, "handle_send_markdown", md)):
                        asyncio.run(utils.send_msg_handler(bot, event, "洞府种植", "900000", [message]))
                    delivered = md if markdown and not fallback else plain
                    delivered.assert_awaited_once()
                    assert reason_text(reason) in delivered.await_args.args[2]
                    assert label in delivered.await_args.args[2]
