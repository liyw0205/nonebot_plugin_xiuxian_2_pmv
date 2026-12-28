import asyncio
from contextlib import suppress
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import nonebot
import pytest
from nonebot.exception import FinishedException

nonebot.init()

from nonebot_plugin_xiuxian_2.core.quantity import parse_quantity
from nonebot_plugin_xiuxian_2.features.arena.presentation import arena_commands as arena
from nonebot_plugin_xiuxian_2.features.base.presentation import breakthrough_tribulation as pills
from nonebot_plugin_xiuxian_2.features.tower.presentation import tower_commands as tower


def test_parse_quantity_accepts_only_positive_bounded_decimal_counts():
    assert parse_quantity("1", 1000) == 1
    assert parse_quantity("0010", 1000) == 10
    assert parse_quantity("1000", 1000) == 1000
    for raw in ("", "0", "000", "-1", "+1", "1.0", "1e3", "1001", "9" * 5000, "１"):
        assert parse_quantity(raw, 1000) is None, raw[:20]


def test_parse_quantity_supports_explicit_bounded_minimum():
    assert parse_quantity("2", 10, minimum=2) == 2
    assert parse_quantity("1", 10, minimum=2) is None
    assert parse_quantity("11", 10, minimum=2) is None


@pytest.mark.parametrize("module,matcher,dependency,prefix,limit", [
    (arena, arena.arena_buy_challenge, "arena_application", "", 3),
    (tower, tower.tower_buy, "tower_application", "1999 ", 1000),
    (pills, pills.fusion_destiny_pill, "_pill_fusion_service", "", 10),
    (pills, pills.fusion_destiny_tribulation_pill, "_pill_fusion_service", "", 10),
])
def test_bad_counts_rejected_before_settlement(module, matcher, dependency, prefix, limit):
    bot = SimpleNamespace(self_id="bot")
    event = SimpleNamespace(message_id="bad-count", get_user_id=lambda: "buyer")
    values = ["-2", "0", "1.5", "2 extra", str(limit + 1), "9" * 5000]
    if module is pills:
        values.append("1")
    with (
        patch.object(module, "assign_bot", AsyncMock(return_value=(bot, None))),
        patch.object(module, "check_user", return_value=(True, {"user_id": "buyer"}, "")),
        patch.object(module, dependency) as settlement,
        patch.object(module, "handle_send", AsyncMock()) as send,
    ):
        for raw in values:
            send.reset_mock()
            args = SimpleNamespace(extract_plain_text=lambda: prefix + raw)
            with suppress(FinishedException):
                asyncio.run(matcher.handlers[0].call(bot, event, args))
            send.assert_awaited_once()
            reply = send.call_args.args[2]
            assert "数量" in reply or "购买次数" in reply, reply
            assert not settlement.mock_calls
