import asyncio
import sqlite3
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.core.ports.contracts import CommandContext
from nonebot_plugin_xiuxian_2.core.result import ReplyPlan
from nonebot_plugin_xiuxian_2.features.base.season_reward_command_service import (
    SeasonRewardCommandService,
    parse,
)
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from tests.test_season_reward_cycles import season, five_days, rows, seal


def context(*, message_id="message-real", user_id="profile-42"):
    return CommandContext(
        platform="OneBot V11",
        scene="group",
        user_id=user_id,
        group_id="group-1",
        account_id="account-1",
        message_id=message_id,
        reply_to_message_id="quoted-real",
    )


def test_parser_keeps_current_period_rank_and_page_rules():
    assert parse("claim", "讨伐 2026-11").arguments == ("讨伐", "2026-11")
    assert parse("status", "2026-11").arguments == ("2026-11",)
    assert parse("history", "5").arguments == (5,)
    assert parse("snapshot", "2026-11").arguments == ("2026-11", "讨伐")
    with pytest.raises(DomainError) as failure:
        parse("history", "10001")
    assert failure.value.code == "season_invalid_page"


def test_claim_uses_profile_and_historical_operation_id():
    application = SimpleNamespace(claim=Mock(return_value={
        "status": "completed",
        "period_key": "2026-11",
        "rank_type": "讨伐",
        "rank": 1,
        "title_id": "season_0_0",
        "replayed": False,
    }))
    reply = asyncio.run(SeasonRewardCommandService(application).execute(context(), parse("claim", "讨伐 2026-11")))

    application.claim.assert_called_once()
    actor, operation_id, rank_type, period = application.claim.call_args.args
    assert (actor.namespace, actor.user_id) == ("OneBot V11:account-1", "profile-42")
    assert (operation_id, rank_type, period) == (
        "season:OneBot V11:account-1:profile-42:message-real",
        "讨伐",
        "2026-11",
    )
    assert isinstance(reply, ReplyPlan)
    assert "已领取称号" in reply.content.plain


def test_claim_without_real_message_id_is_rejected_before_application():
    application = SimpleNamespace(claim=Mock())
    reply = asyncio.run(SeasonRewardCommandService(application).execute(
        context(message_id=None), parse("claim", "讨伐")
    ))

    assert reply.content.reason == "season_request_missing"
    assert reply.content.subject == ""
    assert "无法识别这条领奖请求" in reply.content.plain
    application.claim.assert_not_called()


def test_missing_user_identity_is_rejected_before_read_application():
    application = SimpleNamespace(status=Mock())
    reply = asyncio.run(SeasonRewardCommandService(application).execute(
        context(user_id=None), parse("status", "")
    ))

    assert reply.content.reason == "user_missing"
    assert reply.content.subject == "actor"
    assert "无法识别当前角色" in reply.content.plain
    application.status.assert_not_called()


def test_application_rejection_reason_and_subject_survive_reply_plan():
    application = SimpleNamespace(status=Mock(side_effect=DomainError(
        "conflict",
        "fixture conflict",
        {"reason": "season_not_sealed", "subject": "2026-11"},
    )))
    reply = asyncio.run(SeasonRewardCommandService(application).execute(context(), parse("status", "2026-11")))

    assert reply.content.reason == "season_not_sealed"
    assert reply.content.subject == "2026-11"
    assert "2026-11：该月尚未封榜" in reply.content.plain


def test_unknown_application_failure_propagates_to_host_boundary():
    application = SimpleNamespace(status=Mock(side_effect=RuntimeError("secret fixture detail")))
    with pytest.raises(RuntimeError, match="secret fixture detail"):
        asyncio.run(SeasonRewardCommandService(application).execute(context(), parse("status", "")))


def test_real_service_replays_rejection_after_sealing_and_success_after_disable(season):
    service = SeasonRewardCommandService(season.app)
    command = parse("claim", "讨伐 2026-11")
    request = context(message_id="rejected-request", user_id="u")
    original = asyncio.run(service.execute(request, command))
    assert (original.content.reason, original.content.subject) == ("season_not_sealed", "讨伐")
    five_days(season)
    seal(season)
    replayed = asyncio.run(service.execute(request, command))
    assert (replayed.content.reason, replayed.content.subject) == ("season_not_sealed", "讨伐")
    assert rows(season, "season_title_sources", player=True) == []
    accepted = context(message_id="new-request", user_id="u")
    granted = asyncio.run(service.execute(accepted, command))
    assert "已领取称号" in granted.content.plain
    season.enabled = False
    repeated = asyncio.run(service.execute(accepted, command))
    assert "不会重复授予" in repeated.content.plain
    assert len(rows(season, "season_title_sources", player=True)) == 1
    conflict = asyncio.run(service.execute(accepted, parse("claim", "试炼 2026-11")))
    assert conflict.content.reason == "operation_conflict"


@pytest.mark.parametrize("mode", ("IGNORE", "ABORT"))
def test_service_keeps_player_grant_atomic_and_frozen_plan_retryable(season, mode):
    five_days(season)
    seal(season)
    with DatabaseUnitOfWork(season.player) as unit:
        rejection = "RAISE(IGNORE)" if mode == "IGNORE" else "RAISE(ABORT,'fixture grant failure')"
        unit.execute("CREATE TRIGGER reject_receipt BEFORE INSERT ON title_transaction_operations "
                     f"BEGIN SELECT {rejection}; END")
    service = SeasonRewardCommandService(season.app)
    request = context(user_id="u")
    command = parse("claim", "讨伐 2026-11")
    if mode == "IGNORE":
        refused = asyncio.run(service.execute(request, command))
        assert refused.content.reason == "title_grant_receipt_write_rejected"
        assert refused.content.subject == "season_0_0"
        assert "称号发放记录未能保存" in refused.content.plain
    else:
        with pytest.raises(sqlite3.IntegrityError, match="fixture grant failure"):
            asyncio.run(service.execute(request, command))
    assert rows(season, "title", player=True) == []
    assert rows(season, "title_transaction_operations", player=True) == []
    assert rows(season, "season_title_sources", player=True) == []
    assert rows(season, "season_reward_claims")[0]["status"] == "prepared"
    with DatabaseUnitOfWork(season.player) as unit:
        unit.execute("DROP TRIGGER reject_receipt")
    recovered = asyncio.run(service.execute(request, command))
    assert "已领取称号" in recovered.content.plain
    assert len(rows(season, "season_title_sources", player=True)) == 1
