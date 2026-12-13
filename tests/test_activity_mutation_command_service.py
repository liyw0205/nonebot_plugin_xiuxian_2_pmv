from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from nonebot_plugin_xiuxian_2.core.messaging import TextReply
from nonebot_plugin_xiuxian_2.core.errors import DomainError, OperationConflictError
from nonebot_plugin_xiuxian_2.core.ports import CommandContext
from nonebot_plugin_xiuxian_2.features.activity.config_application import ActivityConfigToggleResult
from nonebot_plugin_xiuxian_2.features.activity.mutation_command_service import ActivityMutationCommandService, _USER_ACTIONS


def context(**changes):
    base = CommandContext(
        "nonebot",
        "group",
        user_id="profile-id",
        group_id="group-id",
        account_id="account-id",
        message_id="message-real",
        reply_to_message_id="reference-real",
        event_id="event-not-message",
    )
    return replace(base, **changes)


@pytest.mark.parametrize("action,app_action,operation,query", (
    ("lottery", "draw_activity_lottery", "lottery", "raw"),
    ("community", "claim_community_rewards", "community", "raw"),
    ("stage_claim", "claim_stage_rewards", "stage-claim", "raw"),
    ("claim_all", "claim_activity_rewards", "claim-all", ""),
    ("task_claim", "claim_activity_tasks", "task-claim", "raw"),
    ("pass_claim", "claim_activity_pass_rewards", "pass-claim", "raw"),
    ("sign", "claim_sign", "sign", ""),
    ("rank_claim", "claim_rank_rewards", "rank-claim", "raw"),
    ("collect_exchange", "claim_collect_phrase", "collect-exchange", "raw"),
    ("collect_synthesis", "synthesize_collect_token", "collect-synthesis", "raw"),
    ("point_shop", "claim_point_shop_item", "point-shop", "raw"),
    ("boss_claim", "activity_boss.claim_boss_rewards", "boss-claim", "raw"),
))
def test_existing_application_action_payload_and_operation_key_are_preserved(action, app_action, operation, query):
    application = Mock()
    application.execute.return_value = SimpleNamespace(ok=True, message="done", data={})
    reply = ActivityMutationCommandService(application).execute(context(), action, "raw")
    assert reply.content == TextReply(("done",))
    kwargs = application.execute.call_args.kwargs
    assert kwargs == {
        "operation_id": f"activity:{operation}:profile-id:message-real",
        "user_id": "profile-id",
        "payload": {"action": app_action, **({"query": query} if query else {})},
    }


@pytest.mark.parametrize("query,app_action,operation,app_query", (
    ("  爆竹  ", "activity_boss.use_item_on_boss", "boss-item", "爆竹"),
    ("   ", "activity_boss.fight_cooperative_boss", "boss-coop", None),
))
def test_boss_attack_keeps_legacy_item_dispatch_and_normalization(query, app_action, operation, app_query):
    application = Mock()
    application.execute.return_value = SimpleNamespace(ok=True, message="done", data={})
    ActivityMutationCommandService(application).execute(context(), "boss_attack", query)
    expected = {"action": app_action}
    if app_query is not None:
        expected["query"] = app_query
    assert application.execute.call_args.kwargs == {
        "operation_id": f"activity:{operation}:profile-id:message-real",
        "user_id": "profile-id",
        "payload": expected,
    }


@pytest.mark.parametrize("action,enabled,operation", (
    ("config_open", True, "config-open"),
    ("config_close", False, "config-close"),
))
def test_configuration_actions_preserve_operator_identity_and_operation_key(action, enabled, operation):
    application = Mock()
    application.config.set_enabled_result.return_value = ActivityConfigToggleResult("changed")
    reply = ActivityMutationCommandService(application).execute(context(user_id="superuser"), action, "活动名")
    assert reply.content == TextReply(("changed",))
    application.config.set_enabled_result.assert_called_once_with(
        operation_id=f"activity:{operation}:superuser:message-real",
        enabled=enabled,
        target="活动名",
        operator_id="superuser",
    )


@pytest.mark.parametrize("message,reason,subject", (
    ("同一消息事件不能用于不同的活动配置操作", "operation_conflict", "operation"),
    ("活动配置已更新，请重新载入后再操作", "state_changed", "activity"),
    ("活动配置保存失败：写入冲突", "config_write_conflict", "activity"),
    ("未找到活动：不存在的活动", "activity_not_found", "activity"),
))
def test_configuration_rejections_keep_specific_reason_and_subject(message, reason, subject):
    application = Mock()
    application.config.set_enabled_result.return_value = ActivityConfigToggleResult(message, reason, subject)
    reply = ActivityMutationCommandService(application).execute(context(), "config_open", "不存在的活动")
    assert reply.content == TextReply((message,), reason=reason, subject=subject)


def test_missing_message_id_never_falls_back_to_event_or_reference_id_or_calls_application():
    application = Mock()
    reply = ActivityMutationCommandService(application).execute(
        context(message_id=None), "claim_all"
    )
    assert reply.content.reason == "request_missing"
    assert reply.content.subject == "operation"
    assert "真实消息编号" in reply.content.lines[0]
    application.execute.assert_not_called()


def test_missing_player_keeps_actor_reason_and_does_not_start_application():
    application = Mock()
    reply = ActivityMutationCommandService(application).execute(context(user_id=None), "sign")
    assert (reply.content.reason, reply.content.subject) == ("user_missing", "actor")
    application.execute.assert_not_called()


def test_known_rejection_keeps_stored_reason_subject_and_message():
    application = Mock()
    application.execute.return_value = SimpleNamespace(
        ok=False,
        code="rejected",
        message="活动期次已变更。",
        data={"reason": "activity_instance_expired", "subject": "activity", "message": "活动期次已变更。"},
    )
    reply = ActivityMutationCommandService(application).execute(context(), "claim_all")
    assert reply.content.reason == "activity_instance_expired"
    assert reply.content.subject == "activity"
    assert reply.content.lines == ("活动期次已变更。",)


def test_boss_claim_rejection_keeps_legacy_message_without_new_prefix():
    application = Mock()
    application.execute.return_value = SimpleNamespace(
        ok=False,
        message="当前没有可领取的首领奖励。",
        data={"status": "rejected", "message": "当前没有可领取的首领奖励。"},
    )
    reply = ActivityMutationCommandService(application).execute(context(), "boss_claim")
    assert reply.content == TextReply(("当前没有可领取的首领奖励。",))


def test_unknown_mutation_is_not_silently_treated_as_a_command():
    with pytest.raises(ValueError, match="Unknown activity mutation"):
        ActivityMutationCommandService(Mock()).execute(context(), "not-an-activity-action")


@pytest.mark.parametrize("action", (*_USER_ACTIONS, "boss_attack", "config_open", "config_close"))
def test_every_write_without_real_message_id_stops_before_application(action):
    application = Mock()
    reply = ActivityMutationCommandService(application).execute(context(message_id=None), action, "query")
    assert (reply.content.reason, reply.content.subject) == ("request_missing", "operation")
    assert application.mock_calls == []


@pytest.mark.parametrize("error,reason,subject", (
    (DomainError("rejected", "精确余额不可读取", {"reason": "currency_precision_unavailable", "subject": "actor"}),
     "currency_precision_unavailable", "actor"),
    (OperationConflictError("operation", "activity.claim_sign"), "operation_conflict", "operation"),
))
def test_expected_application_errors_keep_concrete_reason_and_subject(error, reason, subject):
    application = Mock()
    application.execute.side_effect = error
    reply = ActivityMutationCommandService(application).execute(context(), "sign")
    assert (reply.content.reason, reply.content.subject) == (reason, subject)
    assert reply.content.lines == (error.message,)


def test_unknown_application_exception_remains_available_to_host():
    application = Mock()
    error = RuntimeError("private fixture detail")
    application.execute.side_effect = error
    with pytest.raises(RuntimeError) as caught:
        ActivityMutationCommandService(application).execute(context(), "sign")
    assert caught.value is error


def test_only_historical_replayed_rejection_without_reason_is_legacy():
    application = Mock()
    for replayed, reason in ((False, ""), (True, "legacy_rejection")):
        application.execute.return_value = SimpleNamespace(ok=False, message="旧回复", data={}, replayed=replayed)
        reply = ActivityMutationCommandService(application).execute(context(), "sign")
        assert reply.content.reason == reason
        assert reply.content.lines == ("活动签到失败：旧回复",)
