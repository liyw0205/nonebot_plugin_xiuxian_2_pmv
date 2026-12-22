from dataclasses import FrozenInstanceError, replace
from datetime import datetime
from unittest.mock import Mock, call

import pytest

from nonebot_plugin_xiuxian_2.core.ports import CommandContext
from nonebot_plugin_xiuxian_2.features.dungeon.team_application import DungeonTeamApplication
from nonebot_plugin_xiuxian_2.features.dungeon.team_mutation_command_service import DungeonTeamMutationCommandService
from nonebot_plugin_xiuxian_2.features.dungeon.team_repository import (
    TeamExitResult, TeamInviteSnapshot, TeamMutationResult, TeamStateSnapshot,
)


ACTIONS = ("create", "invite", "join", "reject", "leave", "kick", "disband", "transfer")
NOW = datetime(2026, 12, 13, 12, 34, 56)


def context(**changes):
    return replace(CommandContext(
        "fake", "group", user_id="profile", group_id="group", account_id="assigned-account",
        message_id="real-message", reply_to_message_id="real-reference", event_id="event-not-message",
    ), **changes)


def dependencies():
    application = Mock(spec=DungeonTeamApplication)
    application.operation_result.return_value = None
    application.exit_operation_result.return_value = None
    application.team_id_for_user.return_value = "team"
    application.snapshot.return_value = TeamStateSnapshot("team", "Fixture", "profile", ("profile", "target"), 7)
    application.pending_invite.return_value = TeamInviteSnapshot(
        "invite", "team", "leader", "profile", "invite-group", NOW.timestamp() - 1, NOW.timestamp() + 59,
    )
    for action in ("create", "invite", "join", "reject", "transfer"):
        getattr(application, action).return_value = TeamMutationResult(
            "applied", team_id="team", team_name="Fixture", leader_id="leader",
            target_id="target", group_id="group", member_count=2, max_members=4,
        )
    for action in ("leave", "kick", "disband"):
        getattr(application, action).return_value = TeamExitResult(
            "applied", team_id="team", team_name="Fixture", target_id="target",
        )
    clock = Mock()
    clock.now.return_value = NOW
    profiles = Mock()
    profiles.get_user_info_with_id.side_effect = lambda user_id: {"user_id": user_id, "user_name": f"name-{user_id}"}
    profiles.get_user_info_with_name.return_value = {"user_id": "by-name", "user_name": "named-target"}
    return application, clock, profiles, DungeonTeamMutationCommandService(application, clock, profiles)


@pytest.mark.parametrize("action", ACTIONS)
@pytest.mark.parametrize("message_id", (None, "", "   "))
def test_every_write_requires_real_message_identity_before_reading_or_writing(action, message_id):
    application, clock, profiles, service = dependencies()
    response = service.execute(context(message_id=message_id), action, "name", target_id="target")
    assert (response.reply.content.reason, response.reply.content.subject) == ("request_missing", "operation")
    assert "真实消息编号" in response.reply.content.lines[0]
    assert application.mock_calls == clock.mock_calls == profiles.mock_calls == []
    assert response.result is None and not response.notify_target_id and not response.replayed


@pytest.mark.parametrize("action", ACTIONS)
def test_missing_actor_stops_before_dependencies(action):
    application, clock, profiles, service = dependencies()
    response = service.execute(context(user_id=None), action)
    assert (response.reply.content.reason, response.reply.content.subject) == ("user_missing", "actor")
    assert application.mock_calls == clock.mock_calls == profiles.mock_calls == []


@pytest.mark.parametrize("query,name", (("  Named Team  ", "Named Team"), ("   ", "Actor的队伍")))
@pytest.mark.parametrize("group_id,team_id", (("group", "group_real-message"), (None, "private_real-message")))
def test_create_keeps_identity_default_name_and_original_team_key(query, name, group_id, team_id):
    application, clock, profiles, service = dependencies()
    response = service.execute(context(group_id=group_id), "create", query, actor_name="Actor")
    assert application.mock_calls == [call.create(
        "dungeon-team-create:real-message:profile", team_id, name, "profile", group_id,
        "2026-12-13 12:34:56", NOW.timestamp(),
    )]
    assert response.reply.content.buttons == (("邀请组队", "邀请组队"), ("查看队伍", "查看队伍"), ("队伍帮助", "队伍帮助"))
    assert not response.notify_target_id and response.result is application.create.return_value


def test_create_without_supplied_actor_name_uses_injected_profile():
    application, clock, profiles, service = dependencies()
    service.execute(context(), "create")
    assert application.create.call_args.args[2] == "name-profile的队伍"
    assert profiles.get_user_info_with_id.call_args_list[0] == call("profile")


@pytest.mark.parametrize("action", ("invite", "kick", "transfer"))
def test_explicit_mention_precedes_name_lookup(action):
    application, clock, profiles, service = dependencies()
    service.execute(context(), action, " different-name ", target_id="mentioned", actor_name="Actor")
    profiles.get_user_info_with_name.assert_not_called()
    if action == "invite":
        assert application.invite.call_args.args[4] == "mentioned"
    else:
        assert getattr(application, action).call_args.args[2] == "mentioned"


@pytest.mark.parametrize("action", ("invite", "kick", "transfer"))
@pytest.mark.parametrize("profile,target", (({"user_id": 123}, "123"), (None, "")))
def test_plain_target_name_is_trimmed_and_resolved_once(action, profile, target):
    application, clock, profiles, service = dependencies()
    profiles.get_user_info_with_name.return_value = profile
    service.execute(context(), action, "  named-target  ", actor_name="Actor")
    profiles.get_user_info_with_name.assert_called_once_with("named-target")
    if action == "invite":
        assert application.invite.call_args.args[4] == target
        assert application.invite.call_args.args[1] == f"dungeon-team-invite:real-message:profile:{target or 'missing'}"
    else:
        assert getattr(application, action).call_args.args[2] == target


def test_new_invitation_freezes_sixty_seconds_and_origin_route():
    application, clock, profiles, service = dependencies()
    response = service.execute(
        context(), "invite", target_id="target", actor_name="Actor",
        notification_bot_id="origin-account", notification_scene="origin-scene",
    )
    assert application.mock_calls == [
        call.operation_result("dungeon-team-invite:real-message:profile", "invite"),
        call.team_id_for_user("profile"),
        call.invite(
            "dungeon-team-invite:real-message:profile", "dungeon-team-invite:real-message:profile:target",
            "team", "profile", "target", "group", NOW.timestamp() + 60, NOW.timestamp(),
            bot_id="origin-account", source_message_id="real-message", notification_scene="origin-scene",
        ),
    ]
    assert response.notify_target_id == "target"
    assert response.notify_message == "你在群group收到了来自Actor的组队邀请，请在1分钟内回复【同意组队】或【拒绝组队】。"
    assert response.reply.content.buttons == (("查看队伍", "查看队伍"), ("队伍帮助", "队伍帮助"))
    assert not response.replayed


@pytest.mark.parametrize("status", ("duplicate", "group_required", "target_missing"))
def test_non_new_invitation_never_requests_notification(status):
    application, clock, profiles, service = dependencies()
    application.invite.return_value = TeamMutationResult(status, target_id="target")
    response = service.execute(context(), "invite", target_id="target", actor_name="Actor")
    assert response.notify_target_id == response.notify_message == ""


def test_private_invitation_never_notifies_even_if_application_reports_applied():
    application, clock, profiles, service = dependencies()
    response = service.execute(context(group_id=None, scene="private"), "invite", target_id="target", actor_name="Actor")
    assert response.notify_target_id == response.notify_message == ""
    assert application.invite.call_args.kwargs["notification_scene"] == "private"


@pytest.mark.parametrize("action", ("join", "reject"))
@pytest.mark.parametrize("group_id", (None, "current-group"))
@pytest.mark.parametrize("has_invite", (True, False))
def test_invite_response_reads_pending_only_after_receipt_and_keeps_private_group_rules(action, group_id, has_invite):
    application, clock, profiles, service = dependencies()
    if not has_invite:
        application.pending_invite.return_value = None
    response = service.execute(context(group_id=group_id), action)
    invite_id = "invite" if has_invite else ""
    if action == "join":
        expected_group = group_id or ("invite-group" if has_invite else "")
        expected = call.join(
            "dungeon-team-join:real-message:profile", invite_id,
            "team" if has_invite else "", "leader" if has_invite else "",
            "profile", expected_group, NOW.timestamp(),
        )
        assert response.reply.content.buttons == (("查看队伍", "查看队伍"), ("副本信息", "副本信息"), ("队伍帮助", "队伍帮助"))
    else:
        expected = call.reject("dungeon-team-reject:real-message:profile", invite_id, "profile", group_id or "", NOW.timestamp())
        assert response.reply.content.buttons == (("队伍帮助", "队伍帮助"),)
    assert application.mock_calls == [
        call.operation_result(f"dungeon-team-{action}:real-message:profile", action),
        call.pending_invite("profile", NOW.timestamp()), expected,
    ]


@pytest.mark.parametrize("action", ("leave", "kick", "disband", "transfer"))
@pytest.mark.parametrize("missing_team", (False, True))
def test_snapshot_mutations_keep_missing_snapshot_and_three_hour_exit_cooldown(action, missing_team):
    application, clock, profiles, service = dependencies()
    snapshot = application.snapshot.return_value
    team_id = "team"
    if missing_team:
        application.team_id_for_user.return_value = None
        application.snapshot.return_value = None
        team_id = "missing:profile"
        snapshot = TeamStateSnapshot(team_id, "", "", (), 0)
    response = service.execute(context(), action, target_id="target")
    if action == "transfer":
        expected = call.transfer("dungeon-team-transfer:real-message:profile", "profile", "target", snapshot)
        replay_read = call.operation_result("dungeon-team-transfer:real-message:profile", "transfer")
        assert clock.mock_calls == []
    elif action == "kick":
        expected = call.kick("dungeon-team-kick:real-message:profile", "profile", "target", snapshot, "2026-12-13 15:34:56")
        replay_read = call.exit_operation_result("dungeon-team-kick:real-message:profile", "kick", "profile", "target")
    else:
        expected = getattr(call, action)(f"dungeon-team-{action}:real-message:profile", "profile", snapshot, "2026-12-13 15:34:56")
        replay_read = call.exit_operation_result(f"dungeon-team-{action}:real-message:profile", action, "profile")
    assert application.mock_calls == [replay_read, call.team_id_for_user("profile"), call.snapshot(team_id), expected]
    if action in {"leave", "disband"}:
        assert response.reply.content.buttons == (("创建队伍", "创建队伍"), ("队伍帮助", "队伍帮助"))
    elif action == "transfer":
        assert response.reply.content.buttons == (("查看队伍", "查看队伍"), ("探索副本", "探索副本"), ("队伍帮助", "队伍帮助"))


@pytest.mark.parametrize("action", ACTIONS[1:])
def test_historical_receipts_bypass_current_invitation_team_and_clock(action):
    application, clock, profiles, service = dependencies()
    exit_action = action in {"leave", "kick", "disband"}
    if exit_action:
        result = TeamExitResult("duplicate", team_id="historical-team", team_name="Historical", target_id="target")
        application.exit_operation_result.return_value = result
    else:
        result = TeamMutationResult(
            "duplicate", team_id="historical-team", team_name="Historical", target_id="target", group_id="group",
        )
        application.operation_result.return_value = result
    response = service.execute(context(), action, target_id="target", actor_name="Actor")
    assert len(application.mock_calls) == 1
    assert clock.mock_calls == [] and response.result is result and response.replayed
    assert response.notify_target_id == response.notify_message == ""
    if action in {"join", "transfer"}:
        assert response.reply.content.buttons == (("查看队伍", "查看队伍"), ("队伍帮助", "队伍帮助"))


@pytest.mark.parametrize("action", ("invite", "join", "reject", "transfer"))
def test_replay_payload_conflicts_are_specific_and_never_start_new_mutation(action):
    application, clock, profiles, service = dependencies()
    application.operation_result.return_value = TeamMutationResult(
        "duplicate", team_id="old-team", team_name="Old", target_id="old-target", group_id="old-group",
    )
    response = service.execute(context(), action, target_id="changed-target")
    assert (response.reply.content.reason, response.reply.content.subject) == ("operation_conflict", "operation")
    assert len(application.mock_calls) == 1 and clock.mock_calls == []
    assert response.replayed and not response.notify_target_id


@pytest.mark.parametrize("action", ("join", "reject"))
@pytest.mark.parametrize("group_id,replay_group", ((None, "old-group"), ("new-group", "")))
def test_private_and_legacy_missing_group_receipts_remain_replayable(action, group_id, replay_group):
    application, clock, profiles, service = dependencies()
    replay = TeamMutationResult("duplicate", group_id=replay_group)
    application.operation_result.return_value = replay
    response = service.execute(context(group_id=group_id), action)
    assert response.result is replay and not response.reply.content.reason
    assert len(application.mock_calls) == 1 and clock.mock_calls == []


def test_rejected_receipt_does_not_gain_a_cross_group_conflict():
    application, clock, profiles, service = dependencies()
    replay = TeamMutationResult("invite_invalid", group_id="old-group", reason="team_invite_resolved", subject="old-invite")
    application.operation_result.return_value = replay
    response = service.execute(context(), "reject")
    assert response.result is replay
    assert (response.reply.content.reason, response.reply.content.subject) == ("team_invite_resolved", "old-invite")


def test_historical_transfer_without_target_remains_compatible():
    application, clock, profiles, service = dependencies()
    replay = TeamMutationResult("duplicate", team_name="Old", target_id="")
    application.operation_result.return_value = replay
    response = service.execute(context(), "transfer", target_id="current-target")
    assert response.result is replay and not response.reply.content.reason
    assert application.transfer.call_count == 0


@pytest.mark.parametrize("action", ACTIONS)
def test_known_rejections_keep_status_reason_and_exact_subject(action):
    application, clock, profiles, service = dependencies()
    status = "invite_invalid" if action == "reject" else "session_active"
    if action in {"leave", "kick", "disband"}:
        result = TeamExitResult(status, subject="specific-subject")
    else:
        result = TeamMutationResult(status, subject="specific-subject")
    getattr(application, action).return_value = result
    response = service.execute(context(), action, target_id="target", actor_name="Actor")
    assert (response.reply.content.reason, response.reply.content.subject) == (status, "specific-subject")


@pytest.mark.parametrize("action", ACTIONS)
def test_atomic_write_rejections_keep_concrete_reason_and_subject(action):
    application, clock, profiles, service = dependencies()
    reason = f"dungeon_team_{action}_receipt_write_rejected"
    if action in {"leave", "kick", "disband"}:
        result = TeamExitResult("failed", reason=reason, subject="specific-subject")
    else:
        result = TeamMutationResult("failed", reason=reason, subject="specific-subject")
    getattr(application, action).return_value = result
    response = service.execute(context(), action, target_id="target", actor_name="Actor")
    assert (response.reply.content.reason, response.reply.content.subject) == (reason, "specific-subject")
    assert response.result is result


def test_unknown_application_exception_is_left_for_host_error_locator():
    application, clock, profiles, service = dependencies()
    error = RuntimeError("private fixture detail")
    application.create.side_effect = error
    with pytest.raises(RuntimeError) as caught:
        service.execute(context(), "create", "Named Team")
    assert caught.value is error


def test_unknown_action_is_rejected_without_dependencies():
    application, clock, profiles, service = dependencies()
    with pytest.raises(ValueError, match="unknown dungeon team mutation"):
        service.execute(context(), "unsupported")
    assert application.mock_calls == clock.mock_calls == profiles.mock_calls == []


def test_reply_is_frozen_and_does_not_expose_transport_calls():
    application, clock, profiles, service = dependencies()
    response = service.execute(context(), "invite", target_id="target", actor_name="Actor")
    with pytest.raises(FrozenInstanceError):
        response.notify_target_id = "another"
    assert {entry[0] for entry in application.mock_calls} == {"operation_result", "team_id_for_user", "invite"}
