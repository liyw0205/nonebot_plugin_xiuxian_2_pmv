from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Literal, Protocol

from ...core.messaging import TextReply
from ...core.ports import Clock, CommandContext
from ...core.result import INTENT_MARKDOWN, ReplyPlan
from .team_application import DungeonTeamApplication
from .team_mutation_presenter import TeamMutationPresenter
from .team_presentation import build_team_invite_private_message
from .team_repository import TeamExitResult, TeamMutationResult, TeamStateSnapshot


TeamMutationAction = Literal[
    "create", "invite", "join", "reject", "leave", "kick", "disband", "transfer",
]
_ACTIONS = frozenset({"create", "invite", "join", "reject", "leave", "kick", "disband", "transfer"})
_EXIT_ACTIONS = frozenset({"leave", "kick", "disband"})
_SUCCESS_STATUSES = frozenset({"applied", "duplicate"})
_TEAM_BUTTONS = (("查看队伍", "查看队伍"), ("队伍帮助", "队伍帮助"))
_CREATE_BUTTONS = (("创建队伍", "创建队伍"), ("队伍帮助", "队伍帮助"))


class TeamProfileReader(Protocol):
    def get_user_info_with_id(self, user_id: str) -> Mapping[str, Any] | None: ...
    def get_user_info_with_name(self, user_name: str) -> Mapping[str, Any] | None: ...


@dataclass(frozen=True)
class TeamMutationReply:
    reply: ReplyPlan
    notify_target_id: str = ""
    notify_message: str = ""
    result: TeamMutationResult | TeamExitResult | None = None
    replayed: bool = False


class DungeonTeamMutationCommandService:
    """Preserve team command orchestration without framework or delivery objects."""

    def __init__(
        self,
        application: DungeonTeamApplication,
        clock: Clock,
        profile_reader: TeamProfileReader,
    ) -> None:
        self.application = application
        self.clock = clock
        self.profile_reader = profile_reader
        self.presenter = TeamMutationPresenter(profile_reader)

    def execute(
        self,
        context: CommandContext,
        action: TeamMutationAction,
        query: str = "",
        *,
        target_id: str = "",
        actor_name: str = "",
        notification_bot_id: str = "",
        notification_scene: str | None = None,
    ) -> TeamMutationReply:
        if action not in _ACTIONS:
            raise ValueError(f"unknown dungeon team mutation: {action}")
        user_id = str(context.user_id or "").strip()
        if not user_id:
            return self._rejected("未找到角色资料。", "user_missing", "actor")
        message_id = str(context.message_id or "").strip()
        if not message_id:
            return self._rejected(
                "未取得真实消息编号，本次操作未开始，请重新发送指令。",
                "request_missing",
                "operation",
            )
        operation_id = f"dungeon-team-{action}:{message_id}:{user_id}"
        group_id = str(context.group_id or "")

        if action == "create":
            team_name = str(query).strip() or f"{self._actor_name(user_id, actor_name)}的队伍"
            team_id = f"{group_id or 'private'}_{operation_id.rsplit(':', 2)[-2]}"
            now = self.clock.now()
            result = self.application.create(
                operation_id, team_id, team_name, user_id, group_id or None,
                now.strftime("%Y-%m-%d %H:%M:%S"), now.timestamp(),
            )
            return self._result_reply(action, result)

        if action in {"invite", "kick", "transfer"}:
            target_id = self._target_id(query, target_id)

        if action in _EXIT_ACTIONS:
            replay = self.application.exit_operation_result(
                operation_id, action, user_id, target_id,
            ) if action == "kick" else self.application.exit_operation_result(operation_id, action, user_id)
        else:
            replay = self.application.operation_result(operation_id, action)
        if replay is not None:
            if action == "invite" and (replay.target_id != target_id or replay.group_id != group_id):
                replay = TeamMutationResult(
                    "state_changed", target_id=target_id, group_id=group_id,
                    reason="operation_conflict", subject="operation",
                )
            elif action == "join" and group_id and replay.group_id and replay.group_id != group_id:
                replay = TeamMutationResult("state_changed", reason="operation_conflict", subject="operation")
            elif (
                action == "reject" and replay.status in _SUCCESS_STATUSES
                and group_id and replay.group_id and replay.group_id != group_id
            ):
                replay = TeamMutationResult("state_changed", reason="operation_conflict", subject="operation")
            elif action == "transfer" and replay.target_id and replay.target_id != target_id:
                replay = TeamMutationResult(
                    "state_changed", team_id=replay.team_id, team_name=replay.team_name,
                    target_id=target_id, reason="operation_conflict", subject="operation",
                )
            return self._result_reply(action, replay, replayed=True)

        if action == "invite":
            team_id = self.application.team_id_for_user(user_id) or ""
            now = self.clock.now().timestamp()
            result = self.application.invite(
                operation_id, f"{operation_id}:{target_id or 'missing'}", team_id,
                user_id, target_id, group_id, now + 60, now,
                bot_id=str(notification_bot_id), source_message_id=message_id,
                notification_scene=context.scene if notification_scene is None else notification_scene,
            )
            response = self._result_reply(action, result)
            if result.status == "applied" and group_id:
                return TeamMutationReply(
                    reply=response.reply,
                    notify_target_id=target_id,
                    notify_message=build_team_invite_private_message(
                        group_id=group_id, inviter_name=self._actor_name(user_id, actor_name),
                    ),
                    result=result,
                )
            return response

        if action in {"join", "reject"}:
            now = self.clock.now().timestamp()
            invite = self.application.pending_invite(user_id, now)
            if action == "join":
                result = self.application.join(
                    operation_id, invite.invite_id if invite else "",
                    invite.team_id if invite else "", invite.inviter_id if invite else "",
                    user_id, group_id or (invite.group_id if invite else ""), now,
                )
            else:
                result = self.application.reject(
                    operation_id, invite.invite_id if invite else "", user_id, group_id, now,
                )
            return self._result_reply(action, result)

        team_id = self.application.team_id_for_user(user_id) or f"missing:{user_id}"
        snapshot = self.application.snapshot(team_id) or TeamStateSnapshot(team_id, "", "", (), 0)
        if action == "transfer":
            result = self.application.transfer(operation_id, user_id, target_id, snapshot)
        else:
            cooldown_until = (self.clock.now() + timedelta(hours=3)).strftime("%Y-%m-%d %H:%M:%S")
            if action == "leave":
                result = self.application.leave(operation_id, user_id, snapshot, cooldown_until)
            elif action == "kick":
                result = self.application.kick(operation_id, user_id, target_id, snapshot, cooldown_until)
            else:
                result = self.application.disband(operation_id, user_id, snapshot, cooldown_until)
        return self._result_reply(action, result)

    def _target_id(self, query: str, target_id: str) -> str:
        if target_id:
            return str(target_id)
        query = str(query).strip()
        if query:
            profile = self.profile_reader.get_user_info_with_name(query)
            if profile:
                return str(profile["user_id"])
        return ""

    def _actor_name(self, user_id: str, actor_name: str) -> str:
        if actor_name:
            return str(actor_name)
        profile = self.profile_reader.get_user_info_with_id(user_id) or {}
        return str(profile.get("user_name", user_id))

    def _result_reply(
        self,
        action: str,
        result: TeamMutationResult | TeamExitResult,
        *,
        replayed: bool = False,
    ) -> TeamMutationReply:
        if action in _EXIT_ACTIONS:
            message = self.presenter.exit(action, result)
        else:
            message = self.presenter.mutation(action, result)
        reason = result.reason or (result.status if result.status not in _SUCCESS_STATUSES else "")
        return TeamMutationReply(
            reply=ReplyPlan(
                TextReply((message,), buttons=self._buttons(action, replayed), reason=reason, subject=result.subject),
                intent=INTENT_MARKDOWN,
            ),
            result=result,
            replayed=replayed,
        )

    @staticmethod
    def _buttons(action: str, replayed: bool) -> tuple[tuple[str, str], ...]:
        if action == "create":
            return (("邀请组队", "邀请组队"), *_TEAM_BUTTONS)
        if action == "reject":
            return (("队伍帮助", "队伍帮助"),)
        if action in {"leave", "disband"}:
            return _CREATE_BUTTONS
        if action == "join" and not replayed:
            return (("查看队伍", "查看队伍"), ("副本信息", "副本信息"), ("队伍帮助", "队伍帮助"))
        if action == "transfer" and not replayed:
            return (("查看队伍", "查看队伍"), ("探索副本", "探索副本"), ("队伍帮助", "队伍帮助"))
        return _TEAM_BUTTONS

    @staticmethod
    def _rejected(message: str, reason: str, subject: str) -> TeamMutationReply:
        return TeamMutationReply(ReplyPlan(TextReply((message,), reason=reason, subject=subject)))


__all__ = ["DungeonTeamMutationCommandService", "TeamMutationAction", "TeamMutationReply", "TeamProfileReader"]
