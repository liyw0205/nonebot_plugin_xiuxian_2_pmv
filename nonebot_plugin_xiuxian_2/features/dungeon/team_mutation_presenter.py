from __future__ import annotations

from ...core.player_reasons import reason_text
from .team_presentation import (
    TeamInviteResponseResult,
    build_invite_response_message,
    build_transfer_team_not_member_message,
    build_transfer_team_self_message,
    build_transfer_team_success_message,
)


_SUBJECT_LABELS = {
    "actor": "发起方",
    "target": "目标方",
    "source": "材料",
    "destination": "目标",
    "receipt": "操作回执",
    "player_profile": "玩家档案",
}


def _format_seconds(seconds: int) -> str:
    hours = seconds // 3600
    minutes = (seconds % 3600) // 60
    seconds %= 60
    if hours > 0:
        return f"{hours}小时{minutes}分{seconds}秒"
    if minutes > 0:
        return f"{minutes}分{seconds}秒"
    return f"{seconds}秒"


def _failure_message(action, result, *, messages=None, subjects=None) -> str:
    code = getattr(result, "reason", "") or result.status
    subject = getattr(result, "subject", "")
    text = (messages or {}).get(code) or reason_text(code)
    if not text:
        raise ValueError(f"unmapped team result status={result.status!r} reason={code!r}")
    label = {str(key): value for key, value in (subjects or {}).items()}.get(str(subject), "")
    if not label:
        label = _SUBJECT_LABELS.get(str(subject), "")
        if str(subject).startswith("item:"):
            label = f"背包物品（ID {str(subject)[5:]}）"
        if str(subject).startswith("plot:") and str(subject)[5:].isdigit():
            label = str(subject)[5:] + "号灵田"
    return f"{action}：{label + '，' if label else ''}{text}"


class TeamMutationPresenter:
    """Render team results using an injected profile reader and failure formatter."""

    def __init__(self, profile_reader, failure=None):
        self.profile_reader = profile_reader
        self.failure = _failure_message if failure is None else failure

    def mutation(self, action: str, result) -> str:
        if action not in {"create", "invite", "join", "reject", "transfer"}:
            raise ValueError(f"unsupported team mutation action: {action}")
        if result.status not in {"applied", "duplicate"} and getattr(result, "reason", ""):
            label = {
                "create": "创建队伍", "invite": "邀请组队", "join": "同意组队",
                "reject": "拒绝组队", "transfer": "转移队长",
            }[action]
            if result.reason == "operation_conflict" and getattr(result, "subject", "") == "operation":
                return self.failure(label, result)
            subjects = {}
            if action == "create" and getattr(result, "subject", ""):
                subjects[result.subject] = f"队伍【{result.team_name or result.team_id}】"
            if action == "invite" and getattr(result, "subject", ""):
                if result.reason.startswith("dungeon_team_invite_expiry_"):
                    subjects[result.subject] = f"旧邀请【{result.subject}】"
                else:
                    target = self.profile_reader.get_user_info_with_id(result.target_id) or {}
                    subjects[result.subject] = f"被邀请者【{target.get('user_name', result.target_id)}】"
            if action == "join" and getattr(result, "subject", ""):
                if result.reason.startswith("dungeon_team_join_invite_"):
                    subjects[result.subject] = f"邀请【{result.subject}】"
                elif result.reason.startswith("dungeon_team_join_cooldown_"):
                    target = self.profile_reader.get_user_info_with_id(result.target_id) or {}
                    subjects[result.subject] = f"入队玩家【{target.get('user_name', result.target_id)}】"
                else:
                    subjects[result.subject] = f"队伍【{result.team_name or result.team_id}】"
            if action == "reject" and getattr(result, "subject", ""):
                subjects[result.subject] = f"邀请【{result.subject}】"
            if action == "transfer" and getattr(result, "subject", ""):
                subjects[result.subject] = f"队伍【{result.team_name or result.team_id}】"
            return self.failure(label, result, subjects=subjects)
        target_info = self.profile_reader.get_user_info_with_id(result.target_id) or {}
        target_name = target_info.get("user_name", result.target_id or "指定用户")
        if action == "create":
            if result.status in {"applied", "duplicate"}:
                return (
                    f"🎉 队伍【{result.team_name}】创建成功！\n队伍ID：{result.team_id}\n"
                    f"📢 使用【邀请组队 道号】来邀请其他人加入！"
                )
            messages = {
                "group_required": "组队功能只能在群聊中使用！",
                "user_missing": "未找到道友数据，创建队伍失败！",
                "user_has_team": "你已经在一个队伍中了，请先退出当前队伍！",
                "session_active": "副本探索会话进行中，无法创建队伍！",
            }
            if result.status == "cooldown_active":
                return f"你当前处于组队冷却中，剩余：{_format_seconds(result.cooldown_seconds)}，不可创建队伍。"
            return messages.get(result.status) or self.failure("创建队伍", result)
        if action == "invite":
            if result.status in {"applied", "duplicate"}:
                return f"📨 已向{target_name}发送组队邀请，等待对方回应..."
            messages = {
                "group_required": "组队功能只能在群聊中使用！",
                "target_missing": "未找到指定的用户，请检查道号或艾特是否正确！",
                "user_missing": "目标用户信息异常，无法发送邀请！",
                "team_disbanded": "你还没有创建或加入任何队伍！",
                "actor_not_leader": "只有队长才能邀请成员！",
                "team_full": "队伍已满，无法邀请新成员！",
                "user_has_team": f"{target_name}已有队伍！",
                "invite_pending": "对方已有待处理的组队邀请，请稍后再试！",
                "session_active": "副本探索会话进行中，无法变更队伍！",
            }
            if result.status == "cooldown_active":
                return f"{target_name}当前处于组队冷却中（剩余{_format_seconds(result.cooldown_seconds)}），不可被邀请。"
            return messages.get(result.status) or self.failure("邀请组队", result)
        if action == "join":
            if result.status in {"applied", "duplicate"}:
                leader = self.profile_reader.get_user_info_with_id(result.leader_id) or {}
                return build_invite_response_message(TeamInviteResponseResult(
                    "joined", team_name=result.team_name,
                    leader_name=leader.get("user_name", result.leader_id),
                    member_count=result.member_count, max_members=result.max_members,
                ))
            messages = {
                "invite_invalid": "没有有效的待处理组队邀请！",
                "wrong_group": f"此邀请是在群{result.group_id}发出的，请在该群或私聊中进行操作。",
                "team_disbanded": "该队伍已解散！",
                "user_has_team": "你已经在一个队伍中了，无法接受邀请！",
                "team_full": "该队伍已满员！",
                "session_active": "副本探索会话进行中，无法变更队伍！",
            }
            if result.status == "cooldown_active":
                return "你当前处于组队冷却中，无法加入队伍！"
            return messages.get(result.status) or self.failure("加入队伍", result)
        if action == "reject":
            if result.status in {"applied", "duplicate"}:
                return build_invite_response_message(TeamInviteResponseResult("rejected"))
            if result.status == "wrong_group":
                return f"此邀请是在群{result.group_id}发出的，请在该群或私聊中进行操作。"
            return self.failure("拒绝组队", result, messages={"invite_invalid": "没有有效的待处理组队邀请。"})
        if action == "transfer":
            if result.status in {"applied", "duplicate"}:
                return build_transfer_team_success_message(target_name)
            return {
                "team_missing": "你不在任何队伍中！",
                "actor_not_leader": "只有队长才能转移队长职位！",
                "self_target": build_transfer_team_self_message(),
                "target_not_member": build_transfer_team_not_member_message(),
                "session_active": "副本探索会话进行中，无法变更队伍！",
            }.get(result.status) or self.failure("转移队长", result)
        raise ValueError(f"unsupported team mutation action: {action}")

    def exit(self, action: str, result) -> str:
        if action not in {"leave", "kick", "disband"}:
            raise ValueError(f"unsupported team exit action: {action}")
        if result.status not in {"applied", "duplicate"} and getattr(result, "reason", ""):
            if result.reason == "operation_conflict" and getattr(result, "subject", "") == "operation":
                return self.failure("退出队伍", result)
            if action == "disband" and getattr(result, "subject", ""):
                if result.reason.startswith("dungeon_team_disband_cooldown_"):
                    subjects = {result.subject: f"队伍成员【{result.subject}】"}
                elif result.reason.startswith("dungeon_team_disband_invite_"):
                    subjects = {result.subject: f"邀请【{result.subject}】"}
                else:
                    subjects = {result.subject: f"队伍【{result.team_name or result.team_id}】"}
                return self.failure("解散队伍", result, subjects=subjects)
            if action == "kick" and getattr(result, "subject", ""):
                if result.reason.startswith("dungeon_team_kick_cooldown_"):
                    subjects = {result.subject: "被移除队员"}
                elif result.reason.startswith("dungeon_team_kick_invite_"):
                    subjects = {result.subject: f"邀请【{result.subject}】"}
                else:
                    subjects = {result.subject: f"队伍【{result.team_name or result.team_id}】"}
                return self.failure("踢出队伍", result, subjects=subjects)
            if action == "leave" and getattr(result, "subject", ""):
                if result.reason.startswith("dungeon_team_leave_cooldown_"):
                    subjects = {result.subject: "离队玩家"}
                elif result.reason.startswith("dungeon_team_leave_invite_"):
                    subjects = {result.subject: f"邀请【{result.subject}】"}
                else:
                    subjects = {result.subject: f"队伍【{result.team_name or result.team_id}】"}
                return self.failure("离开队伍", result, subjects=subjects)
            return self.failure("退出队伍", result)
        if result.status not in {"applied", "duplicate"}:
            return {
                "team_missing": "你不在任何队伍中！",
                "actor_not_member": "你不在任何队伍中！",
                "actor_not_leader": "只有队长才能执行此操作！",
                "target_not_member": "该成员不在你的队伍中！",
                "self_target": "不能踢出自己！",
                "session_active": "副本探索会话进行中，无法变更队伍！",
            }.get(result.status) or self.failure("退出队伍", result)
        if action == "leave":
            cooldown = f"\n组队冷却至{result.cooldown_until}。" if result.target_id in result.cooldown_members else ""
            if result.disbanded:
                return f"你已离开队伍【{result.team_name}】，队伍已解散。" + cooldown
            if result.new_leader_id:
                leader = self.profile_reader.get_user_info_with_id(result.new_leader_id) or {}
                return f"你已离开队伍【{result.team_name}】，当前队长为{leader.get('user_name', result.new_leader_id)}。" + cooldown
            return f"你已离开队伍【{result.team_name}】。" + cooldown
        if action == "kick":
            target = self.profile_reader.get_user_info_with_id(result.target_id) or {}
            cooldown = f"\n对方组队冷却至{result.cooldown_until}。" if result.target_id in result.cooldown_members else ""
            return f"已将成员{target.get('user_name', result.target_id)}踢出队伍。" + cooldown
        cooldown = (
            f"\n{len(result.cooldown_members)}名符合冷却条件的队员组队冷却至{result.cooldown_until}。"
            if result.cooldown_members else ""
        )
        return f"队伍【{result.team_name}】已解散。" + cooldown


__all__ = ["TeamMutationPresenter"]
