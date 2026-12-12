from __future__ import annotations

from typing import Callable, Protocol

from ...core.errors import DomainError, OperationConflictError
from ...core.messaging import TextReply
from ...core.player_reasons import reason_text
from ...core.ports import CommandContext
from ...core.result import ReplyPlan


class AvatarIdentityApplication(Protocol):
    def get_active_user_id(self, user_id: str) -> str: ...

    def restore_active(self, *, operation_id: str, user_id: str): ...


class AvatarIdentityCommandService:
    def __init__(
        self,
        application: AvatarIdentityApplication,
        *,
        profile_lookup: Callable[[str], dict | None] | None = None,
        initialize: Callable | None = None,
        toggle: Callable | None = None,
    ) -> None:
        self.application = application
        self.profile_lookup = profile_lookup
        self.initialize = initialize
        self.toggle = toggle

    def query(
        self,
        context: CommandContext,
        *,
        group_label: str,
        impersonated_id: str | None = None,
    ) -> ReplyPlan:
        real_user_id = str(context.user_id or "")
        avatar_active_id = self.application.get_active_user_id(real_user_id)
        effective_user_id = impersonated_id or avatar_active_id

        states = []
        if impersonated_id:
            states.append(f"伪装中 -> {impersonated_id}")
        if avatar_active_id != real_user_id:
            states.append(f"化身中 -> {avatar_active_id}")
        if not states:
            states.append("正常（本体）")

        return ReplyPlan(TextReply((
            "你的ID信息如下：\n"
            f"用户ID：{real_user_id}\n"
            f"当前ID：{effective_user_id}\n"
            f"群ID：{group_label}\n"
            f"状态：{'；'.join(states)}",
        )))

    def switch(self, context: CommandContext, text: str = "") -> ReplyPlan:
        main_id = str(context.user_id or "")
        if not main_id:
            return _failure("切换化身", "user_missing", "actor")
        if not str(context.message_id or "").strip():
            return _failure("切换化身", "request_missing", "operation")
        operation_id = f"info:avatar-switch:{context.message_id}:{main_id}"
        restore = str(text or "").strip() in {"本体", "回来", "返回", "切回"}
        action = "初始化化身" if restore else "切换化身"
        try:
            if restore:
                info = self.initialize(main_id, operation_id=operation_id)
                if info.get("operation_status"):
                    return _info_failure(action, info)
                action = "切回本体"
                result = self.application.restore_active(operation_id=operation_id, user_id=main_id)
                if not result.ok:
                    return _failure(action, result.reason or result.status, result.subject)
                return ReplyPlan(TextReply((
                    "🔁 已切回本体！\n当前为【本号】状态\n（后续修仙指令将作用于本号）",
                )))

            if not self.profile_lookup(main_id):
                return ReplyPlan(TextReply((
                    "请先使用【我要修仙】进入修仙世界后再开启身外化身！\n切换回来：身外化身 本体",
                ), reason="user_missing", subject="actor"))
            role, info = self.toggle(main_id, operation_id=operation_id)
            if role is None:
                return _info_failure(action, info)
            if role == "avatar":
                avatar_id = info.get("avatar_id")
                registered = bool(self.profile_lookup(str(avatar_id)))
                extra = (
                    "\n（化身已建档，指令将作用于化身）" if registered else
                    "\n（化身尚未建档：请先对本状态执行【我要修仙】创建化身角色；\n切回本号：身外化身 本体）"
                )
                return ReplyPlan(TextReply((
                    f"✨ 身外化身已启用！\n已从【本号】切换至【化身】\n化身ID：{avatar_id}{extra}",
                )))
            return ReplyPlan(TextReply((
                "🔁 已收回化身，回归本体！\n当前为【本号】状态\n（后续修仙指令将作用于本号）",
            )))
        except OperationConflictError:
            return _failure(action, "operation_conflict", "receipt")
        except DomainError as exc:
            return _failure(action, str(exc.details.get("reason") or exc.code),
                            str(exc.details.get("subject") or ""))


def _info_failure(action: str, info: dict) -> ReplyPlan:
    return _failure(action, info.get("operation_reason") or info["operation_status"],
                    info.get("operation_subject") or "avatar")


def _failure(action: str, reason: str, subject: str) -> ReplyPlan:
    labels = {"actor": "发起方", "avatar": "化身档案", "avatar_id": "化身编号",
              "avatar_initialization_plan": "化身初始化计划", "receipt": "操作回执",
              "operation": "操作请求"}
    text = {"request_missing": "缺少真实消息编号，无法安全切换身份，请重新发送指令。"}.get(reason) or reason_text(reason)
    if not text:
        raise DomainError(reason, "Unmapped avatar rejection", {"reason": reason, "subject": subject})
    label = labels.get(subject, "")
    return ReplyPlan(TextReply((f"{action}：{label + '，' if label else ''}{text}",),
                               reason=reason, subject=subject))


__all__ = ["AvatarIdentityCommandService"]
