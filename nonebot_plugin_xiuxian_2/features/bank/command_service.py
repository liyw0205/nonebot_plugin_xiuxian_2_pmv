from __future__ import annotations

from ...core.errors import ConflictError, DomainError
from ...core.messaging import TextReply
from ...core.player_reasons import reason_text
from ...core.ports import CommandContext
from ...core.result import INTENT_MARKDOWN, ReplyPlan
from .command_replies import render_bank_reply


BANK_HELP = """
**灵庄帮助**
---
**存取**
- 灵庄存灵石 [金额]
> 存入灵石获取利息
- 灵庄取灵石 [金额]
> 取出灵石（自动结算利息）

**会员**
- 灵庄升级会员
> 提升会员等级，增加利息倍率

**查询**
- 灵庄信息
> 查看余额和会员信息
- 灵庄结算
> 手动结算当前利息

> 利息按小时计算；会员等级越高收益越高；存取时会自动结算利息。
> 金额为正整数（不要写小数点、千分位逗号或单位）；灵庄与指令之间可加空格，如 `灵庄 存灵石 1000`。
""".strip()

_HELP_BUTTONS = (
    ("存灵石", "灵庄存灵石"),
    ("取灵石", "灵庄取灵石"),
    ("信息", "灵庄信息"),
)
_ACTION_BUTTONS = {
    "upgrade": (("升级", "灵庄升级会员"), ("信息", "灵庄信息"), ("帮助", "灵庄帮助")),
    "info": (("存灵石", "灵庄存灵石"), ("取灵石", "灵庄取灵石"), ("结算", "灵庄结算")),
}
_MUTATING_MODES = {
    "存灵石": "deposit",
    "取灵石": "withdrawal",
    "升级会员": "upgrade",
    "结算": "interest",
}


class BankCommandService:
    """Translate neutral command context into the existing bank application."""

    def __init__(self, application, bank_levels):
        self.application = application
        self.bank_levels = bank_levels

    def execute(self, context: CommandContext, mode, argument) -> ReplyPlan:
        user_id = str(context.user_id or "").strip()
        if not user_id:
            return self._reply("无法识别当前角色，本次灵庄操作未开始。", "user_missing", "actor")

        mode = str(mode).strip() if mode is not None else None
        action = _MUTATING_MODES.get(mode, "info")
        operation_id = ""
        if mode in _MUTATING_MODES:
            message_id = str(context.message_id or "").strip()
            if not message_id:
                return self._reply(
                    "未取得真实消息编号，本次灵庄操作未开始，请重新发送指令。",
                    "request_missing",
                    "operation",
                )
            operation_id = f"bank-{action}:{message_id}:{user_id}"

        try:
            result = self.application.execute(
                operation_id=operation_id,
                user_id=user_id,
                mode=mode,
                argument=argument,
            )
        except ConflictError as exc:
            return self._reply(
                "请求冲突，本次灵庄操作未结算。",
                str(exc.details.get("reason") or "operation_conflict"),
                str(exc.details.get("subject") or "operation"),
            )
        except DomainError as exc:
            reason = str(exc.details.get("reason") or exc.code)
            text = reason_text(reason)
            if not text or exc.code == "currency_precision_unavailable":
                raise
            return self._reply(text, reason, str(exc.details.get("subject") or user_id))

        status = str(result.get("status", "failed"))
        if status == "help":
            return ReplyPlan(
                TextReply((BANK_HELP,), buttons=_HELP_BUTTONS),
                intent=INTENT_MARKDOWN,
            )

        message = render_bank_reply(result, self.bank_levels)
        reason = str(result.get("reason") or "")
        subject = str(result.get("subject") or "")
        success = status in {"applied", "duplicate"} or (
            result.get("action") == "info" and status in {"ok", "account_missing"}
        )
        if not success:
            reason = reason or status
            subject = subject or self._subject(status, user_id)
        buttons = _ACTION_BUTTONS.get(str(result.get("action")), _HELP_BUTTONS)
        return self._reply(message, reason, subject, buttons=buttons)

    @staticmethod
    def _subject(status: str, user_id: str) -> str:
        if status in {"operation_conflict", "receipt_invalid", "needs_reconcile"}:
            return "operation"
        if status == "schema_missing":
            return "bank_schema"
        if status == "user_missing":
            return "actor"
        if status in {"invalid_argument", "invalid_amount", "invalid_mode"}:
            return "argument"
        if status == "max_level":
            return "bank_level"
        if status == "account_invalid":
            return "bank_account"
        return user_id

    @staticmethod
    def _reply(text: str, reason: str = "", subject: str = "", *, buttons=_HELP_BUTTONS) -> ReplyPlan:
        return ReplyPlan(
            TextReply((str(text),), buttons=buttons, reason=reason, subject=subject),
            intent=INTENT_MARKDOWN,
        )


__all__ = ["BANK_HELP", "BankCommandService"]
