from __future__ import annotations

import asyncio
import re
from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, Literal

from ...core.errors import DomainError
from ...core.messaging import TextReply
from ...core.ports.contracts import CommandContext
from ...core.result import INTENT_MARKDOWN, ReplyPlan
from ..daily.domain import DailyActor
from .cooperative_domain import reject
from .cooperative_messages import failure, help_message, report_message, status_message, withdrawal_message


CooperativeAction = Literal[
    "status", "prepare", "role", "ready", "unready", "enter", "vote", "report",
    "withdraw_preview", "withdraw",
]


@dataclass(frozen=True)
class CooperativeCommand:
    action: CooperativeAction
    options: Mapping[str, Any]

    def __post_init__(self) -> None:
        object.__setattr__(self, "options", MappingProxyType(dict(self.options)))


def parse(text: str, withdraw: bool = False) -> CooperativeCommand:
    parts = text.split()
    options = {}
    if "凭证" in parts:
        index = parts.index("凭证")
        values = parts[index + 1:]
        if len(values) != 3 or not re.fullmatch(r"[a-f0-9]{32}", values[0]) or not all(re.fullmatch(r"[0-9]{1,9}", v) for v in values[1:]):
            reject("arguments_invalid")
        options = {"trial_id": values[0], "version": int(values[1]), "stage": int(values[2])}
        parts = parts[:index]
    if withdraw:
        if not parts:
            return CooperativeCommand("withdraw_preview", {})
        if parts == ["确认"]:
            return CooperativeCommand("withdraw", options)
        reject("arguments_invalid")
    if not parts:
        return CooperativeCommand("status", {})
    actions = {"发起": "prepare", "准备": "ready", "取消准备": "unready", "入场": "enter"}
    if len(parts) == 1 and parts[0] in actions:
        return CooperativeCommand(actions[parts[0]], options)
    if len(parts) == 2 and parts[0] in ("职责", "选择"):
        return CooperativeCommand("role" if parts[0] == "职责" else "vote", dict(options, value=parts[1]))
    if parts[0] == "战报" and len(parts) <= 3 and not options:
        if not all(re.fullmatch(r"[1-9][0-9]{0,2}", p) for p in parts[1:]):
            reject("arguments_invalid")
        return CooperativeCommand("report", {"stage": int(parts[1]) if len(parts) > 1 else None, "page": int(parts[2]) if len(parts) > 2 else 1})
    reject("arguments_invalid")


class CooperativeCommandService:
    """Run cooperative trial commands without a host event or matcher."""

    def __init__(self, application) -> None:
        self.application = application

    async def execute(self, context: CommandContext, command: CooperativeCommand) -> ReplyPlan:
        if not context.user_id:
            return _reply(failure("user_missing", "actor"))
        if not context.account_id:
            return _reply(failure("request_missing", "account"))
        actor = DailyActor(f"{context.platform}:{context.account_id}", context.user_id)
        scene = f"group:{context.group_id}" if context.scene == "group" and context.group_id else "private"
        app = self.application
        action, options = command.action, dict(command.options)
        try:
            if action == "report":
                page = options.pop("page")
                result = await asyncio.to_thread(app.report, actor, scene, **options)
                content = report_message(result, page)
            elif action == "withdraw_preview":
                view = await asyncio.to_thread(app.status, actor, scene)
                if view["status"] == "entry":
                    reject("trial_missing")
                content = withdrawal_message(view)
            else:
                if action == "status":
                    view = await asyncio.to_thread(app.status, actor, scene)
                else:
                    if not context.message_id:
                        return _reply(failure("request_missing"))
                    operation_id = f"cooperative:{actor.namespace}:{actor.user_id}:{context.message_id}"
                    result = await asyncio.to_thread(app.mutate, actor, scene, operation_id, action, **options)
                    view = await asyncio.to_thread(app.status, actor, scene, result["trial_id"])
                # Status queries also drive expired phases and pending settlement.
                if view["status"] in ("voting", "battling", "settling", "preparing", "ready") and view.get("deadline", float("inf")) <= app.now():
                    await asyncio.to_thread(app.advance, view["trial_id"])
                    view = await asyncio.to_thread(app.status, actor, scene, view["trial_id"])
                    if view["status"] == "settling":
                        await asyncio.to_thread(app.advance, view["trial_id"])
                        view = await asyncio.to_thread(app.status, actor, scene, view["trial_id"])
                content = status_message(view, actor.user_id)
        except DomainError as exc:
            reason = "operation_conflict" if "operation_id" in exc.details else exc.details.get("reason", exc.code)
            content = failure(reason, exc.details.get("subject", ""))
        return _reply(content)


def _reply(content: TextReply) -> ReplyPlan:
    return ReplyPlan(content, intent=INTENT_MARKDOWN)


def cooperative_help(text: str) -> ReplyPlan:
    return _reply(failure("arguments_invalid") if text.strip() else help_message())


__all__ = ["CooperativeCommand", "CooperativeCommandService", "cooperative_help", "parse"]
