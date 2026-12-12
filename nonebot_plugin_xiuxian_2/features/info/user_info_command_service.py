from __future__ import annotations

from dataclasses import dataclass
from typing import Awaitable, Callable

from ...core.errors import DomainError
from ...core.messaging import TextReply
from ...core.player_reasons import reason_text
from ...core.ports import CommandContext
from ...core.result import ReplyPlan


@dataclass(frozen=True)
class UserInfoView:
    user_id: str
    details: dict
    text: str
    title_id: str | None


class UserInfoCommandService:
    def __init__(
        self, *, projection: Callable[..., Awaitable[tuple[dict, str]]],
        equipped_title: Callable[[str], str | None], impart_provider: Callable,
    ) -> None:
        self.projection = projection
        self.equipped_title = equipped_title
        self.impart_provider = impart_provider

    async def execute(self, context: CommandContext, *, profile: dict) -> ReplyPlan:
        user_id = str(context.user_id or "")
        if not user_id or str(profile.get("user_id") or "") != user_id:
            return ReplyPlan(TextReply((reason_text("user_missing"),), reason="user_missing", subject="actor"))
        try:
            title_id = self.equipped_title(user_id)
            details, text = await self.projection(
                user_id, user_info=profile, equipped_title_id=title_id,
                impart_provider=self.impart_provider,
            )
        except DomainError as exc:
            reason = str(exc.details.get("reason") or exc.code)
            subject = str(exc.details.get("subject") or "")
            message = reason_text(reason)
            if not message:
                raise
            label = {"player_profile": "玩家档案", "player_impart": "玩家传承属性",
                     "player_natal_treasure": "本命法宝"}.get(subject, "")
            return ReplyPlan(TextReply(((label + "，" if label else "") + message,),
                                       reason=reason, subject=subject))
        return ReplyPlan(UserInfoView(user_id, details, text, title_id))


__all__ = ["UserInfoCommandService", "UserInfoView"]
