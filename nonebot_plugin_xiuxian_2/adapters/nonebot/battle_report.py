"""Read-only battle report query matchers."""

from __future__ import annotations

from typing import Any

from nonebot.adapters import Bot, Event, Message
from nonebot.exception import MatcherException, ProcessException
from nonebot.params import CommandArg

from ...features.battle_report.manifest import FEATURE
from ...infrastructure.observability.player_logs import log_message
from .command_guard import report_exception, result_failure
from .matchers import on_command
from .message_helpers import handle_send


def register_battle_report_matchers(driver: Any, holder: dict) -> tuple[Any, ...]:
    marker = "_xiuxian_battle_report_matchers"
    existing = getattr(driver, marker, None)
    if existing is not None:
        return existing

    matchers = []
    for spec in FEATURE.commands:
        matcher = on_command(
            spec.name, aliases=set(spec.aliases), feature=FEATURE.key, priority=1, block=True
        )

        @matcher.handle()
        async def handle(bot: Bot, event: Event, args: Message = CommandArg()):
            from .player_checks import check_user
            ok, user_info, check_msg = check_user(event)
            if not ok:
                await handle_send(bot, event, check_msg, md_type="我要修仙")
                return
            user_id = str(user_info["user_id"])
            is_admin = False
            try:
                from nonebot import get_driver
                is_admin = str(event.get_user_id()) in {str(x) for x in get_driver().config.superusers}
            except Exception:
                is_admin = False
            application = holder.get("context").services.get("battle_report") if holder.get("context") else None
            if application is None:
                await handle_send(bot, event, "战报回放功能当前未开启或正在启动，请稍后再试（可联系管理员检查 battle_report_enabled 配置）。")
                return
            from ...features.battle_report.commands import dispatch_battle_report
            try:
                text = await dispatch_battle_report(
                    application, user_id, args.extract_plain_text().strip(), is_admin=is_admin
                )
            except (MatcherException, ProcessException):
                raise
            except Exception as exc:
                detail = report_exception("战报查询", exc, event=event, phase="查询战报")
                msg = detail if isinstance(detail, str) and detail.strip() else "战报查询失败，请稍后重试。"
                await handle_send(bot, event, msg)
                return
            await handle_send(bot, event, text)
            log_message(user_id, f"[战报查询] {args.extract_plain_text().strip()}")

        matchers.append(matcher)

    result = tuple(matchers)
    setattr(driver, marker, result)
    return result
