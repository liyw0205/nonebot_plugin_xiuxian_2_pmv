from __future__ import annotations

import logging
from dataclasses import replace
from typing import Any, Tuple

from nonebot.exception import MatcherException, ProcessException
from nonebot.params import RegexGroup

from ...core.errors import DomainError
from ...core.messaging import TextReply
from ...core.result import INTENT_MARKDOWN, ReplyPlan
from ...features.bank.bankconfig import get_config
from ...features.bank.command_application import BANK_COMMAND_PATTERN, BankCommandApplication
from ...features.bank.command_service import BANK_HELP, BankCommandService
from ...paths import get_paths
from .command_guard import failure_reply, guard_command, report_exception
from .context import context_from_event
from .cooldown import Cooldown, assign_bot
from .event_bridge import Bot, GroupMessageEvent, PrivateMessageEvent, command_message_id
from .matchers import on_regex
from .message_helpers import handle_send, send_help_message
from .player_checks import check_user


logger = logging.getLogger(__name__)
config = get_config()
BANKLEVEL = config["BANKLEVEL"]
bank_command_application = BankCommandApplication(get_paths().game_db, BANKLEVEL)

bank = on_regex(BANK_COMMAND_PATTERN, priority=9, block=True)


async def send(bot, event, reply: ReplyPlan, *, is_help: bool = False):
    content = reply.content
    if content.reason:
        logger.warning(
            "Bank command rejected: reason=%s subject=%s",
            content.reason,
            content.subject,
        )
    buttons = content.buttons
    try:
        if is_help:
            return await send_help_message(
                bot,
                event,
                content.lines[0],
                **_button_kwargs(buttons),
            )
        return await handle_send(
            bot,
            event,
            content.lines[0],
            md_type="灵庄",
            **_button_kwargs(buttons),
        )
    except Exception:
        logger.exception("Bank reply delivery failed; any committed operation receipt is unchanged")
        raise


def _button_kwargs(buttons):
    result = {}
    for index, (label, command) in enumerate(buttons[:4], start=1):
        result[f"k{index}"] = label
        result[f"v{index}"] = command
    return result


def _command_context(event, bot, user_id: str):
    adapter = bot.adapter.get_name() if getattr(bot, "adapter", None) is not None else "nonebot"
    context = context_from_event(event, platform=adapter, bot=bot).to_command_context()
    return replace(
        context,
        user_id=str(user_id),
        message_id=command_message_id(event) or None,
    )


async def execute(bot, event, args: Tuple[Any, ...]):
    bot, _ = await assign_bot(bot=bot, event=event)
    is_user, user_info, message = check_user(event)
    if not is_user:
        await handle_send(bot, event, message, md_type="我要修仙")
        return None

    mode, argument = args[0], args[1]
    context = _command_context(event, bot, str(user_info["user_id"]))
    service = BankCommandService(bank_command_application, BANKLEVEL)
    try:
        reply = service.execute(context, mode, argument)
    except (MatcherException, ProcessException):
        raise
    except DomainError as exc:
        if exc.code != "currency_precision_unavailable":
            raise
        reply = ReplyPlan(
            TextReply(
                (failure_reply("灵庄", exc),),
                reason=str(exc.details.get("reason") or exc.code),
                subject=str(exc.details.get("subject") or ""),
            ),
            intent=INTENT_MARKDOWN,
        )
    except Exception as exc:
        reply = ReplyPlan(
            TextReply((report_exception("灵庄", exc, event=event),)),
            intent=INTENT_MARKDOWN,
        )

    await send(bot, event, reply, is_help=reply.content.lines == (BANK_HELP,))
    return reply


@bank.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("灵庄")
async def bank_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Tuple[Any, ...] = RegexGroup()):
    await execute(bot, event, args)
    await bank.finish()


__all__ = ["BANKLEVEL", "bank", "bank_", "bank_command_application", "execute", "send"]
