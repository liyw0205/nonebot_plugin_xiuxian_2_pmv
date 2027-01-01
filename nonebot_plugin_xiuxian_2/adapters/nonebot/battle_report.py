"""Read-only battle report query matchers."""

from typing import Any

from nonebot.adapters import Bot, Event, Message
from nonebot.exception import MatcherException, ProcessException
from nonebot.params import Command, CommandArg

from ...features.battle_report.manifest import FEATURE
from ...infrastructure.observability.player_logs import log_message
from .command_guard import report_exception
from .matchers import on_command
from .message_helpers import handle_send


def register_battle_report_matchers(driver: Any, holder: dict) -> tuple[Any, ...]:
    marker = "_xiuxian_battle_report_matchers"
    existing = getattr(driver, marker, None)
    if existing is not None:
        return existing

    from .cooldown import Cooldown

    matchers = []
    for spec in FEATURE.commands:
        matcher = on_command(
            spec.name, aliases=set(spec.aliases), feature=FEATURE.key, priority=1, block=True
        )

        @matcher.handle(parameterless=[Cooldown(cd_time=0)])
        async def handle(
            bot: Bot, event: Event, args: Message = CommandArg(), command: tuple[str, ...] = Command(),
        ):
            from .player_checks import check_user, get_impersonating_target
            # check_user supports admin impersonation. QQ reports are private to actual participants.
            if get_impersonating_target(str(event.get_user_id())) is not None:
                await handle_send(bot, event, "伪装期间不能查询战报，请先退出伪装。\n原因标识：battle_report_forbidden")
                return
            ok, user_info, check_msg = check_user(event)
            if not ok:
                await handle_send(bot, event, check_msg, md_type="我要修仙")
                return
            user_id = str(user_info["user_id"])
            application = holder.get("context").services.get("battle_report") if holder.get("context") else None
            if application is None:
                await handle_send(bot, event, "战报回放功能当前未开启或正在启动，请稍后再试（可联系管理员检查 battle_report_enabled 配置）。")
                return
            from ...features.battle_report.commands import dispatch_battle_report
            # CommandArg excludes the trigger, including when an alias has no arguments.
            argument = " ".join((*command, args.extract_plain_text().strip()))
            actions: list[tuple[str, str]] = []
            try:
                text = await dispatch_battle_report(
                    application, user_id, argument, actions=actions,
                )
            except (MatcherException, ProcessException):
                raise
            except Exception as exc:
                detail = report_exception("战报查询", exc, event=event, phase="查询战报")
                msg = detail if isinstance(detail, str) and detail.strip() else "战报查询失败，请稍后重试。"
                await handle_send(bot, event, msg)
                return
            for action in (("最近战报", "战报 列表"), ("回放最新", "战报 回放 最新"), ("帮助", "战报 帮助")):
                if action not in actions:
                    actions.append(action)
            buttons = {}
            for index, (label, value) in enumerate(actions[:4], 1):
                buttons[f"k{index}"] = label
                buttons[f"v{index}"] = value
            await handle_send(bot, event, text, md_type="战报", **buttons)
            log_message(user_id, "[战报查询]")

        matchers.append(matcher)

    result = tuple(matchers)
    setattr(driver, marker, result)
    return result
