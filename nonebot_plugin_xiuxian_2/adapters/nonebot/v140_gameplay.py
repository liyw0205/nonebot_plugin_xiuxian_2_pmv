"""QQ command entrypoints for v1.4.0 gameplay modules (registered at driver startup)."""

from __future__ import annotations

from typing import Any

from nonebot.adapters import Bot, Event, Message
from nonebot.params import CommandArg

from .command_guard import failure_reply, report_exception
from .matchers import on_command
from .message_helpers import handle_send
from .text_replies import render_text_reply


def _operation_id(action: str, user_id: str, event: Any) -> str:
    message_id = getattr(event, "message_id", None) or getattr(event, "id", None)
    if message_id:
        return f"{action}:{user_id}:{message_id}"
    from uuid import uuid4
    return f"{action}:{user_id}:{uuid4().hex}"


def _scene_of(event: Any) -> str:
    group = getattr(event, "group_id", None) or getattr(event, "group_openid", None)
    return f"group:{group}" if group else "private"


def _safe_text(result: Any) -> str:
    if isinstance(result, dict):
        text = str(result.get("text") or result.get("message") or "").strip()
        if text:
            return text
        reason = str(result.get("reason") or "").strip()
        from ...core.player_reasons import reason_text
        return reason_text(reason) or "本次操作未完成，请稍后重试。"
    return str(result or "本次操作未完成，请稍后重试。")


async def _send_result(bot: Any, event: Any, result: Any) -> None:
    """Send a gameplay reply as native Markdown with blue links and buttons."""
    from ...core.messaging import TextReply

    reply = result.get("reply") if isinstance(result, dict) else None
    if isinstance(reply, TextReply):
        await handle_send(
            bot, event, render_text_reply(reply), native_markdown=True,
            fallback_msg=reply.plain,
            keyboard_rows=[list(reply.buttons)] if reply.buttons else None,
        )
        return
    await handle_send(bot, event, _safe_text(result))


def register_v140_matchers(driver: Any, holder: dict) -> tuple[Any, ...]:
    marker = "_xiuxian_v140_gameplay_matchers"
    existing = getattr(driver, marker, None)
    if existing is not None:
        return existing

    from ...features.build_preset.manifest import FEATURE as PRESET_FEATURE
    from ...features.equipment_compare.manifest import FEATURE as COMPARE_FEATURE
    from ...features.growth_coach.manifest import FEATURE as COACH_FEATURE
    from ...features.sect_expedition.manifest import FEATURE as EXPEDITION_FEATURE
    from .cooldown import Cooldown

    specs = (PRESET_FEATURE, COMPARE_FEATURE, COACH_FEATURE, EXPEDITION_FEATURE)
    created = []
    for spec in specs:
        for command in spec.commands:
            matcher = on_command(
                command.name, aliases=set(command.aliases), feature=spec.key, priority=6, block=True
            )
            _attach_handler(matcher, spec.key, command.name)
            created.append(matcher)

    result = tuple(created)
    setattr(driver, marker, result)
    return result


def _attach_handler(matcher: Any, feature_key: str, command_name: str) -> None:
    from .cooldown import Cooldown

    @matcher.handle(parameterless=[Cooldown(cd_time=3, allow_same_message=True)])
    async def handle(bot: Bot, event: Event, args: Message = CommandArg()):
        from .player_checks import check_user
        try:
            valid, info, msg = check_user(event)
            if not valid:
                await handle_send(bot, event, str(msg))
                return
            user_id = str(info["user_id"])
            raw = args.extract_plain_text().strip()
            from ...infrastructure.config.main import XiuConfig
            switch_map = {
                "build_preset": ("build_preset_enabled", "流派预设"),
                "equipment_compare": ("equipment_compare_enabled", "装备对比"),
                "growth_coach": ("growth_coach_enabled", "修仙建议"),
                "sect_expedition": ("sect_expedition_enabled", "宗门远征"),
            }
            setting_key, label = switch_map.get(feature_key, (None, None))
            if setting_key and not getattr(XiuConfig(), setting_key, True):
                await handle_send(bot, event, f"{label}功能当前未开启。")
                return
            if feature_key == "build_preset":
                from ...features.build_preset.application import execute_build_preset
                result = execute_build_preset(user_id, raw, _operation_id("build_preset", user_id, event))
            elif feature_key == "equipment_compare":
                from ...features.equipment_compare.service import compare_for_user
                result = compare_for_user(user_id, raw)
            elif feature_key == "growth_coach":
                from ...features.growth_coach.service import advise_for_user
                result = advise_for_user(user_id)
            elif feature_key == "sect_expedition":
                from ...features.sect_expedition.service import execute_sect_expedition
                result = execute_sect_expedition(
                    user_id, raw, _operation_id("sect_expedition", user_id, event), scene=_scene_of(event)
                )
            else:
                result = {"text": "未识别的功能。"}
            await _send_result(bot, event, result)
        except Exception as exc:  # noqa: BLE001
            from nonebot.exception import MatcherException, ProcessException
            if isinstance(exc, (MatcherException, ProcessException)):
                raise
            from ...core.errors import DomainError
            if isinstance(exc, DomainError):
                reply = failure_reply(command_name, exc)
                await handle_send(bot, event, reply)
                return
            reply = report_exception(command_name, exc, event=event)
            await handle_send(bot, event, reply)
