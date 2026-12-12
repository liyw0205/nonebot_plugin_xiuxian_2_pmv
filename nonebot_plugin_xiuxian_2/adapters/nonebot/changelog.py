import asyncio
import logging
from dataclasses import replace
from io import BytesIO
from pathlib import Path

from nonebot.exception import MatcherException, ProcessException
from nonebot.params import CommandArg

from ...core.messaging import TextReply
from ...features.info.changelog_command_service import ChangelogCommandService
from .command_guard import guard_command
from .context import context_from_event
from .cooldown import Cooldown, assign_bot
from .event_bridge import Bot, GroupMessageEvent, Message, PrivateMessageEvent, command_message_id
from .matchers import on_command
from .message_helpers import handle_send


logger = logging.getLogger(__name__)
changelog = on_command("更新日志", priority=5, aliases={"更新记录"}, block=True)


def command_service():
    from ...features.info.presentation import changelog_command as legacy

    return ChangelogCommandService(commits=legacy.get_commits, render=legacy.create_changelog_image)


def _context(bot, event):
    context = context_from_event(event, platform=bot.adapter.get_name(), bot=bot).to_command_context()
    return replace(context, message_id=command_message_id(event) or None)


def _read_generated_image(img_obj):
    if isinstance(img_obj, BytesIO):
        img_obj.seek(0)
        return img_obj, None
    if isinstance(img_obj, bytes):
        return BytesIO(img_obj), None
    if isinstance(img_obj, (Path, str)):
        img_path = Path(img_obj)
        return BytesIO(img_path.read_bytes()), img_path
    raise TypeError(f"不支持的图片类型 {type(img_obj)}")


def _delete_generated_image(path: Path) -> None:
    if path.exists():
        path.unlink()


async def _send_text(bot, event, content):
    if content.reason:
        logger.warning("Changelog rejected: reason=%s subject=%s", content.reason, content.subject)
    return await handle_send(bot, event, content.plain)


async def send(bot, event, reply):
    if isinstance(reply.content, TextReply):
        return await _send_text(bot, event, reply.content)
    image = reply.content.value
    try:
        buffer, path = await asyncio.to_thread(_read_generated_image, image)
    except TypeError:
        return await _send_text(bot, event, TextReply((f"生成更新日志图片失败：不支持的图片类型 {type(image)}",),
                                                      reason="changelog_image_type_invalid", subject="image"))
    result = await handle_pic_send(bot, event, buffer)
    if path is not None:
        try:
            await asyncio.to_thread(_delete_generated_image, path)
        except (MatcherException, ProcessException):
            raise
        except Exception:
            logger.warning("删除更新日志缓存图片失败", exc_info=True)
    return result


async def execute(bot, event, text=""):
    bot, _ = await assign_bot(bot=bot, event=event)
    async for reply in command_service().execute(_context(bot, event), text):
        await send(bot, event, reply)


@changelog.handle(parameterless=[Cooldown(cd_time=30)])
@guard_command("更新日志")
async def changelog_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await execute(bot, event, args.extract_plain_text())
    await changelog.finish()


async def handle_pic_send(bot, event, image):
    from . import message_helpers
    from .event_bridge import MessageSegment

    # Cache cleanup needs the transport result, not the shared helper's error-text fallback.
    message = MessageSegment.image(bot, image)
    reference = message_helpers._should_reference_reply(bot, event)
    try:
        result = await message_helpers.delivery_service.reply(bot, event, message, include_reference=reference)
    except (MatcherException, ProcessException):
        raise
    except Exception as exc:
        if not reference or message_helpers.is_qq_bot_not_group_member(exc):
            raise
        logger.warning("更新日志引用回复失败，降级普通发送", exc_info=True)
        result = await message_helpers.delivery_service.reply(bot, event, message, include_reference=False)
    if result is None:
        raise RuntimeError("Changelog image delivery returned no response")
    return result


__all__ = ["changelog", "changelog_"]
