import asyncio
from io import BytesIO
from pathlib import Path

from ....adapters.nonebot.matchers import on_command
from ....adapters.nonebot.command_guard import report_exception
from ....compatibility.framework import logger
from ....compatibility.framework import CommandArg
from ....compatibility.framework import MatcherException, ProcessException

from ....adapters.nonebot.event_bridge import Bot, GroupMessageEvent, Message, PrivateMessageEvent
from ....adapters.nonebot.cooldown import assign_bot, Cooldown
from ....adapters.nonebot.message_helpers import handle_pic_send, handle_send
from ..draw_changelog import create_changelog_image, get_commits


changelog = on_command("更新日志", priority=5, aliases={"更新记录"}, block=True)


def _read_generated_image(img_obj):
    if isinstance(img_obj, BytesIO):
        img_obj.seek(0)
        return img_obj, None
    if isinstance(img_obj, bytes):
        img_buf = BytesIO(img_obj)
        img_buf.seek(0)
        return img_buf, None
    if isinstance(img_obj, (Path, str)):
        img_path = Path(img_obj)
        img_buf = BytesIO(img_path.read_bytes())
        img_buf.seek(0)
        return img_buf, img_path
    raise TypeError(f"不支持的图片类型 {type(img_obj)}")


def _delete_generated_image(path: Path) -> None:
    if path.exists():
        path.unlink()


@changelog.handle(parameterless=[Cooldown(cd_time=30)])
async def changelog_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """处理更新日志命令"""
    bot, _ = await assign_bot(bot=bot, event=event)

    page_arg = args.extract_plain_text().strip()
    page = 1

    if page_arg:
        if page_arg.isdigit():
            page = int(page_arg)
        else:
            await handle_send(bot, event, "页码格式错误，请发送：更新日志 1")
            await changelog.finish()

    if page <= 0:
        page = 1

    await handle_send(bot, event, "正在获取更新日志，请稍候...")

    try:
        commits = await asyncio.to_thread(get_commits, page)

        if not commits:
            await handle_send(
                bot,
                event,
                "无法获取更新日志，可能已到达最后一页，或 GitHub 请求失败。"
            )
            await changelog.finish()

        img_obj = await asyncio.to_thread(create_changelog_image, commits, page)

        try:
            img_buf, need_delete_path = await asyncio.to_thread(
                _read_generated_image, img_obj
            )
        except TypeError:
            await handle_send(
                bot,
                event,
                f"生成更新日志图片失败：不支持的图片类型 {type(img_obj)}"
            )
            await changelog.finish()

        await handle_pic_send(bot, event, img_buf)

        if need_delete_path:
            try:
                await asyncio.to_thread(_delete_generated_image, need_delete_path)
            except Exception as e:
                logger.warning(f"删除更新日志缓存图片失败: {e}")

    except (MatcherException, ProcessException):
        raise
    except Exception as e:
        await handle_send(bot, event, report_exception("更新日志", e, event=event))

    await changelog.finish()


__all__ = ["changelog", "changelog_"]
