import logging
from dataclasses import replace
from urllib.parse import quote

from nonebot.exception import MatcherException, ProcessException

from ...core.messaging import TextReply
from ...features.info.user_info_command_service import UserInfoCommandService
from .command_guard import guard_command
from .context import context_from_event
from .cooldown import assign_bot, Cooldown
from .event_bridge import Bot, GroupMessageEvent, PrivateMessageEvent, command_message_id, is_channel_event
from .matchers import on_command
from .message_helpers import handle_send, handle_pic_send, handle_pic_msg_send
from .player_checks import check_user


logger = logging.getLogger(__name__)
xiuxian_message = on_command("我的修仙信息", aliases={"我的存档", "存档", "修仙信息"}, priority=23, block=True)
xiuxian_message_img = on_command("我的修仙信息图片版", aliases={"我的存档图片版", "存档图片版", "修仙信息图片版"}, priority=23, block=True)


def command_service():
    # Keep the existing facade readers and renderer bindings as the composition root.
    from ...features.info.presentation import user_info as legacy

    return UserInfoCommandService(
        projection=legacy.get_user_xiuxian_info, equipped_title=legacy.get_user_equipped_title,
        impart_provider=legacy._profile_impart_data,
    )


def _context(bot, event, user_id):
    context = context_from_event(event, platform=bot.adapter.get_name(), bot=bot).to_command_context()
    return replace(context, user_id=str(user_id), message_id=command_message_id(event) or None)


async def execute(bot, event, *, image=False):
    bot, _ = await assign_bot(bot=bot, event=event)
    valid, profile, hint = check_user(event, raise_profile_errors=True)
    if not valid:
        await handle_send(bot, event, hint, md_type="我要修仙")
        return
    reply = await command_service().execute(_context(bot, event, profile["user_id"]), profile=profile)
    if isinstance(reply.content, TextReply):
        logger.warning("User info rejected: reason=%s subject=%s", reply.content.reason, reply.content.subject)
        action = "我的修仙信息图片版" if image else "我的修仙信息"
        await handle_send(bot, event, f"{action}：{reply.content.plain}")
        return
    value = reply.content
    from ...features.info.presentation import user_info as legacy

    if image or legacy.XiuConfig().user_info_image:
        await _send_user_info_image(bot, event, value.user_id, value.details)
    else:
        await _send_user_info_text(bot, event, value)


@xiuxian_message.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("我的修仙信息", known_rejections=("profile_read_failed", "profile_impart_read_failed", "natal_treasure_read_failed"))
async def xiuxian_message_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await execute(bot, event)
    await xiuxian_message.finish()


@xiuxian_message_img.handle(parameterless=[Cooldown(cd_time=30)])
@guard_command("我的修仙信息图片版", known_rejections=("profile_read_failed", "profile_impart_read_failed", "natal_treasure_read_failed"))
async def xiuxian_message_img_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await execute(bot, event, image=True)
    await xiuxian_message_img.finish()


def _md_cmd_link(text, command):
    text = str(text) if text is not None else " "
    command = str(command) if command is not None else " "
    text = text.replace("[", "").replace("]", "").replace("\r", " ").replace("\n", " ")
    return f"[{text}](mqqapi://aio/inlinecmd?command={quote(command, safe='')}&enter=false&reply=false)"


def _effect_link(value, command="查看效果 {name}"):
    value = str(value) if value is not None else "无"
    if not value or value == "无":
        return "无"
    name = value.split("(")[0].strip()
    return _md_cmd_link(value, command.format(name=name)) if name else value


def _build_native_md_info(details, skin_effect=None):
    label_aliases = {}
    if skin_effect:
        for source_key in ("label_map", "standalone_map"):
            for orig, new in (skin_effect.get(source_key) or {}).items():
                label_aliases[str(orig).strip()] = str(new).strip()
    lbl = lambda key: label_aliases.get(key, key)
    lines = [f"{lbl('道号')}: {_md_cmd_link(details.get('道号', '无名氏'), '修仙改名')}"]
    title = details.get("称号", "无")
    if title and title != "无":
        lines.append(f"{lbl('称号')}: {title}")
    fields = (
        ("境界", "无", None), ("修为", "0", "我的修为"), ("灵石", "0", None),
        ("战力", "0", None), ("灵根", "无", None), ("突破状态", "无", "突破"),
        ("攻击力", "0", None), ("修炼等级", "无", None), ("所在宗门", "无宗门", "我的宗门"),
        ("宗门职位", "无", None), ("主修功法", "无", "查看效果 {name}"),
        ("辅修功法", "无", "查看效果 {name}"), ("副修神通", "无", "查看效果 {name}"),
        ("身法", "无", "查看效果 {name}"), ("瞳术", "无", "查看效果 {name}"),
        ("法器", "无", "查看效果 {name}"), ("防具", "无", "查看效果 {name}"),
        ("关系", "无", "关系帮助"), ("本命法宝", "无", "我的本命法宝"),
        ("注册位数", "无", None), ("修为排行", "无", None), ("灵石排行", "无", None),
    )
    for label, default, command in fields:
        value = details.get(label, default)
        display_label = lbl(label)
        lines.append(f"{display_label}: {_effect_link(value, command) if command else value}")
    if skin_effect and skin_effect.get("poem"):
        lines.append(str(skin_effect["poem"]))
    lines.extend(("", "---", " | ".join(_md_cmd_link(label, command) for label, command in (
        ("图片版", "我的修仙信息图片版"), ("我的修为", "我的修为"), ("我的状态", "我的状态"),
    ))))
    return "\r".join(lines)


async def _send_user_info_text(bot, event, value):
    from ...features.info.presentation import user_info as legacy
    from ...features.skins.effects import equipped_skin_effect, apply_skin_effect

    skin_effect = equipped_skin_effect(value.user_id, "存档")
    text = apply_skin_effect(skin_effect, value.text) if skin_effect else value.text
    value = replace(value, text=text)

    config = legacy.XiuConfig()
    title = legacy.get_title_by_id(value.title_id) if value.title_id else None
    if title and title.get("url") and not config.markdown_status:
        try:
            await handle_pic_msg_send(bot, event, title["url"], f"称号：{title.get('name', '')}\n{value.text}")
            return
        except (MatcherException, ProcessException):
            raise
        except Exception:
            logger.warning("存档称号图文发送失败，降级普通文本", exc_info=True)
    if config.markdown_status and not config.markdown_id and not config.markdown_id2 and not is_channel_event(event):
        try:
            await handle_send(bot, event, _build_native_md_info(value.details, skin_effect=skin_effect), native_markdown=True,
                              fallback_msg=value.text, at_msg=False)
            return
        except (MatcherException, ProcessException):
            raise
        except Exception:
            logger.warning("我的修仙信息原生MD蓝字发送失败，降级普通文本", exc_info=True)
    await handle_send(bot, event, value.text, md_type="修仙信息", k1="图片版", v1="我的修仙信息图片版",
                      k2="修为", v2="我的修为", k3="状态", v3="我的状态")


async def _send_user_info_image(bot, event, user_id, detail_map):
    from ...features.info.presentation import user_info as legacy
    from ...features.skins.effects import equipped_skin_effect

    title = detail_map.get("称号", "")
    if title == "无":
        title = ""
    skin_effect = equipped_skin_effect(user_id, "存档")
    label_aliases = {}
    section_aliases = {}
    if skin_effect:
        for source_key in ("label_map", "standalone_map"):
            for orig, new in (skin_effect.get(source_key) or {}).items():
                label_aliases[str(orig).strip()] = str(new).strip()
        # Image renderer uses 修炼等级 merged row; map it to themed label
        lmap = skin_effect.get("label_map") or {}
        atk_lbl = lmap.get("攻修等级", "武道")
        label_aliases["修炼等级"] = f"{atk_lbl}·三修"
        # Theme section headings (keep readable semantics with theme name)
        theme_tag = skin_effect.get("title_label") or ""
        if theme_tag:
            section_aliases["【基本信息】"] = f"【{theme_tag}】"
        else:
            section_aliases["【基本信息】"] = "【仙缘档案】"

    renderer = legacy.draw_user_info_img if legacy.XiuConfig().xiuxian_info_img else legacy.draw_user_info_img_with_default_bg
    try:
        image = await renderer(user_id, detail_map, label_aliases=label_aliases, section_aliases=section_aliases)
    except TypeError:
        # Compatible with custom/monkeypatched renderers that don't accept aliases
        image = await renderer(user_id, detail_map)
    caption_parts = []
    if title:
        caption_parts.append(f"称号：{title}")
    if skin_effect and skin_effect.get("poem"):
        caption_parts.append(str(skin_effect["poem"]))
    caption = "\n".join(caption_parts)
    if caption:
        try:
            await handle_pic_msg_send(bot, event, image, caption)
            return
        except (MatcherException, ProcessException):
            raise
        except Exception:
            logger.warning("修仙信息图片版图文发送失败，降级纯图片", exc_info=True)
    await handle_pic_send(bot, event, image)


__all__ = ["xiuxian_message", "xiuxian_message_", "xiuxian_message_img", "xiuxian_message_img_"]
