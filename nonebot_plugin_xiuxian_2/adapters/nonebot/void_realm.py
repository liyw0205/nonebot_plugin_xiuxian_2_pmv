"""Real matchers for the independent realm; no gameplay rules in transport."""

from hashlib import sha256
import asyncio
import re
from typing import Any

from nonebot.adapters import Bot, Event, Message
from nonebot.exception import MatcherException, ProcessException

from ...features.void_realm.content import EQUIPMENT, IDENTITIES, ITEMS, SKILLS, TITLES
from ...features.void_realm.manifest import FEATURE
from ...features.void_realm.schemas import Rejection
from ...features.void_realm.replies import REASONS
from ...features.void_realm.screens import Screen
from .command_guard import report_exception
from .commands import _at_user_id, _plain_text
from .context import context_from_event


def render(screen, command_start=None, keyboard=True):
    from .markdown import build_md_command_link, escape_markdown_text
    if command_start is None:
        try:
            from nonebot import get_driver
            command_start = get_driver().config.command_start
        except ValueError:
            command_start = {""}
    prefixes = sorted(str(value) for value in command_start)
    prefix = "" if "" in prefixes else min(prefixes, key=lambda value: (len(value), value), default="")

    def natural(value):
        return re.sub(r"\s+@[a-zA-Z0-9_-]+\.[0-9]+\.[0-9]+\.[a-zA-Z0-9_]+$", "", value)

    def target(value):
        return prefix + (value if value.startswith("虚空幻境 每日开始 ") else natural(value))

    def link(label, value):
        return build_md_command_link(escape_markdown_text(label), target(value))

    lines, inline_actions = [], []
    for index, line in enumerate(screen.lines):
        if index in screen.inline:
            label, value = screen.inline[index]
            rendered = link(label, value) + escape_markdown_text(line[len(label):])
            inline_actions.append((label, value))
        else:
            rendered = escape_markdown_text(line)
        if index in screen.headings:
            rendered = "**" + rendered + "**"
        lines.append(rendered.replace("\n", "\r"))
    footer_links = screen.links + ([] if keyboard else screen.buttons)
    if footer_links:
        lines.append(" · ".join(link(label, value) for label, value in footer_links))
    markdown = "\r".join(lines)
    actions = [(label, target(value)) for label, value in inline_actions + screen.buttons + screen.links]
    unique = list(dict.fromkeys(actions))
    fallback = "\n".join(screen.lines + (["", "可用操作"] + [f"{label}：{natural(value)}" for label, value in unique] if unique else []))
    buttons = [(label, target(value)) for label, value in screen.buttons] if keyboard else []
    rows = [buttons[i:i + 2] for i in range(0, len(buttons), 2)]
    return markdown, fallback, rows


async def deliver_screen(screen, bot, event, delivery):
    registry = getattr(delivery, "_capabilities", None)
    keyboard = registry.get(bot).keyboard if registry is not None else True
    markdown, fallback, rows = render(screen, keyboard=keyboard)
    return await delivery.reply_enhanced(bot, event, markdown=markdown, fallback_text=fallback,
                                         keyboard_rows=rows, allow_plain_fallback=True)


def rejection_screen(exc):
    message = REASONS[exc.reason]
    subject = exc.subject
    name = SKILLS[subject].at(1).name if subject in SKILLS else EQUIPMENT[subject].name if subject in EQUIPMENT else ITEMS[subject].name if subject in ITEMS else IDENTITIES[subject].name if subject in IDENTITIES else TITLES[subject][0] if subject in TITLES else ""
    buttons = [("最新局面", "虚空幻境"), ("分组帮助", "幻境帮助")]
    if exc.reason.startswith("preview_"):
        buttons.insert(0, ("取消待确认选择", "虚空幻境 取消确认"))
    return Screen([message + ("（" + name + "）" if name else "")], buttons, reason=exc.reason, subject=subject)


async def dispatch(holder, bot, event, text, delivery=None):
    context = context_from_event(event, bot=bot)
    tenant = str(getattr(bot, "self_id", "") or "")
    owner = f"{context.platform}:{tenant}:{context.user_id}"
    message_id = context.message_id
    scene_id = context.group_id or context.user_id
    operation = sha256(f"{context.scene}:{scene_id}:{message_id}".encode()).hexdigest() if message_id else ""
    try:
        if not tenant or not context.user_id:
            raise Rejection("operation_identity_missing")
        runtime = holder.get("context")
        if runtime is None or "void_realm" not in runtime.services:
            raise Rejection("void_realm_schema_missing")
        sender = getattr(event, "sender", None) or getattr(event, "author", None)
        nickname = str(getattr(sender, "nickname", "") or getattr(sender, "username", "") or "")[:64]
        screen = runtime.services["void_realm"].handle(owner, operation, text, nickname=nickname, scene=f"{context.scene}:{scene_id}")
    except (MatcherException, ProcessException):
        raise
    except Rejection as exc:
        screen = rejection_screen(exc)
    except Exception as exc:
        screen = Screen([report_exception("虚空幻境", exc, phase="业务处理")], [("查看存档", "虚空幻境")])
    if delivery is None:
        from ...infrastructure.messaging.delivery import delivery_service
        delivery = delivery_service
    if screen.evict_map_run:
        from ...features.void_realm.route_image import route_image_renderer
        route_image_renderer.evict_run(screen.evict_map_run)
    if screen.route_map and not screen.auto_map:
        await deliver_route_map(screen, bot, event, delivery)
        return screen
    if screen.route_map and screen.auto_map:
        try:
            await deliver_screen(screen, bot, event, delivery)
        finally:
            await deliver_route_map(screen, bot, event, delivery)
    else:
        await deliver_screen(screen, bot, event, delivery)
    return screen


async def deliver_route_map(screen, bot, event, delivery):
    from ...features.void_realm.run import Run
    from ...features.void_realm.route_map import project_route_map, route_text
    from ...features.void_realm.route_image import route_image_renderer
    from ...paths import get_paths
    from .event_bridge import MessageSegment
    view = None
    try:
        from ...infrastructure.config.main import XiuConfig
        view = project_route_map(Run.from_dict(screen.route_map))
        font = get_paths().data / "font" / "SarasaMonoSC-Bold.ttf"
        content, _ = await asyncio.wait_for(asyncio.to_thread(route_image_renderer.render, view, font, XiuConfig().img_type), 20)
        await asyncio.wait_for(delivery.reply(bot, event, MessageSegment.image(bot, content), include_reference=False), 20)
    except (MatcherException, ProcessException):
        raise
    except Exception as exc:
        locator = report_exception("虚空幻境路线图", exc, phase="图片展示")
        fallback_screen = Screen(["路线图暂时无法展示，游戏进度已保留。", locator] + (route_text(view) if view else ["可先查看文字路线，再主动重试。"]),
                                 [("重试路线图", "虚空幻境 路线图"), ("文字路线", "虚空幻境 路线")])
        await deliver_screen(fallback_screen, bot, event, delivery)
        return False
    if not screen.auto_map:
        caption = Screen([f"虚空幻境路线图 · 第{view['stage']}/3轮", view["position"]], [("返回局面", "虚空幻境 局面")], [("文字路线", "虚空幻境 路线")])
        await deliver_screen(caption, bot, event, delivery)
    return True


def register_void_realm_matchers(driver: Any, holder: dict):
    marker = "_xiuxian_void_realm_matchers"
    existing = getattr(driver, marker, None)
    if existing is not None:
        return existing
    from .matchers import on_command
    from nonebot.params import CommandArg

    def install(spec):
        matcher = on_command(spec.name, aliases=set(spec.aliases), feature=FEATURE.key, priority=1, block=True)
        prefix = {"幻境帮助": "帮助", "幻境战绩": "战绩", "幻境榜": "榜", "幻境PVP": "PVP"}.get(spec.name, "")

        @matcher.handle()
        async def handle(bot: Bot, event: Event, args: Message = CommandArg()):
            text = _plain_text(args)
            mention = _at_user_id(list(args))
            if mention and text in ("PVP 邀请", "邀请"):
                text += " " + mention
            await dispatch(holder, bot, event, (prefix + " " + text).strip())

        return matcher

    result = tuple(install(spec) for spec in FEATURE.commands)
    setattr(driver, marker, result)
    return result
