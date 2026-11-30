"""Real matchers for the independent realm; no gameplay rules in transport."""

from hashlib import sha256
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


def render(screen):
    from .markdown import build_md_command_link, escape_markdown_text
    lines = [escape_markdown_text(line).replace("\n", "\r") for line in screen.lines]
    if screen.links:
        lines.append(" · ".join(build_md_command_link(label, target) for label, target in screen.links))
    markdown = "\r".join(lines)
    actions = [f"{label}：{target}" for label, target in screen.buttons]
    queries = [f"{label}：{target}" for label, target in screen.links]
    fallback = "\n".join(screen.lines + actions + queries)
    rows = [screen.buttons[i:i + 2] for i in range(0, len(screen.buttons), 2)]
    return markdown, fallback, rows


def rejection_screen(exc):
    message = REASONS[exc.reason]
    subject = exc.subject
    name = SKILLS[subject].at(1).name if subject in SKILLS else EQUIPMENT[subject].name if subject in EQUIPMENT else ITEMS[subject].name if subject in ITEMS else IDENTITIES[subject].name if subject in IDENTITIES else TITLES[subject][0] if subject in TITLES else ""
    return Screen([message + ("（" + name + "）" if name else "")], [("最新局面", "虚空幻境"), ("分组帮助", "幻境帮助")], reason=exc.reason, subject=subject)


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
        screen = runtime.services["void_realm"].handle(owner, operation, text, nickname=nickname)
    except (MatcherException, ProcessException):
        raise
    except Rejection as exc:
        screen = rejection_screen(exc)
    except Exception as exc:
        screen = Screen([report_exception("虚空幻境", exc, phase="业务处理")], [("查看存档", "虚空幻境")])
    markdown, fallback, rows = render(screen)
    if delivery is None:
        from ...infrastructure.messaging.delivery import delivery_service
        delivery = delivery_service
    await delivery.reply_enhanced(bot, event, markdown=markdown, fallback_text=fallback,
                                  keyboard_rows=rows, allow_plain_fallback=True)
    return screen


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
