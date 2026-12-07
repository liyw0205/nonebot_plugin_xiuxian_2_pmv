"""Always answer: turn a raising command handler into one explicit reply.

`xiuxian_pet` got this guard in v1.2.16 after the log showed
`Running Matcher(... xiuxian_pet, lineno=93) failed.` with the player receiving
nothing at all.  The same shape exists in other command modules: their handlers
call the application layer directly, so any unexpected exception ends as a bare
`Running Matcher ... failed` line while the player waits for a reply that never
comes.

Evidence (two xiu2 logs, 33 `Running Matcher ... failed` lines, 26 of them
outside the pet module): `虚神界闭关` (8), `双修` (7), `传承祈愿` (4),
`抑制黑暗动乱` (1) and `日常` (1).  The historical causes were fixed separately;
this module fixes the *silent* structure so the next unknown failure still gets
an answer.

Design is deliberately narrow:

* success path is a pass-through (identical replies and side effects);
* on failure it logs the traceback and sends exactly one line that never contains
  a traceback, SQL fragment or file path;
* `BaseException` descendants (e.g. ``asyncio.CancelledError``) are not swallowed;
* the signature resolves postponed annotations in the handler's namespace,
  so NoneBot does not look them up in the guard module's globals.
"""

from __future__ import annotations

import functools
import inspect
import sqlite3
from uuid import uuid4
from typing import Any, Awaitable, Callable

from nonebot.exception import MatcherException, ProcessException
from nonebot.log import logger

from ...core.errors import ConflictError, DomainError, OperationConflictError, ValidationError
from ...core.player_reasons import reason_text
from ...infrastructure.database import is_database_busy

GENERIC_FAILURE_TEXT = "处理或回复时发生内部异常，请查询结果并联系管理员核对。"
BUSY_FAILURE_TEXT = "数据库繁忙，请稍后查询结果再操作。"
CONFLICT_FAILURE_TEXT = "请求发生冲突，请查询当前操作结果。"
VALIDATION_FAILURE_TEXT = "命令参数未通过校验，请检查命令格式。"


def _looks_busy(exc: BaseException) -> bool:
    """Busy/locked detection that also works without ``sqlite_errorcode``.

    ``is_database_busy`` inspects the driver-provided error code, which is absent
    on errors re-raised or constructed by callers.  The wording must not depend
    on that detail, so fall back to the driver's message.
    """

    if is_database_busy(exc):
        return True
    if not isinstance(exc, sqlite3.OperationalError):
        return False
    text = str(exc).lower()
    return (
        "database is locked" in text
        or "database table is locked" in text
        or "database is busy" in text
    )


def failure_text(exc: BaseException) -> str:
    """Map an exception to one short, leak-free hint."""

    if isinstance(exc, OperationConflictError):
        return reason_text("operation_conflict")
    if isinstance(exc, DomainError):
        known = reason_text(exc.details.get("reason", "")) or reason_text(exc.code)
        if known:
            label = _subject_label(exc.details.get("subject", ""))
            return (label + "，" if label else "") + known
    if isinstance(exc, ConflictError):
        return CONFLICT_FAILURE_TEXT
    if isinstance(exc, ValidationError):
        return VALIDATION_FAILURE_TEXT
    if isinstance(exc, DomainError):
        return GENERIC_FAILURE_TEXT
    if _looks_busy(exc):
        return BUSY_FAILURE_TEXT
    return GENERIC_FAILURE_TEXT


def failure_reply(action: str, exc: BaseException, *, reference: str | None = None) -> str:
    """Full reply line for one failed command."""

    text = failure_text(exc)
    suffix = f"（定位号：{reference or uuid4().hex[:12]}）" if text == GENERIC_FAILURE_TEXT else ""
    return f"{action}处理提示：{text}{suffix}"


def result_failure(action: str, result, *, messages: dict[str, str] | None = None, subjects: dict[str, str] | None = None) -> str:
    data = getattr(result, "data", None)
    if isinstance(data, dict):
        result = {"status": getattr(result, "code", "") or result.status, **data}
    if isinstance(result, dict):
        status = result.get("status", "")
        code = result.get("reason") or status
        subject = result.get("subject", "")
    else:
        status = result.status
        code = getattr(result, "reason", "") or status
        subject = getattr(result, "subject", "")
    text = (messages or {}).get(code) or reason_text(code)
    if text:
        label = {str(key): value for key, value in (subjects or {}).items()}.get(str(subject), "")
        if not label:
            label = _subject_label(subject)
        if str(subject).startswith("plot:") and str(subject)[5:].isdigit():
            label = str(subject)[5:] + "号灵田"
        return f"{action}：{label + '，' if label else ''}{text}"
    return report_exception(action, RuntimeError(f"unmapped result status={status!r} reason={code!r}"))


def _subject_label(subject) -> str:
    subject = str(subject)
    if subject.startswith("item:"):
        return f"背包物品（ID {subject[5:]}）"
    return {
        "visitor": "来访方",
        "target": "目标方",
        "source": "材料",
        "destination": "目标",
        "sender": "赠送方",
        "recipient": "接收方",
        "buyer": "购买方",
        "seller": "出售方",
        "actor": "发起方",
        "challenger": "挑战者",
        "opponent": "对手",
        "sect": "宗门",
        "mentor": "师父",
        "apprentice": "徒弟",
        "receipt": "操作回执",
        "domain_outbox": "奖励统计回执",
        "plan": "潜入结算计划",
        "array": "洞府阵法",
        "map_mission": "地图委托记录",
        "player_profile": "玩家档案",
        "stone_wallet": "灵石钱包",
        "player_impart": "玩家传承属性",
        "player_natal_treasure": "本命法宝",
        "player_mixelixir": "玩家炼丹记录",
        "player_statistics": "玩家统计记录",
    }.get(subject, "")


def report_exception(action: str, exc: BaseException, *, phase: str = "处理或回复", event=None) -> str:
    if isinstance(exc, DomainError) and exc.code == "currency_precision_unavailable" and reason_text(exc.details.get("reason", "")):
        return failure_reply(action, exc)
    if event is None:
        from .matchers import _CURRENT_EVENT

        event = _CURRENT_EVENT.get()
    actor = str(event.get_user_id()) if event is not None and hasattr(event, "get_user_id") else "unknown"
    subject = getattr(exc, "details", {}).get("subject", "actor")
    reference = uuid4().hex[:12]
    logger.opt(exception=exc).error(f"[command] {action} actor={actor} subject={subject} phase={phase} reference={reference}")
    return failure_reply(action, exc, reference=reference)


def _argument(args: tuple[Any, ...], kwargs: dict[str, Any], index: int, name: str) -> Any:
    if name in kwargs:
        return kwargs[name]
    if len(args) > index:
        return args[index]
    return None


def guard_command(
    action: str,
    *,
    send: Callable[..., Awaitable[Any]] | None = None,
    known_rejections: tuple[str, ...] = (),
    subjects: Callable[[DomainError], dict[str, str]] | None = None,
) -> Callable[[Callable[..., Awaitable[Any]]], Callable[..., Awaitable[Any]]]:
    """Make ``action`` answer the player when its handler raises."""

    def decorator(func: Callable[..., Awaitable[Any]]) -> Callable[..., Awaitable[Any]]:
        @functools.wraps(func)
        async def wrapper(*args: Any, **kwargs: Any) -> Any:
            try:
                return await func(*args, **kwargs)
            except (MatcherException, ProcessException):
                raise
            except Exception as exc:  # noqa: BLE001 - answering is the point
                bot = _argument(args, kwargs, 0, "bot")
                event = _argument(args, kwargs, 1, "event")
                known_code = "operation_conflict" if isinstance(exc, OperationConflictError) else getattr(exc, "code", "")
                if isinstance(exc, DomainError) and (known_code in known_rejections or known_code == "currency_precision_unavailable") and (
                    reason_text(exc.details.get("reason", "")) or reason_text(known_code)
                ):
                    reply = result_failure(action, {
                        "reason": exc.details.get("reason") or known_code,
                        "subject": exc.details.get("subject", ""),
                    }, subjects=subjects(exc)) if subjects is not None else failure_reply(action, exc)
                else:
                    reply = report_exception(action, exc, event=event)
                sender = send
                if sender is None:
                    from .message_helpers import handle_send

                    sender = handle_send
                try:
                    await sender(bot, event, reply)
                except (MatcherException, ProcessException):
                    raise
                except Exception as delivery_exc:  # noqa: BLE001 - retain both failures
                    report_exception(action, delivery_exc, phase="失败回复投递", event=event)
                return None

        # NoneBot follows __wrapped__ but resolves strings using wrapper globals.
        wrapper.__signature__ = inspect.signature(func, eval_str=True)
        return wrapper

    return decorator


__all__ = [
    "BUSY_FAILURE_TEXT",
    "CONFLICT_FAILURE_TEXT",
    "GENERIC_FAILURE_TEXT",
    "VALIDATION_FAILURE_TEXT",
    "failure_reply",
    "failure_text",
    "guard_command",
    "report_exception",
    "result_failure",
]
