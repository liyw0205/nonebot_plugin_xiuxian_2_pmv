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
from nonebot.matcher import current_matcher

from ...core.errors import ConflictError, DomainError, OperationConflictError, ValidationError
from ...core.player_reasons import reason_text
from ...infrastructure.database import is_database_busy
from ...infrastructure.messaging.reliability import DeliveryError

GENERIC_FAILURE_TEXT = "暂时无法确认操作结果，请先查看当前状态，必要时联系管理员。"
BUSY_FAILURE_TEXT = "系统正在忙，请稍后查看操作结果再试。"
CONFLICT_FAILURE_TEXT = "操作状态已变化，请先查看当前结果后再试。"
VALIDATION_FAILURE_TEXT = "指令格式有误，请检查后再试。"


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


def command_error_category(exc: BaseException) -> str:
    if isinstance(exc, (MatcherException, ProcessException)):
        return ""
    if isinstance(exc, DomainError):
        if exc.code == "battle_busy":
            reason = exc.details.get("reason")
            if reason in ("battle_actor_busy", "battle_queue_full", "battle_wait_timeout", "battle_compute_timeout"):
                return reason
            return "busy"
        return "rejected"
    if isinstance(exc, DeliveryError):
        if exc.kind == "rate_limited":
            return "rate_limited"
        exc = exc.cause
    if isinstance(exc, TimeoutError):
        return "timeout"
    if isinstance(exc, ConnectionError):
        return "network"
    if isinstance(exc, sqlite3.Error):
        return "db_locked" if _looks_busy(exc) else "database"
    return "exception"


def _mark_command_failure(exc: BaseException) -> None:
    # 已回复的异常不会传给运行后钩子；只传首个分类，投递失败不覆盖原始原因。
    matcher = current_matcher.get(None)
    if getattr(matcher, "_xiuxian_command", None) and not getattr(matcher, "_xiuxian_command_error", ""):
        matcher._xiuxian_command_error = command_error_category(exc)


def failure_text(exc: BaseException) -> str:
    """Map an exception to one short, leak-free hint."""

    if isinstance(exc, OperationConflictError):
        return reason_text("operation_conflict")
    if isinstance(exc, DomainError):
        known = reason_text(exc.details.get("reason", "")) or reason_text(exc.code)
        if known:
            label = _subject_label(exc.details.get("subject", ""))
            return (label + "：" if label else "") + known
        if exc.code == "battle_busy":
            return "战斗系统繁忙，请稍后查看战斗状态再试。"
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
    return f"{action}：{text}{suffix}"


# Player-friendly fallback phrases by gameplay name when a rejection carries only a generic
# state status (never exposing internal status codes or "定位号" for ordinary game states).
_ACTION_BUSY_HINTS = (
    (("修炼", "闭关", "炼体"), "你当前正在修炼或闭关，请先结束当前修炼状态后再试。"),
    (("秘境", "探索", "遗迹"), "你当前正在秘境中探索，先结束探索或稍后再试吧。"),
    (("悬赏",), "你当前有进行中的悬赏差事，请先处理当前悬赏。"),
    (("炼丹", "炼器", "炼药"), "丹炉还在运转中，先完成这次炼丹再来吧。"),
    (("渡劫", "突破"), "当前状态不适合冲击境界，请先调整自身状态。"),
    (("购买", "兑换", "商店", "商城"), "货架或价格刚刚变动了一下，请重新打开看看再购买。"),
    (("背包", "使用", "装备", "饰品"), "背包里的物品刚刚有了变动，重新打开背包确认一下再操作吧。"),
    (("宗门",), "宗门信息刚刚有了更新，发送【我的宗门】查看最新状态后再试。"),
    (("副本",), "副本状态刚刚有更新，重新进入副本查看一下进度吧。"),
)


def _generic_state_hint(action: str, status: str, code: str) -> str:
    key = str(status or code or "").strip()
    action_s = str(action or "")
    if key in {"cooldown", "cooldown_changed"}:
        return "指令还在冷却中，稍等片刻再来吧。"
    if key in {"schema_missing", "feature_disabled"} and reason_text(key):
        return reason_text(key)
    if key in {"unavailable", "schema_missing", "feature_disabled"}:
        return "功能刚刚在维护或还没准备好，稍后再试一次吧。"
    if key in {"busy", "already_running", "activity_type_changed"}:
        for keys, hint in _ACTION_BUSY_HINTS:
            if any(k in action_s for k in keys):
                return hint
        return "手头的事情还没办完，先结束当前活动再来吧。"
    if key in {"not_active", "not_started", "inactive"}:
        return "当前还没有进行中的相关活动，先发起活动再来操作吧。"
    if key in {"not_ready", "not_due", "training_not_due"}:
        return "还没到时候呢，再耐心等一会儿吧。"
    if key in {"level_changed", "exp_changed", "stone_changed", "state_changed"}:
        for keys, hint in _ACTION_BUSY_HINTS:
            if key == "state_changed" and any(k in action_s for k in keys) and any(w in action_s for w in ("修炼", "闭关", "秘境", "探索")):
                return hint
        return "数据刚刚有了新变化，请重新查看一下最新状态后再试。"
    return ""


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
    if not text:
        text = _generic_state_hint(action, status, code)
    if text:
        label = _subject_label(subject, subjects)
        return f"{action}：{label + '：' if label else ''}{text}"
    return report_exception(action, RuntimeError(f"unmapped result status={status!r} reason={code!r}"))


def _subject_label(subject, subjects: dict[str, str] | None = None) -> str:
    subject = str(subject)
    supplied = {str(key): value for key, value in (subjects or {}).items()}.get(subject, "")
    if supplied:
        # Preserve caller-provided roles and resource names, not raw player IDs.
        supplied = {"发起方": "你", "目标方": "对方", "应战方": "对手",
                    "发起方战绩": "你的战绩", "偷窃方": "你", "被偷方": "对方",
                    "本次体力回执": "体力消耗记录"}.get(supplied, supplied)
        return supplied.replace("永久回执", "记录").replace("回执", "记录")
    if subject.startswith("plot:") and subject[5:].isdigit():
        return subject[5:] + "号灵田"
    if subject.startswith("item:"):
        return "背包物品"
    return {
        "visitor": "来访者",
        "target": "对方",
        "source": "所需材料",
        "destination": "目标",
        "sender": "赠送者",
        "recipient": "接收者",
        "buyer": "买家",
        "seller": "卖家",
        "actor": "",
        "challenger": "你",
        "opponent": "对手",
        "sect": "宗门",
        "mentor": "师父",
        "apprentice": "徒弟",
        "receipt": "",
        "domain_outbox": "",
        "plan": "",
        "array": "洞府阵法",
        "map_mission": "地图委托",
        "player_profile": "玩家档案",
        "stone_wallet": "灵石",
        "player_impart": "传承属性",
        "player_natal_treasure": "本命法宝",
        "player_mixelixir": "玩家炼丹记录",
        "player_statistics": "统计数据",
    }.get(subject, "")


def report_exception(action: str, exc: BaseException, *, phase: str = "处理或回复", event=None) -> str:
    _mark_command_failure(exc)
    if isinstance(exc, DomainError) and exc.code == "battle_busy":
        return failure_reply(action, exc)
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
                _mark_command_failure(exc)
                bot = _argument(args, kwargs, 0, "bot")
                event = _argument(args, kwargs, 1, "event")
                known_code = "operation_conflict" if isinstance(exc, OperationConflictError) else getattr(exc, "code", "")
                if isinstance(exc, DomainError) and known_code == "battle_busy":
                    reply = failure_reply(action, exc)
                elif isinstance(exc, DomainError) and (known_code in known_rejections or known_code == "currency_precision_unavailable") and (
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
