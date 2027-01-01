"""Safe battle-report delivery: summary first, bounded detail, never re-run combat."""

from __future__ import annotations

import hashlib
import logging
import uuid
from typing import Any, Iterable

from .delivery_errors import is_passive_reply_limit
from .message_helpers import handle_send, send_msg_handler
from ...compatibility.framework import MatcherException, ProcessException

logger = logging.getLogger(__name__)

_report_application = None


def configure_battle_report_application(application: Any | None) -> None:
    """Bind the composition-root report service (None disables persistence)."""
    global _report_application
    _report_application = application


def current_battle_report_application() -> Any | None:
    return _report_application

# Official QQ passive replies are capped per message (commonly 5). Sending dozens of
# report chunks first consumes that budget and drops the settlement summary with
# 40034128. Always deliver the settlement summary first, and stop report paging as
# soon as the budget is exhausted, pointing to stored replay instead.
RATE_LIMITED_HINT = (
    "\n战报分片已达本次消息回复额度上限，完整战报已保存，"
    "请稍后发送「战报 列表」查看战报编号并按页回放（不会重新战斗）。"
)
RATE_LIMITED_UNSAVED_HINT = "\n战报分片已达本次消息回复额度上限，剩余详情未继续发送；战斗奖励已正常结算。"


async def deliver_battle_report(
    bot: Any,
    event: Any,
    report_nodes: Iterable[Any],
    *,
    summary: str = "",
    summary_kwargs: dict[str, Any] | None = None,
    operation_id: str = "",
    gameplay: str = "",
    owner_id: str = "",
    participants: Iterable[str] | None = None,
    outcome_label: str = "",
    report_application: Any = None,
    max_messages: int = 3,
) -> str | None:
    """Send settlement summary first, then bounded report detail.

    Returns stored report id when persisted, or None when persistence is disabled.
    Never raises transport failures into gameplay settlement (framework control
    flow exceptions still propagate). Does not re-run combat.
    """
    nodes = list(report_nodes or ())
    key = operation_id or str(getattr(event, 'message_id', '') or '').strip() or str(getattr(event, 'id', '') or '').strip()
    stored_id = persist_only(nodes, operation_id=key, owner_id=owner_id, gameplay=gameplay,
                             participants=participants, outcome_label=outcome_label, report_application=report_application)

    if summary and str(summary).strip():
        text_out = str(summary)
        if stored_id:
            text_out += f"\n📜 战报编号：{stored_id}（发送「战报 回放 {stored_id}」查看已保存的战报）"
        try:
            await handle_send(bot, event, text_out, **(summary_kwargs or {}))
        except (MatcherException, ProcessException):
            raise
        except Exception as exc:
            if is_passive_reply_limit(exc):
                logger.info("[battle_report] 摘要发送遇到回复额度限制")
            else:
                logger.warning("[battle_report] 摘要发送失败 err=%s", type(exc).__name__)

            return stored_id
    if not nodes or max_messages == 0:
        return stored_id

    # Official QQ / markdown bots drop to mode 1 and exhaust passive reply budget.
    # Send at most `max_messages` chunks, abort immediately on 40034128.
    try:
        await send_msg_handler(bot, event, nodes, max_messages=max(1, int(max_messages)))
    except (MatcherException, ProcessException):
        raise
    except Exception as exc:
        if not is_passive_reply_limit(exc):
            logger.warning("[battle_report] 战报详情发送失败 gameplay=%s err=%s", gameplay, type(exc).__name__)
            return stored_id
        if stored_id and summary:
            return stored_id
        hint = RATE_LIMITED_HINT if stored_id else RATE_LIMITED_UNSAVED_HINT
        try:
            await handle_send(bot, event, hint)
        except (MatcherException, ProcessException):
            raise
        except Exception as exc:
            logger.info('[battle_report] 额度提示未送达 err=%s', type(exc).__name__)
    return stored_id




def _operation_key(operation_id, owner_id, gameplay):
    key = f"battle-report:{gameplay or 'other'}:{owner_id}:{operation_id}"
    if len(key) > 96:
        return 'battle-report:' + hashlib.sha256(key.encode('utf-8')).hexdigest()
    return key


def lookup_report_id(*, operation_id, owner_id, gameplay):
    if not operation_id or not owner_id or _report_application is None:
        return None
    try:
        key = _operation_key(operation_id, owner_id, gameplay)
        return _report_application.lookup_report_id(key, str(owner_id), gameplay)
    except (MatcherException, ProcessException):
        raise
    except Exception as exc:
        logger.warning('[battle_report] 战报定位失败 err=%s', type(exc).__name__)
        return None


def persist_only(
    report_nodes: Iterable[Any],
    *,
    operation_id: str,
    owner_id: str,
    gameplay: str,
    title: str = "",
    outcome_label: str = "",
    participants: Iterable[str] | None = None,
    report_application: Any = None,
) -> str | None:
    """Persist an already-generated report without sending any extra message."""
    app = report_application or _report_application
    nodes = list(report_nodes or ())
    if app is None or not nodes or not owner_id:
        return None
    try:
        base_op = operation_id or uuid.uuid4().hex
        op_id = _operation_key(base_op, owner_id, gameplay)
        res = app.store(
            operation_id=op_id,
            owner_user_id=str(owner_id),
            gameplay=gameplay or "other",
            nodes=nodes,
            title=title or gameplay or "战斗",
            outcome=outcome_label or "",
            participants=tuple(str(p) for p in (participants or (owner_id,))),
        )
        if getattr(res, "ok", False) and isinstance(getattr(res, "data", None), dict):
            return str(res.data.get("report_id") or "") or None
        logger.warning('[battle_report] 战报保存拒绝 reason=%s', getattr(res, 'reason', ''))
    except (MatcherException, ProcessException):
        raise
    except Exception as exc:
        logger.warning("[battle_report] 战报保存异常 gameplay=%s err=%s", gameplay, type(exc).__name__)
    return None


async def safe_bounded_send(sender, bot, event, nodes, *, max_messages: int = 2) -> bool:
    """Call a (possibly test-mocked) sender with a hard chunk/node budget.

    Returns True on success, False on transport failure; re-raises control flow.
    """
    import inspect
    budget = max(0, int(max_messages))
    if budget == 0:
        return True
    payload = list(nodes or [])
    if not payload:
        return True
    kwargs = {}
    try:
        params = inspect.signature(sender).parameters
        if "max_messages" in params or any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()):
            kwargs["max_messages"] = budget
        else:
            payload = payload[: budget * 25]
    except (TypeError, ValueError):
        payload = payload[: budget * 25]
    try:
        await sender(bot, event, payload, **kwargs)
        return True
    except (MatcherException, ProcessException):
        raise
    except Exception as exc:
        if is_passive_reply_limit(exc):
            logger.info("[battle_report] 战报发送触发QQ被动回复额度上限，已停止继续发送")
        else:
            logger.exception("[battle_report] 战报发送失败 err=%s", type(exc).__name__)
        return False
