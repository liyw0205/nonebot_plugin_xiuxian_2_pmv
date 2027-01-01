"""Pure Python command dispatcher for battle report queries.

``dispatch_battle_report`` has no NoneBot or database dependency and returns a
plain-text string, making it directly testable and reusable by adapters.
"""

from __future__ import annotations

import inspect
import logging
from collections.abc import Mapping
from typing import Any

from .presentation.battle_report_messages import (
    DEFAULT_PAGE_SIZE,
    LIST_PAGE_SIZE,
    field,
    render_rejection,
    render_replay,
    render_report_list,
    render_statistics,
    safe_text,
)

logger = logging.getLogger(__name__)

COMMAND_NAMES = ("战报", "最近战报", "战斗回放")
HELP_ALIASES = {"", "帮助", "help", "h", "?", "？"}
LIST_ALIASES = {"列表", "list", "ls"}
RECENT_ALIASES = {"最近战报", "最近", "最近记录"}
REPLAY_ALIASES = {"回放", "查看", "详情", "replay", "view", "detail"}
STATS_ALIASES = {"统计", "stats", "stat", "statistics"}

_USAGE_BLOCK = (
    "可用指令：",
    "· 战报 列表 [玩法] — 查看最近战报（最多显示10条）",
    "· 最近战报 — 查看最近战报（「战报」的别名也可直接用）",
    "· 战报 回放 <编号> [页码] — 按页回放已保存的战斗节点（编号可填「最新」）",
    "· 战报 统计 <编号> — 查看伤害来源、技能、灵宠、法宝统计",
    "· 战报 帮助 — 查看本说明",
    "提示：直接发送「战报 12」或「战报 12 2」等同于「战报 回放 12 2」。",
)


def help_text() -> str:
    return "\n".join(("【战报回放 · 使用帮助】", *_USAGE_BLOCK))


def usage_text(detail: str = "") -> str:
    lines = ["【战报回放 · 指令格式提示】"]
    if detail:
        lines.append(safe_text(detail))
    lines.extend(_USAGE_BLOCK)
    return "\n".join(lines)


def _strip_command_prefix(argument: Any) -> str:
    text = str(argument or "").strip()
    if text in COMMAND_NAMES:
        return ""
    for name in COMMAND_NAMES:
        if text.startswith(name + " ") or text.startswith(name + "\t"):
            # Only strip 「战报」 as a command prefix, NOT 「最近战报 2」 or 「最近战报」.
            return text[len(name):].strip()
    return text


def _parse_positive_int(token: Any) -> int | None:
    raw = str(token).strip()
    if not raw.isdigit():
        return None
    value = int(raw)
    return value if value >= 1 else None


def _normalize_report_id(token: Any) -> Any:
    return str(token).strip()


def _method_owner(application: Any):
    for owner in (application, getattr(application, "service", None), getattr(application, "queries", None)):
        if owner is not None:
            yield owner


def _resolve_method(application: Any, names: tuple[str, ...]):
    for owner in _method_owner(application):
        for name in names:
            candidate = getattr(owner, name, None)
            if callable(candidate):
                return candidate
    return None


async def _invoke(method, values: Mapping[str, Any], positional: tuple[Any, ...] = ()):
    """Call a sync/async application method using its declared parameter names."""
    try:
        signature = inspect.signature(method)
    except (TypeError, ValueError):
        result = method(*positional)
        return await result if inspect.isawaitable(result) else result

    params = list(signature.parameters.values())
    has_var_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params)
    kwargs: dict[str, Any] = {}
    args: list[Any] = []
    remaining_positional = list(positional)

    for param in params:
        if param.kind == inspect.Parameter.VAR_POSITIONAL:
            continue
        if param.kind == inspect.Parameter.POSITIONAL_ONLY:
            if param.name in values and values[param.name] is not None:
                args.append(values[param.name])
            elif remaining_positional:
                args.append(remaining_positional.pop(0))
            continue
        if param.kind == inspect.Parameter.VAR_KEYWORD:
            continue
        if param.name in values and values[param.name] is not None:
            kwargs[param.name] = values[param.name]
        elif param.default is inspect.Parameter.empty and remaining_positional:
            kwargs[param.name] = remaining_positional.pop(0)

    if has_var_kw:
        for key in ("user_id", "is_admin"):
            if key in values and values[key] is not None and key not in kwargs:
                kwargs[key] = values[key]

    result = method(*args, **kwargs)
    return await result if inspect.isawaitable(result) else result


def _is_rejection(exc: BaseException) -> bool:
    return bool(getattr(exc, "reason", None)) or type(exc).__name__ == "Rejection"


def _unpack_result(result: Any) -> tuple[Any, tuple[str, str, str, Any] | None]:
    """Normalize ``BattleReportResult``, mapping, or raw payload into data/rejection."""
    if result is None:
        return None, None
    ok = field(result, "ok", default=None)
    rejected = field(result, "rejected", default=False)
    data = field(result, "data", default=None)
    if ok is False or rejected:
        reason = safe_text(field(result, "reason", "error_code", default="rejected"), "rejected")
        subject = safe_text(field(result, "subject", default=""))
        message = field(result, "message", "error_message", default="")
        if isinstance(message, (dict, list)):
            message = ""
        extra = data if isinstance(data, (Mapping, dict)) else field(result, "details", default=None)
        return None, (reason, subject, safe_text(message), extra)
    if data is not None and isinstance(data, (Mapping, list, tuple)):
        # BattleReportResult carries its payload in `data`.
        if ok is True or field(result, "action", default=None) is not None:
            return data, None
    return result, None


async def _safe_call(method, values: Mapping[str, Any], positional: tuple[Any, ...] = ()):
    """Returns ``(data, rejection)``; never leaks stack traces to players."""
    try:
        raw = await _invoke(method, values, positional)
    except Exception as exc:  # noqa: BLE001 - convert business rejections to friendly text
        if _is_rejection(exc):
            reason = safe_text(getattr(exc, "reason", ""), "rejected")
            subject = safe_text(getattr(exc, "subject", ""))
            message = safe_text(str(exc)) if str(exc) and str(exc) != reason else ""
            return None, (reason, subject, message, None)
        logger.exception("battle_report application query failed")
        return None, ("battle_report_query_failed", "", "战报查询出现异常，请稍后重试或联系管理员核对。", None)
    data, rejection = _unpack_result(raw)
    if rejection is not None:
        return None, rejection
    return data, None


def _resolve_page_size(application: Any, explicit: int | None) -> int:
    if explicit is not None:
        try:
            value = int(explicit)
            if value >= 1:
                return min(25, value)
        except (TypeError, ValueError):
            pass
    for owner in (application, getattr(application, "config", None)):
        value = getattr(owner, "page_size", None) or getattr(owner, "battle_report_page_size", None)
        if isinstance(value, (int, float)) and value >= 1:
            return min(25, int(value))
    return DEFAULT_PAGE_SIZE


async def _resolve_latest_report_id(application, user_id: str, *, is_admin: bool = False) -> Any:
    method = _resolve_method(application, ("list_reports", "list_recent", "recent_reports"))
    if method is None:
        return None
    values = {
        "viewer_user_id": user_id,
        "user_id": user_id,
        "limit": 1,
        "page_size": 1,
        "page": 1,
        "is_admin": is_admin,
        "admin": is_admin,
    }
    data, _ = await _safe_call(method, values, (user_id,))
    if isinstance(data, Mapping):
        items = data.get("reports") or data.get("items") or []
    elif isinstance(data, (list, tuple)):
        items = list(data)
    else:
        items = []
    if not items:
        return None
    return field(items[0], "report_id", "id", default=None)


async def _do_list(application, user_id: str, tokens, *, is_admin, gameplay_override=None, page_override=None) -> str:
    gameplay = gameplay_override
    before = None
    limit = LIST_PAGE_SIZE
    for token in tokens:
        if token.isdigit() and gameplay is None:
            # Support both 「列表 页码」 and 「列表 玩法」.
            limit = max(1, min(25, int(token)))
        elif gameplay is None:
            gameplay = token
        elif before is None and token.isdigit():
            before = int(token)
        else:
            return usage_text(f"无法识别的列表参数：「{safe_text(token)}」，用法为「战报 列表 [玩法]」。")

    gameplay_arg = gameplay or ""
    try:
        from .domain import GAMEPLAYS, normalize_gameplay

        normalized_gp = normalize_gameplay(gameplay_arg) if gameplay_arg else ""
        if gameplay_arg and normalized_gp == "other" and str(gameplay_arg).strip().lower() not in GAMEPLAYS and str(gameplay_arg).strip() not in ("other", "战斗"):
            known_labels = {v["label"] for v in GAMEPLAYS.values()}
            if str(gameplay_arg).strip() not in known_labels:
                return render_rejection("battle_report_gameplay_invalid", subject=safe_text(gameplay_arg), message=f"玩法「{safe_text(gameplay_arg)}」无法识别，可选：通天塔、探索副本、地图节点、竞技场、切磋、魔修入侵、世界BOSS、仙途共闯、虚空幻境、虚神界、炼体/天梯。")
        gameplay_arg = normalized_gp or ""
    except Exception:  # noqa: BLE001
        pass

    method = _resolve_method(application, ("list_reports", "list_recent", "recent_reports", "recent", "query_reports"))
    if method is None:
        return render_rejection("battle_report_list_unavailable", message="战报列表查询接口暂未接入。")
    values = {
        "viewer_user_id": user_id,
        "user_id": user_id,
        "owner_user_id": user_id,
        "gameplay": gameplay_arg,
        "mode": gameplay_arg,
        "limit": limit,
        "page_size": limit,
        "page": page_override or 1,
        "before": before,
        "is_admin": bool(is_admin),
        "admin": bool(is_admin),
    }
    payload, rejection = await _safe_call(method, values, (user_id,))
    if rejection is not None:
        return render_rejection(rejection[0], rejection[1], rejection[2])
    if payload is None:
        payload = []
    return render_report_list(payload, page=page_override or 1, page_size=limit, gameplay=gameplay_arg)


async def _do_replay(application, user_id: str, tokens, *, is_admin, page_size) -> str:
    if not tokens:
        return usage_text("回放战报需要指定战报编号，例如「战报 回放 12 1」或「战报 回放 最新」。")
    report_id_token = tokens[0]
    page = 1
    if len(tokens) >= 2:
        parsed = _parse_positive_int(tokens[1])
        if parsed is None:
            return usage_text(f"页码「{safe_text(tokens[1])}」无效，请输入大于等于1的整数页码。")
        page = parsed
    if len(tokens) >= 3:
        return usage_text("回放参数过多，正确格式为「战报 回放 <编号> [页码]」。")

    # Pass report_id verbatim to read() (it natively resolves "最新" / "" via repository).
    report_id = _normalize_report_id(report_id_token)

    method = _resolve_method(application, ("read", "get_report", "get_detail", "get_replay", "replay", "detail", "view_report"))
    if method is None:
        return render_rejection("battle_report_detail_unavailable", message="战报详情查询接口暂未接入。")
    values = {
        "viewer_user_id": user_id,
        "user_id": user_id,
        "viewer_id": user_id,
        "report_id": report_id,
        "id": report_id,
        "round_no": None,
        "page": page,
        "page_size": page_size,
        "is_admin": bool(is_admin),
        "admin": bool(is_admin),
    }
    payload, rejection = await _safe_call(method, values, (user_id, report_id))
    if rejection is not None:
        reason, subject, message, extra = rejection
        if reason in ("page_missing", "battle_report_page_missing"):
            pages = (extra.get("pages") or extra.get("total_pages")) if isinstance(extra, Mapping) else None
            page_label = f"第{safe_text(subject)}页" if str(subject).isdigit() else safe_text(subject, "该页")
            if pages:
                message = f"{page_label}不存在，本场共{pages}页。可发送「战报 回放 {report_id_token} 1」从第一页查看。"
            else:
                message = f"{page_label}不存在，请换一个页码查看（可用「战报 回放 {report_id_token} 1」回到第一页）。"
            return render_rejection(reason, subject or str(report_id_token), message)
        fallback_subject = report_id_token if reason in ("missing", "battle_report_missing", "battle_report_not_found", "forbidden", "battle_report_forbidden") else ""
        if reason in ("battle_report_corrupt", "corrupt") and (not message or message in ("战报操作未完成。",)):
            message = "该战报内容记录不完整，暂时无法回放，请联系管理员核对。"
        return render_rejection(reason, subject or fallback_subject, message)
    if payload is None:
        return render_rejection("missing", subject=report_id_token, message="未找到该战报，可能已被清理或编号有误。")
    return render_replay(payload, page=page, page_size=page_size)


async def _do_stats(application, user_id: str, tokens, *, is_admin) -> str:
    if not tokens:
        return usage_text("统计查询需要指定战报编号，例如「战报 统计 12」。")
    report_id_token = tokens[0]
    report_id = _normalize_report_id(report_id_token)
    method = _resolve_method(application, ("stats", "get_statistics", "statistics", "get_stats", "report_statistics"))
    if method is None:
        return render_rejection("battle_report_stats_unavailable", message="战报统计查询接口暂未接入。")
    values = {
        "viewer_user_id": user_id,
        "user_id": user_id,
        "viewer_id": user_id,
        "report_id": report_id,
        "id": report_id,
        "is_admin": bool(is_admin),
        "admin": bool(is_admin),
    }
    payload, rejection = await _safe_call(method, values, (user_id, report_id))
    if rejection is not None:
        return render_rejection(rejection[0], rejection[1], rejection[2])
    if payload is None:
        return render_rejection("missing", subject=report_id_token)
    real_id = report_id
    if isinstance(payload, Mapping) and payload.get("report_id"):
        real_id = payload.get("report_id")
    return render_statistics(payload, report_id=safe_text(real_id))


async def dispatch_battle_report(
    application: Any,
    user_id: str | int,
    argument: Any,
    is_admin: bool = False,
    *,
    page_size: int | None = None,
) -> str:
    """Dispatch a battle report command argument and return plain text.

    Parameters
    ----------
    application:
        ``BattleReportApplication`` (or compatible fake) exposing ``list_reports``,
        ``read`` and ``stats``.
    user_id:
        Requesting player's ID (string or integer).
    argument:
        Sub-command text, e.g. ``""``, ``"帮助"``, ``"列表 竞技场"``,
        ``"最近战报"``, ``"回放 12 1"``, ``"查看 12"``, ``"统计 12"``. A full
        ``"战报 ..."`` command string is also accepted.
    is_admin:
        Whether the caller has administrator privileges (passed as ``admin``).
    page_size:
        Optional override for replay nodes per page (default 8).
    """
    text = _strip_command_prefix(argument)
    tokens = text.split()
    uid = str(user_id)
    effective_page_size = _resolve_page_size(application, page_size)

    if application is None:
        return render_rejection("battle_report_unavailable", message="战报功能暂未开放，请稍后再试。")

    raw_arg = str(argument or "").strip()
    if not tokens:
        if raw_arg in ("最近战报",):
            return await _do_list(application, uid, [], is_admin=is_admin)
        return help_text()

    head = tokens[0].strip()
    rest = tokens[1:]
    head_lower = head.casefold()

    if head_lower in {item.casefold() for item in HELP_ALIASES} or head in HELP_ALIASES:
        return help_text()

    if head in RECENT_ALIASES:
        if rest:
            return usage_text("「最近战报」不接参数；查看其他战报请发送「战报 回放 <编号> [页码]」。")
        return await _do_list(application, uid, [], is_admin=is_admin)

    if head in LIST_ALIASES or head_lower in {item.casefold() for item in LIST_ALIASES}:
        return await _do_list(application, uid, rest, is_admin=is_admin)

    if head in REPLAY_ALIASES or head_lower in {item.casefold() for item in REPLAY_ALIASES}:
        return await _do_replay(application, uid, rest, is_admin=is_admin, page_size=effective_page_size)

    if head in STATS_ALIASES or head_lower in {item.casefold() for item in STATS_ALIASES}:
        return await _do_stats(application, uid, rest, is_admin=is_admin)

    # Numeric shorthand: 「战报 12」 or 「战报 12 2」 -> replay.
    if str(head).isdigit() and len(rest) <= 1:
        return await _do_replay(application, uid, [str(head), *rest], is_admin=is_admin, page_size=effective_page_size)

    return usage_text(f"未识别的参数：「{safe_text(head)}」。请使用列表、回放、统计或帮助。")


__all__ = ["dispatch_battle_report", "help_text", "usage_text"]
