"""Pure Python command dispatcher for battle report queries.

``dispatch_battle_report`` has no NoneBot or database dependency and returns a
plain-text string, making it directly testable and reusable by adapters.
"""

from __future__ import annotations

import inspect
import re
from collections.abc import Mapping
from typing import Any

from .domain import GAMEPLAYS, normalize_gameplay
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

HELP_ALIASES = {"", "帮助", "help", "h", "?", "？"}
LIST_ALIASES = {"列表", "list", "ls"}
RECENT_ALIASES = {"最近战报", "最近", "最近记录"}
REPLAY_ALIASES = {"回放", "查看", "详情", "replay", "view", "detail"}
STATS_ALIASES = {"统计", "stats", "stat", "statistics"}

_USAGE_BLOCK = (
    "可用指令：",
    "· 最近战报 或 战斗回放 — 查看本人参与的战报",
    "· 战报 列表 [玩法] [页码] — 每页10场，例如「战报 列表 通天塔 2」",
    "· 战报 回放 <编号> [页码] — 查看整场，例如「战报 回放 最新」",
    "· 战报 回合 <编号> <回合号> [页码] — 只看指定回合，0 表示开场",
    "· 长页可按提示续看，例如「战报 回放 最新 1 第2段」",
    "· 战报 统计 <编号> — 查看伤害来源、技能、灵宠、法宝统计",
    "· 战报 帮助 — 查看本说明",
    "编号可填「最新」，例如「战报 回合 最新 2」。整场回放可简写为「战报 <编号> [页码]」。",
)


def help_text() -> str:
    return "\n".join(("【战报回放 · 使用帮助】", *_USAGE_BLOCK))


def usage_text(detail: str = "") -> str:
    lines = ["【战报回放 · 指令格式提示】"]
    if detail:
        lines.append(safe_text(detail))
    lines.extend(_USAGE_BLOCK)
    return "\n".join(lines)


def _parse_number(token: Any, *, minimum: int = 1) -> int | None:
    raw = str(token).strip()
    if len(raw) > 9 or not raw.isdecimal():
        return None
    value = int(raw)
    return value if value >= minimum else None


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
    """Translate domain rejections, leaving error reporting and control flow to adapters."""
    try:
        raw = await _invoke(method, values, positional)
    except Exception as exc:  # noqa: BLE001 - convert business rejections to friendly text
        if _is_rejection(exc):
            reason = safe_text(getattr(exc, "reason", ""), "rejected")
            subject = safe_text(getattr(exc, "subject", ""))
            message = safe_text(str(exc)) if str(exc) and str(exc) != reason else ""
            return None, (reason, subject, message, None)
        raise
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


def gameplay_filter(value: str) -> str | None:
    if not value:
        return ""
    key = normalize_gameplay(value)
    if key == "other" and value.casefold() not in ("other", GAMEPLAYS["other"]["label"]):
        return None
    return key


async def _do_list(application, user_id: str, tokens, *, actions) -> str:
    page = 1
    if tokens and (tokens[-1].isdecimal() or len(tokens) > 1):
        page = _parse_number(tokens[-1])
        tokens = tokens[:-1]
    if page is None or len(tokens) > 1:
        return usage_text("列表页码应为正整数，格式为「战报 列表 [玩法] [页码]」。")
    gameplay_arg = gameplay_filter(tokens[0] if tokens else "")
    if gameplay_arg is None:
        labels = "、".join(item["label"] for item in GAMEPLAYS.values())
        return render_rejection("battle_report_gameplay_invalid", subject=tokens[0], message=f"玩法无法识别，可选：{labels}。")

    method = _resolve_method(application, ("list_reports", "list_recent", "recent_reports", "recent", "query_reports"))
    if method is None:
        return render_rejection("battle_report_list_unavailable", message="战报列表查询接口暂未接入。")
    values = {
        "viewer_user_id": user_id,
        "user_id": user_id,
        "owner_user_id": user_id,
        "gameplay": gameplay_arg,
        "mode": gameplay_arg,
        "limit": LIST_PAGE_SIZE + 1,
        "offset": (page - 1) * LIST_PAGE_SIZE,
    }
    payload, rejection = await _safe_call(method, values, (user_id,))
    if rejection is not None:
        return render_rejection(rejection[0], rejection[1], rejection[2])
    return render_report_list(payload, page=page, gameplay=gameplay_arg, actions=actions)


async def _do_replay(application, user_id: str, tokens, *, is_admin, page_size, actions, by_round=False) -> str:
    segment = 1
    if tokens and tokens[-1].startswith("第") and tokens[-1].endswith("段"):
        segment = _parse_number(tokens[-1][1:-1])
        if segment is None or len(tokens) != (4 if by_round else 3):
            return usage_text("请在页码后指定段号，例如「战报 回放 最新 1 第2段」。")
        tokens = tokens[:-1]
    round_no = None
    if by_round:
        if len(tokens) not in (2, 3) or (round_no := _parse_number(tokens[1], minimum=0)) is None:
            return usage_text("请输入回合号，例如「战报 回合 最新 1」，0 表示开场。")
        tokens = [tokens[0], *tokens[2:]]
    if not tokens:
        return usage_text("回放战报需要指定战报编号，例如「战报 回放 12 1」或「战报 回放 最新」。")
    report_id_token = tokens[0]
    page = 1
    if len(tokens) >= 2:
        parsed = _parse_number(tokens[1])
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
        "round_no": round_no,
        "page": page,
        "page_size": page_size,
        "is_admin": bool(is_admin),
        "admin": bool(is_admin),
    }
    payload, rejection = await _safe_call(method, values, (user_id, report_id))
    if rejection is not None:
        reason, subject, message, extra = rejection
        if reason in ("page_missing", "battle_report_page_missing"):
            pages = field(extra, "pages", "total_pages")
            page_label = f"第{safe_text(subject)}页" if str(subject).isdigit() else safe_text(subject, "该页")
            if by_round and pages == 0:
                message = f"没有第{round_no}回合的记录。可发送「战报 回放 {report_id}」查看已保存的内容。"
            else:
                scope = f"第{round_no}回合" if by_round else "本场"
                command = f"战报 回合 {report_id} {round_no}" if by_round else f"战报 回放 {report_id}"
                hint = f"，{scope}共{pages}页" if pages else ""
                message = f"{page_label}不存在{hint}。可发送「{command} 1」从第一页查看。"
            return render_rejection(reason, subject or str(report_id_token), message)
        fallback_subject = report_id_token if reason in ("missing", "battle_report_missing", "battle_report_not_found", "forbidden", "battle_report_forbidden") else ""
        if reason in ("battle_report_corrupt", "corrupt") and (not message or message in ("战报操作未完成。",)):
            message = "该战报内容记录不完整，暂时无法回放，请联系管理员核对。"
        return render_rejection(reason, subject or fallback_subject, message)
    if payload is None:
        return render_rejection("missing", subject=report_id_token, message="未找到该战报，可能已被清理或编号有误。")
    return render_replay(payload, page=page, page_size=page_size, segment=segment, actions=actions)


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
    actions: list[tuple[str, str]] | None = None,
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
    actions:
        Optional output for buttons matching the rendered plain-text navigation.
    """
    tokens = str(argument or "").split()
    if tokens and tokens[0] in ("战报", "战斗回放"):
        if tokens == ["战斗回放"]:
            tokens = ["列表"]
        else:
            tokens = tokens[1:]
    uid = str(user_id)
    effective_page_size = _resolve_page_size(application, page_size)

    if application is None:
        return render_rejection("battle_report_unavailable", message="战报功能暂未开放，请稍后再试。")

    if not tokens:
        return help_text()

    head = tokens[0].strip()
    rest = tokens[1:]
    head_lower = head.casefold()

    if head_lower in HELP_ALIASES:
        return help_text()

    if head_lower in RECENT_ALIASES or head_lower in LIST_ALIASES:
        return await _do_list(application, uid, rest, actions=actions)

    if head_lower in STATS_ALIASES:
        return await _do_stats(application, uid, rest, is_admin=is_admin)

    # Current IDs are UUID prefixes. Retain the numeric shorthand for older reports.
    if head == "最新" or head.isdecimal() or re.fullmatch(r"[0-9a-f]{12}", head_lower):
        rest = tokens
    elif head_lower not in REPLAY_ALIASES and head_lower != "回合":
        return usage_text(f"未识别的参数：「{safe_text(head)}」。请使用列表、回放、统计或帮助。")

    return await _do_replay(
        application, uid, rest, is_admin=is_admin, page_size=effective_page_size,
        actions=actions, by_round=head_lower == "回合",
    )


__all__ = ["dispatch_battle_report", "help_text", "usage_text"]
