"""Plain-text rendering for battle report lists, replays and statistics.

Only persisted battle report payloads are rendered; no battle logic runs here.
URLs such as ``mqqapi://`` or ``http(s)://`` are never emitted in plain text.
"""

from __future__ import annotations

import datetime
import json
import re
from collections.abc import Mapping
from typing import Any

from ....core.number_format import number_to

_URI_RE = re.compile(r"(?:mqqapi|mqqopensdkapi|https?)://[^\s，。；）)\]】]*", re.IGNORECASE)
_TRAILING_QQ_RE = re.compile(r"[（(]\s*mqqapi://[^）)\s]*[）)]", re.IGNORECASE)

OUTCOME_LABELS = {
    "win": "胜利",
    "win_p1": "胜利",
    "win_1": "胜利",
    "victory": "胜利",
    "1": "胜利",
    "lose": "失败",
    "loss": "失败",
    "lose_p1": "失败",
    "lose_1": "失败",
    "defeat": "失败",
    "0": "失败",
    "draw": "平局",
    "tie": "平局",
    "-1": "平局",
}

GAMEPLAY_LABELS = {
    "tower": "通天塔",
    "dungeon": "探索副本",
    "map": "地图节点",
    "arena": "竞技场",
    "pvp": "切磋",
    "demon": "魔修入侵",
    "world_boss": "世界BOSS",
    "cooperative": "仙途共闯",
    "void_realm": "虚空幻境",
    "impart_pk": "虚神界",
    "tianti": "炼体/天梯",
    "other": "战斗",
}

STAT_EMPTY_TEXT = "本场无此项记录"
DEFAULT_PAGE_SIZE = 8
LIST_PAGE_SIZE = 10
# Leave room for the QQ adapter's four inline commands and sender mention.
REPLAY_TEXT_LIMIT = 3500 - 512


def _plain_content(value: Any) -> str:
    """Remove links while preserving the saved text's punctuation and spacing."""
    text = str(value).replace("\x00", "")
    return _URI_RE.sub("", _TRAILING_QQ_RE.sub("", text))


def safe_text(value: Any, default: str = "") -> str:
    """Convert a value to single-line plain text without links or mqqapi URLs."""
    if value is None:
        return default
    text = " ".join(_plain_content(value).split())
    text = text.strip("：:，, ")
    return text if text else default


def field(obj: Any, *names: str, default: Any = None) -> Any:
    """Read the first non-None value from a dict or object attribute."""
    for name in names:
        if isinstance(obj, Mapping):
            value = obj.get(name)
        else:
            value = getattr(obj, name, None)
        if value is not None:
            return value
    return default


def as_list(value: Any) -> list[Any]:
    if value is None:
        return []
    if isinstance(value, (str, bytes)):
        return [value.decode("utf-8", "ignore") if isinstance(value, bytes) else value]
    if isinstance(value, Mapping):
        return [value]
    if isinstance(value, (list, tuple, set)):
        return list(value)
    return [value]


def format_time(value: Any) -> str:
    if value is None or value == "":
        return "时间未知"
    if isinstance(value, datetime.datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        stamp = float(value)
        if stamp > 1e11:
            stamp /= 1000.0
        if stamp <= 0:
            return "时间未知"
        return datetime.datetime.fromtimestamp(stamp).strftime("%Y-%m-%d %H:%M:%S")
    return safe_text(value, "时间未知")


def gameplay_label(value: Any, explicit_label: Any = None) -> str:
    if explicit_label:
        cleaned = safe_text(explicit_label)
        if cleaned:
            return cleaned
    raw = safe_text(value, "未知玩法")
    try:
        from ..domain import GAMEPLAYS

        key = str(raw).strip().lower()
        if key in GAMEPLAYS and GAMEPLAYS[key].get("label"):
            return str(GAMEPLAYS[key]["label"])
    except Exception:  # noqa: BLE001
        pass
    return GAMEPLAY_LABELS.get(raw.casefold(), raw)


def _gameplay_name(record: Any) -> str:
    return gameplay_label(
        field(record, "gameplay", "mode", "source", "battle_type", default="未知玩法"),
        field(record, "gameplay_label", default=None),
    )


def outcome_label(record: Any) -> str:
    raw = field(record, "outcome", "result", "result_label", default=None)
    if raw is None:
        winner = field(record, "winner", "win", "is_win", default=None)
        if isinstance(winner, bool):
            return "胜利" if winner else "失败"
        if winner is not None and str(winner).strip() != "":
            raw = winner
    if isinstance(raw, bool):
        return "胜利" if raw else "失败"
    if raw is None or str(raw).strip() == "":
        return "结果未知"
    key = str(raw).strip().casefold()
    return OUTCOME_LABELS.get(key, safe_text(raw))


def report_id_of(record: Any) -> str:
    return safe_text(field(record, "report_id", "id", "uid", "battle_id", default="?"), "?")


def extract_items(payload: Any) -> tuple[list[Any], dict[str, Any]]:
    """Unwrap a list payload into ``(items, metadata)``."""
    if isinstance(payload, list):
        return list(payload), {}
    if payload is None:
        return [], {}
    items = None
    for key in ("items", "reports", "rows", "records", "list", "results"):
        value = field(payload, key, default=None)
        if isinstance(value, (list, tuple)):
            items = list(value)
            break
    if items is None:
        return [], payload if isinstance(payload, Mapping) else {}
    meta = dict(payload) if isinstance(payload, Mapping) else {}
    for key in ("items", "reports", "rows", "records", "list", "results"):
        meta.pop(key, None)
    return items, meta


def extract_nodes(payload: Any) -> tuple[list[Any], dict[str, Any], Any]:
    """Unwrap a detail payload into ``(nodes, metadata, statistics)``."""
    if isinstance(payload, list):
        return list(payload), {}, None
    if payload is None:
        return [], {}, None
    inner = field(payload, "report", "record", "data", default=None)
    if isinstance(inner, Mapping) and field(payload, "nodes", "events", "timeline", default=None) is None:
        merged = dict(inner)
        for key, value in (payload.items() if isinstance(payload, Mapping) else []):
            if key not in ("report", "record", "data") and key not in merged:
                merged[key] = value
        payload = merged
    nodes = None
    for key in ("nodes", "events", "timeline", "turns", "rounds", "logs", "report_lines", "entries"):
        value = field(payload, key, default=None)
        if isinstance(value, (list, tuple)):
            nodes = list(value)
            break
    meta = dict(payload) if isinstance(payload, Mapping) else {}
    if nodes is None:
        text_field = field(payload, "text", "content", "summary", default=None)
        if isinstance(text_field, str) and text_field.strip():
            nodes = text_field.strip().splitlines()
    stats = field(payload, "statistics", "stats", "statistics_summary", default=None)
    if nodes is None:
        return [], meta, stats
    for key in ("nodes", "events", "timeline", "turns", "rounds", "logs", "report_lines", "entries"):
        meta.pop(key, None)
    return nodes, meta, stats


def node_text(node: Any) -> str:
    if isinstance(node, str):
        return _plain_content(node)
    if isinstance(node, (int, float)) and not isinstance(node, bool):
        return safe_text(node)
    if isinstance(node, Mapping) or hasattr(node, "__dict__"):
        turn = field(node, "turn", "round", "round_no", "turn_no", default=None)
        text = field(node, "text", "message", "content", "desc", "description", "summary", "label", default=None)
        speaker = field(node, "speaker", "actor_name", default="")
        if text is not None:
            cleaned = _plain_content(text)
            parts = []
            turn_num = None
            if turn is not None:
                try:
                    turn_num = int(turn)
                except (TypeError, ValueError):
                    turn_num = None
            if turn_num and not cleaned.startswith(f"第{turn_num}回合"):
                parts.append(f"[第{turn_num}回合]")
            if speaker and safe_text(speaker) not in cleaned[:12]:
                parts.append(safe_text(speaker))
            parts.append(cleaned)
            return " ".join(parts)
        actor = field(node, "actor", "source", "caster", "attacker", "from_name", default="")
        action = field(node, "action", "skill", "skill_name", "type", "kind", default="")
        target = field(node, "target", "target_name", "receiver", default="")
        damage = field(node, "damage", "amount", "value", default=None)
        pieces = []
        if turn is not None:
            pieces.append(f"[第{safe_text(turn)}回合]")
        if actor:
            pieces.append(safe_text(actor))
        if action:
            pieces.append(f"使用{safe_text(action)}")
        if target:
            pieces.append(f"→ {safe_text(target)}")
        if damage is not None:
            try:
                pieces.append(f"造成{number_to(int(damage))}伤害")
            except (TypeError, ValueError):
                pieces.append(f"数值：{safe_text(damage)}")
        if pieces:
            return " ".join(pieces)
        try:
            raw = json.dumps(node if isinstance(node, Mapping) else vars(node), ensure_ascii=False, default=str)
        except (TypeError, ValueError):
            raw = str(node)
        return safe_text(raw)
    return safe_text(node)


def render_summary_header(record_or_meta: Any, *, page: int | None = None, total_pages: int | None = None) -> str:
    """First line summarizing gameplay, outcome, time and total rounds/nodes."""
    gameplay = _gameplay_name(record_or_meta)
    outcome = outcome_label(record_or_meta)
    created = format_time(field(record_or_meta, "occurred_at", "created_at", "create_time", "timestamp", "time", "ended_at", "finished_at", default=None))
    nodes_total = field(record_or_meta, "total_nodes", "node_count", "stored_count", "nodes_count", default=None)
    turns = field(record_or_meta, "round_count", "total_rounds", "rounds", "turns_count", "total_turns", "max_turn", default=None)
    scale = []
    if turns is not None:
        scale.append(f"共{safe_text(turns)}回合")
    if nodes_total is not None:
        scale.append(f"共{safe_text(nodes_total)}条记录")
    elif not turns and isinstance(field(record_or_meta, "nodes", default=None), (list, tuple)):
        scale.append(f"共{len(field(record_or_meta, 'nodes'))}条记录")
    parts = [f"【战报 · {gameplay}】", outcome]
    if created != "时间未知":
        parts.append(created)
    parts.extend(scale)
    if page is not None and total_pages is not None:
        parts.append(f"第{page}/{total_pages}页")
    return " · ".join(parts)


def render_report_list(
    items_or_payload: Any, *, page: int = 1, page_size: int = LIST_PAGE_SIZE, gameplay: str = "",
    actions: list[tuple[str, str]] | None = None,
) -> str:
    items, meta = extract_items(items_or_payload)
    page = max(1, int(page or 1))
    page_size = max(1, int(page_size or LIST_PAGE_SIZE))
    start = (page - 1) * page_size
    # The application returns the current slice plus one lookahead row.
    if not any(k in meta for k in ("page", "count", "has_more", "pages", "total_pages")):
        items = items[start:]
    visible = items[:page_size]
    has_more = len(items) > page_size or bool(meta.get("has_more"))
    total_pages = field(meta, "total_pages", "pages", default=None)
    if total_pages is not None:
        has_more = page < int(total_pages)

    title = f"【最近战报 · {gameplay_label(gameplay)}】" if gameplay else "【最近战报】"
    lines = [title, f"第{page}页 · 本页{len(visible)}场"]
    if not visible:
        lines.append("暂无符合条件的战报记录。")
    else:
        for offset, item in enumerate(visible, start=start + 1):
            gameplay_name = _gameplay_name(item)
            outcome = outcome_label(item)
            created = format_time(field(item, "occurred_at", "created_at", "create_time", "timestamp", "time", default=None))
            turns = field(item, "round_count", "total_rounds", "rounds", "turns_count", "total_turns", default=None)
            rid = report_id_of(item)
            extra = f" · {safe_text(turns)}回合" if turns is not None else ""
            opponent = field(item, "opponent", "opponent_name", "enemy_name", "target_name", default=None)
            vs = f" vs {safe_text(opponent)}" if opponent else ""
            title_text = field(item, "title", default="")
            title_part = f" · {safe_text(title_text)}" if title_text and safe_text(title_text) != gameplay_name else ""
            lines.append(f"{offset}. [{rid}] {gameplay_name} · {outcome}{title_part}{extra}{vs} · {created}")
    if field(meta, "skipped_corrupt", default=0):
        lines.append(f"提示：另有 {safe_text(meta['skipped_corrupt'])} 条损坏记录已跳过。")
    base = f"战报 列表 {gameplay}" if gameplay else "战报 列表"
    nav = []
    if page > 1:
        nav.append(("上一页", f"{base} {page - 1}"))
    if has_more:
        nav.append(("下一页", f"{base} {page + 1}"))
    if visible:
        rid = report_id_of(visible[0])
        nav.extend([("回放首场", f"战报 回放 {rid}"), ("首场统计", f"战报 统计 {rid}")])
    if actions is not None:
        actions.extend(nav)
    lines.extend(f"{label}：{command}" for label, command in nav)
    lines.append("其他战报：战报 回放 <编号> [页码]、战报 回合 <编号> <回合号>、战报 统计 <编号>")
    return "\n".join(line for line in lines if line is not None)


def render_replay(
    record_or_payload: Any,
    *,
    page: int = 1,
    page_size: int = DEFAULT_PAGE_SIZE,
    segment: int = 1,
    actions: list[tuple[str, str]] | None = None,
) -> str:
    nodes, meta, _ = extract_nodes(record_or_payload)
    server_page_size = field(meta, "page_size", default=None)
    try:
        effective_size = max(1, min(25, int(server_page_size))) if server_page_size is not None else max(1, min(25, int(page_size or DEFAULT_PAGE_SIZE)))
    except (TypeError, ValueError):
        effective_size = max(1, min(25, int(page_size or DEFAULT_PAGE_SIZE)))
    total_nodes = field(meta, "total_nodes", "node_count", "stored_count", default=len(nodes))
    try:
        total_nodes = max(0, int(total_nodes))
    except (TypeError, ValueError):
        total_nodes = len(nodes)
    total_pages = field(meta, "total_pages", "pages", "page_count", default=None)
    if total_pages is None:
        total_pages = max(1, (total_nodes + effective_size - 1) // effective_size)
    total_pages = max(1, int(total_pages))
    meta_page = field(meta, "page", default=None)
    try:
        page = int(meta_page) if meta_page is not None else max(1, int(page or 1))
    except (TypeError, ValueError):
        page = max(1, int(page or 1))
    start = (page - 1) * effective_size
    # `nodes` from read() is already the requested page slice.
    visible = nodes if field(meta, "page", default=None) is not None else nodes[start:start + effective_size]

    header_meta = dict(meta)
    if not field(header_meta, "nodes", default=None):
        header_meta.setdefault("total_nodes", total_nodes)
    header = render_summary_header(header_meta, page=page, total_pages=total_pages)
    if len(header) > 240:
        header = f"【战报】第{page}/{total_pages}页"
    rid = report_id_of(record_or_payload if not isinstance(record_or_payload, Mapping) or field(record_or_payload, "report_id", "id", default=None) is not None else meta)
    range_end = (start + len(visible)) if visible else 0
    lines = [header, f"战报编号：{rid} · 本页节点 {start + 1 if visible else 0}-{range_end}/{total_nodes}", ""]
    round_no = field(meta, "round_no")
    command = f"战报 回放 {rid}"
    if round_no is not None:
        command = f"战报 回合 {rid} {round_no}"
        lines[1] += " · 开场" if round_no == 0 else f" · 第{round_no}回合"
    body_lines = []
    if not visible:
        if total_nodes and page > total_pages:
            body_lines.append(f"页码超出范围（共{total_pages}页），请使用「{command} 1」从第一页查看。")
        else:
            body_lines.append("本场暂无可回放的战斗节点记录。")
    else:
        for index, node in enumerate(visible, start=start + 1):
            seq = field(node, "seq", default=None)
            prefix = safe_text(seq) if seq is not None else str(index)
            body_lines.append(f"{prefix}. {node_text(node)}")
    nav = []
    if page > 1:
        nav.append(("上一页", f"{command} {page - 1}"))
    if page < total_pages:
        nav.append(("下一页", f"{command} {page + 1}"))
    rounds = [row["round"] for row in meta.get("round_index", ()) if isinstance(row.get("round"), int)]
    if round_no is None and rounds:
        first_round = next((n for n in rounds if n > 0), rounds[0])
        nav.append(("按回合查看", f"战报 回合 {rid} {first_round}"))
    elif round_no in rounds:
        index = rounds.index(round_no)
        if index:
            nav.append(("上一回合", f"战报 回合 {rid} {rounds[index - 1]}"))
        if index + 1 < len(rounds):
            nav.append(("下一回合", f"战报 回合 {rid} {rounds[index + 1]}"))
        nav.append(("整场回放", f"战报 回放 {rid}"))
    nav.append(("统计查看", f"战报 统计 {rid}"))
    footer = []
    if field(meta, "truncated", default=False):
        kept = field(meta, "stored_count", "node_count", default=total_nodes)
        footer.append(f"战报较长，仅保留前 {kept} 条。")

    # Use the same budget on every segment. Reserve both directions even on the
    # first/last segment, so changing button counts never shifts the cut points.
    body = "\n".join(body_lines)
    page_command = f"{command} {page}"
    overhead = "\n".join([
        *lines, "", "", *[f"{label}：{value}" for label, value in nav], *footer,
        f"上一段：{page_command} 第999999999段", f"下一段：{page_command} 第999999999段",
        " · 第999999999/999999999段",
    ])
    budget = REPLAY_TEXT_LIMIT - len(overhead)
    if budget < 1:
        return render_rejection("battle_report_corrupt", message="战报摘要或编号异常，无法生成回放。")
    segments = max(1, (len(body) + budget - 1) // budget)
    if not 1 <= segment <= segments:
        first = f"{page_command} 第1段"
        if actions is not None:
            actions.append(("回到首段", first))
        return render_rejection("battle_report_page_missing", str(segment), f"本页共{segments}段，请发送「{first}」回到首段。")
    if segments > 1:
        lines[1] += f" · 第{segment}/{segments}段"
        if segment > 1:
            nav.insert(0, ("上一段", f"{page_command} 第{segment - 1}段"))
        if segment < segments:
            nav.insert(0, ("下一段", f"{page_command} 第{segment + 1}段"))
    lines.extend([body[(segment - 1) * budget:segment * budget], ""])
    if actions is not None:
        actions.extend(nav)
    lines.extend(f"{label}：{value}" for label, value in nav)
    lines.extend(footer)
    return "\n".join(lines)


def _stat_rows(value: Any) -> list[tuple[str, str]]:
    """Normalize a damage/skill/pet/treasure breakdown into ``(label, detail)`` rows."""
    rows: list[tuple[str, str]] = []
    if isinstance(value, Mapping):
        # Either {name: count_or_damage} or {player: {name: val}} or {"name": ..., "damage": ...}.
        if any(key in value for key in ("name", "skill_name", "pet_name", "treasure_name", "item_name")):
            value = [value]
        else:
            for key, item in value.items():
                if isinstance(item, Mapping):
                    detail = _format_stat_mapping(item)
                    rows.append((safe_text(key), detail))
                elif isinstance(item, (int, float)) and not isinstance(item, bool):
                    rows.append((safe_text(key), f"{number_to(int(item))}"))
                else:
                    rows.append((safe_text(key), safe_text(item)))
            return sorted(rows, key=lambda pair: pair[0])
    for entry in as_list(value):
        if isinstance(entry, (int, float, str)):
            rows.append((safe_text(entry), ""))
            continue
        name = field(entry, "name", "skill_name", "pet_name", "treasure_name", "item_name", "source", "label", "title", default=None)
        if name is None and isinstance(entry, Mapping) and len(entry) == 1:
            only_key, only_val = next(iter(entry.items()))
            if isinstance(only_val, Mapping):
                rows.append((safe_text(only_key), _format_stat_mapping(only_val)))
            else:
                rows.append((safe_text(only_key), safe_text(only_val)))
            continue
        detail = _format_stat_mapping(entry)
        rows.append((safe_text(name, "未命名"), detail))
    return rows


def _format_stat_mapping(entry: Any) -> str:
    parts = []
    damage = field(entry, "damage", "total_damage", "hurt", "value", "amount", default=None)
    count_only = None
    if damage is None:
        count_only = field(entry, "num", "count", default=None)
    times = field(entry, "times", "hits", "casts", "uses", "frequency", "count", default=None)
    owner = field(entry, "owner", "owner_name", default=None)
    share = field(entry, "ratio", "percent", "share", default=None)
    if not isinstance(entry, Mapping):
        return safe_text(entry)
    if owner:
        parts.append(f"所属{safe_text(owner)}")
    if damage is not None:
        try:
            parts.append(f"伤害{number_to(int(damage))}")
        except (TypeError, ValueError):
            parts.append(f"数值{safe_text(damage)}")
    if times is not None:
        label_word = "攻击" if damage is not None or count_only is not None else "使用"
        parts.append(f"{label_word}{safe_text(times)}次")
    elif count_only is not None:
        parts.append(f"{number_to(int(count_only)) if isinstance(count_only, (int, float)) else safe_text(count_only)}次")
    if share is not None:
        try:
            numeric = float(share)
            if numeric <= 1 and field(entry, "ratio", "share", default=None) is not None:
                numeric *= 100
            parts.append(f"占比{numeric:.1f}%")
        except (TypeError, ValueError):
            parts.append(f"占比{safe_text(share)}")
    return " · ".join(parts) if parts else "已记录"


def render_statistics(record_or_stats: Any, report_id: str | None = None) -> str:
    """Render damage source, skill, pet and treasure statistics (missing ones explicit)."""
    stats = field(record_or_stats, "statistics", "stats", default=None)
    source = stats if isinstance(stats, (Mapping, list)) and stats is not None else record_or_stats
    if report_id is None:
        report_id = report_id_of(record_or_stats)

    sections = (
        ("伤害来源统计", ("damage_by_source", "damage_sources", "damage_by", "sources", "damage", "damage_source")),
        ("技能统计", ("damage_by_skill", "skills", "skill_stats", "skill_usage", "skill")),
        ("灵宠统计", ("pets", "pet_stats", "pet_damage", "pet", "spirit_pets")),
        ("法宝统计", ("natal_treasures", "treasures", "treasure_stats", "artifacts", "artifact_stats", "法宝", "fabao", "treasure")),
    )
    gameplay = _gameplay_name(record_or_stats)
    missing_labels = set(as_list(field(source, "missing", default=None)))
    lines = [f"【战报统计 · {gameplay}】（依据战报文本推算）", f"战报编号：{safe_text(report_id, '?')}"]
    totals = field(source, "totals", default=None)
    if isinstance(totals, Mapping):
        td = field(totals, "damage", default=None)
        th = field(totals, "hits", default=None)
        tr = field(totals, "rounds", default=None)
        summary_bits = []
        if td is not None:
            summary_bits.append(f"总伤害{number_to(int(td)) if isinstance(td, (int, float)) else safe_text(td)}")
        if th is not None:
            summary_bits.append(f"攻击{safe_text(th)}次")
        if tr is not None:
            summary_bits.append(f"共{safe_text(tr)}回合")
        if summary_bits:
            lines.append("汇总：" + " · ".join(summary_bits))
    lines.append("")
    section_labels = ("伤害来源", "技能", "灵宠", "法宝")
    for (title, keys), label in zip(sections, section_labels):
        lines.append(f"■ {title}")
        value = None
        for key in keys:
            candidate = field(source, key, default=None)
            if candidate is not None and candidate != {} and candidate != []:
                value = candidate
                break
        if value is None:
            if label in missing_labels:
                lines.append(f"{STAT_EMPTY_TEXT}（该玩法未记录）")
            else:
                lines.append(STAT_EMPTY_TEXT)
        else:
            rows = _stat_rows(value)
            if not rows:
                lines.append(STAT_EMPTY_TEXT)
            else:
                for name, detail in rows[:30]:
                    lines.append(f"· {name}" + (f"：{detail}" if detail else ""))
                if len(rows) > 30:
                    lines.append(f"……其余 {len(rows) - 30} 项略")
        lines.append("")
    lines.append("以上统计基于已保存的战斗记录，不会重新进行战斗。")
    return "\n".join(lines).rstrip() + "\n"


def render_rejection(reason: str = "", subject: str = "", message: str = "") -> str:
    """Friendly Chinese rejection message preserving ``reason`` and ``subject``."""
    from ....core.player_reasons import reason_text

    domain_reasons: dict[str, str] = {}
    try:
        from ..domain import REASONS as DOMAIN_REASONS  # type: ignore

        domain_reasons = dict(DOMAIN_REASONS)
    except Exception:  # noqa: BLE001 - domain is optional during isolated tests
        domain_reasons = {}

    default_reason_text = {
        "battle_report_missing": "未找到指定的战报，可能已被清理、超出保留上限或编号有误。",
        "battle_report_forbidden": "你只能查看自己参与或拥有的战报。",
        "battle_report_page_missing": "该战报没有这一页内容，请换一个页码查看。",
        "battle_report_corrupt": "该战报内容记录不完整，暂时无法回放，请联系管理员核对。",
        "battle_report_limit_invalid": "分页或查询数量超出允许范围，请调整后重试。",
        "battle_report_gameplay_invalid": "玩法名称无法识别，请使用通天塔、竞技场、切磋、魔修入侵、仙途共闯等玩法名。",
        "battle_report_owner_invalid": "玩家身份无效，请确认已登录或完成角色注册。",
        "battle_report_not_found": "未找到指定的战报，可能已被清理或编号有误。",
        "missing": "未找到指定的战报，可能已被清理或编号有误。",
        "forbidden": "你没有权限查看该战报，仅限本人或参与本场战斗的道友查看。",
        "corrupt": "该战报内容记录不完整，暂时无法回放，请联系管理员核对。",
        "limit_invalid": "分页或查询数量超出允许范围，请调整后重试。",
    }
    text = ""
    if message and not _URI_RE.search(str(message)):
        text = safe_text(message)
    if not text and reason:
        text = (
            domain_reasons.get(reason)
            or reason_text(reason)
            or default_reason_text.get(reason)
            or ""
        )
    if not text:
        text = "战报查询未能完成，请稍后重试。" if reason else "暂未找到可展示的战报记录。"
    lines = ["【战报查询提示】", text]
    if subject:
        lines.append(f"相关对象：{safe_text(subject)}")
    if reason:
        lines.append(f"原因标识：{safe_text(reason)}")
    lines.append("可发送「战报 帮助」查看用法，或「战报 列表」查看最近战报。")
    return "\n".join(lines)


__all__ = [
    "DEFAULT_PAGE_SIZE",
    "LIST_PAGE_SIZE",
    "STAT_EMPTY_TEXT",
    "extract_items",
    "extract_nodes",
    "field",
    "gameplay_label",
    "render_rejection",
    "render_replay",
    "render_report_list",
    "render_statistics",
    "render_summary_header",
    "safe_text",
]
