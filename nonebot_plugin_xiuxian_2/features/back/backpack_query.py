"""Read and project the ordinary backpack without host rendering or globals."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
import sqlite3
from typing import Any

from ...core.errors import DomainError
from ...core.numeric import require_exact_integer
from .backpack_search import filter_sections, parse_backpack_arg


EQUIPMENT_RANK_ORDER = [
    "无上", "极品仙器", "上品仙器", "下品仙器",
    "上品通天法器", "下品通天法器",
    "上品纯阳法器", "下品纯阳法器",
    "上品法器", "下品法器",
    "上品玄器", "下品玄器",
    "上品符器", "下品符器",
    "上品通天", "下品通天", "上品纯阳", "下品纯阳",
]
SKILL_RANK_ORDER = [
    "无上", "仙阶极品", "仙阶上品", "仙阶下品",
    "天阶上品", "天阶下品", "地阶上品", "地阶下品",
    "玄阶上品", "玄阶下品", "黄阶上品", "黄阶下品",
    "人阶上品", "人阶下品",
]

PILL_BUFF_TYPE_ORDER = {
    "hp": 1, "stamina": 2, "all": 3, "level_up_rate": 4,
    "level_up_big": 5, "atk_buff": 6, "exp_up": 7, "level_up": 8,
    "未知": 999,
}
PILL_BUFF_TYPE_NAMES = {
    "hp": "气血回复丹药", "stamina": "体力回复丹药", "all": "全状态回复丹药",
    "level_up_rate": "突破丹药", "level_up_big": "大境界突破丹药",
    "atk_buff": "永久攻击丹药", "exp_up": "经验增加丹药", "level_up": "突破辅助丹药",
    "未知": "未知类型丹药",
}
HERB_RANK_ORDER = [
    "一品药材", "二品药材", "三品药材", "四品药材", "五品药材",
    "六品药材", "七品药材", "八品药材", "九品药材",
]


class BackpackRowsSqlReader:
    """Read the same six live positive-inventory fields as the legacy reader."""

    def __init__(self, game_database: str | Path) -> None:
        self.game_database = Path(game_database)

    def read(self, user_id: str) -> list[dict[str, Any]]:
        from ...infrastructure.database import DatabaseUnitOfWork

        if not str(user_id or "").strip():
            raise DomainError("user_missing", "backpack owner is required",
                              {"reason": "user_missing", "subject": "actor"})
        try:
            with DatabaseUnitOfWork(self.game_database, read_only=True, require_exists=True) as uow:
                rows = uow.query_all(
                    "SELECT goods_id,goods_name,goods_type,goods_num,bind_num,state "
                    "FROM back WHERE user_id=?", (str(user_id),),
                )
        except sqlite3.Error as exc:
            raise DomainError("inventory_read_failed", "backpack could not be read",
                              {"reason": "inventory_read_failed", "subject": "backpack"}) from exc
        return [dict(row) for row in rows if require_exact_integer(
            row["goods_num"], field="goods_num", subject=str(row["goods_id"]),
        ) > 0]


def build_main_backpack_sections(
    rows: Iterable[Mapping[str, Any]],
    item_data_provider: Callable[[Any], Mapping[str, Any] | None],
    *,
    equipment_ranks: Sequence[str] = EQUIPMENT_RANK_ORDER,
    skill_ranks: Sequence[str] = SKILL_RANK_ORDER,
    equipment_state_reader: Callable[[Any], bool] | None = None,
) -> list[tuple[str, list[dict[str, Any]]]]:
    """Preserve Markdown inventory grouping, stored names and first-row state."""
    equipment = {kind: [] for kind in ("法器", "防具")}
    skills = {kind: [] for kind in ("功法", "神通", "辅修功法", "身法", "瞳术")}
    others = {kind: [] for kind in ("神物", "聚灵旗", "特殊道具", "炼丹炉", "礼包")}

    def rank_index(level, ranks):
        return next((index for index, rank in enumerate(ranks) if rank in str(level)), 999)

    merged = {}
    for source in rows:
        subject = str(source["goods_id"])
        count = require_exact_integer(source.get("goods_num", 0), field="goods_num", subject=subject)
        if count <= 0:
            continue
        bound = require_exact_integer(source.get("bind_num", 0), field="bind_num", subject=subject)
        key = (source["goods_id"], source["goods_name"], source.get("goods_type", ""))
        if key not in merged:
            merged[key] = dict(goods_id=key[0], name=key[1], goods_type=key[2], count=0, bind=0)
            if "state" in source:
                merged[key]["state"] = source["state"]
        merged[key]["count"] += count
        merged[key]["bind"] += bound

    for row in merged.values():
        kind = row["goods_type"]
        if kind in ("丹药", "药材"):
            continue
        info = item_data_provider(row["goods_id"])
        if not info:
            continue
        item_type = row["item_type"] = info.get("item_type", "")
        if kind == "装备" and item_type in equipment:
            if "state" in row:
                equipped = int(row["state"] or 0) == 1
            elif equipment_state_reader is not None:
                equipped = bool(equipment_state_reader(row["goods_id"]))
            else:
                raise DomainError(
                    "inventory_state_unavailable", "equipment state is required",
                    {"reason": "inventory_state_unavailable", "subject": str(row["goods_id"])},
                )
            row["_is_equipped"] = row["is_equipped"] = equipped
            row["_sort_idx"] = rank_index(info.get("level", ""), equipment_ranks)
            equipment[item_type].append(row)
        elif kind == "技能" and item_type in skills:
            row["_sort_idx"] = rank_index(info.get("level", ""), skill_ranks)
            skills[item_type].append(row)
        elif kind in others:
            others[kind].append(row)

    sections = []
    for title, entries in equipment.items():
        if entries:
            sections.append((title, sorted(entries, key=lambda row: (
                0 if row["is_equipped"] else 1, row["_sort_idx"], row["name"],
            ))))
    for title, entries in skills.items():
        if entries:
            ordered = sorted(entries, key=lambda row: (row["_sort_idx"], row["name"]))
            sections.append((title, ordered))
    for title, entries in others.items():
        if entries:
            sections.append((title, sorted(entries, key=lambda row: row["name"])))
    return sections


def _merge_special_rows(
    rows: Iterable[Mapping[str, Any]],
    item_data_provider: Callable[[Any], Mapping[str, Any] | None],
    *,
    goods_type: str,
    category: Callable[[Mapping[str, Any]], str],
    categories: Sequence[str],
) -> dict[str, dict[str, dict[str, Any]]]:
    """Merge one legacy inventory kind without importing its presentation layer."""
    buckets: dict[str, dict[str, dict[str, Any]]] = {name: {} for name in categories}
    for source in rows:
        if str(source.get("goods_type", "")) != goods_type:
            continue
        subject = str(source.get("goods_id", ""))
        count = require_exact_integer(source.get("goods_num", 0), field="goods_num", subject=subject)
        if count <= 0:
            continue
        bound = require_exact_integer(source.get("bind_num", 0), field="bind_num", subject=subject)
        info = item_data_provider(source.get("goods_id"))
        if not info:
            continue
        section = category(info)
        if section not in buckets and goods_type == "丹药":
            buckets[section] = {}
        if section not in buckets:
            continue
        name = str(source.get("goods_name", ""))
        row = buckets[section].setdefault(
            name, {"name": name, "goods_type": goods_type, "count": 0, "bind": 0}
        )
        row["count"] += count
        row["bind"] += bound
    return buckets


def build_danyao_backpack_sections(
    rows: Iterable[Mapping[str, Any]],
    item_data_provider: Callable[[Any], Mapping[str, Any] | None],
) -> list[tuple[str, list[dict[str, Any]]]]:
    """Project pill inventory using the legacy buff-type order and labels."""
    buckets = _merge_special_rows(
        rows, item_data_provider, goods_type="丹药",
        category=lambda info: str(info.get("buff_type", "未知") or "未知"),
        categories=tuple(PILL_BUFF_TYPE_NAMES),
    )
    sections = []
    for buff_type in sorted(buckets, key=lambda value: PILL_BUFF_TYPE_ORDER.get(value, 999)):
        entries = sorted(buckets[buff_type].values(), key=lambda row: row["name"])
        if entries:
            sections.append((PILL_BUFF_TYPE_NAMES.get(buff_type, f"{buff_type}类丹药"), entries))
    return sections


def build_yaocai_backpack_sections(
    rows: Iterable[Mapping[str, Any]],
    item_data_provider: Callable[[Any], Mapping[str, Any] | None],
) -> list[tuple[str, list[dict[str, Any]]]]:
    """Project herb inventory using the legacy one-to-nine rank order."""
    buckets = _merge_special_rows(
        rows, item_data_provider, goods_type="药材",
        category=lambda info: str(info.get("level", "")),
        categories=HERB_RANK_ORDER,
    )
    return [
        (level, sorted(buckets[level].values(), key=lambda row: row["name"]))
        for level in HERB_RANK_ORDER
        if buckets[level]
    ]


def paginate_backpack_sections(sections, current_page: int, per_page: int = 15):
    flat = [(title, row) for title, rows in sections for row in rows]
    if not flat:
        return [], 1, 1
    total_pages = (len(flat) + per_page - 1) // per_page
    current_page = max(1, min(current_page, total_pages))
    start = (current_page - 1) * per_page
    grouped = {}
    for title, row in flat[start:start + per_page]:
        grouped.setdefault(title, []).append(row)
    return list(grouped.items()), current_page, total_pages


@dataclass(frozen=True)
class BackpackPage:
    sections: list[tuple[str, list[dict[str, Any]]]]
    keyword: str
    current_page: int
    total_pages: int
    total_entries: int


class BackpackQuery:
    def __init__(
        self,
        rows_reader: Callable[[str], Iterable[Mapping[str, Any]]],
        item_data_provider: Callable[[Any], Mapping[str, Any] | None],
        *,
        equipment_state_reader: Callable[[Any], bool] | None = None,
    ) -> None:
        self.rows_reader = rows_reader
        self.item_data_provider = item_data_provider
        self.equipment_state_reader = equipment_state_reader

    def sections(self, user_id: str, *, keyword: str = ""):
        sections = build_main_backpack_sections(
            self.rows_reader(user_id) or [], self.item_data_provider,
            equipment_state_reader=self.equipment_state_reader,
        )
        return filter_sections(sections, keyword)

    def page(self, user_id: str, argument: Any = "") -> BackpackPage:
        parsed = parse_backpack_arg(argument)
        sections = self.sections(user_id, keyword=parsed["keyword"])
        page, current, total = paginate_backpack_sections(sections, parsed["page"])
        return BackpackPage(page, parsed["keyword"], current, total,
                            sum(len(rows) for _, rows in sections))
