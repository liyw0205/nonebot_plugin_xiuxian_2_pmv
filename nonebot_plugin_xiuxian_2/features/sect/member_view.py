"""纯宗门成员列表筛选与职位统计。

成员查询的字段匹配和职位计数不需要物品目录、路径、配置或宿主对象；单独放在
这个模块后，目标端可以复用同一份规则而不导入旧的 NoneBot 辅助模块。
"""

from __future__ import annotations

from typing import Any

from ..base.keyword_page import matches_keyword


def filter_sect_member_rows(rows, keyword, position_titles=None):
    """按道号/职位名/境界/UID 过滤宗门成员行；空关键词保持原顺序。"""
    query = str(keyword or "").strip()
    if not query:
        return list(rows)
    titles = position_titles or {}
    kept = []
    for row in rows:
        position = row.get("sect_position")
        if matches_keyword(
            [
                row.get("user_name"),
                titles.get(str(position), ""),
                row.get("level"),
                row.get("user_id"),
            ],
            query,
        ):
            kept.append(row)
    return kept


def count_sect_positions(rows):
    """首页职位人数统计：{职位编号: 人数}。"""
    counts: dict[Any, int] = {}
    for row in rows:
        position = row.get("sect_position")
        counts[position] = counts.get(position, 0) + 1
    return counts


__all__ = ["filter_sect_member_rows", "count_sect_positions"]
