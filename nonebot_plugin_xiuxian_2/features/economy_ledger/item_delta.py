"""Shared ledger item decoding with the two historical display contracts."""
from __future__ import annotations

import json
from typing import Any, Mapping


def parse_item_delta(raw: Any, *, view: str = "item_flow") -> list[dict[str, Any]]:
    if view not in {"item_flow", "weekly_report"}:
        raise ValueError("unsupported item delta view")
    text = "" if raw is None else str(raw).strip()
    if text.casefold() in {"", "[]", "{}", "null", "none"}:
        return []
    try:
        data = json.loads(text)
    except (TypeError, ValueError):
        return []
    if isinstance(data, dict):
        data = [data]
    if not isinstance(data, list):
        return []
    items = []
    for entry in data:
        if not isinstance(entry, Mapping):
            continue
        try:
            amount = int(entry.get("amount") or 0)
        except (TypeError, ValueError):
            amount = 0
        if amount == 0:
            continue
        if view == "item_flow":
            name = str(entry.get("name") or "").strip()
            if not name:
                item_id = entry.get("id")
                name = f"物品#{item_id}" if item_id not in (None, "") else "未知物品"
            kind = str(entry.get("type") or "").strip() or "其他"
        else:
            name = str(entry.get("name") or f"物品#{entry.get('id') or '?'}")
            kind = str(entry.get("type") or "")
        items.append({"name": name, "type": kind, "amount": amount})
    return items
