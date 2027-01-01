"""Domain rules: gameplay catalog, node normalization and read-only statistics."""

from __future__ import annotations

import re
from typing import Any, Iterable

GAMEPLAYS: dict[str, dict[str, Any]] = {
    "tower": {"label": "通天塔", "fields": ("damage", "skills", "pets", "natal")},
    "dungeon": {"label": "探索副本", "fields": ("damage", "skills", "pets", "natal")},
    "map": {"label": "地图节点", "fields": ("damage", "skills")},
    "arena": {"label": "竞技场", "fields": ("damage", "skills", "pets", "natal")},
    "pvp": {"label": "切磋", "fields": ("damage", "skills", "pets", "natal")},
    "demon": {"label": "魔修入侵", "fields": ("damage", "skills", "pets", "natal")},
    "world_boss": {"label": "世界BOSS", "fields": ("damage", "skills", "pets", "natal")},
    "cooperative": {"label": "仙途共闯", "fields": ("damage", "skills", "pets", "natal")},
    "void_realm": {"label": "虚空幻境", "fields": ("damage",)},
    "impart_pk": {"label": "虚神界", "fields": ("damage",)},
    "tianti": {"label": "炼体/天梯", "fields": ("damage",)},
    "other": {"label": "战斗", "fields": ("damage",)},
}

_ROUND_RE = re.compile(r"第\s*(\d+)\s*回合")
_DAMAGE_RE = re.compile(r"造成\s*([0-9]+(?:\.[0-9]+)?(?:万|亿)?)\s*(?:点)?(?:真实)?伤害")
_PET_MARKERS = ("灵宠", "宠物")
_NATAL_MARKERS = ("本命法宝", "道韵")
_SKILL_RE = re.compile(r"(?:施展|使用|发动|释放)([^\s，。！：:,]{1,20})")


def _to_number(text: str) -> int:
    unit = 1
    if text.endswith("亿"):
        unit, text = 100000000, text[:-1]
    elif text.endswith("万"):
        unit, text = 10000, text[:-1]
    return int(float(text) * unit)


def normalize_gameplay(value: Any) -> str:
    key = str(value or "other").strip().lower()
    aliases = {
        "通天塔": "tower", "副本": "dungeon", "探索副本": "dungeon", "地图": "map", "节点战斗": "map",
        "竞技场": "arena", "切磋": "pvp", "魔修": "demon", "魔修入侵": "demon", "世界boss": "world_boss",
        "世界BOSS": "world_boss", "仙途共闯": "cooperative", "幻境": "void_realm",
    }
    if key in GAMEPLAYS:
        return key
    return aliases.get(str(value or "").strip(), "other")


def normalize_node(raw: Any, seq: int, current_round: int) -> tuple[dict[str, Any], int]:
    if isinstance(raw, str):
        content, name, uin, is_system = raw, "", "", True
    elif isinstance(raw, dict):
        data = raw.get("data") if isinstance(raw.get("data"), dict) else raw
        if "content" not in data:
            raise ValueError("node missing content")
        content = str(data.get("content", "") or "")
        name = str(data.get("name", "") or "")
        uin = str(data.get("uin", "") or "")
        is_system = name == "Bot" or name == "系统"
    else:
        raise ValueError("unsupported node")
    speaker = name.split(" 当前血量：")[0].strip() if " 当前血量：" in name else name.strip()
    match = _ROUND_RE.search(content)
    round_no = current_round
    if match and ("------" in content or "☆" in content):
        round_no = max(0, int(match.group(1)))
        kind = "node"
    elif is_system or "宠物战绩" in content or "战斗结束" in content:
        kind = "system"
    else:
        kind = "node"
    return {
        "seq": seq,
        "round": round_no,
        "speaker": speaker,
        "uin": uin,
        "kind": kind,
        "content": content,
    }, round_no


def compute_statistics(gameplay: str, nodes: list[dict[str, Any]]) -> dict[str, Any]:
    info = GAMEPLAYS.get(gameplay, GAMEPLAYS["other"])
    damage_by_source: dict[str, dict[str, int]] = {}
    damage_by_skill: dict[str, dict[str, int]] = {}
    pets: dict[str, dict[str, Any]] = {}
    natal: dict[str, dict[str, Any]] = {}
    total_damage, hits = 0, 0
    max_round = 0
    for node in nodes:
        content = node.get("content", "")
        rnd = int(node.get("round") or 0)
        max_round = max(max_round, rnd)
        speaker = node.get("speaker") or "未知单位"
        for match in _DAMAGE_RE.finditer(content):
            amount = _to_number(match.group(1))
            total_damage += amount
            hits += 1
            entry = damage_by_source.setdefault(speaker, {"name": speaker, "amount": 0, "hits": 0})
            entry["amount"] += amount
            entry["hits"] += 1
            is_pet = any(m in content[: max(content.find(match.group(0)), 0)] for m in _PET_MARKERS) or "灵宠" in speaker or "宠物" in speaker
            is_natal = any(m in content for m in _NATAL_MARKERS)
            prefix = content[: content.find(match.group(0))].strip()
            skill_match = _SKILL_RE.search(prefix)
            skill_name = skill_match.group(1) if skill_match else ("普通攻击" if "攻击" in prefix else "特殊效果")
            if len(skill_name) > 16:
                skill_name = "战斗行动"
            sk = damage_by_skill.setdefault(skill_name, {"name": skill_name, "amount": 0, "hits": 0})
            sk["amount"] += amount
            sk["hits"] += 1
            if is_pet:
                key = f"{speaker}|{prefix[:20]}"
                p = pets.setdefault(key, {"name": prefix[:16] or speaker, "owner": speaker, "amount": 0, "hits": 0})
                p["amount"] += amount
                p["hits"] += 1
            elif is_natal:
                key = f"{speaker}|natal"
                p = natal.setdefault(key, {"name": "本命法宝", "owner": speaker, "amount": 0, "hits": 0})
                p["amount"] += amount
                p["hits"] += 1

    def sorted_list(mapping: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
        return sorted(mapping.values(), key=lambda x: (-int(x["amount"]), str(x["name"])))

    fields = info["fields"]
    available = []
    missing = []
    for label, field, items in (
        ("伤害来源", "damage", sorted_list(damage_by_source)),
        ("技能", "skills", sorted_list(damage_by_skill)),
        ("灵宠", "pets", sorted_list(pets)),
        ("法宝", "natal", sorted_list(natal)),
    ):
        if field not in fields:
            missing.append(label)
        elif items:
            available.append(label)
        else:
            missing.append(label)

    return {
        "gameplay_label": info["label"],
        "available": available,
        "missing": missing,
        "totals": {"damage": total_damage, "hits": hits, "rounds": max_round, "nodes": len(nodes)},
        "damage_by_source": sorted_list(damage_by_source),
        "damage_by_skill": sorted_list(damage_by_skill),
        "pets": sorted_list(pets),
        "natal_treasures": sorted_list(natal),
    }
