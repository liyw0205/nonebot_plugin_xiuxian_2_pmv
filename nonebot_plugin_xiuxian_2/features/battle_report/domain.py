"""Domain rules: gameplay catalog, node normalization and read-only statistics."""

from __future__ import annotations

import re
from collections.abc import Iterator
from decimal import Decimal
from typing import Any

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
# core.number_format.number_to advances one unit for every four decimal places.
_UNITS = "万 亿 兆 京 垓 秭 穰 沟 涧 正 载 极 恒河沙 阿僧祗 那由他 不思议 无量大".split()
_UNITS.extend(unit + "无量大" for unit in _UNITS[:12])
_POWERS = {unit: 4 * level for level, unit in enumerate(_UNITS, 1)}
_POWERS["万亿"] = _POWERS["兆"]
_NUMBER = rf"(?P<value>[0-9]{{1,128}}(?:\.[0-9]+)?)(?P<unit>{'|'.join(_POWERS)}|e\+[0-9]{{1,3}})?"
_HIT = rf"\s*(?:💥\s*)?{_NUMBER}\s*点?(?:真实)?伤害"
_DAMAGE_RE = re.compile(rf"造成{_HIT}")
_SEGMENT_RE = re.compile(rf"{_HIT}|miss|无敌抵挡|护盾吸收[^、！]*")
_GUARD_RE = re.compile(r"【宠物】[^【！\n]*护主，[^！\n]*！，?")
_DOT_SUFFIX_RE = re.compile(r"！（剩余\d+回合）")
_STATUS_LOSS_RE = re.compile(rf"(?P<status>中毒|流血)(?:消耗|损失)气血{_NUMBER}点$")
_UNKNOWN_SOURCE = "未采集"
_PET_MARKERS = ("灵宠", "宠物")
_NATAL_MARKERS = ("本命法宝", "道韵")
_SKILL_RE = re.compile(r"(?:施展|使用|发动|释放)([^\s，。！：:,]{1,20})")


def _to_number(match: re.Match[str]) -> int:
    unit = match["unit"] or ""
    exponent = int(unit[2:]) if unit.startswith("e+") else _POWERS.get(unit, 0)
    return int(Decimal(f"{match['value']}e+{exponent}"))


def _damage_events(content: str, speaker: str) -> Iterator[tuple[str, str, str, int]]:
    """Yield source, skill, action prefix and visible HP damage per hit."""
    for line in content.splitlines():
        # A defender's pet reaction can be inserted even between 造成 and the hit.
        line = _GUARD_RE.sub("", line)
        loss = _STATUS_LOSS_RE.search(line)
        if loss:
            amount = _to_number(loss)
            if amount:
                yield _UNKNOWN_SOURCE, loss["status"], "", amount
            continue
        for action in re.finditer("造成", line):
            prefix = line[:action.start()].strip()
            skill = _SKILL_RE.search(prefix)
            name = skill[1] if skill else ("普通攻击" if "攻击" in prefix else "特殊效果")
            pos = action.end()
            # MULTI_HIT shares one 造成 across all segments, including misses.
            while segment := _SEGMENT_RE.match(line, pos):
                pos = segment.end()
                if segment["value"] is not None and (amount := _to_number(segment)):
                    if _DOT_SUFFIX_RE.match(line, pos):
                        # SKILL_DOT is spoken by the victim. The caster is not in the log.
                        dot = prefix.removesuffix("💥会心一击，")
                        yield _UNKNOWN_SOURCE, dot or "持续伤害", "", amount
                    else:
                        yield speaker, name, prefix, amount
                if not line.startswith("、", pos):
                    break
                pos += 1


def normalize_gameplay(value: Any) -> str:
    key = str(value or "other").strip().lower()
    aliases = {
        "通天塔": "tower", "副本": "dungeon", "探索副本": "dungeon", "地图": "map", "节点战斗": "map",
        "竞技场": "arena", "切磋": "pvp", "魔修": "demon", "魔修入侵": "demon", "世界boss": "world_boss",
        "世界BOSS": "world_boss", "仙途共闯": "cooperative", "幻境": "void_realm",
    }
    if key in GAMEPLAYS:
        return key
    return aliases.get(key) or next((k for k, v in GAMEPLAYS.items() if v['label'].lower() == key), 'other')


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
    pet_summary = {}
    natal: dict[str, dict[str, Any]] = {}
    total_damage, hits = 0, 0
    max_round = 0
    for node in nodes:
        content = node.get("content", "")
        rnd = int(node.get("round") or 0)
        max_round = max(max_round, rnd)
        speaker = node.get("speaker") or _UNKNOWN_SOURCE
        if node.get("kind") == "system" or speaker in ("Bot", "系统"):
            speaker = _UNKNOWN_SOURCE
        # The engine repeats pet damage in a final recap. It must not count as a hit.
        if content.startswith('宠物战绩：'):
            for line in content.splitlines()[1:]:
                pet = re.match(r'(.+)的(.+?)：触发(\d+)次', line)
                if pet:
                    owner, name, triggers = pet.groups()
                    damage = _DAMAGE_RE.search(line)
                    pet_summary[owner, name] = dict(name=name, owner=owner, hits=int(triggers),
                                                    amount=_to_number(damage) if damage else 0)
            continue
        for source, skill_name, prefix, amount in _damage_events(content, speaker):
            total_damage += amount
            hits += 1
            entry = damage_by_source.setdefault(source, {"name": source, "amount": 0, "hits": 0})
            entry["amount"] += amount
            entry["hits"] += 1
            is_pet = any(m in prefix or m in source for m in _PET_MARKERS)
            is_natal = any(m in prefix for m in _NATAL_MARKERS)
            if len(skill_name) > 16:
                skill_name = "战斗行动"
            sk = damage_by_skill.setdefault(skill_name, {"name": skill_name, "amount": 0, "hits": 0})
            sk["amount"] += amount
            sk["hits"] += 1
            if is_pet:
                key = f"{source}|{prefix[:20]}"
                p = pets.setdefault(key, {"name": prefix[:16] or source, "owner": source, "amount": 0, "hits": 0})
                p["amount"] += amount
                p["hits"] += 1
            elif is_natal:
                found = re.search(r'【([^】]+)】道韵', prefix)
                name = found[1] if found else '本命法宝'
                key = f"{source}|{name}"
                p = natal.setdefault(key, {"name": name, "owner": source, "amount": 0, "hits": 0})
                p["amount"] += amount
                p["hits"] += 1

    def sorted_list(mapping: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
        return sorted(mapping.values(), key=lambda x: (-int(x["amount"]), str(x["name"])))

    if pet_summary:
        pets = pet_summary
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
