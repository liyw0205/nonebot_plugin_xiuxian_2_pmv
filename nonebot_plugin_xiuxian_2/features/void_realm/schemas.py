"""JSON-safe authoritative actors and rule failures; stats stay derived."""

from dataclasses import asdict, dataclass, field
from typing import Any

from .content import EQUIPMENT, EQUIPMENT_CAPS, GRADE_BP, GRADES, IDENTITIES


class Rejection(Exception):
    def __init__(self, reason: str, subject: str = ""):
        self.reason = reason
        self.subject = subject
        super().__init__(reason)


@dataclass
class Fighter:
    id: str
    name: str
    base: dict[str, int]
    identity: str = ""
    hp: int = 1
    energy: int = 3
    skills: dict[str, int] = field(default_factory=dict)
    equipment: list[dict | None] = field(default_factory=lambda: [None] * 5)
    items: dict[str, int] = field(default_factory=dict)
    permanent: dict[str, int] = field(default_factory=dict)
    next_effects: dict[str, dict] = field(default_factory=dict)
    statuses: dict[str, dict] = field(default_factory=dict)
    dots: dict[str, list[dict]] = field(default_factory=lambda: {"poison": [], "fire": []})
    shields: list[dict] = field(default_factory=list)
    ready: dict[str, int] = field(default_factory=dict)
    charge: dict | None = None
    delayed: dict | None = None
    battle_counts: dict[str, int] = field(default_factory=dict)
    turn_counts: dict[str, int] = field(default_factory=dict)
    budget: dict[str, int] = field(default_factory=dict)
    toughness: int = 1
    break_points: int = 0
    break_turn: int = 0
    steady: int = 0
    mirage_guard: int = 0
    immune: list[str] = field(default_factory=list)
    resists: dict[str, int] = field(default_factory=dict)
    interrupted_turn: int = 0
    metrics: dict[str, int] = field(default_factory=dict)

    def stats(self) -> dict[str, int]:
        raw: dict[str, int] = {}
        for instance in self.equipment:
            if instance is None:
                continue
            definition = EQUIPMENT[instance["definition"]]
            multiplier = GRADE_BP[GRADES.index(instance["grade"])]
            for key, amount in definition.stats.items():
                raw[key] = raw.get(key, 0) + amount * multiplier // 10000
            from .content import AFFIX_COUNTS
            for key, amount in instance.get("affixes", [])[:AFFIX_COUNTS[GRADES.index(instance["grade"])]]:
                raw[key] = raw.get(key, 0) + amount
        result = dict(self.base)
        for key, amount in self.permanent.items():
            result[key] = result.get(key, 0) + amount
        for key, amount in raw.items():
            result[key] = result.get(key, 0) + min(amount, EQUIPMENT_CAPS.get(key, amount))
        attack_bp = sum(s.get("attack_bp", 0) for s in self.statuses.values())
        result["attack"] = result["attack"] * (10000 + max(-5000, min(5000, attack_bp))) // 10000
        for key in ("defense", "speed"):
            result[key] = max(0, result[key] + sum(s.get(key, 0) for s in self.statuses.values()))
        result["crit_bp"] = min(5000, result.get("crit_bp", 500) + sum(s.get("crit_bp", 0) for s in self.statuses.values()))
        result["max_energy"] = result.get("max_energy", 6)
        result["equipment_raw"] = raw
        return result

    def equipped(self, mechanic: str) -> bool:
        return any(i is not None and EQUIPMENT[i["definition"]].mechanic == mechanic for i in self.equipment)

    def shield_total(self) -> int:
        return sum(s["amount"] for s in self.shields)

    def clamp_resources(self) -> None:
        stats = self.stats()
        self.hp = min(self.hp, stats["max_hp"])
        self.energy = min(self.energy, stats["max_energy"])

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, value):
        return cls(**value)


def identity_fighter(identity: str, actor_id: str, name: str = "") -> Fighter:
    definition = IDENTITIES[identity]
    return Fighter(actor_id, name or definition.name,
                   {"max_hp": definition.hp, "attack": definition.attack,
                    "defense": definition.defense, "speed": definition.speed,
                    "max_energy": 6, "crit_bp": 500}, identity, definition.hp,
                   skills={definition.special: 1})
