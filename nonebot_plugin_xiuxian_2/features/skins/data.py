"""皮肤目录读取与校验。

皮肤定义保存在 ``data/xiuxian/修炼物品/皮肤.json``，以 ``31000`` 起顺序编号。
本模块只负责读取、归类与解析；不读写玩家数据库，也不进入普通物品目录。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from functools import lru_cache
import json
from pathlib import Path
from typing import Any, Mapping

from ...core.numeric import SQLITE_MAX_INT, exact_crystal_integer
from ...paths import get_paths


# 皮肤覆盖的玩家可见文案类别。类别名同时作为 ``skin_equipped.category``。
CATEGORY_NAMES = ("修炼", "存档", "秘境", "悬赏令", "日常", "宗门")
CATEGORY_LABELS = {
    "修炼": "修炼皮肤",
    "存档": "存档皮肤",
    "秘境": "秘境皮肤",
    "悬赏令": "悬赏令皮肤",
    "日常": "日常皮肤",
    "宗门": "宗门皮肤",
}
CATEGORY_ALIASES = {
    "修炼": "修炼",
    "修炼皮肤": "修炼",
    "存档": "存档",
    "存档皮肤": "存档",
    "秘境": "秘境",
    "秘境皮肤": "秘境",
    "悬赏令": "悬赏令",
    "悬赏令皮肤": "悬赏令",
    "悬赏": "悬赏令",
    "日常": "日常",
    "日常皮肤": "日常",
    "日常清单": "日常",
    "宗门": "宗门",
    "宗门皮肤": "宗门",
    "宗门信息": "宗门",
}

KIND_ALIASES = {
    "theme": "theme",
    "主题": "theme",
    "主题皮肤": "theme",
    "single": "single",
    "单个": "single",
    "单个皮肤": "single",
}
KIND_LABELS = {"theme": "主题", "single": "单个"}

CURRENCY_LABELS = {
    "boss_integral": "世界BOSS积分",
    "tower_score": "通天塔积分",
}

SKIN_SOURCE_TITLE = "title"
SKIN_SOURCE_EXCHANGE = "exchange"
SKIN_SOURCE_ACTIVITY = "activity"


@dataclass(frozen=True)
class SkinDefinition:
    id: int
    name: str
    kind: str
    effect_categories: tuple[str, ...]
    desc: str
    source: str
    source_type: str
    effects: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    title_rewards: tuple[str, ...] = ()
    exchange: Mapping[str, Any] | None = None
    series: str = ""
    members: tuple[int, ...] = ()
    activity_sign_in_days: int = 0

    @property
    def kind_label(self) -> str:
        return KIND_LABELS.get(self.kind, self.kind)

    @property
    def category_label(self) -> str:
        if self.kind == "single" and len(self.effect_categories) == 1:
            return CATEGORY_LABELS.get(self.effect_categories[0], self.effect_categories[0])
        return f"主题（{'/'.join(self.effect_categories)}）"

    @property
    def display_categories(self) -> str:
        return "、".join(CATEGORY_LABELS.get(name, name) for name in self.effect_categories)

    @property
    def exchange_currency(self) -> str:
        return str((self.exchange or {}).get("currency", ""))

    @property
    def exchange_cost(self) -> int:
        return exact_crystal_integer((self.exchange or {}).get("cost", 0)) or 0

    @property
    def exchange_label(self) -> str:
        if not self.exchange:
            return ""
        return f"{CURRENCY_LABELS.get(self.exchange_currency, self.exchange_currency)}{self.exchange_cost}"


def skin_data_path() -> Path:
    return get_paths().data / "修炼物品" / "皮肤.json"


def title_data_path() -> Path:
    return get_paths().data / "修炼物品" / "称号.json"


def _load_json(path: Path) -> Any:
    try:
        stat = path.stat()
    except OSError:
        return None
    try:
        return _load_cached(str(path), stat.st_mtime_ns)
    except (OSError, ValueError, TypeError):
        return None


@lru_cache(maxsize=8)
def _load_cached(path: str, mtime_ns: int) -> Any:
    with open(path, "r", encoding="utf-8") as handle:
        return json.load(handle)


def _normalise_effect(category: str, effect: Any) -> Mapping[str, Any] | None:
    if not isinstance(effect, Mapping):
        return None
    header = str(effect.get("header") or "").strip()
    footer = str(effect.get("footer") or "").strip()
    raw_replacements = effect.get("replacements") or {}
    replacements: dict[str, str] = {}
    if isinstance(raw_replacements, Mapping):
        for old, new in raw_replacements.items():
            old_text, new_text = str(old), str(new)
            if old_text and old_text != new_text:
                replacements[old_text] = new_text
    raw_title_label = str(effect.get("title_label") or "").strip()
    poem = str(effect.get("poem") or "").strip()
    raw_icons = effect.get("line_icons") or {}
    line_icons: dict[str, str] = {}
    if isinstance(raw_icons, Mapping):
        for label, icon in raw_icons.items():
            label_text, icon_text = str(label).strip(), str(icon).strip()
            if label_text and icon_text:
                line_icons[label_text] = icon_text[:16]
    daily_icons: list[str] = []
    if isinstance(effect.get("daily_icons"), list):
        daily_icons = [str(x).strip() for x in effect["daily_icons"] if str(x).strip()][:13]
    if not (header or footer or replacements or raw_title_label or poem or line_icons or auto_label_icons or field_value_map or role_badges or label_map or standalone_map or daily_icons):
        return None
    auto_label_icons: dict[str, str] = {}
    label_map: dict[str, str] = {}
    if isinstance(effect.get("label_map"), Mapping):
        for k, v in effect["label_map"].items():
            if str(k).strip() and str(v).strip():
                label_map[str(k).strip()] = str(v).strip()
    standalone_map: dict[str, str] = {}
    if isinstance(effect.get("standalone_map"), Mapping):
        for k, v in effect["standalone_map"].items():
            if str(k).strip() and str(v).strip():
                standalone_map[str(k).strip()] = str(v).strip()
    for label, icon in (effect.get("auto_label_icons") or {}).items() if isinstance(effect.get("auto_label_icons"), Mapping) else ():
        if str(label).strip() and str(icon).strip():
            auto_label_icons[str(label).strip()] = str(icon).strip()[:16]
    field_value_map: dict[str, dict[str, str]] = {}
    if isinstance(effect.get("field_value_map"), Mapping):
        for field_name, mapping in effect["field_value_map"].items():
            if isinstance(mapping, Mapping):
                field_value_map[str(field_name)] = {
                    str(k): str(v) for k, v in mapping.items() if str(k) and str(k) != str(v)
                }
    role_badges: dict[str, dict[str, str]] = {}
    if isinstance(effect.get("role_badges"), Mapping):
        for rank, info in effect["role_badges"].items():
            if isinstance(info, Mapping):
                role_badges[str(rank)] = {
                    "badge": str(info.get("badge") or "").strip()[:16],
                    "title": str(info.get("title") or "").strip()[:20],
                }
    position_fields = [str(x).strip() for x in (effect.get("position_fields") or ()) if str(x).strip()]
    return {
        "title": str(effect.get("title") or "").strip(),
        "title_label": raw_title_label,
        "poem": poem,
        "line_icons": line_icons,
        "auto_label_icons": auto_label_icons,
        "field_value_map": field_value_map,
        "role_badges": role_badges,
        "position_fields": position_fields,
        "header": header,
        "footer": footer,
        "replacements": replacements,
        "label_map": label_map,
        "standalone_map": standalone_map,
        "daily_icons": daily_icons,
    }


def _normalise_skin(raw_id: Any, raw: Any) -> SkinDefinition | None:
    if not isinstance(raw, Mapping):
        return None
    skin_id = _skin_id(raw_id)
    if skin_id is None:
        return None
    name = str(raw.get("name") or "").strip()
    kind = KIND_ALIASES.get(str(raw.get("kind") or "").strip())
    if not name or kind is None:
        return None
    raw_effects = raw.get("effects")
    if not isinstance(raw_effects, Mapping):
        return None
    effects: dict[str, Mapping[str, Any]] = {}
    for category, effect in raw_effects.items():
        category_name = str(category).strip()
        if category_name not in CATEGORY_NAMES:
            return None
        normalised = _normalise_effect(category_name, effect)
        if normalised is None:
            return None
        effects[category_name] = normalised
    categories = tuple(name for name in CATEGORY_NAMES if name in effects)
    if kind == "single" and len(categories) != 1:
        return None
    if kind == "theme" and len(categories) < 2:
        return None
    source_type = str(raw.get("source_type") or "").strip() or SKIN_SOURCE_ACTIVITY
    if source_type not in {SKIN_SOURCE_TITLE, SKIN_SOURCE_EXCHANGE, SKIN_SOURCE_ACTIVITY}:
        return None
    title_rewards = raw.get("title_rewards") or ()
    if not isinstance(title_rewards, (list, tuple, set)):
        return None
    title_rewards = tuple(
        sorted({str(item).strip() for item in title_rewards if str(item).strip()})
    )
    exchange = raw.get("exchange")
    if exchange is not None:
        if not isinstance(exchange, Mapping):
            return None
        currency = str(exchange.get("currency") or "").strip()
        if currency not in CURRENCY_LABELS:
            return None
        raw_cost = exchange.get("cost")
        cost = exact_crystal_integer(raw_cost) if not isinstance(raw_cost, (bool, float)) else None
        if cost is None or cost <= 0:
            return None
        exchange = {"currency": currency, "cost": cost}
    elif source_type == SKIN_SOURCE_EXCHANGE:
        return None
    if source_type == SKIN_SOURCE_TITLE and not title_rewards:
        return None
    raw_members = raw.get("members", ())
    if not isinstance(raw_members, (list, tuple)):
        return None
    members = tuple(_skin_id(member) for member in raw_members)
    if any(member is None or member == skin_id for member in members) or len(set(members)) != len(members):
        return None
    if members and kind != "theme":
        return None
    raw_sign_days = raw.get("activity_sign_in_days", 0)
    sign_days = 0 if raw_sign_days in (None, "") else (
        exact_crystal_integer(raw_sign_days) if not isinstance(raw_sign_days, (bool, float)) else None
    )
    if sign_days is None or sign_days < 0:
        return None
    return SkinDefinition(
        id=skin_id,
        name=name,
        kind=kind,
        effect_categories=categories,
        desc=str(raw.get("desc") or "").strip(),
        source=str(raw.get("source") or "").strip(),
        source_type=source_type,
        effects=effects,
        title_rewards=title_rewards,
        exchange=exchange,
        series=str(raw.get("series") or "").strip(),
        members=members,
        activity_sign_in_days=int(sign_days),
    )


def _skin_id(value: Any) -> int | None:
    """Canonical decimal catalog IDs only; safe to bind to SQLite INTEGER."""
    if isinstance(value, bool) or not isinstance(value, (int, str)):
        return None
    key = str(value)
    if not key.isascii() or not key.isdigit() or len(key) > 19 or key.startswith("0"):
        return None
    number = int(key)
    return number if 31000 <= number <= SQLITE_MAX_INT else None


def load_skins() -> dict[int, SkinDefinition]:
    """Load the skin catalog, skipping malformed rows instead of breaking the bot."""
    raw = _load_json(skin_data_path())
    if not isinstance(raw, Mapping):
        return {}
    catalog: dict[int, SkinDefinition] = {}
    for raw_id, entry in raw.items():
        skin = _normalise_skin(raw_id, entry)
        if skin is not None and skin.id not in catalog:
            catalog[skin.id] = skin
    return catalog


def sorted_skins() -> tuple[SkinDefinition, ...]:
    catalog = load_skins()
    return tuple(catalog[skin_id] for skin_id in sorted(catalog))


def find_skin(reference: Any) -> SkinDefinition | None:
    key = str(reference).strip()
    if not key:
        return None
    catalog = load_skins()
    skin_id = _skin_id(reference)
    if skin_id is not None:
        found = catalog.get(skin_id)
        if found is not None:
            return found
    for skin in catalog.values():
        if skin.name == key:
            return skin
    folded = key.casefold()
    for skin in catalog.values():
        if skin.name.casefold() == folded:
            return skin
    return None


def resolve_category(reference: Any) -> str | None:
    key = str(reference).strip()
    if not key:
        return None
    return CATEGORY_ALIASES.get(key)


def title_bindings(skin: SkinDefinition) -> tuple[str, ...]:
    return skin.title_rewards


def resolve_title_binding(binding: str) -> str:
    """Resolve a configured title ID or name to its canonical ID when possible."""
    key = str(binding).strip()
    titles = _load_json(title_data_path())
    if not isinstance(titles, Mapping):
        return key
    if key in titles:
        return key
    for title_id, title in titles.items():
        if isinstance(title, Mapping) and str(title.get("name") or "").strip() == key:
            return str(title_id)
    return key


def skin_title_bindings(skin: SkinDefinition) -> tuple[str, ...]:
    return tuple(resolve_title_binding(binding) for binding in title_bindings(skin))


__all__ = [
    "CATEGORY_ALIASES",
    "CATEGORY_LABELS",
    "CATEGORY_NAMES",
    "CURRENCY_LABELS",
    "KIND_LABELS",
    "SKIN_SOURCE_ACTIVITY",
    "SKIN_SOURCE_EXCHANGE",
    "SKIN_SOURCE_TITLE",
    "SkinDefinition",
    "find_skin",
    "load_skins",
    "resolve_category",
    "resolve_title_binding",
    "skin_title_bindings",
    "sorted_skins",
]
