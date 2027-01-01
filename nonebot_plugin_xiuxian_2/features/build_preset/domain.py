from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping


PRESET_SLOTS = ("main_buff", "sub_buff", "faqi_buff", "armor_buff")
ACCESSORY_SLOTS = ("手镯", "戒指", "手环", "项链")

SLOT_LABELS = {
    "main_buff": "主功法",
    "sub_buff": "辅修功法",
    "faqi_buff": "法器",
    "armor_buff": "防具",
    "手镯": "饰品·手镯",
    "戒指": "饰品·戒指",
    "手环": "饰品·手环",
    "项链": "饰品·项链",
}

# BuffInfo columns whose goods_type hints in back identify a matching item kind.
BUFF_EXPECTED_TYPES = {
    "main_buff": frozenset({"功法", "主功法"}),
    "sub_buff": frozenset({"辅修功法", "功法"}),
    "faqi_buff": frozenset({"法器"}),
    "armor_buff": frozenset({"防具"}),
}

# Reason keys. Keep aligned with player_reasons.py registration in the main slice.
REASON_INVALID_NAME = "build_preset_invalid_name"
REASON_PRESET_EXISTS = "preset_already_exists"
REASON_PRESET_NOT_FOUND = "preset_not_found"
REASON_STATE_CHANGED = "state_changed"
REASON_BUILD_STATE_CHANGED = "build_state_changed"
REASON_PROFILE_MISSING = "profile_missing"
REASON_USER_MISSING = "user_missing"
REASON_ITEM_MISSING = "build_item_missing"
REASON_ACCESSORY_MISSING = "build_accessory_missing"
REASON_ACCESSORY_SLOT_MISMATCH = "build_accessory_slot_mismatch"
REASON_INVALID_CONTENT = "build_preset_invalid_content"
REASON_OPERATION_CONFLICT = "operation_conflict"
REASON_ACCESSORY_ROW_MISSING = "build_accessory_profile_missing"


@dataclass(frozen=True)
class BuildPresetResult:
    ok: bool
    status: str
    reason: str = ""
    subject: str = ""
    message: str = ""
    changes: tuple[str, ...] = ()
    preset_name: str = ""
    data: Mapping[str, Any] | None = None

    @property
    def succeeded(self) -> bool:
        return self.ok and self.status in {"applied", "duplicate"}

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "status": self.status,
            "reason": self.reason,
            "subject": self.subject,
            "message": self.message,
            "changes": list(self.changes),
            "preset_name": self.preset_name,
            "data": dict(self.data) if isinstance(self.data, Mapping) else None,
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "BuildPresetResult":
        data = payload.get("data")
        return cls(
            ok=bool(payload.get("ok", False)),
            status=str(payload.get("status", "rejected")),
            reason=str(payload.get("reason") or ""),
            subject=str(payload.get("subject") or ""),
            message=str(payload.get("message") or ""),
            changes=tuple(str(c) for c in (payload.get("changes") or ())),
            preset_name=str(payload.get("preset_name") or ""),
            data=dict(data) if isinstance(data, Mapping) else None,
        )


def validate_preset_name(name: Any) -> str | None:
    """Return an error reason or None when the preset name is valid."""
    if not isinstance(name, str):
        return REASON_INVALID_NAME
    stripped = name.strip()
    if not stripped or len(stripped) > 24:
        return REASON_INVALID_NAME
    if any(ch in stripped for ch in ("\n", "\r", "\t", "\x00")):
        return REASON_INVALID_NAME
    return None


def normalize_item_id(value: Any) -> int:
    """Normalize a BuffInfo slot value to non-negative int (0 = empty)."""
    if value is None or value == "" or value is False:
        return 0
    if value is True:
        raise ValueError("boolean is not a valid item id")
    result = int(value)
    if result < 0:
        raise ValueError("item id must be non-negative")
    return result


def normalize_accessory_ref(value: Any) -> str | None:
    if value is None or value == "":
        return None
    return str(value).strip() or None


def build_content(
    buff_slots: Mapping[str, Any] | None = None,
    accessories: Mapping[str, Any] | None = None,
) -> dict[str, dict[str, Any]]:
    """Build normalized content dict for a preset.

    accessories 中 None（或缺省该键）表示「切换时保持不变」，绝不主动卸下玩家饰品。
    """
    buff_slots = buff_slots if isinstance(buff_slots, Mapping) else {}
    accessories = accessories if isinstance(accessories, Mapping) else {}
    unknown_buffs = set(buff_slots) - set(PRESET_SLOTS)
    unknown_acc = set(accessories) - set(ACCESSORY_SLOTS)
    if unknown_buffs or unknown_acc:
        raise ValueError(f"unknown slots: {sorted(unknown_buffs | unknown_acc)}")
    return {
        "buff_slots": {
            slot: normalize_item_id(buff_slots.get(slot, 0)) for slot in PRESET_SLOTS
        },
        "accessories": {
            slot: normalize_accessory_ref(accessories.get(slot))
            for slot in ACCESSORY_SLOTS
        },
    }


def coerce_content(content: Any) -> dict[str, dict[str, Any]]:
    if isinstance(content, Mapping) and (
        "buff_slots" in content or "accessories" in content
    ):
        return build_content(
            content.get("buff_slots"), content.get("accessories")
        )
    if isinstance(content, Mapping):
        # 兼容直接传 BuffInfo 列名或饰品部位名的扁平 dict。
        buffs = {k: v for k, v in content.items() if k in PRESET_SLOTS}
        accs = {k: v for k, v in content.items() if k in ACCESSORY_SLOTS}
        return build_content(buffs, accs)
    raise ValueError("preset content must be a mapping")


def accessory_uid(value: Any) -> str | None:
    if isinstance(value, Mapping):
        return normalize_accessory_ref(value.get("uid"))
    return normalize_accessory_ref(value)


def accessory_name(value: Any, item_provider: Any = None) -> str:
    if value is None or value == "" or value == {}:
        return "未装备"
    if isinstance(value, Mapping):
        name = value.get("name") or value.get("goods_name")
        if name:
            return str(name)
        uid = value.get("uid")
        return f"饰品({uid})" if uid not in (None, "") else "未装备"
    resolved = resolve_item_name(value, item_provider, fallback="饰品")
    return resolved


def resolve_item_name(
    item_id: Any, item_provider: Any = None, fallback: str = "未装备"
) -> str:
    """Resolve display name for a BuffInfo goods_id via optional provider."""
    normalized = None
    try:
        normalized = normalize_item_id(item_id)
    except (TypeError, ValueError):
        return str(item_id)
    if normalized == 0:
        return fallback
    if item_provider is not None:
        name = None
        if callable(item_provider):
            value = item_provider(normalized)
            if isinstance(value, Mapping):
                name = value.get("name") or value.get("goods_name")
            elif value:
                name = str(value)
        elif isinstance(item_provider, Mapping):
            entry = item_provider.get(str(normalized)) or item_provider.get(normalized)
            if isinstance(entry, Mapping):
                name = entry.get("name") or entry.get("goods_name")
            elif entry is not None:
                name = str(entry)
        if name:
            return str(name)
    # Lightweight JSON catalog lookup via centralized paths (no game_storage import).
    name = _catalog_name(normalized)
    if name:
        return name
    return f"物品#{normalized}"


_CATALOG_CACHE: dict[str, dict[str, str]] | None = None


def _catalog_name(item_id: int) -> str | None:
    global _CATALOG_CACHE
    try:
        import json
        from ...paths import get_paths

        data_dir = get_paths().data
        cache: dict[str, dict[str, str]] = {}
        sources = (
            ("功法/主功法.json", None),
            ("功法/神通.json", None),
            ("功法/身法.json", None),
            ("装备/法器.json", "法器"),
            ("装备/防具.json", "防具"),
        )
        for relative, _tag in sources:
            path = data_dir / relative
            if not path.is_file():
                continue
            raw = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(raw, dict):
                continue
            for key, value in raw.items():
                if isinstance(value, dict) and value.get("name"):
                    cache.setdefault(str(key), str(value["name"]))
        _CATALOG_CACHE = cache
        return cache.get(str(item_id))
    except Exception:
        return None


def compute_diff(
    current_buffs: Mapping[str, Any] | None,
    current_accessories: Mapping[str, Any] | None,
    preset_content: Mapping[str, Any],
    item_provider: Any = None,
    accessory_lookup: Mapping[str, Mapping[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Compute per-slot diff. Only changed slots are returned."""
    content = coerce_content(preset_content)
    current_buffs = current_buffs if isinstance(current_buffs, Mapping) else {}
    current_accessories = (
        current_accessories if isinstance(current_accessories, Mapping) else {}
    )
    accessory_lookup = accessory_lookup or {}
    diffs: list[dict[str, Any]] = []
    for slot in PRESET_SLOTS:
        before_id = normalize_item_id(current_buffs.get(slot, 0))
        after_id = int(content["buff_slots"][slot])
        if before_id == after_id:
            continue
        before_name = resolve_item_name(before_id, item_provider)
        after_name = resolve_item_name(after_id, item_provider)
        diffs.append(
            {
                "slot": slot,
                "label": SLOT_LABELS[slot],
                "kind": "buff",
                "before_id": before_id,
                "after_id": after_id,
                "before": before_name,
                "after": after_name,
                "text": f"{SLOT_LABELS[slot]}：{before_name} → {after_name}",
            }
        )
    for slot in ACCESSORY_SLOTS:
        target_uid = content["accessories"][slot]
        if target_uid is None:
            continue  # None = 保持不变
        before_value = current_accessories.get(slot)
        before_uid = accessory_uid(before_value)
        if before_uid == target_uid:
            continue
        target_item = accessory_lookup.get(target_uid) or {}
        target_name = accessory_name(target_item) if target_item else f"饰品({target_uid})"
        before_name = accessory_name(before_value, item_provider)
        diffs.append(
            {
                "slot": slot,
                "label": SLOT_LABELS[slot],
                "kind": "accessory",
                "before_uid": before_uid,
                "after_uid": target_uid,
                "before": before_name,
                "after": target_name,
                "text": f"{SLOT_LABELS[slot]}：{before_name} → {target_name}",
            }
        )
    return diffs


def describe_changes(diffs: list[Mapping[str, Any]]) -> list[str]:
    return [str(d.get("text", "")) for d in diffs if d.get("text")]


__all__ = [
    "ACCESSORY_SLOTS",
    "BUFF_EXPECTED_TYPES",
    "PRESET_SLOTS",
    "REASON_ACCESSORY_MISSING",
    "REASON_ACCESSORY_ROW_MISSING",
    "REASON_ACCESSORY_SLOT_MISMATCH",
    "REASON_BUILD_STATE_CHANGED",
    "REASON_INVALID_CONTENT",
    "REASON_INVALID_NAME",
    "REASON_ITEM_MISSING",
    "REASON_OPERATION_CONFLICT",
    "REASON_PRESET_EXISTS",
    "REASON_PRESET_NOT_FOUND",
    "REASON_PROFILE_MISSING",
    "REASON_STATE_CHANGED",
    "REASON_USER_MISSING",
    "SLOT_LABELS",
    "BuildPresetResult",
    "accessory_name",
    "accessory_uid",
    "build_content",
    "coerce_content",
    "compute_diff",
    "describe_changes",
    "normalize_accessory_ref",
    "normalize_item_id",
    "resolve_item_name",
    "validate_preset_name",
]
