"""Admin-owned global theme overrides with day-based expiry.

Semantics (agreed with the owner):
- Personal skin equipment is NEVER modified by global overrides; global entries
  only take precedence while they are active.
- Public slot ``rank`` (排行榜) only uses global overrides (default = none).
- Personal slots (``修炼``/``存档``/``秘境``/``悬赏令``/``日常``/``宗门``) use the
  global skin when an override is active, otherwise fall back to each player's
  personal equipped skin.
- Duration is measured in whole days: ``end_date = today + days`` (ISO date).
  An override expires at 00:00 on ``end_date``.  Both the daily 00:05 scheduled
  cleanup job and read-time date checks enforce this (read-time check guarantees
  no expired theme is shown even if the bot was offline at 00:05).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta
import threading
import time
from typing import Any, Mapping

from ...infrastructure.database import DatabaseUnitOfWork
from ...paths import get_paths
from .data import SkinDefinition, find_skin, load_skins


PUBLIC_SLOTS = ("rank",)
PERSONAL_SLOTS = ("修炼", "存档", "秘境", "悬赏令", "日常", "宗门")
ALL_SLOTS = PUBLIC_SLOTS + PERSONAL_SLOTS

SLOT_LABELS = {
    "rank": "排行榜（全服公共）",
    "修炼": "修炼（个人玩法）",
    "存档": "个人存档（个人玩法）",
    "秘境": "秘境次数（个人玩法）",
    "悬赏令": "悬赏令（个人玩法）",
    "日常": "日常清单（个人玩法）",
    "宗门": "宗门信息（个人玩法）",
}

# Rank output strings are generated cleanly by rank_banner_effect
RANK_LABEL_MAP = {
    "【位面境界排行榜 前五十】": "{banner}",
    "【位面灵石排行榜 前五十】": "{banner}",
    "【位面战力排行榜 前五十】": "{banner}",
    "【位面宗门建设排行榜 前五十】": "{banner}",
    "【轮回排行榜 前五十】": "{banner}",
}

_CACHE_TTL_SECONDS = 10.0
_CACHE_LOCK = threading.Lock()
_EFFECTIVE_CACHE: dict[tuple[str, str], tuple[float, Mapping[str, Any] | None]] = {}
_DB_PATH_OVERRIDE: str | None = None
_TODAY_OVERRIDE: date | None = None


def configure_global_theme_database(database: str) -> None:
    global _DB_PATH_OVERRIDE
    _DB_PATH_OVERRIDE = str(database) if database else None
    clear_global_theme_cache()


def set_today_provider_for_tests(value: date | None) -> None:
    global _TODAY_OVERRIDE
    _TODAY_OVERRIDE = value
    clear_global_theme_cache()


def today_local() -> date:
    return _TODAY_OVERRIDE or date.today()


def clear_global_theme_cache() -> None:
    with _CACHE_LOCK:
        _EFFECTIVE_CACHE.clear()


def current_skin_database() -> str:
    """Single database path shared by personal skin reads and global overrides."""
    return _database()


def _database() -> str:
    return _DB_PATH_OVERRIDE or str(get_paths().player_db)


def apply_skins_global_theme(uow: DatabaseUnitOfWork) -> None:
    uow.execute(
        "CREATE TABLE IF NOT EXISTS skin_global_overrides ("
        "slot TEXT PRIMARY KEY,"
        "skin_id INTEGER NOT NULL,"
        "theme_name TEXT NOT NULL DEFAULT '',"
        "batch_id TEXT NOT NULL DEFAULT '',"
        "start_date TEXT NOT NULL,"
        "end_date TEXT NOT NULL,"
        "updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)"
    )
    uow.execute(
        "CREATE INDEX IF NOT EXISTS idx_skin_global_overrides_batch ON skin_global_overrides(batch_id)"
    )


@dataclass(frozen=True)
class GlobalOverride:
    slot: str
    skin_id: int
    theme_name: str
    batch_id: str
    start_date: str
    end_date: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "slot": self.slot,
            "slot_label": SLOT_LABELS.get(self.slot, self.slot),
            "skin_id": self.skin_id,
            "theme_name": self.theme_name,
            "batch_id": self.batch_id,
            "start_date": self.start_date,
            "end_date": self.end_date,
        }


def compute_end_date(start: date | None = None, days: int = 1) -> str:
    """end_date = today + days; setting 1 day today covers until 00:00 tomorrow."""
    base = start or today_local()
    try:
        n = int(days)
    except (TypeError, ValueError):
        raise ValueError("持续时间必须是整数天数") from None
    if n < 1 or n > 30:
        raise ValueError("持续时间需在 1 到 30 天之间")
    return (base + timedelta(days=n)).isoformat()


def is_active_override(end_date_str: str, today: date | None = None) -> bool:
    try:
        end = date.fromisoformat(str(end_date_str).strip())
    except (TypeError, ValueError):
        return False
    return end > (today or today_local())


def _table_exists(uow: DatabaseUnitOfWork) -> bool:
    return uow.query_one(
        "SELECT 1 AS present FROM sqlite_master WHERE type='table' AND name='skin_global_overrides'"
    ) is not None


def get_active_override(slot: str, *, use_cache: bool = True) -> GlobalOverride | None:
    if slot not in ALL_SLOTS:
        return None
    cache_key = (_database(), slot)
    now_ts = time.monotonic()
    if use_cache:
        with _CACHE_LOCK:
            hit = _EFFECTIVE_CACHE.get(cache_key)
            if hit and now_ts - hit[0] < _CACHE_TTL_SECONDS:
                cached_today = hit[1].get("today_iso") if hit[1] else None
                # Invalidate cache if local date rolled over since caching
                if cached_today == today_local().isoformat():
                    return hit[1].get("value")
    value: GlobalOverride | None = None
    try:
        with DatabaseUnitOfWork(_database(), read_only=True) as uow:
            if _table_exists(uow):
                row = uow.query_one("SELECT * FROM skin_global_overrides WHERE slot=?", (slot,))
                if row is not None and is_active_override(str(row["end_date"])):
                    value = GlobalOverride(
                        slot=str(row["slot"]),
                        skin_id=int(row["skin_id"]),
                        theme_name=str(row["theme_name"] or ""),
                        batch_id=str(row["batch_id"] or ""),
                        start_date=str(row["start_date"]),
                        end_date=str(row["end_date"]),
                    )
    except Exception:
        value = None
    with _CACHE_LOCK:
        _EFFECTIVE_CACHE[cache_key] = (now_ts, {"today_iso": today_local().isoformat(), "value": value})
    return value


def list_active_overrides() -> dict[str, GlobalOverride]:
    """All currently active overrides, also pruning expired rows opportunistically."""
    result: dict[str, GlobalOverride] = {}
    try:
        with DatabaseUnitOfWork(_database(), read_only=True) as uow:
            if not _table_exists(uow):
                return {}
            rows = uow.query_all("SELECT * FROM skin_global_overrides")
        for row in rows:
            slot = str(row["slot"])
            if slot in ALL_SLOTS and is_active_override(str(row["end_date"])):
                result[slot] = GlobalOverride(
                    slot=slot,
                    skin_id=int(row["skin_id"]),
                    theme_name=str(row["theme_name"] or ""),
                    batch_id=str(row["batch_id"] or ""),
                    start_date=str(row["start_date"]),
                    end_date=str(row["end_date"]),
                )
    except Exception:
        return {}
    return result


def apply_theme_to_slots(
    *,
    theme_name: str,
    slots: list[str] | tuple[str, ...],
    days: int,
    skin_ids_by_slot: Mapping[str, int] | None = None,
    batch_id: str,
) -> dict[str, Any]:
    """Apply one theme (or explicit per-slot skin map) to the given slots."""
    end_date = compute_end_date(today_local(), days)
    clean_theme = str(theme_name or "").strip()[:60]
    clean_batch = str(batch_id or "").strip() or f"batch:{clean_theme}:{today_local().isoformat()}"
    slots_clean = []
    for s in slots:
        if s in ALL_SLOTS and s not in slots_clean:
            slots_clean.append(s)
    if not slots_clean:
        return {"success": False, "message": "请至少勾选一个要应用的玩法槽位。"}

    # Resolve a valid skin per slot: either explicit mapping, or by theme name + slot
    catalog = load_skins()
    chosen: dict[str, int] = {}
    for slot in slots_clean:
        if skin_ids_by_slot and skin_ids_by_slot.get(slot) is not None:
            skin_id = int(skin_ids_by_slot[slot])
            if skin_id not in catalog:
                return {"success": False, "message": "所选皮肤不存在。"}
            chosen[slot] = skin_id
            continue
        # Theme match: prefer a theme whose name equals clean_theme and which covers the slot
        match = find_skin(clean_theme)
        if match is not None and slot in match.effect_categories:
            chosen[slot] = match.id
            continue
        if slot == "rank":
            # Any theme skin's style works for rank banner; default to theme_name match
            if match is None:
                return {"success": False, "message": f"未找到主题「{clean_theme}」，请选择主题套装名称。"}
            chosen[slot] = match.id
            continue
        return {
            "success": False,
            "message": f"皮肤「{clean_theme}」不包含「{SLOT_LABELS.get(slot, slot)}」的效果；个人槽位请选择包含该类别的皮肤，或改用单独设置。",
        }

    start_date = today_local().isoformat()
    with DatabaseUnitOfWork(_database(), immediate=True) as uow:
        if not _table_exists(uow):
            return {"success": False, "message": "全局主题数据表尚未完成迁移，请重启或稍后重试。"}
        for slot, skin_id in chosen.items():
            uow.execute(
                "INSERT INTO skin_global_overrides(slot,skin_id,theme_name,batch_id,start_date,end_date,updated_at) "
                "VALUES(?,?,?,?,?,?,CURRENT_TIMESTAMP) "
                "ON CONFLICT(slot) DO UPDATE SET skin_id=excluded.skin_id,theme_name=excluded.theme_name,"
                "batch_id=excluded.batch_id,start_date=excluded.start_date,end_date=excluded.end_date,"
                "updated_at=excluded.updated_at",
                (slot, skin_id, clean_theme, clean_batch, start_date, end_date),
            )
    clear_global_theme_cache()
    labels = "、".join(SLOT_LABELS.get(s, s) for s in slots_clean)
    return {
        "success": True,
        "message": f"已设置全局主题「{clean_theme}」，持续 {days} 天，将于 {end_date} 00:05 自动取消。覆盖：{labels}。",
        "end_date": end_date,
        "slots": slots_clean,
    }


def set_slot_override(slot: str, skin_name_or_id: str, days: int, *, batch_id: str = "") -> dict[str, Any]:
    if slot not in ALL_SLOTS:
        return {"success": False, "message": "未知的玩法槽位。"}
    skin = find_skin(skin_name_or_id)
    if skin is None:
        return {"success": False, "message": f"未找到皮肤「{skin_name_or_id}」。"}
    if slot in PERSONAL_SLOTS and slot not in skin.effect_categories:
        return {"success": False, "message": f"皮肤【{skin.name}】不包含「{slot}」类别效果，无法用于此槽位。"}
    return apply_theme_to_slots(
        theme_name=skin.name,
        slots=[slot],
        days=days,
        skin_ids_by_slot={slot: skin.id},
        batch_id=batch_id or f"slot:{slot}:{skin.id}:{today_local().isoformat()}",
    )


def clear_overrides(*, slot: str | None = None, batch_id: str | None = None, all_slots: bool = False) -> dict[str, Any]:
    with DatabaseUnitOfWork(_database(), immediate=True) as uow:
        if not _table_exists(uow):
            return {"success": True, "message": "当前没有全局主题覆盖。"}
        if all_slots:
            uow.execute("DELETE FROM skin_global_overrides")
            message = "已清除全部全局主题，排行榜恢复原版，各玩家恢复自己的皮肤搭配。"
        elif slot and slot in ALL_SLOTS:
            uow.execute("DELETE FROM skin_global_overrides WHERE slot=?", (slot,))
            message = f"已取消「{SLOT_LABELS.get(slot, slot)}」的全局主题覆盖。"
        elif batch_id:
            uow.execute("DELETE FROM skin_global_overrides WHERE batch_id=?", (batch_id,))
            message = "已提前结束该批次全局主题，相关玩法恢复原有显示。"
        else:
            return {"success": False, "message": "请指定要清除的槽位、批次或选择全部清除。"}
    clear_global_theme_cache()
    return {"success": True, "message": message}


def cleanup_expired_overrides(*, today: date | None = None) -> int:
    """Delete expired rows; called at 00:05 daily and safe to call anytime."""
    ref = (today or today_local()).isoformat()
    removed = 0
    try:
        with DatabaseUnitOfWork(_database(), immediate=True) as uow:
            if not _table_exists(uow):
                return 0
            cur = uow.execute("DELETE FROM skin_global_overrides WHERE end_date<=?", (ref,))
            removed = int(cur.rowcount or 0)
    except Exception:
        return 0
    if removed:
        clear_global_theme_cache()
    return removed


def global_skin_for_slot(slot: str) -> SkinDefinition | None:
    ov = get_active_override(slot)
    if ov is None:
        return None
    return load_skins().get(ov.skin_id)


def global_rank_effect_text(skin: SkinDefinition, text: str, *, slot_label_hint: str = "") -> str:
    """Render rank board output with themed banner + poem; never touch names/ranks/scores."""
    banner = f"{skin.name} · 群仙榜"
    result = str(text)
    for orig in RANK_LABEL_MAP:
        if orig in result:
            # Preserve the sub-board type inside the themed banner so players know which board they see
            inner = orig.strip("【】")
            result = result.replace(orig, f"【{skin.name} · {inner}】", 1)
            break
    poem = skin.effects.get("存档", {}).get("poem") or skin.effects.get("修炼", {}).get("poem") or ""
    tail = "\n".join(f"> {line.strip()}" for line in str(poem).splitlines() if line.strip()) if poem else ""
    if tail and not result.endswith(tail):
        result = f"{result.rstrip()}\n{tail}"
    return result
