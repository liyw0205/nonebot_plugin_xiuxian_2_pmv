from __future__ import annotations

import hashlib
import json
import sqlite3
from pathlib import Path
from typing import Any, Mapping

from ...infrastructure.clock_parsing import business_now
from ...infrastructure.database.attached_uow import AttachedDatabaseUnitOfWork
from ...infrastructure.database.uow import DatabaseUnitOfWork
from .domain import (
    ACCESSORY_SLOTS,
    BUFF_EXPECTED_TYPES,
    PRESET_SLOTS,
    REASON_ACCESSORY_MISSING,
    REASON_ACCESSORY_ROW_MISSING,
    REASON_ACCESSORY_SLOT_MISMATCH,
    REASON_BUILD_STATE_CHANGED,
    REASON_INVALID_CONTENT,
    REASON_ITEM_MISSING,
    REASON_OPERATION_CONFLICT,
    REASON_PRESET_EXISTS,
    REASON_PRESET_NOT_FOUND,
    REASON_PROFILE_MISSING,
    REASON_STATE_CHANGED,
    REASON_USER_MISSING,
    SLOT_LABELS,
    BuildPresetResult,
    accessory_uid,
    build_content,
    coerce_content,
    compute_diff,
    describe_changes,
    normalize_item_id,
    validate_preset_name,
)


class _PresetRollback(Exception):
    """Raised inside a UoW to force full (cross-database) rollback."""

    def __init__(self, result: BuildPresetResult):
        super().__init__(result.message)
        self.result = result


class _PresetWriteError(Exception):
    """Raised on rowcount/readback mismatch to roll back both databases."""

    def __init__(self, detail: str, subject: str):
        super().__init__(detail)
        self.detail = detail
        self.subject = subject


def _now_str() -> str:
    return business_now().strftime("%Y-%m-%d %H:%M:%S.%f")


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _payload_hash(value: Any) -> str:
    return hashlib.sha256(_json(value).encode("utf-8")).hexdigest()


def _decode_json(value: Any, expected_type: type, default: Any) -> Any:
    if value is None or value == "":
        return default
    try:
        decoded = json.loads(value) if isinstance(value, str) else value
    except (TypeError, ValueError):
        return default
    return decoded if isinstance(decoded, expected_type) else default


def _result_dict(
    ok: bool,
    status: str,
    *,
    reason: str = "",
    subject: str = "",
    message: str = "",
    changes: list[str] | None = None,
    preset_name: str = "",
    extra: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "ok": ok,
        "status": status,
        "reason": reason,
        "subject": subject,
        "message": message,
        "changes": list(changes or []),
        "preset_name": preset_name,
    }
    if extra:
        payload.update(extra)
    return payload


class BuildPresetRepository:
    """Cross-database build preset storage and atomic switching."""

    def __init__(self, game_db: str | Path, player_db: str | Path) -> None:
        self.game_db = str(game_db)
        self.player_db = str(player_db)

    # ------------------------------------------------------------------
    # Read helpers (no writes, no schema mutation)
    # ------------------------------------------------------------------
    def _uow(self, *, write: bool = False) -> AttachedDatabaseUnitOfWork:
        return AttachedDatabaseUnitOfWork(
            self.game_db,
            attachments={"player_data": self.player_db},
            immediate=write,
            read_only=not write,
        )

    def _tables(self, uow: Any, schema: str = "main") -> set[str]:
        return {
            str(row["name"])
            for row in uow.query_all(
                f"SELECT name FROM {schema}.sqlite_master WHERE type='table'"
            )
        }

    def _has_column(self, uow: Any, table: str, column: str, schema: str = "main") -> bool:
        rows = uow.execute(f"PRAGMA {schema}.table_info({table})").fetchall()
        return any(str(row[1]) == column for row in rows)

    def read_state(
        self, user_id: str
    ) -> dict[str, Any]:
        """Read current BuffInfo four slots + accessory equipped/bag snapshot (read-only)."""
        user_id = str(user_id)
        with self._uow(write=False) as uow:
            game_tables = self._tables(uow, "main")
            player_tables = self._tables(uow, "player_data")
            user_exists = True
            if "user_xiuxian" in game_tables:
                user_exists = (
                    uow.query_one(
                        "SELECT user_id FROM user_xiuxian WHERE user_id=?", (user_id,)
                    )
                    is not None
                )
            buff_row = (
                uow.query_one("SELECT * FROM BuffInfo WHERE user_id=?", (user_id,))
                if "BuffInfo" in game_tables
                else None
            )
            buffs = {
                slot: normalize_item_id(buff_row.get(slot, 0)) if buff_row else 0
                for slot in PRESET_SLOTS
            }
            acc_row = (
                uow.query_one(
                    "SELECT equipped, bag FROM player_data.player_accessory WHERE user_id=?",
                    (user_id,),
                )
                if "player_accessory" in player_tables
                else None
            )
            equipped_raw = _decode_json(
                acc_row["equipped"] if acc_row else None, dict, {}
            )
            equipped = {slot: equipped_raw.get(slot) for slot in ACCESSORY_SLOTS}
            bag = _decode_json(acc_row["bag"] if acc_row else None, list, [])
            bag_lookup = {
                str(x["uid"]): x for x in bag if isinstance(x, Mapping) and x.get("uid") not in (None, "")
            }
            equipped_items: dict[str, Any] = {}
            for slot in ACCESSORY_SLOTS:
                item = equipped.get(slot)
                if isinstance(item, Mapping) and item.get("uid") not in (None, ""):
                    equipped_items[str(item["uid"])] = item
            lookup = {**bag_lookup, **equipped_items}
            return {
                "user_exists": user_exists,
                "buff_exists": buff_row is not None,
                "buffs": buffs,
                "buffs_raw": (
                    {slot: buff_row.get(slot, 0) for slot in PRESET_SLOTS}
                    if buff_row
                    else {}
                ),
                "accessories": equipped,
                "equipped_uids": {
                    slot: accessory_uid(equipped.get(slot))
                    for slot in ACCESSORY_SLOTS
                },
                "bag_uids": sorted(bag_lookup.keys()),
                "accessory_row_exists": acc_row is not None,
                "accessory_lookup": lookup,
            }

    def get_preset(self, user_id: str, name: str) -> dict[str, Any] | None:
        user_id = str(user_id)
        with DatabaseUnitOfWork(self.game_db, read_only=True) as uow:
            tables = {
                str(row["name"])
                for row in uow.query_all("SELECT name FROM sqlite_master WHERE type='table'")
            }
            if "build_presets" not in tables:
                return None
            row = uow.query_one(
                "SELECT user_id, preset_name, content_json, updated_at "
                "FROM build_presets WHERE user_id=? AND preset_name=?",
                (user_id, str(name)),
            )
        return self._row_to_preset(row) if row is not None else None

    @staticmethod
    def _row_to_preset(row: Mapping[str, Any]) -> dict[str, Any]:
        return {
            "name": str(row["preset_name"]),
            "preset_name": str(row["preset_name"]),
            "user_id": str(row["user_id"]),
            "content": coerce_content(_decode_json(row["content_json"], dict, {})),
            "updated_at": str(row["updated_at"]),
        }

    def list_presets(self, user_id: str) -> list[dict[str, Any]]:
        user_id = str(user_id)
        with DatabaseUnitOfWork(self.game_db, read_only=True) as uow:
            tables = {
                str(row["name"])
                for row in uow.query_all("SELECT name FROM sqlite_master WHERE type='table'")
            }
            if "build_presets" not in tables:
                return []
            rows = uow.query_all(
                "SELECT user_id, preset_name, content_json, updated_at "
                "FROM build_presets WHERE user_id=? ORDER BY preset_name",
                (user_id,),
            )
        return [self._row_to_preset(row) for row in rows]

    def replay(self, operation_id: str) -> dict[str, Any] | None:
        with DatabaseUnitOfWork(self.game_db, read_only=True) as uow:
            tables = {
                str(row["name"])
                for row in uow.query_all("SELECT name FROM sqlite_master WHERE type='table'")
            }
            if "build_preset_operations" not in tables:
                return None
            row = uow.query_one(
                "SELECT result_json FROM build_preset_operations WHERE operation_id=?",
                (str(operation_id),),
            )
        return _decode_json(row["result_json"], dict, None) if row else None

    # ------------------------------------------------------------------
    # Receipt helpers (must be called inside an active transaction)
    # ------------------------------------------------------------------
    def _ensure_operation_table(self, uow: Any) -> None:
        if "build_preset_operations" not in self._tables(uow, "main"):
            uow.execute(
                "CREATE TABLE IF NOT EXISTS build_preset_operations("
                "operation_id TEXT PRIMARY KEY,"
                "user_id TEXT NOT NULL,"
                "action TEXT NOT NULL,"
                "payload_hash TEXT NOT NULL,"
                "result_json TEXT NOT NULL,"
                "created_at TEXT NOT NULL)"
            )

    def _ensure_preset_table(self, uow: Any) -> None:
        if "build_presets" not in self._tables(uow, "main"):
            uow.execute(
                "CREATE TABLE IF NOT EXISTS build_presets("
                "user_id TEXT NOT NULL,"
                "preset_name TEXT NOT NULL,"
                "content_json TEXT NOT NULL,"
                "updated_at TEXT NOT NULL,"
                "PRIMARY KEY(user_id, preset_name))"
            )

    def _lookup_receipt(
        self, uow: Any, operation_id: str, user_id: str, action: str, payload_hash: str
    ) -> dict[str, Any] | None:
        self._ensure_operation_table(uow)
        row = uow.query_one(
            "SELECT user_id, action, payload_hash, result_json "
            "FROM build_preset_operations WHERE operation_id=?",
            (operation_id,),
        )
        if row is None:
            return None
        if (
            str(row["user_id"]) != user_id
            or str(row["action"]) != action
            or str(row["payload_hash"]) != payload_hash
        ):
            conflict = _result_dict(
                False,
                "rejected",
                reason=REASON_OPERATION_CONFLICT,
                subject="operation_id",
                message="这次操作的单号已经被用过了，请重新发送指令再试。",
            )
            raise _PresetRollback(BuildPresetResult.from_dict(conflict))
        stored = _decode_json(row["result_json"], dict, None)
        if stored is None:
            return None
        if stored.get("status") != "rejected":
            stored = dict(stored)
            stored["status"] = "duplicate"
            stored["duplicate"] = True
        return stored

    def _record_receipt(
        self, uow: Any, operation_id: str, user_id: str, action: str, payload_hash: str, result: dict[str, Any]
    ) -> None:
        cur = uow.execute(
            "INSERT INTO build_preset_operations"
            "(operation_id, user_id, action, payload_hash, result_json, created_at) "
            "VALUES(?, ?, ?, ?, ?, ?)",
            (operation_id, user_id, action, payload_hash, _json(result), _now_str()),
        )
        if cur.rowcount != 1:
            raise _PresetWriteError("receipt insert rowcount != 1", "operation_id")
        stored = uow.query_one(
            "SELECT result_json FROM build_preset_operations WHERE operation_id=?",
            (operation_id,),
        )
        if stored is None or _decode_json(stored["result_json"], dict, {}) != result:
            raise _PresetWriteError("receipt readback mismatch", "operation_id")

    # ------------------------------------------------------------------
    # Mutations
    # ------------------------------------------------------------------
    def save_preset(
        self,
        operation_id: str,
        user_id: str,
        name: str,
        content: Any,
        expected_updated_at: str | None = None,
    ) -> BuildPresetResult:
        operation_id = str(operation_id or "").strip()
        user_id = str(user_id)
        if not operation_id:
            raise ValueError("operation_id must not be empty")
        name = str(name or "").strip()
        invalid = validate_preset_name(name)
        if invalid:
            return BuildPresetResult(
                False, "rejected", reason=invalid, subject=name,
                message="流派预设名称无效（需 1～24 个非空白字符）。", preset_name=name,
            )
        try:
            normalized = coerce_content(content)
        except (TypeError, ValueError) as exc:
            return BuildPresetResult(
                False, "rejected", reason=REASON_INVALID_CONTENT, subject=name,
                message="这份预设的内容有点问题，请重新保存当前搭配。", preset_name=name,
            )

        payload = {
            "action": "save_preset",
            "user_id": user_id,
            "name": name,
            "content": normalized,
            "expected_updated_at": expected_updated_at,
        }
        digest = _payload_hash(payload)
        try:
            with self._uow(write=True) as uow:
                previous = self._lookup_receipt(
                    uow, operation_id, user_id, "save_preset", digest
                )
                if previous is not None:
                    return BuildPresetResult.from_dict(previous)

                self._ensure_preset_table(uow)
                if "user_xiuxian" in self._tables(uow, "main"):
                    exists = uow.query_one(
                        "SELECT user_id FROM user_xiuxian WHERE user_id=?", (user_id,)
                    )
                    if exists is None:
                        result = _result_dict(
                            False, "rejected", reason=REASON_USER_MISSING, subject=user_id,
                            message="还没有查到你的修炼记录，先发送「我要修仙」踏入仙途吧。", preset_name=name,
                        )
                        self._record_receipt(uow, operation_id, user_id, "save_preset", digest, result)
                        return BuildPresetResult.from_dict(result)

                row = uow.query_one(
                    "SELECT updated_at FROM build_presets WHERE user_id=? AND preset_name=?",
                    (user_id, name),
                )
                if row is not None and expected_updated_at is not None and str(row["updated_at"]) != str(expected_updated_at):
                    result = _result_dict(
                        False, "rejected", reason=REASON_BUILD_STATE_CHANGED, subject=name,
                        message="这套预设在别处被改过了，请先查看最新内容再保存。",
                        preset_name=name,
                    )
                    self._record_receipt(uow, operation_id, user_id, "save_preset", digest, result)
                    return BuildPresetResult.from_dict(result)

                now = _now_str()
                content_json = _json(normalized)
                cur = uow.execute(
                    "INSERT INTO build_presets(user_id, preset_name, content_json, updated_at) "
                    "VALUES(?, ?, ?, ?) "
                    "ON CONFLICT(user_id, preset_name) DO UPDATE SET "
                    "content_json=excluded.content_json, updated_at=excluded.updated_at",
                    (user_id, name, content_json, now),
                )
                if cur.rowcount not in (1, 2):
                    raise _PresetWriteError("build_presets upsert rowcount mismatch", name)
                back = uow.query_one(
                    "SELECT content_json, updated_at FROM build_presets "
                    "WHERE user_id=? AND preset_name=?",
                    (user_id, name),
                )
                if back is None or str(back["content_json"]) != content_json:
                    raise _PresetWriteError("build_presets readback mismatch", name)

                updated_at = str(back["updated_at"])
                is_update = row is not None
                message = f"已{'更新' if is_update else '保存'}流派预设「{name}」。"
                result = _result_dict(
                    True, "applied", message=message, preset_name=name,
                    changes=[message],
                    extra={"updated_at": updated_at, "preset": {"name": name, "content": normalized, "updated_at": updated_at}},
                )
                self._record_receipt(uow, operation_id, user_id, "save_preset", digest, result)
                return BuildPresetResult.from_dict(result)
        except _PresetRollback as exc:
            return exc.result
        except _PresetWriteError as exc:
            return BuildPresetResult(
                False, "rejected", reason="build_preset_write_failed", subject=exc.subject,
                message="预设没能保存好，你的穿戴没有任何变化，请稍后重试。",
            )

    def apply_preset(
        self,
        operation_id: str,
        user_id: str,
        name: str,
        content: Any,
        expected_equipped: Mapping[str, Any] | None = None,
        expected_buffs: Mapping[str, Any] | None = None,
    ) -> BuildPresetResult:
        operation_id = str(operation_id or "").strip()
        user_id = str(user_id)
        name = str(name or "").strip()
        if not operation_id:
            raise ValueError("operation_id must not be empty")
        try:
            normalized = coerce_content(content)
        except (TypeError, ValueError) as exc:
            return BuildPresetResult(
                False, "rejected", reason=REASON_INVALID_CONTENT, subject=name,
                message="这份预设的内容有点问题，请重新保存当前搭配。", preset_name=name,
            )
        exp_buffs = (
            {
                slot: normalize_item_id(expected_buffs[slot])
                for slot in PRESET_SLOTS
                if slot in expected_buffs
            }
            if expected_buffs is not None
            else None
        )
        exp_acc_uids = None
        if expected_equipped is not None:
            exp_acc_uids = {
                slot: accessory_uid(expected_equipped[slot])
                for slot in ACCESSORY_SLOTS
                if slot in expected_equipped
            }

        payload = {
            "action": "apply_preset",
            "user_id": user_id,
            "name": name,
            "content": normalized,
            "expected_buffs": exp_buffs,
            "expected_accessories": exp_acc_uids,
        }
        digest = _payload_hash(payload)

        try:
            with self._uow(write=True) as uow:
                previous = self._lookup_receipt(
                    uow, operation_id, user_id, "apply_preset", digest
                )
                if previous is not None:
                    return BuildPresetResult.from_dict(previous)

                game_tables = self._tables(uow, "main")
                player_tables = self._tables(uow, "player_data")
                if "user_xiuxian" in game_tables:
                    user_row = uow.query_one(
                        "SELECT user_id FROM user_xiuxian WHERE user_id=?", (user_id,)
                    )
                    if user_row is None:
                        raise _PresetRollback(
                            BuildPresetResult(
                                False, "rejected", reason=REASON_USER_MISSING, subject=user_id,
                                message="还没有查到你的修炼记录，先发送「我要修仙」踏入仙途吧。", preset_name=name,
                            )
                        )

                buff_row = (
                    uow.query_one("SELECT * FROM BuffInfo WHERE user_id=?", (user_id,))
                    if "BuffInfo" in game_tables
                    else None
                )
                if buff_row is None:
                    raise _PresetRollback(
                        BuildPresetResult(
                            False, "rejected", reason=REASON_PROFILE_MISSING,
                            subject=f"BuffInfo:{user_id}",
                            message="你的配装记录不完整，先装备或卸下一件物品再试。",
                            preset_name=name,
                        )
                    )
                current_buffs = {
                    slot: normalize_item_id(buff_row.get(slot, 0)) for slot in PRESET_SLOTS
                }
                if exp_buffs is not None:
                    for slot in exp_buffs:
                        if current_buffs[slot] != exp_buffs[slot]:
                            raise _PresetRollback(
                                BuildPresetResult(
                                    False, "rejected", reason=REASON_STATE_CHANGED,
                                    subject=slot,
                                    message=f"你的{SLOT_LABELS[slot]}刚才变了，本次未做任何改动，请重新发送「流派预设 对比 {name}」看看。",
                                    preset_name=name,
                                )
                            )

                acc_row = (
                    uow.query_one(
                        "SELECT equipped, bag FROM player_data.player_accessory WHERE user_id=?",
                        (user_id,),
                    )
                    if "player_accessory" in player_tables
                    else None
                )
                if exp_acc_uids is not None:
                    cur_eq = _decode_json(acc_row["equipped"] if acc_row else None, dict, {})
                    cur_uids = {s: accessory_uid(cur_eq.get(s)) for s in ACCESSORY_SLOTS}
                    for slot in exp_acc_uids:
                        if cur_uids[slot] != exp_acc_uids[slot]:
                            raise _PresetRollback(
                                BuildPresetResult(
                                    False, "rejected", reason=REASON_STATE_CHANGED,
                                    subject=slot,
                                    message=f"你的{SLOT_LABELS[slot]}刚才变了，本次未做任何改动，请重新发送「流派预设 对比 {name}」看看。",
                                    preset_name=name,
                                )
                            )

                # ---- Ownership validation for BuffInfo targets ----
                for slot in PRESET_SLOTS:
                    target = normalized["buff_slots"][slot]
                    if target == 0 or target == current_buffs[slot]:
                        continue
                    owned = self._owns_buff_item(
                        uow, user_id, slot, target, current_buffs, game_tables
                    )
                    if not owned:
                        raise _PresetRollback(
                            BuildPresetResult(
                                False, "rejected", reason=REASON_ITEM_MISSING, subject=slot,
                                message=f"预设里的{SLOT_LABELS[slot]}（{target}）已不在背包里，也没有穿在身上，本次未换装。",
                                preset_name=name,
                                data={"missing_item_id": target, "slot": slot},
                            )
                        )

                # ---- Ownership / lookup validation for accessories ----
                cur_equipped = _decode_json(acc_row["equipped"] if acc_row else None, dict, {})
                cur_bag = _decode_json(acc_row["bag"] if acc_row else None, list, [])
                bag_by_uid: dict[str, dict[str, Any]] = {}
                for item in cur_bag:
                    if isinstance(item, Mapping) and item.get("uid") not in (None, ""):
                        bag_by_uid[str(item["uid"])] = dict(item)

                new_equipped = {s: cur_equipped.get(s) for s in ACCESSORY_SLOTS}
                new_bag = list(cur_bag)
                for slot in ACCESSORY_SLOTS:
                    target_uid = normalized["accessories"][slot]
                    if target_uid is None:
                        continue  # None = 保持不变
                    current_item = cur_equipped.get(slot)
                    if accessory_uid(current_item) == target_uid:
                        continue
                    hit = bag_by_uid.get(target_uid)
                    if hit is None:
                        # Could be equipped in another accessory slot? Prevent duplicate reference.
                        other_slot_hit = next(
                            (
                                s for s in ACCESSORY_SLOTS
                                if accessory_uid(new_equipped.get(s)) == target_uid
                            ),
                            None,
                        )
                        if other_slot_hit is not None:
                            raise _PresetRollback(
                                BuildPresetResult(
                                    False, "rejected", reason=REASON_ACCESSORY_SLOT_MISMATCH,
                                    subject=slot,
                                    message=f"预设里的{SLOT_LABELS[slot]}正戴在{SLOT_LABELS[other_slot_hit]}上，一次没法重复占用，本次未换装。",
                                    preset_name=name,
                                )
                            )
                        raise _PresetRollback(
                            BuildPresetResult(
                                False, "rejected", reason=REASON_ACCESSORY_MISSING, subject=slot,
                                message=f"预设里的{SLOT_LABELS[slot]}已不在饰品背包中，本次未换装。",
                                preset_name=name,
                            )
                        )
                    part = hit.get("part")
                    if part is not None and str(part) != slot:
                        raise _PresetRollback(
                            BuildPresetResult(
                                False, "rejected", reason=REASON_ACCESSORY_SLOT_MISMATCH,
                                subject=slot,
                                message=f"饰品「{hit.get('name', target_uid)}」是戴在{part}上的，不能放到{slot}，本次未换装。",
                                preset_name=name,
                            )
                        )
                    # Swap atomically in local JSON structures: bag -> equipped, old equipped -> bag.
                    old_item = new_equipped.get(slot)
                    new_equipped[slot] = hit
                    remaining: list[Any] = []
                    removed = False
                    for entry in new_bag:
                        if (
                            not removed
                            and isinstance(entry, Mapping)
                            and str(entry.get("uid")) == target_uid
                        ):
                            removed = True
                            continue
                        remaining.append(entry)
                    new_bag = remaining
                    if isinstance(old_item, Mapping) and old_item.get("uid") not in (None, ""):
                        new_bag.append(old_item)
                    bag_by_uid = {
                        str(x["uid"]): dict(x) for x in new_bag
                        if isinstance(x, Mapping) and x.get("uid") not in (None, "")
                    }

                # Compute diff before writing for the player-facing change list.
                diffs = compute_diff(current_buffs, cur_equipped, normalized, accessory_lookup=self._lookup_for(bag_by_uid, new_equipped))
                # Note: target accessories may now be moved out of bag, but names are read from
                # new_equipped / bag_by_uid correctly via combined lookup above.

                # ---- Write BuffInfo ----
                cur = uow.execute(
                    "UPDATE BuffInfo SET main_buff=?, sub_buff=?, faqi_buff=?, armor_buff=? "
                    "WHERE user_id=?",
                    (
                        normalized["buff_slots"]["main_buff"],
                        normalized["buff_slots"]["sub_buff"],
                        normalized["buff_slots"]["faqi_buff"],
                        normalized["buff_slots"]["armor_buff"],
                        user_id,
                    ),
                )
                if cur.rowcount != 1:
                    raise _PresetWriteError("BuffInfo update rowcount != 1", "BuffInfo")

                # Keep back.state consistent with faqi_buff / armor_buff (same convention
                # as back.equipment_repository and presentation/back_util.py).
                if "back" in game_tables:
                    for slot in ("faqi_buff", "armor_buff"):
                        old_id = current_buffs[slot]
                        new_id = normalized["buff_slots"][slot]
                        if old_id != new_id and old_id > 0:
                            uow.execute(
                                "UPDATE back SET state=0 WHERE user_id=? AND goods_id=?",
                                (user_id, old_id),
                            )
                        if new_id > 0:
                            uow.execute(
                                "UPDATE back SET state=1 WHERE user_id=? AND goods_id=?",
                                (user_id, new_id),
                            )

                # ---- Write player_accessory (equipped & bag when changed) ----
                acc_touched = any(
                    normalized["accessories"][s] is not None
                    and accessory_uid(cur_equipped.get(s)) != accessory_uid(new_equipped.get(s))
                    for s in ACCESSORY_SLOTS
                )
                if acc_touched:
                    if "player_accessory" not in player_tables:
                        raise _PresetWriteError("player_accessory table missing", "player_accessory")
                    encoded_eq = json.dumps(new_equipped, ensure_ascii=False, sort_keys=True)
                    encoded_bag = json.dumps(new_bag, ensure_ascii=False, sort_keys=True)
                    if acc_row is None:
                        c_acc = uow.execute(
                            "INSERT INTO player_data.player_accessory(user_id, equipped, bag) "
                            "VALUES(?, ?, ?)",
                            (user_id, encoded_eq, encoded_bag),
                        )
                    else:
                        c_acc = uow.execute(
                            "UPDATE player_data.player_accessory SET equipped=?, bag=? WHERE user_id=?",
                            (encoded_eq, encoded_bag, user_id),
                        )
                    if c_acc.rowcount != 1:
                        raise _PresetWriteError("player_accessory write rowcount != 1", "player_accessory")

                # ---- Post-write readback verification (both DBs) ----
                rb_buff = uow.query_one("SELECT * FROM BuffInfo WHERE user_id=?", (user_id,))
                if rb_buff is None or any(
                    normalize_item_id(rb_buff.get(s, 0)) != normalized["buff_slots"][s]
                    for s in PRESET_SLOTS
                ):
                    raise _PresetWriteError("BuffInfo readback mismatch", "BuffInfo")
                if acc_touched:
                    rb_acc = uow.query_one(
                        "SELECT equipped, bag FROM player_data.player_accessory WHERE user_id=?",
                        (user_id,),
                    )
                    rb_eq = _decode_json(rb_acc["equipped"] if rb_acc else None, dict, {})
                    for s in ACCESSORY_SLOTS:
                        if accessory_uid(rb_eq.get(s)) != accessory_uid(new_equipped.get(s)):
                            raise _PresetWriteError(f"accessory readback mismatch at {s}", s)

                changes = describe_changes(diffs)
                if not changes:
                    message = f"当前穿戴已与流派预设「{name}」一致，无需变更槽位。"
                else:
                    message = f"已切换到流派预设「{name}」：" + "；".join(changes)
                result = _result_dict(
                    True, "applied", message=message, changes=changes,
                    preset_name=name,
                    extra={
                        "buffs": dict(normalized["buff_slots"]),
                        "equipped_uids": {
                            s: accessory_uid(new_equipped.get(s)) for s in ACCESSORY_SLOTS
                        },
                    },
                )
                self._record_receipt(uow, operation_id, user_id, "apply_preset", digest, result)
                return BuildPresetResult.from_dict(result)
        except _PresetRollback as exc:
            return exc.result
        except _PresetWriteError as exc:
            # Note: _PresetWriteError escapes `with` -> full transaction rollback already done.
            # Return rejected with reason while leaving state untouched.
            return BuildPresetResult(
                False, "rejected", reason="build_preset_write_failed", subject=exc.subject,
                message="整套换装没能完成，已原样恢复成你原来的穿戴，请稍后重试。",
                preset_name=name,
            )
        except sqlite3.Error as exc:
            return BuildPresetResult(
                False, "rejected", reason="build_preset_write_failed", subject=name,
                message="整套换装没能完成，已原样恢复成你原来的穿戴，请稍后重试。",
                preset_name=name,
            )

    @staticmethod
    def _lookup_for(
        bag_by_uid: Mapping[str, Mapping[str, Any]], new_equipped: Mapping[str, Any]
    ) -> dict[str, Mapping[str, Any]]:
        lookup = dict(bag_by_uid)
        for item in new_equipped.values():
            if isinstance(item, Mapping) and item.get("uid") not in (None, ""):
                lookup[str(item["uid"])] = item
        return lookup

    def _owns_buff_item(
        self,
        uow: Any,
        user_id: str,
        slot: str,
        target_id: int,
        current_buffs: Mapping[str, int],
        game_tables: set[str],
    ) -> bool:
        if "back" not in game_tables:
            return target_id in current_buffs.values()
        rows = uow.query_all(
            "SELECT goods_id, goods_num, goods_type FROM back WHERE user_id=? AND goods_id=?",
            (user_id, target_id),
        )
        expected_types = BUFF_EXPECTED_TYPES.get(slot)
        for row in rows:
            num = int(row["goods_num"] or 0)
            goods_type = str(row["goods_type"] or "")
            if num > 0:
                # If goods_type is populated, prefer checking compatibility loosely:
                # accept positive stock unless clearly a different non-buff category.
                if goods_type and expected_types and goods_type not in expected_types:
                    # 功法/装备 goods_type 在部分旧档可能简写为「功法」或「装备」，均放行。
                    if goods_type not in {"装备", "功法"}:
                        continue
                return True
        # 已装备在其它槽位的物品（例如已穿戴未计数量的装备）也视为持有。
        return target_id in current_buffs.values()

    def delete_preset(
        self, operation_id: str, user_id: str, name: str
    ) -> BuildPresetResult:
        operation_id = str(operation_id or "").strip()
        user_id = str(user_id)
        name = str(name or "").strip()
        if not operation_id:
            raise ValueError("operation_id must not be empty")
        payload = {"action": "delete_preset", "user_id": user_id, "name": name}
        digest = _payload_hash(payload)
        try:
            with self._uow(write=True) as uow:
                previous = self._lookup_receipt(
                    uow, operation_id, user_id, "delete_preset", digest
                )
                if previous is not None:
                    return BuildPresetResult.from_dict(previous)
                self._ensure_preset_table(uow)
                row = uow.query_one(
                    "SELECT 1 FROM build_presets WHERE user_id=? AND preset_name=?",
                    (user_id, name),
                )
                if row is None:
                    result = _result_dict(
                        False, "rejected", reason=REASON_PRESET_NOT_FOUND, subject=name,
                        message=f"没有找到叫「{name}」的流派预设，可发送「流派预设」查看已有预设。", preset_name=name,
                    )
                    self._record_receipt(uow, operation_id, user_id, "delete_preset", digest, result)
                    return BuildPresetResult.from_dict(result)
                cur = uow.execute(
                    "DELETE FROM build_presets WHERE user_id=? AND preset_name=?",
                    (user_id, name),
                )
                if cur.rowcount != 1:
                    raise _PresetWriteError("delete rowcount != 1", name)
                back = uow.query_one(
                    "SELECT 1 FROM build_presets WHERE user_id=? AND preset_name=?",
                    (user_id, name),
                )
                if back is not None:
                    raise _PresetWriteError("deleted preset still exists after readback", name)
                message = f"已删除流派预设「{name}」。"
                result = _result_dict(
                    True, "applied", message=message, changes=[message], preset_name=name
                )
                self._record_receipt(uow, operation_id, user_id, "delete_preset", digest, result)
                return BuildPresetResult.from_dict(result)
        except _PresetRollback as exc:
            return exc.result
        except _PresetWriteError as exc:
            return BuildPresetResult(
                False, "rejected", reason="build_preset_write_failed", subject=exc.subject,
                message="没能删除这套预设，原有内容还在，请稍后重试。", preset_name=name,
            )
        except sqlite3.Error as exc:
            return BuildPresetResult(
                False, "rejected", reason="build_preset_write_failed", subject=name,
                message="没能删除这套预设，原有内容还在，请稍后重试。", preset_name=name,
            )


__all__ = ["BuildPresetRepository"]
