from __future__ import annotations

import json
from contextlib import closing
from dataclasses import asdict, dataclass, field
from pathlib import Path
from threading import RLock

from ..infrastructure.database import backend as db_backend
from typing import Callable
import hashlib
from datetime import datetime
import time

@dataclass(frozen=True)
class AccessoryTransactionResult:
    status: str
    action: str
    user_id: str
    affected: int = 0
    stone_delta: int = 0
    accessory: dict | None = None
    details: dict | None = None

    @property
    def succeeded(self) -> bool:
        return self.status in {"applied", "duplicate"}

class AccessoryTransactionService:
    """Apply accessory and wash-stone changes in one attached DB transaction."""

    _SLOTS = ("手镯", "戒指", "手环", "项链")

    def __init__(
        self,
        game_database: str | Path,
        player_database: str | Path,
        lock: RLock | None = None,
    ) -> None:
        self._game_database = Path(game_database)
        self._player_database = Path(player_database)
        self._lock = lock or RLock()

    @staticmethod
    def _ensure_schema(conn) -> None:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS accessory_transaction_operations (
                operation_id TEXT PRIMARY KEY,
                action TEXT NOT NULL,
                payload TEXT NOT NULL,
                result_json TEXT NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        conn.execute(
            "CREATE TABLE IF NOT EXISTS player_data.player_accessory "
            "(user_id TEXT PRIMARY KEY, equipped TEXT, bag TEXT)"
        )
        columns = {
            str(row[1])
            for row in conn.execute(
                "PRAGMA player_data.table_info(player_accessory)"
            ).fetchall()
        }
        for field_name in ("equipped", "bag", "preset_1", "preset_2", "preset_3"):
            if field_name not in columns:
                conn.execute(
                    "ALTER TABLE player_data.player_accessory "
                    f"ADD COLUMN {field_name} TEXT"
                )

    @staticmethod
    def _json(value) -> str:
        return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))

    @staticmethod
    def _load_list(value) -> list:
        if not value:
            return []
        decoded = json.loads(value) if isinstance(value, str) else value
        return decoded if isinstance(decoded, list) else []

    @staticmethod
    def _load_dict(value) -> dict:
        if not value:
            return {}
        decoded = json.loads(value) if isinstance(value, str) else value
        return decoded if isinstance(decoded, dict) else {}

    @staticmethod
    def _find(equipped: dict, bag: list, uid: str):
        for index, item in enumerate(bag):
            if str(item.get("uid", "")) == uid:
                return "bag", index, item
        for slot, item in equipped.items():
            if item and str(item.get("uid", "")) == uid:
                return "equipped", slot, item
        return None, None, None

    @staticmethod
    def _upgrade_signature(accessory: dict) -> tuple[int, str, str, int]:
        return (
            int(accessory.get("item_id", 0)),
            str(accessory.get("part", "")),
            str(accessory.get("set_type", "")),
            int(accessory.get("quality", 1)),
        )

    @classmethod
    def _normalize_equipped(cls, equipped) -> dict:
        equipped = equipped if isinstance(equipped, dict) else {}
        return {slot: equipped.get(slot) for slot in cls._SLOTS}

    @classmethod
    def _normalize_preset(cls, preset) -> dict:
        preset = preset if isinstance(preset, dict) else {}
        normalized = {}
        for slot in cls._SLOTS:
            value = preset.get(slot)
            normalized[slot] = None if value is None or value == "" else str(value)
        return normalized

    @staticmethod
    def _result_from_json(status: str, payload: str):
        value = json.loads(payload)
        return AccessoryTransactionResult(
            status=status,
            action=str(value["action"]),
            user_id=str(value["user_id"]),
            affected=int(value.get("affected", 0)),
            stone_delta=int(value.get("stone_delta", 0)),
            accessory=value.get("accessory"),
            details=value.get("details"),
        )

    def replay(self, operation_id, action) -> AccessoryTransactionResult | None:
        operation_id = str(operation_id).strip()
        if not operation_id:
            raise ValueError("operation_id must not be empty")
        with self._lock, closing(db_backend.connect(self._game_database)) as conn:
            if not conn.table_exists("accessory_transaction_operations"):
                return None
            row = conn.execute(
                "SELECT action, result_json FROM accessory_transaction_operations "
                "WHERE operation_id=%s",
                (operation_id,),
            ).fetchone()
            if row is None or str(row[0]) != str(action):
                return None
            return self._result_from_json("duplicate", str(row[1]))

    def _run(self, operation_id, action, payload, apply: Callable):
        operation_id = str(operation_id).strip()
        if not operation_id:
            raise ValueError("operation_id must not be empty")
        payload_json = self._json(payload)

        with self._lock, closing(db_backend.connect(self._game_database)) as conn:
            conn.execute("ATTACH DATABASE %s AS player_data", (str(self._player_database),))
            try:
                conn.execute("BEGIN IMMEDIATE")
                self._ensure_schema(conn)
                previous = conn.execute(
                    "SELECT action, payload, result_json "
                    "FROM accessory_transaction_operations WHERE operation_id=%s",
                    (operation_id,),
                ).fetchone()
                if previous is not None:
                    conn.rollback()
                    if str(previous[0]) != action or str(previous[1]) != payload_json:
                        return AccessoryTransactionResult(
                            "state_changed", action, str(payload.get("user_id", ""))
                        )
                    return self._result_from_json("duplicate", str(previous[2]))

                result = apply(conn)
                if result.status != "applied":
                    conn.rollback()
                    return result
                result_json = self._json(
                    {
                        "action": result.action,
                        "user_id": result.user_id,
                        "affected": result.affected,
                        "stone_delta": result.stone_delta,
                        "accessory": result.accessory,
                        "details": result.details,
                    }
                )
                conn.execute(
                    "INSERT INTO accessory_transaction_operations "
                    "(operation_id, action, payload, result_json) VALUES (%s, %s, %s, %s)",
                    (operation_id, action, payload_json, result_json),
                )
                conn.commit()
                return result
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.execute("DETACH DATABASE player_data")

    def _load_accessories(self, conn, user_id: str):
        row = conn.execute(
            "SELECT equipped, bag FROM player_data.player_accessory WHERE user_id=%s",
            (user_id,),
        ).fetchone()
        if row is None:
            return {}, []
        return self._load_dict(row[0]), self._load_list(row[1])

    def _load_preset(self, conn, user_id: str, preset_idx: int) -> dict:
        row = conn.execute(
            f"SELECT preset_{preset_idx} FROM player_data.player_accessory "
            "WHERE user_id=%s",
            (user_id,),
        ).fetchone()
        return self._normalize_preset(self._load_dict(row[0]) if row else {})

    @staticmethod
    def _save_accessories(conn, user_id: str, equipped: dict, bag: list) -> None:
        conn.execute(
            "INSERT INTO player_data.player_accessory (user_id, equipped, bag) "
            "VALUES (%s, %s, %s) ON CONFLICT (user_id) DO UPDATE SET "
            "equipped=EXCLUDED.equipped, bag=EXCLUDED.bag",
            (
                user_id,
                json.dumps(equipped, ensure_ascii=False),
                json.dumps(bag, ensure_ascii=False),
            ),
        )

    @staticmethod
    def _save_preset(conn, user_id: str, preset_idx: int, preset: dict) -> None:
        value = json.dumps(preset, ensure_ascii=False)
        conn.execute(
            f"INSERT INTO player_data.player_accessory (user_id, preset_{preset_idx}) "
            f"VALUES (%s, %s) ON CONFLICT (user_id) DO UPDATE SET "
            f"preset_{preset_idx}=EXCLUDED.preset_{preset_idx}",
            (user_id, value),
        )

    @staticmethod
    def _stone_quantity(conn, user_id: str, stone_id: int) -> int:
        row = conn.execute(
            "SELECT goods_num FROM back WHERE user_id=%s AND goods_id=%s",
            (user_id, stone_id),
        ).fetchone()
        return int(row[0] or 0) if row else 0

    @staticmethod
    def _add_stones(conn, user_id, stone_id, stone_name, amount, max_goods_num):
        current = AccessoryTransactionService._stone_quantity(conn, user_id, stone_id)
        if current + amount > max_goods_num:
            return False
        conn.execute(
            "INSERT INTO back (user_id, goods_id, goods_name, goods_type, goods_num, bind_num) "
            "VALUES (%s, %s, %s, %s, %s, %s) "
            "ON CONFLICT (user_id, goods_id) DO UPDATE SET "
            "goods_name=EXCLUDED.goods_name, goods_type=EXCLUDED.goods_type, "
            "goods_num=COALESCE(back.goods_num, 0)+EXCLUDED.goods_num, "
            "bind_num=MIN(COALESCE(back.bind_num, 0)+EXCLUDED.goods_num, "
            "COALESCE(back.goods_num, 0)+EXCLUDED.goods_num)",
            (user_id, stone_id, stone_name, "特殊道具", amount, amount),
        )
        return True

    def wash(
        self,
        operation_id,
        user_id,
        uid,
        expected_accessory,
        expected_stones,
        stone_id,
        stone_cost,
        reroll: Callable[[dict], dict],
    ) -> AccessoryTransactionResult:
        user_id = str(user_id)
        uid = str(uid)
        expected_stones = int(expected_stones)
        stone_id = int(stone_id)
        stone_cost = int(stone_cost)
        payload = {
            "user_id": user_id,
            "uid": uid,
            "expected_accessory": expected_accessory,
            "expected_stones": expected_stones,
            "stone_id": stone_id,
            "stone_cost": stone_cost,
        }

        def apply(conn):
            equipped, bag = self._load_accessories(conn, user_id)
            where, key, current = self._find(equipped, bag, uid)
            if current is None:
                return AccessoryTransactionResult("accessory_missing", "wash", user_id)
            if self._json(current) != self._json(expected_accessory):
                return AccessoryTransactionResult("state_changed", "wash", user_id)
            if self._stone_quantity(conn, user_id, stone_id) != expected_stones:
                return AccessoryTransactionResult("state_changed", "wash", user_id)
            consumed = conn.execute(
                "UPDATE back SET goods_num=goods_num-%s, "
                "bind_num=MIN(COALESCE(bind_num, 0), goods_num-%s) "
                "WHERE user_id=%s AND goods_id=%s AND goods_num>=%s",
                (stone_cost, stone_cost, user_id, stone_id, stone_cost),
            )
            if consumed.rowcount != 1:
                return AccessoryTransactionResult("item_insufficient", "wash", user_id)

            updated = reroll(dict(current))
            if where == "bag":
                bag[key] = updated
            else:
                equipped[key] = updated
            self._save_accessories(conn, user_id, equipped, bag)
            return AccessoryTransactionResult(
                "applied", "wash", user_id, 1, -stone_cost, updated
            )

        return self._run(operation_id, "wash", payload, apply)

    def set_affix_locks(
        self,
        operation_id,
        action,
        user_id,
        uid,
        expected_accessory,
        locked_indexes,
    ) -> AccessoryTransactionResult:
        action = str(action)
        if action not in {"lock", "unlock"}:
            raise ValueError("action must be lock or unlock")
        user_id = str(user_id)
        uid = str(uid)
        locked_indexes = sorted({int(index) for index in locked_indexes})
        payload = {
            "user_id": user_id,
            "uid": uid,
            "expected_accessory": expected_accessory,
            "locked_indexes": locked_indexes,
        }

        def apply(conn):
            equipped, bag = self._load_accessories(conn, user_id)
            where, key, current = self._find(equipped, bag, uid)
            if current is None:
                return AccessoryTransactionResult(
                    "accessory_missing", action, user_id
                )
            if self._json(current) != self._json(expected_accessory):
                return AccessoryTransactionResult("state_changed", action, user_id)

            updated = json.loads(json.dumps(current, ensure_ascii=False))
            if locked_indexes:
                updated["locked_affixes"] = locked_indexes
            else:
                updated.pop("locked_affixes", None)
            if where == "bag":
                bag[key] = updated
            else:
                equipped[key] = updated
            self._save_accessories(conn, user_id, equipped, bag)
            return AccessoryTransactionResult(
                "applied", action, user_id, 1, 0, updated
            )

        return self._run(operation_id, action, payload, apply)

    def decompose(
        self,
        operation_id,
        user_id,
        uid,
        expected_accessory,
        stone_id,
        stone_name,
        stone_gain,
        max_goods_num,
    ) -> AccessoryTransactionResult:
        user_id = str(user_id)
        uid = str(uid)
        stone_id = int(stone_id)
        stone_gain = int(stone_gain)
        max_goods_num = int(max_goods_num)
        payload = {
            "user_id": user_id,
            "uid": uid,
            "expected_accessory": expected_accessory,
            "stone_id": stone_id,
            "stone_gain": stone_gain,
            "max_goods_num": max_goods_num,
        }

        def apply(conn):
            equipped, bag = self._load_accessories(conn, user_id)
            where, key, current = self._find(equipped, bag, uid)
            if current is None or where != "bag":
                return AccessoryTransactionResult("accessory_missing", "decompose", user_id)
            if self._json(current) != self._json(expected_accessory):
                return AccessoryTransactionResult("state_changed", "decompose", user_id)
            if not self._add_stones(
                conn, user_id, stone_id, stone_name, stone_gain, max_goods_num
            ):
                return AccessoryTransactionResult("inventory_full", "decompose", user_id)
            del bag[key]
            self._save_accessories(conn, user_id, equipped, bag)
            return AccessoryTransactionResult(
                "applied", "decompose", user_id, 1, stone_gain, current
            )

        return self._run(operation_id, "decompose", payload, apply)

    def upgrade(
        self,
        operation_id,
        user_id,
        part,
        expected_equipped,
        expected_bag,
        material_uids,
        upgraded_accessory,
    ) -> AccessoryTransactionResult:
        user_id = str(user_id)
        part = str(part)
        raw_material_uids = tuple(str(uid).strip() for uid in material_uids)
        if (
            not part
            or not raw_material_uids
            or any(not uid for uid in raw_material_uids)
            or len(set(raw_material_uids)) != len(raw_material_uids)
        ):
            raise ValueError("part and unique material uids are required")
        material_uids = raw_material_uids
        upgraded_accessory = json.loads(self._json(upgraded_accessory))
        payload = {
            "user_id": user_id,
            "part": part,
            "expected_equipped": expected_equipped,
            "expected_bag": expected_bag,
            "material_uids": material_uids,
            "upgraded_accessory": upgraded_accessory,
        }

        def apply(conn):
            equipped, bag = self._load_accessories(conn, user_id)
            if (
                self._json(equipped) != self._json(expected_equipped)
                or self._json(bag) != self._json(expected_bag)
            ):
                return AccessoryTransactionResult(
                    "state_changed", "upgrade", user_id
                )

            current = equipped.get(part)
            if not isinstance(current, dict):
                return AccessoryTransactionResult(
                    "accessory_missing", "upgrade", user_id
                )
            old_quality = int(current.get("quality", 1))
            if old_quality >= 5:
                return AccessoryTransactionResult(
                    "max_quality", "upgrade", user_id
                )
            required = 1 if old_quality <= 1 else old_quality - 1
            if len(material_uids) != required:
                return AccessoryTransactionResult(
                    "material_mismatch", "upgrade", user_id
                )

            material_indexes = []
            current_signature = self._upgrade_signature(current)
            for uid in material_uids:
                matches = [
                    (index, item)
                    for index, item in enumerate(bag)
                    if str(item.get("uid", "")) == uid
                ]
                if len(matches) != 1:
                    return AccessoryTransactionResult(
                        "material_missing", "upgrade", user_id
                    )
                index, material = matches[0]
                if self._upgrade_signature(material) != current_signature:
                    return AccessoryTransactionResult(
                        "material_mismatch", "upgrade", user_id
                    )
                material_indexes.append(index)

            updated = dict(upgraded_accessory)
            if (
                str(updated.get("uid", "")) != str(current.get("uid", ""))
                or int(updated.get("quality", 0)) != old_quality + 1
                or int(updated.get("wash_count", -1)) != 0
            ):
                return AccessoryTransactionResult(
                    "invalid_plan", "upgrade", user_id
                )
            current_fixed = dict(current)
            updated_fixed = dict(updated)
            for field_name in (
                "quality",
                "wash_count",
                "affixes",
                "locked_affixes",
            ):
                current_fixed.pop(field_name, None)
                updated_fixed.pop(field_name, None)
            if self._json(current_fixed) != self._json(updated_fixed):
                return AccessoryTransactionResult(
                    "invalid_plan", "upgrade", user_id
                )

            for index in sorted(material_indexes, reverse=True):
                del bag[index]
            equipped[part] = updated
            self._save_accessories(conn, user_id, equipped, bag)
            return AccessoryTransactionResult(
                "applied", "upgrade", user_id, required, 0, updated
            )

        return self._run(operation_id, "upgrade", payload, apply)

    @staticmethod
    def _validate_preset_index(preset_idx) -> int:
        preset_idx = int(preset_idx)
        if preset_idx not in {1, 2, 3}:
            raise ValueError("preset index must be 1, 2, or 3")
        return preset_idx

    def save_preset(
        self,
        operation_id,
        user_id,
        preset_idx,
        expected_equipped,
        expected_preset,
    ) -> AccessoryTransactionResult:
        user_id = str(user_id)
        preset_idx = self._validate_preset_index(preset_idx)
        expected_equipped = self._normalize_equipped(expected_equipped)
        expected_preset = self._normalize_preset(expected_preset)
        payload = {
            "user_id": user_id,
            "preset_idx": preset_idx,
            "expected_equipped": expected_equipped,
            "expected_preset": expected_preset,
        }

        def apply(conn):
            equipped, _ = self._load_accessories(conn, user_id)
            equipped = self._normalize_equipped(equipped)
            current_preset = self._load_preset(conn, user_id, preset_idx)
            if (
                self._json(equipped) != self._json(expected_equipped)
                or self._json(current_preset) != self._json(expected_preset)
            ):
                return AccessoryTransactionResult(
                    "state_changed", "save_preset", user_id
                )

            preset = {
                slot: (
                    str(equipped[slot].get("uid"))
                    if isinstance(equipped[slot], dict)
                    and equipped[slot].get("uid") is not None
                    and equipped[slot].get("uid") != ""
                    else None
                )
                for slot in self._SLOTS
            }
            self._save_preset(conn, user_id, preset_idx, preset)
            return AccessoryTransactionResult(
                "applied",
                "save_preset",
                user_id,
                details={
                    "preset_idx": preset_idx,
                    "preset": preset,
                    "had_old": any(current_preset.values()),
                },
            )

        return self._run(operation_id, "save_preset", payload, apply)

    def quick_equip_preset(
        self,
        operation_id,
        user_id,
        preset_idx,
        expected_equipped,
        expected_bag,
        expected_preset,
    ) -> AccessoryTransactionResult:
        user_id = str(user_id)
        preset_idx = self._validate_preset_index(preset_idx)
        expected_equipped = self._normalize_equipped(expected_equipped)
        expected_preset = self._normalize_preset(expected_preset)
        payload = {
            "user_id": user_id,
            "preset_idx": preset_idx,
            "expected_equipped": expected_equipped,
            "expected_bag": expected_bag,
            "expected_preset": expected_preset,
        }

        def apply(conn):
            equipped, bag = self._load_accessories(conn, user_id)
            equipped = self._normalize_equipped(equipped)
            preset = self._load_preset(conn, user_id, preset_idx)
            if (
                self._json(equipped) != self._json(expected_equipped)
                or self._json(bag) != self._json(expected_bag)
                or self._json(preset) != self._json(expected_preset)
            ):
                return AccessoryTransactionResult(
                    "state_changed", "quick_equip_preset", user_id
                )
            if not any(preset.values()):
                return AccessoryTransactionResult(
                    "preset_empty", "quick_equip_preset", user_id
                )

            equipped_results = []
            skipped_results = []
            missing_results = []
            for slot in self._SLOTS:
                uid = preset.get(slot)
                if not uid:
                    continue

                current = equipped.get(slot)
                if current and str(current.get("uid", "")) == uid:
                    skipped_results.append(
                        {"slot": slot, "reason": "already_equipped"}
                    )
                    continue

                where, key, target = self._find(equipped, bag, uid)
                if target is None:
                    preset[slot] = None
                    missing_results.append({"slot": slot})
                    continue
                if str(target.get("part", "")) != slot:
                    skipped_results.append(
                        {
                            "slot": slot,
                            "reason": "part_mismatch",
                            "name": str(target.get("name", "未知饰品")),
                        }
                    )
                    continue

                old = equipped.get(slot)
                if where == "bag":
                    del bag[key]
                else:
                    equipped[key] = None
                if old:
                    bag.append(old)
                equipped[slot] = target
                equipped_results.append(
                    {"slot": slot, "name": str(target.get("name", "未知饰品"))}
                )

            self._save_accessories(conn, user_id, equipped, bag)
            self._save_preset(conn, user_id, preset_idx, preset)
            return AccessoryTransactionResult(
                "applied",
                "quick_equip_preset",
                user_id,
                affected=len(equipped_results),
                details={
                    "preset_idx": preset_idx,
                    "preset": preset,
                    "equipped": equipped_results,
                    "skipped": skipped_results,
                    "missing": missing_results,
                },
            )

        return self._run(operation_id, "quick_equip_preset", payload, apply)

    def batch_decompose(
        self,
        operation_id,
        user_id,
        expected_bag,
        selected_uids,
        stone_id,
        stone_name,
        total_gain,
        max_goods_num,
    ) -> AccessoryTransactionResult:
        user_id = str(user_id)
        selected_uids = tuple(str(uid) for uid in selected_uids)
        stone_id = int(stone_id)
        total_gain = int(total_gain)
        max_goods_num = int(max_goods_num)
        payload = {
            "user_id": user_id,
            "expected_bag": expected_bag,
            "selected_uids": selected_uids,
            "stone_id": stone_id,
            "total_gain": total_gain,
            "max_goods_num": max_goods_num,
        }

        def apply(conn):
            equipped, bag = self._load_accessories(conn, user_id)
            if self._json(bag) != self._json(expected_bag):
                return AccessoryTransactionResult("state_changed", "batch_decompose", user_id)
            selected = set(selected_uids)
            hit = [item for item in bag if str(item.get("uid", "")) in selected]
            if len(hit) != len(selected):
                return AccessoryTransactionResult("accessory_missing", "batch_decompose", user_id)
            if not self._add_stones(
                conn, user_id, stone_id, stone_name, total_gain, max_goods_num
            ):
                return AccessoryTransactionResult("inventory_full", "batch_decompose", user_id)
            bag = [item for item in bag if str(item.get("uid", "")) not in selected]
            self._save_accessories(conn, user_id, equipped, bag)
            return AccessoryTransactionResult(
                "applied", "batch_decompose", user_id, len(hit), total_gain
            )

        return self._run(operation_id, "batch_decompose", payload, apply)
