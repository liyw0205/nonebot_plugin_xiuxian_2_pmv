from __future__ import annotations

from ...core.numeric import as_int_like
from ...core.errors import DomainError
from ...infrastructure.clock_parsing import business_now

import json
from datetime import datetime, timedelta
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Mapping, Protocol, Sequence

from ...infrastructure.database import DatabaseUnitOfWork
from .profile_persistence import upsert_tianti_profile
from .presentation import get_sect_fairyland_bonus as _get_sect_fairyland_bonus
from .presentation import medicine_bath_active
from .presentation import breakthrough_progress
from .presentation import parse_tianti_time as _parse_tianti_time
from .presentation import qiaoxue_unlock_limit
from .domain import (
    decide_breakthrough,
    decide_medicine_bath_activation,
    decide_stone_training,
    decide_tianti_gain,
    decide_tianti_settlement_window,
)


class TiantiProfileReader:
    """Read the immutable tianti level profile without loading legacy modules."""

    def __init__(self, data_directory: str | Path, *, closing_multiplier: float = 1.5) -> None:
        self.path = Path(data_directory) / "炼体" / "炼体境界.json"
        self.closing_multiplier = float(closing_multiplier)
        self._levels: dict[str, dict[str, Any]] | None = None

    def levels(self) -> dict[str, dict[str, Any]]:
        if self._levels is None:
            with self.path.open("r", encoding="utf-8") as stream:
                loaded = json.load(stream)
            if not isinstance(loaded, dict) or not loaded:
                raise ValueError("炼体境界配置无效")
            self._levels = {str(name): dict(value) for name, value in loaded.items() if isinstance(value, dict)}
        return self._levels

    def default_data(self) -> dict[str, Any]:
        first = min(self.levels(), key=lambda name: int(self.levels()[name].get("rank", 0)))
        return {
            "tianti_level": first, "tianti_hp": 0, "last_settle_time": None,
            "medicine_last_time": None, "medicine_end_time": None,
            "medicine_effect": 0.0, "medicine_name": "", "opened_qiaoxue": [],
            "opened_qiaoxue_detail": [], "qiaoxue_stage_opened": {},
        }

    def clean(self, row: Mapping[str, Any] | None) -> dict[str, Any]:
        data = self.default_data()
        for key in data:
            if row and row.get(key) is not None:
                data[key] = row[key]

        if not isinstance(data["tianti_level"], str) or data["tianti_level"] not in self.levels():
            data["tianti_level"] = self.default_data()["tianti_level"]
        try:
            data["tianti_hp"] = max(0, as_int_like(data.get("tianti_hp", 0) or 0))
        except (TypeError, ValueError, OverflowError):
            data["tianti_hp"] = 0

        for field in ("last_settle_time", "medicine_last_time", "medicine_end_time"):
            if data[field] in ("", "null", "None", "none", 0):
                data[field] = None
        if data["medicine_name"] in (None, "null", "None", "none", 0):
            data["medicine_name"] = ""
        try:
            data["medicine_effect"] = float(data.get("medicine_effect", 0) or 0)
        except (TypeError, ValueError, OverflowError):
            data["medicine_effect"] = 0.0

        pool = self.qiaoxue_pool()
        qiaoxue_by_name = {item["name"]: item for item in pool}
        opened = self._json_value(data["opened_qiaoxue"], [])
        if not isinstance(opened, list):
            opened = []
        opened_clean = []
        for name in opened:
            if isinstance(name, str) and name in qiaoxue_by_name and name not in opened_clean:
                opened_clean.append(name)

        details = self._json_value(data["opened_qiaoxue_detail"], [])
        if not isinstance(details, list):
            details = []
        details_by_name: dict[str, dict[str, Any]] = {}
        for item in details:
            if not isinstance(item, dict):
                continue
            name = item.get("name")
            if not isinstance(name, str) or name not in qiaoxue_by_name or name in details_by_name:
                continue
            config = qiaoxue_by_name[name]
            effect_value = item.get("effect_value", config.get("effect_value"))
            try:
                effect_value = float(effect_value)
            except (TypeError, ValueError, OverflowError):
                effect_value = float(config.get("effect_value", 0))
            details_by_name[name] = {
                "name": name,
                "group": item.get("group", config.get("group")),
                "effect_type": item.get("effect_type", config.get("effect_type")),
                "effect_value": effect_value,
            }

        rebuilt_details = []
        for name in opened_clean:
            detail = details_by_name.get(name)
            if detail is None:
                config = qiaoxue_by_name[name]
                detail = {
                    "name": name,
                    "group": config.get("group"),
                    "effect_type": config.get("effect_type"),
                    "effect_value": float(config.get("effect_value", 0)),
                }
            rebuilt_details.append(detail)
        data["opened_qiaoxue"] = opened_clean
        data["opened_qiaoxue_detail"] = rebuilt_details

        stages = self._json_value(data["qiaoxue_stage_opened"], {})
        if not isinstance(stages, dict):
            stages = {}
        cleaned_stages = {}
        for key, value in stages.items():
            if not isinstance(key, str):
                continue
            try:
                cleaned_stages[key] = max(0, int(value))
            except (TypeError, ValueError, OverflowError):
                cleaned_stages[key] = 0
        data["qiaoxue_stage_opened"] = cleaned_stages
        return data

    @staticmethod
    def _json_value(value: Any, default: Any) -> Any:
        if isinstance(value, (list, dict)):
            return value
        if not isinstance(value, str) or value.strip().lower() in {"", "none", "null"}:
            return default
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return default

    def cap(self, data: Mapping[str, Any]) -> int:
        current = self.levels()[str(data["tianti_level"])]
        next_level = next((item for item in self.levels().values() if int(item.get("rank", 0)) == int(current.get("rank", 0)) + 1), None)
        if next_level is None:
            return 10**30
        return int(int(next_level.get("need_hp", 0)) * self.closing_multiplier)

    def next_level(self, level: str) -> tuple[str | None, dict[str, Any]]:
        levels = sorted(self.levels().items(), key=lambda item: int(item[1].get("rank", 0)))
        for index, (name, _) in enumerate(levels):
            if name == level:
                return levels[index + 1] if index + 1 < len(levels) else (None, {})
        return None, {}

    def cultivation_rank(self, level: str) -> int:
        with (self.path.parent.parent / "境界.json").open("r", encoding="utf-8") as stream:
            ranks = list(json.load(stream).keys())
        if level not in ranks:
            raise ValueError(f"未知修仙境界: {level}")
        return len(ranks) - ranks.index(level) - 1

    def qiaoxue_pool(self) -> list[dict[str, Any]]:
        try:
            with (self.path.parent / "炼体窍穴.json").open("r", encoding="utf-8") as stream:
                loaded = json.load(stream)
        except (OSError, json.JSONDecodeError):
            loaded = {}
        pool = loaded.get("窍穴", []) if isinstance(loaded, dict) else []
        return [
            dict(item)
            for item in pool
            if isinstance(item, dict) and isinstance(item.get("name"), str) and item.get("name")
        ]


class TiantiProfileSqlReader:
    """Read an existing tianti profile without creating or normalizing rows."""

    def __init__(self, player_database: str | Path, *, profile_reader: TiantiProfileReader | None = None) -> None:
        self.player_database = str(player_database)
        self.profile = profile_reader or TiantiProfileReader(Path(player_database).parent)

    def read(self, user_id: str) -> dict[str, Any]:
        fields = tuple(self.profile.default_data().keys())
        with DatabaseUnitOfWork(self.player_database, read_only=True) as uow:
            table = uow.query_one("SELECT 1 AS present FROM sqlite_master WHERE type='table' AND name='tianti_info'")
            columns = {str(row["name"]) for row in uow.query_all("PRAGMA table_info(tianti_info)")}
            if table is None or not set(fields).issubset(columns):
                raise RuntimeError("tianti profile schema is not ready; run migrations first")
            row = uow.query_one("SELECT * FROM tianti_info WHERE user_id=?", (str(user_id),))
        decoded_row = dict(row or {})
        for field, default in (
            ("opened_qiaoxue", []),
            ("opened_qiaoxue_detail", []),
            ("qiaoxue_stage_opened", {}),
        ):
            if isinstance(decoded_row.get(field), str):
                try:
                    decoded_row[field] = json.loads(decoded_row[field])
                except json.JSONDecodeError:
                    decoded_row[field] = default
        return self.profile.clean(decoded_row)

    def cap(self, data: Mapping[str, Any]) -> int:
        return self.profile.cap(data)


class TiantiProfile(Protocol):
    def default_data(self) -> dict[str, Any]: ...
    def levels(self) -> Mapping[str, Mapping[str, Any]]: ...
    def clean(self, row: Mapping[str, Any] | None) -> dict[str, Any]: ...
    def cap(self, data: Mapping[str, Any]) -> int: ...


@dataclass(frozen=True)
class StoneTrainingPersistenceResult:
    status: str
    user_id: str
    requested_stone: int
    stone_cost: int
    hp_gain: int
    new_hp: int
    reason: str = ""


@dataclass(frozen=True)
class BreakthroughPersistenceResult:
    status: str
    user_id: str
    old_level: str
    new_level: str
    hp_cost: int
    new_hp: int
    success: bool
    reason: str = ""


@dataclass(frozen=True)
class QiaoxuePersistenceResult:
    status: str
    user_id: str
    qiaoxue: dict[str, Any]
    hp_cost: int
    new_hp: int
    opened_count: int
    unlock_limit: int
    reason: str = ""


@dataclass(frozen=True)
class MedicineBathPersistenceResult:
    status: str
    user_id: str
    consumed: tuple[dict[str, Any], ...] = ()
    effect: float = 0.0
    bath_name: str = ""
    end_time: str = ""
    settlement: dict[str, Any] | None = None
    insufficient: tuple[dict[str, Any], ...] = ()
    reason: str = ""


@dataclass(frozen=True)
class ItemRewardPersistenceResult:
    status: str
    user_id: str
    item_id: int
    quantity: int
    minutes: int
    detail: dict[str, Any]
    reason: str = ""

    @property
    def succeeded(self) -> bool:
        return self.status in {"applied", "duplicate"}


def _parse_time(value: Any) -> datetime | None:
    return _parse_tianti_time(value)


def _sect_bonus(level: int) -> float:
    return _get_sect_fairyland_bonus(level)


def _json_document(raw: Any) -> Any:
    try:
        return json.loads(raw)
    except (TypeError, ValueError):
        return None


def _profile_projection_matches(row: Mapping[str, Any], fields: Sequence[str], expected: Mapping[str, Any]) -> bool:
    for field in fields:
        actual = row[field]
        value = expected[field]
        if isinstance(value, (list, dict)):
            actual = _json_document(actual)
        elif isinstance(value, bool):
            actual = bool(actual)
        elif isinstance(value, int) and actual is not None:
            try:
                actual = int(actual)
            except (TypeError, ValueError, OverflowError):
                return False
        elif isinstance(value, float) and actual is not None:
            try:
                actual = float(actual)
            except (TypeError, ValueError, OverflowError):
                return False
        if actual != value:
            return False
    return True


class TiantiTrainingRepository(Protocol):
    def train(self, operation_id: str, user_id: str, requested_stone: int) -> Any: ...

    def apply_bath(
        self,
        operation_id: str,
        user_id: str,
        consume_plan: Sequence[Mapping[str, Any]],
        effect: float,
        slot_name: str,
        started_at: datetime,
        duration_minutes: int,
        *,
        sect_fairyland_level: int = 0,
    ) -> Any: ...

    def breakthrough(self, operation_id: str, user_id: str, *, cultivation_rank: int, roll_success: bool) -> Any: ...

    def open_qiaoxue(self, operation_id: str, user_id: str, roll: int) -> Any: ...


class StoneTrainingSqlRepository:
    """Feature-owned stone training persistence on the catalogued databases."""

    def __init__(
        self,
        game_database: str | Path,
        player_database: str | Path,
        *,
        cap_provider: Callable[[dict[str, Any]], int] | None = None,
        profile_reader: TiantiProfileReader | None = None,
    ) -> None:
        self.game_database = str(game_database)
        self.player_database = str(player_database)
        self._cap_provider = cap_provider
        self._profile_reader = profile_reader or TiantiProfileReader(Path(player_database).parent)

    def train(self, operation_id: str, user_id: str, requested_stone: int) -> Any:
        operation_id, user_id = str(operation_id).strip(), str(user_id)
        requested_stone = int(requested_stone)
        if not operation_id or requested_stone <= 0:
            raise ValueError("operation_id and requested_stone must be positive")
        if self._cap_provider is None:
            self._cap_provider = self._profile_reader.cap

        fields = tuple(self._profile_reader.default_data().keys())
        with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
            uow.attach_database(self.player_database, "player_data")
            operation_table = uow.query_one("SELECT 1 AS present FROM sqlite_master WHERE type='table' AND name='tianti_stone_training_operations'")
            player_table = uow.query_one("SELECT 1 AS present FROM player_data.sqlite_master WHERE type='table' AND name='tianti_info'")
            player_columns = {str(row["name"]) for row in uow.query_all("PRAGMA player_data.table_info(tianti_info)")}
            if operation_table is None or player_table is None or not set(fields).issubset(player_columns):
                raise RuntimeError("tianti training schema is not ready; run migrations first")
            previous = uow.query_one("SELECT user_id, requested_stone, stone_cost, hp_gain, new_hp FROM tianti_stone_training_operations WHERE operation_id=?", (operation_id,))
            if previous:
                if str(previous["user_id"]) != user_id or int(previous["requested_stone"]) != requested_stone:
                    return StoneTrainingPersistenceResult("state_changed", user_id, requested_stone, 0, 0, 0, reason="operation_conflict")
                return StoneTrainingPersistenceResult("duplicate", user_id, requested_stone, int(previous["stone_cost"]), as_int_like(previous["hp_gain"]), int(previous["new_hp"]))
            user = uow.query_one("SELECT COALESCE(stone, 0) AS stone FROM user_xiuxian WHERE user_id=?", (user_id,))
            if user is None:
                return StoneTrainingPersistenceResult("user_missing", user_id, requested_stone, 0, 0, 0)
            if as_int_like(user["stone"]) < requested_stone:
                return StoneTrainingPersistenceResult("stone_insufficient", user_id, requested_stone, 0, 0, 0)
            row = uow.query_one("SELECT * FROM player_data.tianti_info WHERE user_id=?", (user_id,))
            data = self._profile_reader.clean(dict(row) if row else {})
            cap = self._cap_provider(data)
            decision = decide_stone_training(old_hp=int(data["tianti_hp"]), requested_stone=requested_stone, hp_cap=cap)
            if decision.status == "at_cap":
                return StoneTrainingPersistenceResult("at_cap", user_id, requested_stone, 0, 0, int(data["tianti_hp"]))
            expected_stone = as_int_like(user["stone"]) - decision.stone_cost
            charged = uow.execute("UPDATE user_xiuxian SET stone=xiuxian_int_store(xiuxian_int_sub(COALESCE(stone,0),?,'stone','actor')) WHERE user_id=? AND xiuxian_int_cmp(COALESCE(stone,0),?,1,'stone','actor')>=0", (decision.stone_cost, user_id, decision.stone_cost))
            if charged.rowcount != 1:
                raise DomainError(
                    "tianti_stone_wallet_write_rejected",
                    "tianti training debit was not saved",
                    {"reason": "tianti_stone_wallet_write_rejected", "subject": "stone_wallet"},
                )
            saved_wallet = uow.query_one(
                "SELECT stone FROM user_xiuxian WHERE user_id=?", (user_id,)
            )
            if saved_wallet is None or as_int_like(saved_wallet["stone"]) != expected_stone:
                raise DomainError(
                    "tianti_stone_wallet_projection_mismatch",
                    "tianti training wallet projection did not match",
                    {"reason": "tianti_stone_wallet_projection_mismatch", "subject": "stone_wallet"},
                )
            data["tianti_hp"] = decision.new_hp
            upsert_tianti_profile(uow, user_id, fields, data, database_alias="player_data")
            saved_profile = uow.query_one(
                "SELECT * FROM player_data.tianti_info WHERE user_id=?", (user_id,)
            )
            if saved_profile is None:
                raise DomainError(
                    "tianti_stone_profile_write_rejected",
                    "tianti training profile row was not saved",
                    {"reason": "tianti_stone_profile_write_rejected", "subject": "player_profile"},
                )
            if not _profile_projection_matches(saved_profile, fields, data):
                raise DomainError(
                    "tianti_stone_profile_projection_mismatch",
                    "tianti training profile projection did not match",
                    {"reason": "tianti_stone_profile_projection_mismatch", "subject": "player_profile"},
                )
            receipt_insert = uow.execute(
                "INSERT INTO tianti_stone_training_operations "
                "(operation_id,user_id,requested_stone,stone_cost,hp_gain,new_hp) "
                "VALUES(?,?,?,?,?,?)",
                (operation_id, user_id, requested_stone, decision.stone_cost, decision.hp_gain, decision.new_hp),
            )
            if receipt_insert.rowcount != 1:
                raise DomainError(
                    "tianti_stone_receipt_write_rejected",
                    "tianti training receipt was not saved",
                    {"reason": "tianti_stone_receipt_write_rejected", "subject": "receipt"},
                )
            expected_receipt = (
                user_id,
                requested_stone,
                decision.stone_cost,
                decision.hp_gain,
                decision.new_hp,
            )
            saved_receipt = uow.query_one(
                "SELECT user_id,requested_stone,stone_cost,hp_gain,new_hp "
                "FROM tianti_stone_training_operations WHERE operation_id=?",
                (operation_id,),
            )
            try:
                actual_receipt = (
                    str(saved_receipt["user_id"]),
                    int(saved_receipt["requested_stone"]),
                    int(saved_receipt["stone_cost"]),
                    int(saved_receipt["hp_gain"]),
                    int(saved_receipt["new_hp"]),
                ) if saved_receipt is not None else None
            except (TypeError, ValueError, OverflowError):
                actual_receipt = None
            if actual_receipt != expected_receipt:
                raise DomainError(
                    "tianti_stone_receipt_projection_mismatch",
                    "tianti training receipt projection did not match",
                    {"reason": "tianti_stone_receipt_projection_mismatch", "subject": "receipt"},
                )

            final_wallet = uow.query_one(
                "SELECT stone FROM user_xiuxian WHERE user_id=?", (user_id,)
            )
            final_profile = uow.query_one(
                "SELECT * FROM player_data.tianti_info WHERE user_id=?", (user_id,)
            )
            if final_wallet is None or as_int_like(final_wallet["stone"]) != expected_stone:
                raise DomainError(
                    "tianti_stone_wallet_projection_mismatch",
                    "tianti training wallet projection did not match",
                    {"reason": "tianti_stone_wallet_projection_mismatch", "subject": "stone_wallet"},
                )
            if final_profile is None or not _profile_projection_matches(final_profile, fields, data):
                raise DomainError(
                    "tianti_stone_profile_projection_mismatch",
                    "tianti training profile projection did not match",
                    {"reason": "tianti_stone_profile_projection_mismatch", "subject": "player_profile"},
                )
            return StoneTrainingPersistenceResult("trained", user_id, requested_stone, decision.stone_cost, decision.hp_gain, decision.new_hp)


class TiantiMedicineBathSqlRepository:
    """Feature-owned cross-database medicine bath transaction."""

    def __init__(self, game_database: str | Path, player_database: str | Path, *, spirit_vein_multiplier: Callable[[], float] | None = None, profile_reader: TiantiProfile | None = None) -> None:
        self.game_database = str(game_database)
        self.player_database = str(player_database)
        self.profile = profile_reader or TiantiProfileReader(Path(player_database).parent)
        self.spirit_vein_multiplier = spirit_vein_multiplier or (lambda: 1.0)

    def apply_bath(self, operation_id: str, user_id: str, consume_plan: Sequence[Mapping[str, Any]], effect: float, slot_name: str, started_at: datetime, duration_minutes: int, *, sect_fairyland_level: int = 0) -> Any:
        operation_id, user_id = str(operation_id).strip(), str(user_id)
        plan = tuple({"item_id": int(item["item_id"]), "name": str(item["name"]), "amount": int(item["amount"])} for item in consume_plan)
        if not operation_id or not plan or any(item["amount"] <= 0 for item in plan):
            raise ValueError("operation_id and positive consume plan are required")
        fields = tuple(self.profile.default_data().keys())
        started_at = business_now(started_at)
        now_text = started_at.strftime("%Y-%m-%d %H:%M:%S")
        with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
            uow.attach_database(self.player_database, "player_data")
            tables = {str(row["name"]) for row in uow.query_all("SELECT name FROM sqlite_master WHERE type='table'")}
            player_columns = {str(row["name"]) for row in uow.query_all("PRAGMA player_data.table_info(tianti_info)")}
            if "tianti_medicine_bath_operations" not in tables or "tianti_info" not in {str(row["name"]) for row in uow.query_all("SELECT name FROM player_data.sqlite_master WHERE type='table'")} or not set(fields).issubset(player_columns):
                raise RuntimeError("tianti training schema is not ready; run migrations first")
            previous = uow.query_one("SELECT user_id, result_json FROM tianti_medicine_bath_operations WHERE operation_id=?", (operation_id,))
            if previous:
                if str(previous["user_id"]) != user_id:
                    return MedicineBathPersistenceResult("state_changed", user_id, reason="operation_conflict")
                return MedicineBathPersistenceResult("duplicate", user_id, **json.loads(previous["result_json"]))
            row = uow.query_one("SELECT * FROM player_data.tianti_info WHERE user_id=?", (user_id,))
            if row is None:
                return MedicineBathPersistenceResult("user_missing", user_id)
            data = self.profile.clean(row)
            current_bath = medicine_bath_active(data, started_at)
            if current_bath is not None:
                return MedicineBathPersistenceResult("bath_active", user_id)
            insufficient = []
            stock_states: dict[int, tuple[int, int]] = {}
            for item in plan:
                stock = uow.query_one(
                    "SELECT COALESCE(goods_num, 0) AS goods_num, "
                    "COALESCE(bind_num, 0) AS bind_num FROM back "
                    "WHERE user_id=? AND goods_id=?",
                    (user_id, item["item_id"]),
                )
                have = int(stock["goods_num"]) if stock else 0
                if stock is not None:
                    stock_states[item["item_id"]] = (
                        have,
                        int(stock["bind_num"] or 0),
                    )
                if have < item["amount"]:
                    insufficient.append({**item, "have": have})
            if insufficient:
                return MedicineBathPersistenceResult("item_insufficient", user_id, insufficient=tuple(insufficient))
            old_end = _parse_time(data.get("medicine_end_time"))
            window = decide_tianti_settlement_window(last_settlement=_parse_time(data.get("last_settle_time")), now=started_at)
            settlement: dict[str, Any] = {"status": window.status}
            if window.status == "settle":
                level = self.profile.levels()[str(data["tianti_level"])]
                details = list(data.get("opened_qiaoxue_detail", []) or [])
                base_ratio = sum(float(item.get("effect_value", 0)) for item in details if item.get("effect_type") == "base_per_min_ratio")
                gain_pct = sum(float(item.get("effect_value", 0)) for item in details if item.get("effect_type") == "hp_gain_pct")
                old_bath = float(data.get("medicine_effect", 0) or 0) if old_end and started_at <= old_end else 1.0
                gain = decide_tianti_gain(minutes=window.minutes, base_per_min=int(level.get("hp_gain_per_min", 0)), base_ratio=base_ratio, gain_pct=gain_pct, bath_effect=old_bath if old_bath > 1 else 1.0, sect_bonus=_sect_bonus(sect_fairyland_level), spirit_vein_multiplier=float(self.spirit_vein_multiplier()), old_hp=int(data["tianti_hp"]), hp_cap=self.profile.cap(data))
                data["tianti_hp"] = gain.new_hp
                settlement.update({"mins": window.minutes, "real_gain": gain.real_gain, "new_hp": gain.new_hp})
            data["last_settle_time"] = now_text
            end_time = started_at + timedelta(minutes=int(duration_minutes))
            bath_name = f"{slot_name}药浴（" + "、".join(f"{item['name']}x{item['amount']}" for item in plan) + "）"
            data.update({"medicine_last_time": now_text, "medicine_end_time": end_time.strftime("%Y-%m-%d %H:%M:%S"), "medicine_effect": float(effect), "medicine_name": bath_name})
            for item in plan:
                changed = uow.execute("UPDATE back SET goods_num=goods_num-?, bind_num=MIN(COALESCE(bind_num,0), goods_num-?) WHERE user_id=? AND goods_id=? AND goods_num>=?", (item["amount"], item["amount"], user_id, item["item_id"], item["amount"]))
                if changed.rowcount != 1:
                    raise DomainError(
                        "tianti_bath_item_write_rejected",
                        "medicine bath material debit was not saved",
                        {"reason": "tianti_bath_item_write_rejected", "subject": "source"},
                    )
                old_goods, old_bind = stock_states[item["item_id"]]
                expected_goods = old_goods - item["amount"]
                expected_bind = min(old_bind, expected_goods)
                saved_stock = uow.query_one(
                    "SELECT goods_num,bind_num FROM back WHERE user_id=? AND goods_id=?",
                    (user_id, item["item_id"]),
                )
                if saved_stock is None or (
                    int(saved_stock["goods_num"] or 0),
                    int(saved_stock["bind_num"] or 0),
                ) != (expected_goods, expected_bind):
                    raise DomainError(
                        "tianti_bath_item_projection_mismatch",
                        "medicine bath material projection did not match",
                        {"reason": "tianti_bath_item_projection_mismatch", "subject": "source"},
                    )
                stock_states[item["item_id"]] = (expected_goods, expected_bind)
            upsert_tianti_profile(uow, user_id, fields, data, database_alias="player_data")
            saved_profile = uow.query_one(
                "SELECT * FROM player_data.tianti_info WHERE user_id=?", (user_id,)
            )
            if saved_profile is None:
                raise DomainError(
                    "tianti_bath_profile_write_rejected",
                    "medicine bath profile row was not saved",
                    {"reason": "tianti_bath_profile_write_rejected", "subject": "player_profile"},
                )
            if not _profile_projection_matches(saved_profile, fields, data):
                raise DomainError(
                    "tianti_bath_profile_projection_mismatch",
                    "medicine bath profile projection did not match",
                    {"reason": "tianti_bath_profile_projection_mismatch", "subject": "player_profile"},
                )
            payload = {"consumed": list(plan), "effect": float(effect), "bath_name": bath_name, "end_time": data["medicine_end_time"], "settlement": settlement}
            request_json = json.dumps({"plan": list(plan), "effect": effect}, ensure_ascii=False)
            result_json = json.dumps(payload, ensure_ascii=False, default=str)
            receipt = uow.execute(
                "INSERT INTO tianti_medicine_bath_operations"
                "(operation_id,user_id,request_json,result_json) VALUES(?,?,?,?)",
                (operation_id, user_id, request_json, result_json),
            )
            if receipt.rowcount != 1:
                raise DomainError(
                    "tianti_bath_receipt_write_rejected",
                    "medicine bath receipt was not saved",
                    {"reason": "tianti_bath_receipt_write_rejected", "subject": "receipt"},
                )
            saved_receipt = uow.query_one(
                "SELECT user_id,request_json,result_json "
                "FROM tianti_medicine_bath_operations WHERE operation_id=?",
                (operation_id,),
            )
            if saved_receipt is None or (
                str(saved_receipt["user_id"]) != user_id
                or _json_document(saved_receipt["request_json"]) != _json_document(request_json)
                or _json_document(saved_receipt["result_json"]) != _json_document(result_json)
            ):
                raise DomainError(
                    "tianti_bath_receipt_projection_mismatch",
                    "medicine bath receipt projection did not match",
                    {"reason": "tianti_bath_receipt_projection_mismatch", "subject": "receipt"},
                )
            for item_id, expected_stock in stock_states.items():
                saved_stock = uow.query_one(
                    "SELECT goods_num,bind_num FROM back WHERE user_id=? AND goods_id=?",
                    (user_id, item_id),
                )
                if saved_stock is None or (
                    int(saved_stock["goods_num"] or 0),
                    int(saved_stock["bind_num"] or 0),
                ) != expected_stock:
                    raise DomainError(
                        "tianti_bath_item_projection_mismatch",
                        "medicine bath final inventory projection did not match",
                        {"reason": "tianti_bath_item_projection_mismatch", "subject": "source"},
                    )
            saved_profile = uow.query_one(
                "SELECT * FROM player_data.tianti_info WHERE user_id=?", (user_id,)
            )
            if saved_profile is None or not _profile_projection_matches(
                saved_profile, fields, data
            ):
                raise DomainError(
                    "tianti_bath_profile_projection_mismatch",
                    "medicine bath final profile projection did not match",
                    {"reason": "tianti_bath_profile_projection_mismatch", "subject": "player_profile"},
                )
            return MedicineBathPersistenceResult("applied", user_id, tuple(plan), float(effect), bath_name, data["medicine_end_time"], settlement)


class TiantiItemRewardSqlRepository:
    """Feature-owned item-to-tianti-minutes transaction."""

    def __init__(self, game_database: str | Path, player_database: str | Path, *, profile_reader: TiantiProfile | None = None, spirit_vein_multiplier: Callable[[], float] | None = None) -> None:
        self.game_database = str(game_database)
        self.player_database = str(player_database)
        self.profile = profile_reader or TiantiProfileReader(Path(player_database).parent)
        self.spirit_vein_multiplier = spirit_vein_multiplier or (lambda: 1.0)

    def apply(self, operation_id: str, user_id: str, item_id: int, quantity: int, minutes: int, *, settled_at: datetime, sect_fairyland_level: int = 0) -> ItemRewardPersistenceResult:
        operation_id, user_id = str(operation_id).strip(), str(user_id)
        item_id, quantity, minutes = int(item_id), int(quantity), int(minutes)
        if not operation_id or item_id <= 0 or quantity <= 0 or minutes <= 0:
            raise ValueError("operation_id, item_id, quantity and minutes must be positive")
        total_minutes = quantity * minutes
        fields = tuple(self.profile.default_data().keys())
        with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
            uow.attach_database(self.player_database, "player_data")
            tables = {str(row["name"]) for row in uow.query_all("SELECT name FROM sqlite_master WHERE type='table'")}
            player_tables = {str(row["name"]) for row in uow.query_all("SELECT name FROM player_data.sqlite_master WHERE type='table'")}
            player_columns = {str(row["name"]) for row in uow.query_all("PRAGMA player_data.table_info(tianti_info)")}
            if "tianti_item_reward_operations" not in tables or "tianti_info" not in player_tables or not set(fields).issubset(player_columns):
                raise RuntimeError("tianti training schema is not ready; run migrations first")
            previous = uow.query_one("SELECT user_id, item_id, quantity, minutes, detail_json FROM tianti_item_reward_operations WHERE operation_id=?", (operation_id,))
            if previous:
                if (str(previous["user_id"]), int(previous["item_id"]), int(previous["quantity"]), int(previous["minutes"])) != (user_id, item_id, quantity, total_minutes):
                    return ItemRewardPersistenceResult("state_changed", user_id, item_id, quantity, total_minutes, {}, reason="operation_conflict")
                return ItemRewardPersistenceResult("duplicate", user_id, item_id, int(previous["quantity"]), int(previous["minutes"]), json.loads(previous["detail_json"]))
            row = uow.query_one("SELECT * FROM player_data.tianti_info WHERE user_id=?", (user_id,))
            if row is None:
                return ItemRewardPersistenceResult("user_missing", user_id, item_id, quantity, total_minutes, {})
            item = uow.query_one("SELECT goods_num FROM back WHERE user_id=? AND goods_id=?", (user_id, item_id))
            if item is None or int(item["goods_num"] or 0) < quantity:
                return ItemRewardPersistenceResult("item_insufficient", user_id, item_id, quantity, total_minutes, {})
            data = self.profile.clean(row)
            for field in ("opened_qiaoxue", "opened_qiaoxue_detail", "qiaoxue_stage_opened"):
                if isinstance(data.get(field), str):
                    try:
                        data[field] = json.loads(data[field])
                    except json.JSONDecodeError:
                        data[field] = [] if field != "qiaoxue_stage_opened" else {}
            details = list(data.get("opened_qiaoxue_detail", []) or [])
            base_ratio = sum(float(item.get("effect_value", 0)) for item in details if item.get("effect_type") == "base_per_min_ratio")
            gain_pct = sum(float(item.get("effect_value", 0)) for item in details if item.get("effect_type") == "hp_gain_pct")
            level = self.profile.levels()[str(data["tianti_level"])]
            gain = decide_tianti_gain(minutes=total_minutes, base_per_min=int(level.get("hp_gain_per_min", 0)), base_ratio=base_ratio, gain_pct=gain_pct, bath_effect=1.0, sect_bonus=_sect_bonus(sect_fairyland_level), spirit_vein_multiplier=float(self.spirit_vein_multiplier()), old_hp=int(data["tianti_hp"]), hp_cap=self.profile.cap(data))
            consumed = uow.execute("UPDATE back SET goods_num=goods_num-?, bind_num=MIN(COALESCE(bind_num,0), goods_num-?) WHERE user_id=? AND goods_id=? AND goods_num>=?", (quantity, quantity, user_id, item_id, quantity))
            if consumed.rowcount != 1:
                raise DomainError("item_write_rejected", "tianti item debit was not saved")
            data["tianti_hp"] = gain.new_hp
            upsert_tianti_profile(uow, user_id, fields, data, database_alias="player_data")
            detail = {"status": "ok", "real_gain": gain.real_gain, "new_hp": gain.new_hp, "bath": None, "bath_expired": False, "sect_bonus": _sect_bonus(sect_fairyland_level), "spirit_vein_bonus": float(self.spirit_vein_multiplier()) - 1}
            uow.execute("INSERT INTO tianti_item_reward_operations(operation_id,user_id,item_id,quantity,minutes,detail_json) VALUES(?,?,?,?,?,?)", (operation_id, user_id, item_id, quantity, total_minutes, json.dumps(detail, ensure_ascii=False)))
            return ItemRewardPersistenceResult("applied", user_id, item_id, quantity, total_minutes, detail)

    def apply_item_reward(self, operation_id: str, user_id: str, item_id: int, quantity: int, minutes: int, *, settled_at: datetime, sect_fairyland_level: int = 0) -> ItemRewardPersistenceResult:
        return self.apply(operation_id, user_id, item_id, quantity, minutes, settled_at=settled_at, sect_fairyland_level=sect_fairyland_level)


class TiantiBreakthroughSqlRepository:
    """Feature-owned breakthrough persistence on player.db."""

    def __init__(self, player_database: str | Path, *, profile_reader: TiantiProfileReader | None = None) -> None:
        self.player_database = str(player_database)
        self.profile = profile_reader or TiantiProfileReader(Path(player_database).parent)

    def ensure_profile(self, user_id: str) -> None:
        user_id = str(user_id)
        fields = tuple(self.profile.default_data().keys())
        with DatabaseUnitOfWork(self.player_database, immediate=True) as uow:
            player_table = uow.query_one("SELECT 1 AS present FROM sqlite_master WHERE type='table' AND name='tianti_info'")
            columns = {str(row["name"]) for row in uow.query_all("PRAGMA table_info(tianti_info)")}
            if player_table is None or not set(fields).issubset(columns):
                raise RuntimeError("tianti training schema is not ready; run migrations first")
            row = uow.query_one("SELECT 1 AS present FROM tianti_info WHERE user_id=?", (user_id,))
            if row is None:
                upsert_tianti_profile(uow, user_id, fields, self.profile.clean({}))

    def breakthrough(self, operation_id: str, user_id: str, *, cultivation_rank: int, roll_success: bool) -> Any:
        operation_id, user_id = str(operation_id).strip(), str(user_id)
        if not operation_id:
            raise ValueError("operation_id is required")
        fields = tuple(self.profile.default_data().keys())
        with DatabaseUnitOfWork(self.player_database, immediate=True) as uow:
            operation_table = uow.query_one("SELECT 1 AS present FROM sqlite_master WHERE type='table' AND name='tianti_breakthrough_operations'")
            player_table = uow.query_one("SELECT 1 AS present FROM sqlite_master WHERE type='table' AND name='tianti_info'")
            columns = {str(row["name"]) for row in uow.query_all("PRAGMA table_info(tianti_info)")}
            if operation_table is None or player_table is None or not set(fields).issubset(columns):
                raise RuntimeError("tianti training schema is not ready; run migrations first")
            previous = uow.query_one("SELECT user_id, cultivation_rank, roll_success, old_level, new_level, hp_cost, new_hp, success FROM tianti_breakthrough_operations WHERE operation_id=?", (operation_id,))
            if previous:
                if str(previous["user_id"]) != user_id or int(previous["cultivation_rank"]) != int(cultivation_rank):
                    return BreakthroughPersistenceResult("state_changed", user_id, "", "", 0, 0, False, reason="operation_conflict")
                return BreakthroughPersistenceResult("duplicate", user_id, str(previous["old_level"]), str(previous["new_level"]), int(previous["hp_cost"]), int(previous["new_hp"]), bool(previous["success"]))
            row = uow.query_one("SELECT * FROM tianti_info WHERE user_id=?", (user_id,))
            if row is None:
                return BreakthroughPersistenceResult("user_missing", user_id, "", "", 0, 0, False)
            data = self.profile.clean(row)
            old_level = str(data["tianti_level"])
            next_level, next_config = self.profile.next_level(old_level)
            required_rank = self.profile.cultivation_rank(str(next_config["min_xx_level"])) if next_config else 0
            progress = breakthrough_progress(
                data,
                next_level=next_level,
                next_config=next_config,
                required_rank=required_rank,
                cultivation_rank=int(cultivation_rank),
            )
            decision = decide_breakthrough(
                old_level=old_level,
                next_level=next_level,
                cultivation_rank=int(cultivation_rank),
                required_rank=progress.required_rank,
                old_hp=int(data["tianti_hp"]),
                required_hp=progress.required_hp,
                roll_success=bool(roll_success),
            )
            if decision.status != "completed":
                return BreakthroughPersistenceResult(decision.status, user_id, old_level, old_level, 0, decision.new_hp, False)
            data["tianti_level"], data["tianti_hp"] = decision.new_level, decision.new_hp
            profile_write = upsert_tianti_profile(uow, user_id, fields, data)
            if profile_write != 1:
                raise DomainError(
                    "tianti_breakthrough_profile_write_rejected",
                    "tianti breakthrough profile write was rejected",
                    {"reason": "tianti_breakthrough_profile_write_rejected", "subject": "player_profile"},
                )
            saved_profile = uow.query_one(
                "SELECT * FROM tianti_info WHERE user_id=?", (user_id,)
            )
            if saved_profile is None:
                raise DomainError(
                    "tianti_breakthrough_profile_write_rejected",
                    "tianti breakthrough profile row was not saved",
                    {"reason": "tianti_breakthrough_profile_write_rejected", "subject": "player_profile"},
                )
            if not _profile_projection_matches(saved_profile, fields, data):
                raise DomainError(
                    "tianti_breakthrough_profile_projection_mismatch",
                    "tianti breakthrough profile projection did not match",
                    {"reason": "tianti_breakthrough_profile_projection_mismatch", "subject": "player_profile"},
                )

            success = decision.new_level != decision.old_level
            receipt_insert = uow.execute(
                "INSERT INTO tianti_breakthrough_operations "
                "(operation_id,user_id,cultivation_rank,roll_success,old_level,new_level,hp_cost,new_hp,success) "
                "VALUES(?,?,?,?,?,?,?,?,?)",
                (
                    operation_id,
                    user_id,
                    int(cultivation_rank),
                    int(bool(roll_success)),
                    decision.old_level,
                    decision.new_level,
                    decision.hp_cost,
                    decision.new_hp,
                    int(success),
                ),
            )
            if receipt_insert.rowcount != 1:
                raise DomainError(
                    "tianti_breakthrough_receipt_write_rejected",
                    "tianti breakthrough receipt was not saved",
                    {"reason": "tianti_breakthrough_receipt_write_rejected", "subject": "receipt"},
                )
            expected_receipt = (
                user_id,
                int(cultivation_rank),
                int(bool(roll_success)),
                decision.old_level,
                decision.new_level,
                decision.hp_cost,
                decision.new_hp,
                int(success),
            )
            saved_receipt = uow.query_one(
                "SELECT user_id,cultivation_rank,roll_success,old_level,new_level,hp_cost,new_hp,success "
                "FROM tianti_breakthrough_operations WHERE operation_id=?",
                (operation_id,),
            )
            try:
                actual_receipt = (
                    str(saved_receipt["user_id"]),
                    int(saved_receipt["cultivation_rank"]),
                    int(saved_receipt["roll_success"]),
                    str(saved_receipt["old_level"]),
                    str(saved_receipt["new_level"]),
                    int(saved_receipt["hp_cost"]),
                    int(saved_receipt["new_hp"]),
                    int(saved_receipt["success"]),
                ) if saved_receipt is not None else None
            except (TypeError, ValueError, OverflowError):
                actual_receipt = None
            if actual_receipt != expected_receipt:
                raise DomainError(
                    "tianti_breakthrough_receipt_projection_mismatch",
                    "tianti breakthrough receipt projection did not match",
                    {"reason": "tianti_breakthrough_receipt_projection_mismatch", "subject": "receipt"},
                )

            final_profile = uow.query_one(
                "SELECT * FROM tianti_info WHERE user_id=?", (user_id,)
            )
            if final_profile is None or not _profile_projection_matches(final_profile, fields, data):
                raise DomainError(
                    "tianti_breakthrough_profile_projection_mismatch",
                    "tianti breakthrough profile projection did not match",
                    {"reason": "tianti_breakthrough_profile_projection_mismatch", "subject": "player_profile"},
                )
            return BreakthroughPersistenceResult("completed", user_id, decision.old_level, decision.new_level, decision.hp_cost, decision.new_hp, decision.new_level != decision.old_level)


class TiantiQiaoxueSqlRepository:
    """Feature-owned qiaoxue persistence on player.db."""

    def __init__(self, player_database: str | Path, *, profile_reader: TiantiProfileReader | None = None) -> None:
        self.player_database = str(player_database)
        self.profile = profile_reader or TiantiProfileReader(Path(player_database).parent)

    def open(self, operation_id: str, user_id: str, roll: int) -> Any:
        operation_id, user_id, roll = str(operation_id).strip(), str(user_id), int(roll)
        if not operation_id or roll < 0:
            raise ValueError("operation_id is required and roll must be non-negative")
        fields = tuple(self.profile.default_data().keys())
        with DatabaseUnitOfWork(self.player_database, immediate=True) as uow:
            operation_table = uow.query_one("SELECT 1 AS present FROM sqlite_master WHERE type='table' AND name='tianti_qiaoxue_operations'")
            player_table = uow.query_one("SELECT 1 AS present FROM sqlite_master WHERE type='table' AND name='tianti_info'")
            columns = {str(row["name"]) for row in uow.query_all("PRAGMA table_info(tianti_info)")}
            if operation_table is None or player_table is None or not set(fields).issubset(columns):
                raise RuntimeError("tianti training schema is not ready; run migrations first")
            previous = uow.query_one("SELECT user_id, roll, qiaoxue_json, hp_cost, new_hp, opened_count, unlock_limit FROM tianti_qiaoxue_operations WHERE operation_id=?", (operation_id,))
            if previous:
                if str(previous["user_id"]) != user_id or int(previous["roll"]) != roll:
                    return QiaoxuePersistenceResult("state_changed", user_id, {}, 0, 0, 0, 0, reason="operation_conflict")
                return QiaoxuePersistenceResult("duplicate", user_id, json.loads(previous["qiaoxue_json"]), int(previous["hp_cost"]), int(previous["new_hp"]), int(previous["opened_count"]), int(previous["unlock_limit"]))
            row = uow.query_one("SELECT * FROM tianti_info WHERE user_id=?", (user_id,))
            if row is None:
                return QiaoxuePersistenceResult("user_missing", user_id, {}, 0, 0, 0, 0)
            data = self.profile.clean(row)
            opened = list(data.get("opened_qiaoxue", []) or [])
            opened_count = len(opened)
            unlock_limit = qiaoxue_unlock_limit(self.profile.levels()[str(data["tianti_level"])]["rank"])
            candidates = [item for item in self.profile.qiaoxue_pool() if item["name"] not in set(opened)]
            if opened_count >= unlock_limit or not candidates:
                return QiaoxuePersistenceResult("limit_reached", user_id, {}, 0, int(data["tianti_hp"]), opened_count, unlock_limit)
            old_hp = int(data["tianti_hp"])
            hp_cost = max(1, int(old_hp * 0.1))
            if old_hp < hp_cost:
                return QiaoxuePersistenceResult("hp_insufficient", user_id, {}, 0, old_hp, opened_count, unlock_limit)
            chosen = dict(candidates[roll % len(candidates)])
            detail = list(data.get("opened_qiaoxue_detail", []) or [])
            detail.append({"name": chosen["name"], "group": chosen["group"], "effect_type": chosen["effect_type"], "effect_value": float(chosen["effect_value"])})
            data["tianti_hp"] = old_hp - hp_cost
            data["opened_qiaoxue"] = opened + [chosen["name"]]
            data["opened_qiaoxue_detail"] = detail
            profile_write = upsert_tianti_profile(uow, user_id, fields, data)
            if profile_write != 1:
                raise DomainError(
                    "tianti_qiaoxue_profile_write_rejected",
                    "tianti qiaoxue profile write was rejected",
                    {"reason": "tianti_qiaoxue_profile_write_rejected", "subject": "player_profile"},
                )
            saved_profile = uow.query_one(
                "SELECT * FROM tianti_info WHERE user_id=?", (user_id,)
            )
            if saved_profile is None:
                raise DomainError(
                    "tianti_qiaoxue_profile_write_rejected",
                    "tianti qiaoxue profile row was not saved",
                    {"reason": "tianti_qiaoxue_profile_write_rejected", "subject": "player_profile"},
                )
            if not _profile_projection_matches(saved_profile, fields, data):
                raise DomainError(
                    "tianti_qiaoxue_profile_projection_mismatch",
                    "tianti qiaoxue profile projection did not match",
                    {"reason": "tianti_qiaoxue_profile_projection_mismatch", "subject": "player_profile"},
                )

            new_count = opened_count + 1
            receipt_insert = uow.execute(
                "INSERT INTO tianti_qiaoxue_operations "
                "(operation_id,user_id,roll,qiaoxue_json,hp_cost,new_hp,opened_count,unlock_limit) "
                "VALUES(?,?,?,?,?,?,?,?)",
                (
                    operation_id,
                    user_id,
                    roll,
                    json.dumps(chosen, ensure_ascii=False),
                    hp_cost,
                    data["tianti_hp"],
                    new_count,
                    unlock_limit,
                ),
            )
            if receipt_insert.rowcount != 1:
                raise DomainError(
                    "tianti_qiaoxue_receipt_write_rejected",
                    "tianti qiaoxue receipt was not saved",
                    {"reason": "tianti_qiaoxue_receipt_write_rejected", "subject": "receipt"},
                )
            expected_receipt = (
                user_id,
                roll,
                chosen,
                hp_cost,
                data["tianti_hp"],
                new_count,
                unlock_limit,
            )
            saved_receipt = uow.query_one(
                "SELECT user_id,roll,qiaoxue_json,hp_cost,new_hp,opened_count,unlock_limit "
                "FROM tianti_qiaoxue_operations WHERE operation_id=?",
                (operation_id,),
            )
            try:
                actual_receipt = (
                    str(saved_receipt["user_id"]),
                    int(saved_receipt["roll"]),
                    _json_document(saved_receipt["qiaoxue_json"]),
                    int(saved_receipt["hp_cost"]),
                    int(saved_receipt["new_hp"]),
                    int(saved_receipt["opened_count"]),
                    int(saved_receipt["unlock_limit"]),
                ) if saved_receipt is not None else None
            except (TypeError, ValueError, OverflowError):
                actual_receipt = None
            if actual_receipt != expected_receipt:
                raise DomainError(
                    "tianti_qiaoxue_receipt_projection_mismatch",
                    "tianti qiaoxue receipt projection did not match",
                    {"reason": "tianti_qiaoxue_receipt_projection_mismatch", "subject": "receipt"},
                )
            final_profile = uow.query_one(
                "SELECT * FROM tianti_info WHERE user_id=?", (user_id,)
            )
            if final_profile is None or not _profile_projection_matches(final_profile, fields, data):
                raise DomainError(
                    "tianti_qiaoxue_profile_projection_mismatch",
                    "tianti qiaoxue profile projection did not match",
                    {"reason": "tianti_qiaoxue_profile_projection_mismatch", "subject": "player_profile"},
                )
            return QiaoxuePersistenceResult("opened", user_id, chosen, hp_cost, int(data["tianti_hp"]), new_count, unlock_limit)

    def open_qiaoxue(self, operation_id: str, user_id: str, roll: int) -> Any:
        return self.open(operation_id, user_id, roll)


class LegacyTiantiTrainingRepository:
    """Lazy adapter for the already transactional Tianti services."""

    def __init__(self, game_database: str | Path, player_database: str | Path) -> None:
        self.game_database = str(game_database)
        self.player_database = str(player_database)

    def _service(self, operation: str):
        from ..tianti.transaction_service import (
            MedicineBathService,
            QiaoxueService,
            StoneTrainingService,
            TiantiBreakthroughService,
        )

        factories = {
            "train": lambda: StoneTrainingService(self.game_database, self.player_database),
            "apply_bath": lambda: MedicineBathService(self.game_database, self.player_database),
            "breakthrough": lambda: TiantiBreakthroughService(self.player_database),
            "open_qiaoxue": lambda: QiaoxueService(self.player_database),
        }
        try:
            return factories[operation]()
        except KeyError as exc:
            raise ValueError(f"unsupported legacy Tianti operation: {operation}") from exc

    def train(self, operation_id: str, user_id: str, requested_stone: int) -> Any:
        return self._service("train").train(operation_id, user_id, requested_stone)

    def apply_bath(
        self,
        operation_id: str,
        user_id: str,
        consume_plan: Sequence[Mapping[str, Any]],
        effect: float,
        slot_name: str,
        started_at: datetime,
        duration_minutes: int,
        *,
        sect_fairyland_level: int = 0,
    ) -> Any:
        return self._service("apply_bath").apply(
            operation_id,
            user_id,
            consume_plan,
            effect,
            slot_name,
            started_at,
            duration_minutes,
            sect_fairyland_level=sect_fairyland_level,
        )

    def breakthrough(self, operation_id: str, user_id: str, *, cultivation_rank: int, roll_success: bool) -> Any:
        return self._service("breakthrough").attempt(
            operation_id,
            user_id,
            cultivation_rank=cultivation_rank,
            roll_success=roll_success,
        )

    def open_qiaoxue(self, operation_id: str, user_id: str, roll: int) -> Any:
        return self._service("open_qiaoxue").open(operation_id, user_id, roll)


__all__ = [
    "BreakthroughPersistenceResult",
    "LegacyTiantiTrainingRepository",
    "StoneTrainingPersistenceResult",
    "StoneTrainingSqlRepository",
    "TiantiMedicineBathSqlRepository",
    "TiantiProfileSqlReader",
    "TiantiBreakthroughSqlRepository",
    "TiantiProfileReader",
    "TiantiQiaoxueSqlRepository",
    "TiantiTrainingRepository",
]
