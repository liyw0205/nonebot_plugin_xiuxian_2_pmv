from __future__ import annotations

import json
from dataclasses import asdict
from math import isfinite
from pathlib import Path
from typing import Any, Mapping, Protocol

from ...core.numeric import as_int_like, sqlite_int_compare
from ...infrastructure.database import DatabaseUnitOfWork
from .domain import DemonAttackSettlementResult

_SQLITE_INT_MIN = -(2**63)
_SQLITE_INT_MAX = 2**63 - 1


class _AttackWriteRejected(Exception):
    def __init__(self, subject: str):
        super().__init__(subject)
        self.subject = subject


class DemonAttackSettlementRepository(Protocol):
    def get_result(self, operation_id: str) -> DemonAttackSettlementResult | None: ...

    def settle(self, **kwargs: Any) -> DemonAttackSettlementResult: ...


class DemonAttackSettlementSqlRepository:
    """Owns the player-database transaction for demon attack settlement."""

    def __init__(self, player_database: str | Path, *, game_database: str | Path | None = None) -> None:
        self.player_database = str(player_database)
        self.game_database = str(game_database) if game_database is not None else None

    @staticmethod
    def _json(value: Any, default: Any) -> Any:
        if isinstance(value, (dict, list)):
            return value
        try:
            return json.loads(value or "{}")
        except (TypeError, ValueError):
            return default

    @staticmethod
    def _integer(value: Any, default: int = 0) -> int:
        try:
            return as_int_like(value, default)
        except (TypeError, ValueError):
            return default

    @staticmethod
    def _participant_key(user_id: str, realm: str, wave: int) -> str:
        return f"{realm}:{max(wave, 1)}:{user_id}"

    @staticmethod
    def _count_attacks(participants: Mapping[str, Any], user_id: str) -> int:
        return sum(
            max(DemonAttackSettlementSqlRepository._integer(record.get("attacks")), 0)
            for record in participants.values()
            if isinstance(record, Mapping) and str(record.get("user_id")) == user_id
        )

    @staticmethod
    def _claimed(claimed: Mapping[str, Any], user_id: str, record_key: str) -> bool:
        if claimed.get(user_id) or claimed.get(record_key):
            return True
        return any(
            value and str(key).endswith(f":{user_id}")
            for key, value in claimed.items()
        )

    @staticmethod
    def _sqlite_integer(value: int) -> int | str:
        value = int(value)
        return value if _SQLITE_INT_MIN <= value <= _SQLITE_INT_MAX else str(value)

    @classmethod
    def _increment_stat(
        cls, uow: DatabaseUnitOfWork, user_id: str, key: str, amount: int
    ) -> None:
        column = '"' + key.replace('"', '""') + '"'
        amount_param = cls._sqlite_integer(amount)
        changed = uow.execute(
            f"UPDATE statistics SET {column}=COALESCE({column},0)+? WHERE user_id=?",
            (amount_param, user_id),
        )
        if changed.rowcount == 0:
            changed = uow.execute(
                f"INSERT INTO statistics (user_id,{column}) SELECT ?,? "
                "WHERE NOT EXISTS (SELECT 1 FROM statistics WHERE user_id=?)",
                (user_id, amount_param, user_id),
            )
        if changed.rowcount != 1:
            raise _AttackWriteRejected("statistics")

    @staticmethod
    def _from_json(value: str) -> DemonAttackSettlementResult:
        corrupt = DemonAttackSettlementResult("receipt_corrupt", reason="receipt_corrupt", subject="receipt")
        try:
            data = json.loads(value)
            if not isinstance(data, dict):
                return corrupt
            status = data.get("status")
            if status in {"state_changed", "already_settled", "operation_conflict", "rejected", "write_rejected"}:
                return DemonAttackSettlementResult(
                    status, reason=str(data.get("reason") or "legacy_rejection"), subject=str(data.get("subject") or ""),
                )
            if status not in {"applied", "duplicate"} or data.get("reason"):
                return corrupt
            damage = as_int_like(data.get("real_damage"), -1)
            hp = as_int_like(data.get("boss_now_hp", 0), -1)
            max_hp = as_int_like(data.get("boss_all_hp", max(hp, 1)), -1)
            ratios = [float(data.get(key, default)) for key, default in (
                ("contribution_ratio", 0), ("reward_multiplier", 1), ("total_contribution", 0),
            )]
            if damage < 0 or not 0 <= hp <= max_hp or max_hp < 1 or not all(isfinite(v) for v in ratios):
                return corrupt
            return DemonAttackSettlementResult(
                "duplicate", damage, hp, max_hp, data.get("killed") in (True, "1"),
                data.get("pursuit_mode") in (True, "1"), *ratios,
            )
        except (TypeError, ValueError, OverflowError):
            return corrupt

    @staticmethod
    def _payload(
        event_key: str,
        user_id: str,
        realm: str,
        expected_event: Mapping[str, Any],
    ) -> str:
        return json.dumps(
            {
                "event_key": event_key,
                "user_id": user_id,
                "realm": realm,
                "event_id": str(expected_event.get("event_id") or ""),
            },
            ensure_ascii=True,
            sort_keys=True,
            separators=(",", ":"),
        )

    def get_result(self, operation_id: str) -> DemonAttackSettlementResult | None:
        operation_id = str(operation_id).strip()
        if not operation_id:
            return None
        with DatabaseUnitOfWork(self.player_database) as uow:
            row = uow.query_one(
                "SELECT result_json FROM demon_attack_settlement_operations WHERE operation_id=?",
                (operation_id,),
            )
            return self._from_json(row["result_json"]) if row else None

    def settle(
        self,
        operation_id: str,
        event_key: str,
        user_id: str,
        user_name: str,
        realm: str,
        total_damage: int,
        expected_event: Mapping[str, Any],
        expected_boss: Mapping[str, Any],
        expected_participants: Mapping[str, Any],
        *,
        attack_limit: int,
        real_hp_multiplier: float,
        max_damage_ratio: float,
        max_pursuit_ratio: float,
        final_vitals: Mapping[str, Any] | None = None,
    ) -> DemonAttackSettlementResult:
        operation_id = str(operation_id).strip()
        event_key, user_id, realm = str(event_key), str(user_id), str(realm)
        if not operation_id:
            raise ValueError("operation_id must not be empty")
        payload = self._payload(event_key, user_id, realm, expected_event)

        with DatabaseUnitOfWork(self.player_database, immediate=True) as uow:
            previous = uow.query_one(
                "SELECT payload,result_json FROM demon_attack_settlement_operations WHERE operation_id=?",
                (operation_id,),
            )
            if previous is not None:
                if self._json(previous["payload"], None) != json.loads(payload):
                    return DemonAttackSettlementResult("operation_conflict", reason="operation_conflict", subject="actor")
                return self._from_json(previous["result_json"])

            row = uow.query_one(
                "SELECT status,event_id,bosses,participants,claimed "
                "FROM world_event_state WHERE user_id=?",
                (event_key,),
            )
            if row is None or row["status"] != "active":
                return DemonAttackSettlementResult("state_changed", reason="demon_attack_closed", subject="event")
            if expected_event.get("status") != "active" or str(row["event_id"] or "") != str(expected_event.get("event_id") or ""):
                return DemonAttackSettlementResult("state_changed", reason="demon_attack_refreshed", subject="event")
            bosses, participants, claimed = (self._json(row[key], None) for key in ("bosses", "participants", "claimed"))
            if (not all(isinstance(obj, dict) for obj in (bosses, participants, claimed))
                    or not all(isinstance(item, dict) for item in participants.values())):
                return DemonAttackSettlementResult("state_changed", reason="demon_reward_state_invalid", subject="event")
            boss = bosses.get(realm)
            if not isinstance(boss, dict):
                return DemonAttackSettlementResult("state_changed", reason="demon_attack_refreshed", subject="boss")

            wave = max(self._integer(boss.get("wave"), 1), 1)
            record_key = self._participant_key(user_id, realm, wave)
            if self._claimed(claimed, user_id, record_key):
                return DemonAttackSettlementResult("already_settled", reason="demon_reward_already_claimed", subject="actor")
            if self._count_attacks(participants, user_id) >= int(attack_limit):
                return DemonAttackSettlementResult("already_settled", reason="demon_attack_limit", subject="actor")
            # Read current contributions in this transaction. Another player's attack
            # in an unrelated realm does not invalidate this player's battle.
            if any(sqlite_int_compare(boss.get(key, default), expected_boss.get(key, default)) != 0
                   for key, default in (("wave", 1), ("boss_hp", 0), ("boss_max_hp", 1), ("battle_max_hp", 1))):
                return DemonAttackSettlementResult("state_changed", reason="demon_attack_refreshed", subject="boss")

            vitals = None
            if final_vitals is not None:
                snapshots = {str(uid): values for uid, values in final_vitals.items()}
                vitals = snapshots.get(user_id)
                if (len(snapshots) != 1 or not isinstance(vitals, Mapping)
                        or any(as_int_like(vitals.get(field), None) is None
                               for field in ("hp", "mp", "expected_hp", "expected_mp"))):
                    return DemonAttackSettlementResult("state_changed", reason="demon_attack_status_invalid", subject="actor")
                uow.ensure_attached_database(self.game_database or self.player_database, "game_vitals")
                current = uow.query_one("SELECT hp,mp FROM game_vitals.user_xiuxian WHERE user_id=?", (user_id,))
                if current is None:
                    return DemonAttackSettlementResult("state_changed", reason="user_missing", subject="actor")
                for field, reason in (("hp", "hp_changed"), ("mp", "mp_changed")):
                    if sqlite_int_compare(current[field], vitals[f"expected_{field}"]) != 0:
                        return DemonAttackSettlementResult("state_changed", reason=reason, subject="actor")

            boss_all_hp = max(self._integer(boss.get("boss_max_hp")), 1)
            reward_multiplier = max(float(boss.get("reward_multiplier") or 1.0), 1.0)
            current_hp = max(self._integer(boss.get("boss_hp")), 0)
            pursuit_mode = current_hp <= 0
            ratio = float(max_pursuit_ratio if pursuit_mode else max_damage_ratio)
            maximum = max(int(boss_all_hp * ratio), 1)
            raw_damage = max(int(total_damage), 0) * int(real_hp_multiplier)
            real_damage = min(raw_damage, maximum) if pursuit_mode else min(raw_damage, maximum, current_hp)
            boss_now_hp = current_hp if pursuit_mode else max(current_hp - real_damage, 0)
            killed = not pursuit_mode and boss_now_hp <= 0
            contribution_ratio = min(max(real_damage / boss_all_hp, 0.0), 1.0)

            boss = dict(boss)
            boss["boss_hp"] = boss_now_hp
            battle_hp = boss.get("battle_max_hp", boss.get("battle_hp", 1))
            boss["battle_hp"] = battle_hp
            boss["气血"] = battle_hp
            boss["总血量"] = boss.get("battle_max_hp", boss.get("总血量", battle_hp))
            if pursuit_mode:
                boss["last_result"] = f"{user_name or user_id}追击了{realm}魔修。"
            elif killed:
                boss["battle_hp"] = 0
                boss["气血"] = 0
                boss["last_result"] = f"{user_name or user_id}击退了{realm}魔修。"
            bosses = dict(bosses)
            bosses[realm] = boss

            participants = dict(participants)
            record = dict(participants.get(record_key) or {})
            record.update({"user_id": user_id, "realm": realm, "wave": wave, "name": user_name or user_id})
            record["damage"] = self._integer(record.get("damage")) + real_damage
            record["attacks"] = self._integer(record.get("attacks")) + 1
            record["reward_base_hp"] = max(self._integer(record.get("reward_base_hp")), boss_all_hp, 1)
            record["reward_total_damage"] = record["reward_base_hp"]
            settlement_contribution = contribution_ratio * reward_multiplier
            record["reward_multiplier"] = max(float(record.get("reward_multiplier") or 1.0), reward_multiplier)
            record["base_contribution"] = min(
                float(record.get("base_contribution") or 0.0) + contribution_ratio,
                1.0,
            )
            record["reward_contribution"] = min(
                float(record.get("reward_contribution") or 0.0) + settlement_contribution,
                1.0,
            )
            mode = "pursuit" if pursuit_mode else "normal"
            record[f"{mode}_damage"] = self._integer(record.get(f"{mode}_damage")) + real_damage
            record[f"{mode}_contribution"] = min(
                float(record.get(f"{mode}_contribution") or 0.0) + settlement_contribution,
                1.0,
            )
            record[f"{mode}_attacks"] = self._integer(record.get(f"{mode}_attacks")) + 1
            if killed:
                record["last_hit"] = 1
            participants[record_key] = record

            if pursuit_mode or killed:
                for item in participants.values():
                    if (
                        item.get("realm") == realm
                        and max(self._integer(item.get("wave"), 1), 1) == wave
                        and self._integer(item.get("damage")) > 0
                    ):
                        item["reward_ready"] = 1
                        item["reward_wave"] = wave
                        item["reward_base_hp"] = max(self._integer(item.get("reward_base_hp")), boss_all_hp)
                        item["reward_total_damage"] = item["reward_base_hp"]

            total_contribution = min(
                sum(
                    max(float(item.get("reward_contribution") or 0.0), 0.0)
                    for item in participants.values()
                    if str(item.get("user_id")) == user_id and self._integer(item.get("damage")) > 0
                ),
                1.0,
            )
            result = DemonAttackSettlementResult(
                "applied", real_damage, boss_now_hp, boss_all_hp, killed, pursuit_mode,
                contribution_ratio, reward_multiplier, total_contribution,
            )
            # RAISE(IGNORE) silently skips a write. Any missing row must unwind
            # every change, including those in the attached game database.
            try:
                with uow.savepoint("demon_attack"):
                    updated = uow.execute(
                        "UPDATE world_event_state SET bosses=?,participants=? WHERE user_id=?",
                        (json.dumps(bosses, ensure_ascii=False), json.dumps(participants, ensure_ascii=False), event_key),
                    )
                    if updated.rowcount != 1:
                        raise _AttackWriteRejected("event")
                    self._increment_stat(uow, user_id, "魔修入侵参与", 1)
                    if real_damage > 0:
                        self._increment_stat(uow, user_id, "魔修入侵伤害", real_damage)
                    if killed:
                        self._increment_stat(uow, user_id, "魔修入侵击退", 1)
                    if vitals is not None:
                        hp, mp = (self._sqlite_integer(max(1, as_int_like(vitals[key]))) for key in ("hp", "mp"))
                        updated = uow.execute(
                            "UPDATE game_vitals.user_xiuxian SET hp=?,mp=? WHERE user_id=?",
                            (hp, mp, user_id),
                        )
                        if updated.rowcount != 1:
                            raise _AttackWriteRejected("actor")
                    recorded = uow.execute(
                        "INSERT INTO demon_attack_settlement_operations "
                        "(operation_id,payload,result_json,created_at) VALUES (?,?,?,CURRENT_TIMESTAMP)",
                        (operation_id, payload, json.dumps(asdict(result), ensure_ascii=False)),
                    )
                    if recorded.rowcount != 1:
                        raise _AttackWriteRejected("receipt")
            except _AttackWriteRejected as exc:
                return DemonAttackSettlementResult(
                    "write_rejected", reason="demon_attack_write_rejected", subject=exc.subject,
                )
            return result


__all__ = ["DemonAttackSettlementRepository", "DemonAttackSettlementSqlRepository"]
