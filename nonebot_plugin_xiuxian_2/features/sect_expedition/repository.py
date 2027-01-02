"""宗门远征仓储：game_db 事务、乐观锁与 operation_id 幂等回执。"""

from __future__ import annotations

import json
from pathlib import Path

from ...infrastructure.database import DatabaseUnitOfWork
from ..daily.domain import encode
from .domain import ACTIVE_STAGES, reject


def payload_digest(payload: dict) -> str:
    from hashlib import sha256

    return sha256(encode(payload).encode("utf-8")).hexdigest()


class ExpeditionRepository:
    def __init__(self, database):
        self.database = Path(database)

    def transaction(self, *, read_only: bool = False, timeout: float = 5.0):
        return DatabaseUnitOfWork(
            self.database, immediate=not read_only, read_only=read_only, timeout=timeout
        )

    @staticmethod
    def checked(uow, sql: str, params: tuple, count: int = 1, reason: str = "phase_invalid") -> None:
        if uow.execute(sql, params).rowcount != count:
            reject(reason, "row")

    @staticmethod
    def profile_safe(uow, user_id: str):
        row = uow.query_one("SELECT * FROM user_xiuxian WHERE user_id=?", (str(user_id),))
        if row is not None:
            row.setdefault("sect_position", 0)
            row.setdefault("user_name", str(user_id))
        return row

    @staticmethod
    def sect_exists(uow, sect_id: int) -> bool:
        table = uow.query_one("SELECT name FROM sqlite_master WHERE type='table' AND name='sects'")
        if table is None:
            return True
        return uow.query_one("SELECT 1 FROM sects WHERE sect_id=?", (int(sect_id),)) is not None

    @staticmethod
    def sect_name(uow, sect_id: int) -> str:
        table = uow.query_one("SELECT name FROM sqlite_master WHERE type='table' AND name='sects'")
        if table is None:
            return ""
        row = uow.query_one("SELECT sect_name FROM sects WHERE sect_id=?", (int(sect_id),))
        return str(row["sect_name"]) if row and row.get("sect_name") else ""

    @staticmethod
    def trial(uow, trial_id: str):
        return uow.query_one("SELECT * FROM sect_expeditions WHERE trial_id=?", (str(trial_id),))

    @staticmethod
    def active_sect_trial(uow, sect_id: int):
        row = uow.query_one(
            "SELECT * FROM sect_expeditions WHERE sect_id=? AND stage IN ('preparing','running') "
            "ORDER BY created_at DESC LIMIT 1",
            (int(sect_id),),
        )
        return row

    @staticmethod
    def active_member_trials(uow, user_id: str):
        return uow.query_all(
            "SELECT t.trial_id, t.stage, t.created_at FROM sect_expeditions t "
            "JOIN sect_expedition_members m USING(trial_id) "
            "WHERE m.user_id=? AND m.withdrawn=0 AND t.stage IN ('preparing','running') "
            "ORDER BY t.created_at DESC",
            (str(user_id),),
        )

    @staticmethod
    def members(uow, trial_id: str) -> list[dict]:
        rows = uow.query_all(
            "SELECT * FROM sect_expedition_members WHERE trial_id=? ORDER BY joined_at, user_id",
            (str(trial_id),),
        )
        for row in rows:
            try:
                row["reward"] = json.loads(row.get("reward_json") or "{}")
            except ValueError:
                row["reward"] = {}
        return rows

    @staticmethod
    def member(uow, trial_id: str, user_id: str):
        return uow.query_one(
            "SELECT * FROM sect_expedition_members WHERE trial_id=? AND user_id=?",
            (str(trial_id), str(user_id)),
        )

    def save_trial(self, uow, row: dict, expected_version: int) -> None:
        cursor = uow.execute(
            "UPDATE sect_expeditions SET stage=?, chapter=?, version=version+1, plan_json=?, "
            "result_json=?, scene=?, updated_at=? WHERE trial_id=? AND version=?",
            (row["stage"], row["chapter"], row["plan_json"], row["result_json"], row["scene"],
             row["updated_at"], row["trial_id"], int(expected_version)),
        )
        if cursor.rowcount != 1:
            reject("advancing", row["trial_id"])
        row["version"] = int(expected_version) + 1

    @staticmethod
    def replay(uow, operation_id: str, digest: str):
        row = uow.query_one(
            "SELECT payload_hash, result_json FROM sect_expedition_operations WHERE operation_id=?",
            (str(operation_id),),
        )
        if row is None:
            return None
        if row["payload_hash"] != digest:
            reject("operation_conflict", operation_id)
        saved = json.loads(row["result_json"])
        saved["replayed"] = True
        if isinstance(saved.get("data"), dict):
            saved["data"] = dict(saved["data"], replayed=True)
        return saved

    @staticmethod
    def receipt(uow, operation_id: str, digest: str, saved: dict, now: float) -> None:
        uow.execute(
            "INSERT INTO sect_expedition_operations(operation_id, payload_hash, result_json, created_at) VALUES(?,?,?,?)",
            (str(operation_id), digest, encode(saved), float(now)),
        )

    @staticmethod
    def stone_change(uow, user_id: str, delta_stone: int) -> int:
        if delta_stone < 0:
            cost = -int(delta_stone)
            cursor = uow.execute(
                "UPDATE user_xiuxian SET stone=xiuxian_int_store(xiuxian_int_sub(COALESCE(stone,0),?,'stone',?)) "
                "WHERE user_id=? AND xiuxian_int_cmp(COALESCE(stone,0),?,1,'stone',?)>=0",
                (cost, user_id, user_id, cost, user_id),
            )
            if cursor.rowcount != 1:
                if uow.query_one("SELECT 1 FROM user_xiuxian WHERE user_id=?", (user_id,)) is None:
                    reject("profile_missing", user_id)
                reject("stone_insufficient", user_id)
        elif delta_stone > 0:
            amount = int(delta_stone)
            cursor = uow.execute(
                "UPDATE user_xiuxian SET stone=xiuxian_int_store(xiuxian_int_add(COALESCE(stone,0),?,'stone',?)) WHERE user_id=?",
                (amount, user_id, user_id),
            )
            if cursor.rowcount != 1:
                reject("stone_write_rejected", user_id)
        row = uow.query_one("SELECT stone FROM user_xiuxian WHERE user_id=?", (user_id,))
        return int(row["stone"]) if row and row.get("stone") is not None else 0

    @staticmethod
    def exp_change(uow, user_id: str, delta_exp: int) -> None:
        if int(delta_exp) <= 0:
            return
        cursor = uow.execute(
            "UPDATE user_xiuxian SET exp=xiuxian_int_store(xiuxian_int_add(COALESCE(exp,0),?,'exp',?)) WHERE user_id=?",
            (int(delta_exp), user_id, user_id),
        )
        if cursor.rowcount != 1:
            reject("stone_write_rejected", user_id)

    @staticmethod
    def contribution_change(uow, user_id: str, delta: int) -> int:
        """Grant personal sect contribution in the same chapter settlement transaction.

        Returns the amount actually credited, so a minimal schema without the
        column never reports contribution the player did not receive.
        """
        amount = int(delta)
        if amount <= 0:
            return 0
        columns = {str(row["name"]) for row in uow.query_all('PRAGMA table_info("user_xiuxian")')}
        if "sect_contribution" not in columns:
            # Older/minimal schemas still settle the established stone/exp payout;
            # managed installations always have this column (sql_user_xiuxian).
            return 0
        cursor = uow.execute(
            "UPDATE user_xiuxian SET sect_contribution=xiuxian_int_store("
            "xiuxian_int_add(COALESCE(sect_contribution,0),?,'sect_contribution',?)) WHERE user_id=?",
            (amount, user_id, user_id),
        )
        if cursor.rowcount != 1:
            reject("stone_write_rejected", user_id)
        row = uow.query_one("SELECT sect_contribution FROM user_xiuxian WHERE user_id=?", (user_id,))
        if row is None:
            reject("stone_write_rejected", user_id)
        return amount

    def save_member_reward(self, uow, trial_id: str, member_row: dict, now: float) -> None:
        uow.execute(
            "UPDATE sect_expedition_members SET reward_json=? WHERE trial_id=? AND user_id=?",
            (encode(member_row["reward"]), trial_id, member_row["user_id"]),
        )
        member_row["reward_json"] = encode(member_row["reward"])

    @staticmethod
    def append_report(uow, trial_id: str, chapter: int, kind: str, lines: list[str],
                      result_payload: dict, now: float) -> None:
        existing = uow.query_one(
            "SELECT COALESCE(MAX(row_index), -1) + 1 AS next_index FROM sect_expedition_reports WHERE trial_id=? AND chapter=?",
            (trial_id, int(chapter)),
        )
        start = int(existing["next_index"]) if existing else 0
        for offset, line in enumerate(lines or [""]):
            uow.execute(
                "INSERT INTO sect_expedition_reports(trial_id, chapter, row_index, kind, content, result_json, created_at) "
                "VALUES(?,?,?,?,?,?,?)",
                (trial_id, int(chapter), start + offset, kind, str(line)[:600], encode(result_payload), float(now)),
            )

    @staticmethod
    def current_for_user(uow, user_id: str, trial_id: str | None = None) -> str | None:
        if trial_id:
            return str(trial_id)
        rows = uow.query_all(
            "SELECT t.trial_id, t.stage FROM sect_expeditions t "
            "JOIN sect_expedition_members m USING(trial_id) "
            "WHERE m.user_id=? ORDER BY (t.stage IN ('preparing','running')) DESC, t.created_at DESC LIMIT 1",
            (str(user_id),),
        )
        return str(rows[0]["trial_id"]) if rows else None

    @staticmethod
    def active_stage_clause() -> tuple[str, tuple]:
        return "stage IN ('preparing','running')", tuple(ACTIVE_STAGES)


__all__ = ["ExpeditionRepository", "payload_digest"]
