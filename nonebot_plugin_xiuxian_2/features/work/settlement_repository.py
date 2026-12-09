from __future__ import annotations

from ...core.numeric import as_int_like, bind_sqlite_param
from contextlib import nullcontext
import json
from datetime import datetime
from pathlib import Path
from typing import Any, Mapping

from ...infrastructure.clock import SystemClock
from ...infrastructure.database import DatabaseUnitOfWork, OutboxStore


def _cd_time_matches(actual: Any, expected: Any) -> bool:
    """Treat blank legacy timestamps as non-blocking while matching real values."""
    blank = {"", "0", "none", "null", "nil", "undefined"}
    if actual is None or expected is None:
        return True
    if isinstance(actual, datetime) or isinstance(expected, datetime):
        return actual == expected
    actual_text, expected_text = str(actual).strip(), str(expected).strip()
    if not actual_text or not expected_text:
        return True
    if actual_text.lower() in blank or expected_text.lower() in blank:
        return True
    return actual_text == expected_text


def _payload_matches(stored: Any, expected: str) -> bool:
    try:
        return json.loads(str(stored)) == json.loads(expected)
    except (TypeError, ValueError):
        return False


def _result_from_receipt(raw: Any) -> dict[str, Any]:
    """Decode old receipts without making replay depend on result_json."""
    if not raw:
        return {}
    try:
        value = json.loads(str(raw))
    except (TypeError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


class WorkSettlementResult:
    def __init__(
        self,
        status: str,
        exp: int = 0,
        item_awarded: bool = False,
        result: dict | None = None,
        *,
        success_kind: str = "",
        item_msg: str = "",
        scheduled_time: str = "",
        reason: str = "",
        subject: str = "",
    ) -> None:
        self.status = status
        self.exp = exp
        self.item_awarded = item_awarded
        self.result = result or {}
        self.success_kind = success_kind or str(self.result.get("success_kind") or "")
        self.item_msg = item_msg or str(self.result.get("item_msg") or "")
        self.scheduled_time = scheduled_time or str(self.result.get("scheduled_time") or "")
        self.reason = reason or str(self.result.get("reason") or "")
        self.subject = subject or str(self.result.get("subject") or "")

    @property
    def succeeded(self) -> bool:
        return self.status in {"applied", "duplicate"}


class _WorkSettlementWriteRejected(Exception):
    def __init__(self, result: WorkSettlementResult) -> None:
        self.result = result


class WorkSettlementSqlRepository:
    def __init__(self, database: str | Path, *, clock=None, history_capture=None) -> None:
        self.database = str(database)
        self.clock = clock or SystemClock()
        self.history_capture = history_capture
        self.outbox = OutboxStore(clock=self.clock)

    def get_result(self, operation_id: str, user_id: str) -> WorkSettlementResult | None:
        if not Path(self.database).is_file():
            return None
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            if not self._schema_ready(uow):
                return None
            previous = uow.query_one("SELECT payload,exp,item_awarded,result_json FROM work_settlement_operations WHERE operation_id=?", (operation_id,))
            if previous is None:
                return None
            if not _payload_matches(previous["payload"], json.dumps([str(user_id)], ensure_ascii=False, separators=(",", ":"))):
                return WorkSettlementResult("operation_conflict")
            return WorkSettlementResult("duplicate", as_int_like(previous["exp"]), bool(previous["item_awarded"]),
                                        _result_from_receipt(previous["result_json"]))

    @staticmethod
    def _write_rejected(stage: str, subject: str) -> WorkSettlementResult:
        reason = f"work_settlement_{stage}_write_rejected"
        return WorkSettlementResult("state_changed", reason=reason, subject=str(subject))

    @staticmethod
    def _reward_projection(
        row: Mapping[str, Any] | None,
        *,
        before: Mapping[str, Any] | None,
        before_goods: int,
        quantity: int,
        item_name: str,
        item_type: str,
        existing: bool,
    ) -> bool:
        if row is None or int(row.get("goods_num") or 0) != before_goods + quantity:
            return False
        expected_name = str(before.get("goods_name") or "") if existing and before else item_name
        expected_type = str(before.get("goods_type") or "") if existing and before else item_type
        return expected_name == str(row.get("goods_name") or "") and expected_type == str(row.get("goods_type") or "")

    @staticmethod
    def _schema_ready(uow: DatabaseUnitOfWork) -> bool:
        required_tables = {
            "work_active_snapshots",
            "work_offer_snapshots",
            "work_settlement_operations",
        }
        tables = {
            str(row["name"])
            for row in uow.query_all(
                "SELECT name FROM sqlite_master WHERE type='table' "
                "AND name IN ('work_active_snapshots','work_offer_snapshots',"
                "'work_settlement_operations')"
            )
        }
        if tables != required_tables:
            return False
        columns = {
            str(row["name"])
            for row in uow.query_all("PRAGMA table_info(work_settlement_operations)")
        }
        return {"operation_id", "payload", "exp", "item_awarded", "result_json"}.issubset(columns)

    def settle(
        self,
        operation_id: str,
        user_id: str,
        expected_work: Mapping[str, object],
        exp_gain: int,
        item: Mapping[str, object] | None,
        max_exp: int,
        max_goods_num: int = 0,
        *,
        uow=None,
        **kwargs,
    ) -> WorkSettlementResult:
        operation_id, user_id = str(operation_id).strip(), str(user_id)
        expected = dict(expected_work or {})
        exp_gain, max_exp, max_goods_num = int(exp_gain), int(max_exp), int(max_goods_num)
        success_kind = str(kwargs.get("success_kind") or "")
        item_msg = str(kwargs.get("item_msg") or "")
        reward = None
        if item:
            item_id = item.get("id", item.get("goods_id"))
            item_name = item.get("name", item.get("goods_name"))
            item_type = item.get("type", item.get("goods_type"))
            if item_id is None or item_name is None or item_type is None:
                raise ValueError("reward id, name and type are required")
            reward = (int(item_id), str(item_name), str(item_type), max(1, int(item.get("quantity", 1))))
        if not operation_id or exp_gain < 0 or max_exp < 0 or max_goods_num < 0 or not expected.get("scheduled_time"):
            raise ValueError("valid operation, work state and rewards are required")
        # Historical receipts use user identity only.  Keep that identity so
        # replays remain compatible when a caller re-supplies a frozen result.
        payload = json.dumps([user_id], ensure_ascii=False, separators=(",", ":"))
        if not Path(self.database).is_file():
            return WorkSettlementResult("schema_missing")
        with (nullcontext(uow) if uow is not None else DatabaseUnitOfWork(self.database, immediate=True)) as uow:
            if not self._schema_ready(uow):
                return WorkSettlementResult("schema_missing")
            previous = uow.query_one("SELECT payload,exp,item_awarded,result_json FROM work_settlement_operations WHERE operation_id=?", (operation_id,))
            if previous is not None:
                if not _payload_matches(previous["payload"], payload):
                    return WorkSettlementResult("state_changed")
                result = _result_from_receipt(previous["result_json"])
                return WorkSettlementResult(
                    "duplicate",
                    as_int_like(previous["exp"]),
                    bool(previous["item_awarded"]),
                    result,
                )
            work = uow.query_one("SELECT type,create_time,scheduled_time FROM user_cd WHERE user_id=?", (user_id,))
            if work is None or int(work["type"] or 0) != 2:
                return WorkSettlementResult("state_changed")
            if str(work["scheduled_time"] or "") != str(expected.get("scheduled_time") or ""):
                return WorkSettlementResult("state_changed")
            if not _cd_time_matches(work["create_time"], expected.get("create_time")):
                return WorkSettlementResult("state_changed")
            user = uow.query_one("SELECT COALESCE(exp,0) AS exp FROM user_xiuxian WHERE user_id=?", (user_id,))
            if user is None:
                return WorkSettlementResult("user_missing")
            current_exp = as_int_like(user["exp"])
            applied_exp = max(0, min(exp_gain, max_exp - current_exp))
            expected_exp = current_exp + applied_exp
            item_awarded = False
            result = {
                "success_kind": success_kind,
                "item_msg": item_msg,
                "scheduled_time": str(expected.get("scheduled_time") or ""),
                # 记录请求值，回执可解释「为何实际入账低于悬赏基础报酬」。
                "exp_requested": int(exp_gain),
            }
            if reward is not None:
                item_id, item_name, item_type, quantity = reward
                existing = uow.query_one("SELECT goods_num FROM back WHERE user_id=? AND goods_id=?", (user_id, item_id))
                current_goods = int(existing["goods_num"] or 0) if existing else 0
                if max_goods_num > 0 and current_goods + quantity > max_goods_num:
                    return WorkSettlementResult("inventory_full")
                item_awarded = True
            reward_before = None
            if reward is not None:
                reward_id = reward[0]
                reward_before = uow.query_one(
                    "SELECT goods_num,goods_name,goods_type FROM back WHERE user_id=? AND goods_id=?",
                    (user_id, reward_id),
                )
            active_before = uow.query_one(
                "SELECT snapshot,updated_at FROM work_active_snapshots WHERE user_id=?", (user_id,)
            )
            offer_before = uow.query_one(
                "SELECT snapshot,updated_at FROM work_offer_snapshots WHERE user_id=?", (user_id,)
            )

            try:
                with uow.savepoint("work_settlement"):
                    source_event = None
                    if self.history_capture is not None:
                        from ..daily.source_events import append_source_event, build_game_source_event

                        source_event = build_game_source_event(
                            uow, self.history_capture, source_key="work", operation_id=operation_id,
                            user_id=user_id, occurred_at=self.clock.now(),
                            meta={"action": "work_complete", "detail": {"scheduled_time": result["scheduled_time"]}},
                        )
                        result.update(effects_event_id=source_event["event_id"],
                                      occurred_at=source_event["payload"]["occurred_at"])
                    if reward is not None:
                        item_id, item_name, item_type, quantity = reward
                        if reward_before is None:
                            written = uow.execute(
                                "INSERT INTO back(user_id,goods_id,goods_name,goods_type,goods_num,bind_num) "
                                "VALUES(?,?,?,?,?,0)",
                                (user_id, item_id, item_name, item_type, quantity),
                            )
                        else:
                            written = uow.execute(
                                "UPDATE back SET goods_num=COALESCE(goods_num,0)+? "
                                "WHERE user_id=? AND goods_id=?",
                                (quantity, user_id, item_id),
                            )
                        saved_reward = uow.query_one(
                            "SELECT goods_num,goods_name,goods_type FROM back WHERE user_id=? AND goods_id=?",
                            (user_id, item_id),
                        )
                        before_goods = int(reward_before["goods_num"] or 0) if reward_before else 0
                        if (
                            written.rowcount != 1
                            or not self._reward_projection(
                                saved_reward,
                                before=reward_before,
                                before_goods=before_goods,
                                quantity=quantity,
                                item_name=item_name,
                                item_type=item_type,
                                existing=reward_before is not None,
                            )
                        ):
                            raise _WorkSettlementWriteRejected(self._write_rejected("reward", str(item_id)))

                    changed_exp = uow.execute(
                        "UPDATE user_xiuxian SET exp=xiuxian_int_store(xiuxian_int_add(COALESCE(exp,0),?,'exp','actor')) "
                        "WHERE user_id=?",
                        (bind_sqlite_param(applied_exp, exact=True), user_id),
                    )
                    saved_user = uow.query_one("SELECT COALESCE(exp,0) AS exp FROM user_xiuxian WHERE user_id=?", (user_id,))
                    if changed_exp.rowcount != 1 or saved_user is None or as_int_like(saved_user["exp"]) != expected_exp:
                        raise _WorkSettlementWriteRejected(self._write_rejected("exp", user_id))

                    changed_cd = uow.execute(
                        "UPDATE user_cd SET type=0,create_time=0,scheduled_time=NULL WHERE user_id=?",
                        (user_id,),
                    )
                    saved_cd = uow.query_one(
                        "SELECT type,create_time,scheduled_time FROM user_cd WHERE user_id=?", (user_id,)
                    )
                    if (
                        changed_cd.rowcount != 1
                        or saved_cd is None
                        or as_int_like(saved_cd["type"]) != 0
                        or as_int_like(saved_cd["create_time"]) != 0
                        or saved_cd["scheduled_time"] is not None
                    ):
                        raise _WorkSettlementWriteRejected(self._write_rejected("cooldown", user_id))

                    for table, before, stage in (
                        ("work_active_snapshots", active_before, "active_snapshot"),
                        ("work_offer_snapshots", offer_before, "offer_snapshot"),
                    ):
                        if before is None:
                            continue
                        deleted = uow.execute(f"DELETE FROM {table} WHERE user_id=?", (user_id,))
                        remaining = uow.query_one(f"SELECT user_id FROM {table} WHERE user_id=?", (user_id,))
                        if deleted.rowcount != 1 or remaining is not None:
                            raise _WorkSettlementWriteRejected(self._write_rejected(stage, user_id))

                    result["exp"] = applied_exp
                    result_json = json.dumps(result, ensure_ascii=False)
                    receipt = uow.execute(
                        "INSERT INTO work_settlement_operations "
                        "(operation_id,payload,exp,item_awarded,result_json) VALUES(?,?,xiuxian_int_store(?),?,?)",
                        (operation_id, payload, bind_sqlite_param(applied_exp, exact=True), int(item_awarded), result_json),
                    )
                    saved_receipt = uow.query_one(
                        "SELECT payload,exp,item_awarded,result_json FROM work_settlement_operations WHERE operation_id=?",
                        (operation_id,),
                    )
                    if (
                        receipt.rowcount != 1
                        or saved_receipt is None
                        or not _payload_matches(saved_receipt["payload"], payload)
                        or as_int_like(saved_receipt["exp"]) != applied_exp
                        or bool(saved_receipt["item_awarded"]) != item_awarded
                        or _result_from_receipt(saved_receipt["result_json"]) != result
                    ):
                        raise _WorkSettlementWriteRejected(self._write_rejected("receipt", operation_id))

                    if source_event is not None:
                        append_source_event(uow, self.outbox, **source_event)

                    # Receipt triggers may rewrite any earlier projection; verify the whole settlement after the final write.
                    saved_user = uow.query_one("SELECT COALESCE(exp,0) AS exp FROM user_xiuxian WHERE user_id=?", (user_id,))
                    if saved_user is None or as_int_like(saved_user["exp"]) != expected_exp:
                        raise _WorkSettlementWriteRejected(self._write_rejected("exp", user_id))
                    saved_cd = uow.query_one(
                        "SELECT type,create_time,scheduled_time FROM user_cd WHERE user_id=?", (user_id,)
                    )
                    if (
                        saved_cd is None
                        or as_int_like(saved_cd["type"]) != 0
                        or as_int_like(saved_cd["create_time"]) != 0
                        or saved_cd["scheduled_time"] is not None
                    ):
                        raise _WorkSettlementWriteRejected(self._write_rejected("cooldown", user_id))
                    if reward is not None:
                        item_id, item_name, item_type, quantity = reward
                        saved_reward = uow.query_one(
                            "SELECT goods_num,goods_name,goods_type FROM back WHERE user_id=? AND goods_id=?",
                            (user_id, item_id),
                        )
                        before_goods = int(reward_before["goods_num"] or 0) if reward_before else 0
                        if not self._reward_projection(
                            saved_reward,
                            before=reward_before,
                            before_goods=before_goods,
                            quantity=quantity,
                            item_name=item_name,
                            item_type=item_type,
                            existing=reward_before is not None,
                        ):
                            raise _WorkSettlementWriteRejected(self._write_rejected("reward", str(item_id)))
                    for table, before, stage in (
                        ("work_active_snapshots", active_before, "active_snapshot"),
                        ("work_offer_snapshots", offer_before, "offer_snapshot"),
                    ):
                        if before is not None and uow.query_one(f"SELECT user_id FROM {table} WHERE user_id=?", (user_id,)) is not None:
                            raise _WorkSettlementWriteRejected(self._write_rejected(stage, user_id))
                    saved_receipt = uow.query_one(
                        "SELECT payload,exp,item_awarded,result_json FROM work_settlement_operations WHERE operation_id=?",
                        (operation_id,),
                    )
                    if (
                        saved_receipt is None
                        or not _payload_matches(saved_receipt["payload"], payload)
                        or as_int_like(saved_receipt["exp"]) != applied_exp
                        or bool(saved_receipt["item_awarded"]) != item_awarded
                        or _result_from_receipt(saved_receipt["result_json"]) != result
                    ):
                        raise _WorkSettlementWriteRejected(self._write_rejected("receipt", operation_id))
            except _WorkSettlementWriteRejected as rejected:
                return rejected.result
            return WorkSettlementResult(
                "applied",
                applied_exp,
                item_awarded,
                result,
                success_kind=success_kind,
                item_msg=item_msg,
                scheduled_time=str(expected.get("scheduled_time") or ""),
            )


__all__ = ["WorkSettlementSqlRepository", "WorkSettlementResult"]
