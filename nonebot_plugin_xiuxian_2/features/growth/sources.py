from __future__ import annotations

import json
from datetime import datetime

from ...core.errors import DomainError
from ...infrastructure.database import OutboxStore
from .domain import GrowthEvent, reject


def source_event(record):
    payload = json.loads(record["payload_json"])
    kind = record["event_type"]
    if not isinstance(payload, dict) or kind not in ("sign_in.effects", "buff.closing.effects", "game_event.projection", "growth.projection"):
        reject("growth_source_invalid", "payload")
    operation = payload.get("operation_id")
    if not isinstance(operation, str) or not operation.strip():
        reject("growth_source_invalid", "operation")
    if kind in ("sign_in.effects", "buff.closing.effects"):
        expected = f"{operation}:sign_in.claim" if kind == "sign_in.effects" else f"buff.closing.effects:{operation}"
        aggregate = "sign_in" if kind == "sign_in.effects" else "player"
        if record["event_id"] != expected or record["aggregate_type"] != aggregate:
            reject("growth_source_invalid", "receipt")
        fields = ("stone",) if kind == "sign_in.effects" else ("exp_gain", "stone_cost")
        if any(type(payload.get(field)) is not int or payload[field] < 0 for field in fields):
            reject("growth_source_invalid", "receipt")
    if kind in ("sign_in.effects", "game_event.projection"):
        from ..daily.source_events import validate_source_event

        validate_source_event({**record, "payload": payload})
    source = "sign_in" if kind == "sign_in.effects" else "out_closing_minute" if kind == "buff.closing.effects" else payload["event_key"]
    moment = datetime.fromisoformat(payload["occurred_at"])
    if moment.tzinfo is None:
        reject("growth_source_invalid", "occurred_at")
    user = str(payload["user_id"])
    if user != str(record["aggregate_id"]):
        reject("growth_source_invalid", "actor")
    amount = 1 if kind == "sign_in.effects" else payload["exp_time"] if kind == "buff.closing.effects" else payload.get("amount", 1)
    closing = kind == "buff.closing.effects" or payload.get("closing_success", False)
    return GrowthEvent(source, operation, record["event_id"], user,
                       moment.isoformat(), amount, closing, record.get("sequence"))


def append_source(unit, *, operation_id, user_id, event_key, amount, occurred_at, closing_success=False):
    if unit.query_one("SELECT 1 FROM sqlite_master WHERE type='table' AND name='growth_source_events'") is None:
        return
    moment = occurred_at if isinstance(occurred_at, datetime) else datetime.fromisoformat(str(occurred_at))
    if moment.tzinfo is None:
        moment = moment.astimezone()
    event_id = f"growth-source:{event_key}:{user_id}:{operation_id}"
    GrowthEvent(event_key, str(operation_id), event_id, str(user_id), moment.isoformat(), amount, closing_success)
    payload = dict(operation_id=str(operation_id), user_id=str(user_id), event_key=event_key,
                   amount=amount, occurred_at=moment.isoformat(), closing_success=closing_success)
    outbox = OutboxStore()
    outbox.append(unit, event_id=event_id, aggregate_type="player", aggregate_id=str(user_id),
                  event_type="growth.projection", payload=payload)
    row = outbox.get(unit, event_id)
    queued = unit.query_one("SELECT user_id FROM growth_source_events WHERE event_id=?", (event_id,))
    if row is None or json.loads(row["payload_json"]) != payload or queued is None or queued["user_id"] != str(user_id):
        reject("growth_source_write_rejected", "source")


def append_backend_source(connection, *, operation_id, user_id, event_key, amount, occurred_at, closing_success=False):
    if connection.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='growth_source_events'").fetchone() is None:
        return
    moment = occurred_at if isinstance(occurred_at, datetime) else datetime.fromisoformat(str(occurred_at))
    if moment.tzinfo is None:
        moment = moment.astimezone()
    event_id = f"growth-source:{event_key}:{user_id}:{operation_id}"
    GrowthEvent(event_key, str(operation_id), event_id, str(user_id), moment.isoformat(), amount, closing_success)
    payload = json.dumps(dict(operation_id=str(operation_id), user_id=str(user_id), event_key=event_key,
                              amount=amount, occurred_at=moment.isoformat(), closing_success=closing_success), sort_keys=True)
    inserted = connection.execute("INSERT INTO domain_outbox(event_id,aggregate_type,aggregate_id,event_type,payload_json,created_at,updated_at) "
                                  "VALUES(%s,'player',%s,'growth.projection',%s,%s,%s)", (event_id, user_id, payload, moment.isoformat(), moment.isoformat()))
    row = connection.execute("SELECT o.payload_json,s.user_id FROM domain_outbox AS o JOIN growth_source_events AS s ON s.event_id=o.event_id "
                             "WHERE o.event_id=%s", (event_id,)).fetchone()
    if inserted.rowcount != 1 or row is None or json.loads(row[0]) != json.loads(payload) or str(row[1]) != str(user_id):
        reject("growth_source_write_rejected", "source")


def statistics_history(unit, user_id):
    from ...core.numeric import require_exact_integer

    fields = {"sign_once": "修仙签到", "work_once": "悬赏令结算次数", "boss_once": "讨伐世界BOSS",
              "map_once": "地图委托完成", "sect_once": "宗门任务完成", "dungeon_once": "副本通关"}
    columns = {row["name"] for row in unit.query_all("PRAGMA table_info(statistics)")}
    selected = [field for field in fields.values() if field in columns]
    rows = unit.query_all("SELECT " + ",".join(f'"{field}"' for field in selected) + " FROM statistics WHERE user_id=? LIMIT 2",
                          (user_id,)) if selected and "user_id" in columns else []
    row = rows[0] if len(rows) == 1 else None
    history, amounts = {}, {}
    for key, field in fields.items():
        if len(rows) > 1 and field in selected:
            history[key] = "source_unavailable"
            continue
        if row is None or field not in row or row[field] is None:
            history[key] = "history_unknown"
            continue
        try:
            value = require_exact_integer(row[field], field=field, subject=key)
            if value < 0:
                raise ValueError("negative history")
            amounts[key], history[key] = min(1, value), "known"
        except (DomainError, ValueError):
            history[key] = "source_unavailable"
    return amounts, history
