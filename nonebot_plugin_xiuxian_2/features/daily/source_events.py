from __future__ import annotations

import json
from collections.abc import Mapping

from ...core.errors import DomainError
from .history_evidence import business_moment, validate_evidence


SOURCE_EVENTS = {
    "sign_in": ("{op}:sign_in.claim", "sign_in.effects", "sign_in", None, None),
    "work": ("work.settlement.effects:{op}", "game_event.projection", "player", "work_complete", "work"),
    "sect_task": ("sect.task.effects:{op}", "game_event.projection", "player", "sect_task_complete", "sect"),
    "map_mission": ("map.mission.effects:{op}", "game_event.projection", "player", "map_mission_complete", "map"),
}


def validate_source_event(record: Mapping, *, namespace: str | None = None):
    payload = record.get("payload")
    if not isinstance(payload, Mapping):
        raise DomainError("daily_evidence_invalid", "source event payload is invalid")
    meta = payload.get("meta") or {}
    if not isinstance(meta, Mapping):
        raise DomainError("daily_evidence_invalid", "source event metadata is invalid")
    raw = payload.get("daily_evidence")
    if raw is None:
        raw = meta.get("daily_evidence")
    if raw is None:
        return None
    evidence = validate_evidence(raw)
    op, actor = evidence["source_operation_id"], evidence["user_id"]
    template, event_type, aggregate_type, event_key, source = SOURCE_EVENTS[evidence["source_key"]]
    valid = (
        record.get("event_id") == template.format(op=op)
        and record.get("event_type") == event_type
        and record.get("aggregate_type") == aggregate_type
        and str(record.get("aggregate_id")) == actor
        and payload.get("operation_id") == op
        and payload.get("user_id") == actor
        and (namespace is None or evidence["namespace"] == namespace)
        and (meta.get("daily_evidence") is None if event_type == "sign_in.effects"
             else payload.get("daily_evidence") is None)
    )
    if event_key is not None:
        valid = valid and (payload.get("event_key") == event_key and type(payload.get("amount")) is int
                           and payload["amount"] == 1 and meta.get("trace_id") == op and meta.get("source") == source)
    try:
        valid = valid and business_moment(payload.get("occurred_at")) == business_moment(evidence["occurred_at"])
    except (TypeError, ValueError):
        valid = False
    if not valid:
        raise DomainError("source_evidence_conflict", "source event does not match original evidence",
                          {"reason": "source_evidence_conflict", "subject": "source_evidence"})
    return evidence


def append_source_event(uow, outbox, *, event_id, aggregate_type, aggregate_id, event_type, payload):
    expected = dict(event_id=event_id, aggregate_type=aggregate_type, aggregate_id=str(aggregate_id),
                    event_type=event_type, payload=payload)
    validate_source_event(expected)
    outbox.append(uow, event_id=event_id, aggregate_type=aggregate_type, aggregate_id=str(aggregate_id),
                  event_type=event_type, payload=payload)
    saved = outbox.get(uow, event_id)
    try:
        actual = {key: saved[key] for key in ("event_id", "aggregate_type", "aggregate_id", "event_type")}
        actual["payload"] = json.loads(saved["payload_json"])
    except (TypeError, KeyError, ValueError):
        actual = None
    if actual != expected:
        reason = "source_outbox_write_rejected" if saved is None else "source_evidence_conflict"
        raise DomainError(reason, "source event was not durably saved", {"reason": reason, "subject": "domain_outbox"})


def build_game_source_event(uow, capture, *, source_key, operation_id, user_id, occurred_at, meta):
    moment = business_moment(occurred_at)
    template, event_type, aggregate_type, event_key, source = SOURCE_EVENTS[source_key]
    metadata = dict(meta)
    metadata.update(source=source, trace_id=str(operation_id))
    metadata["daily_evidence"] = capture.capture(
        uow, source_key=source_key, operation_id=str(operation_id), user_id=str(user_id),
        occurred_at=moment, scene=str(metadata.get("scene") or ""),
    )
    return dict(
        event_id=template.format(op=operation_id), aggregate_type=aggregate_type, aggregate_id=str(user_id),
        event_type=event_type, payload=dict(operation_id=str(operation_id), user_id=str(user_id),
                                          event_key=event_key, amount=1, occurred_at=moment.isoformat(), meta=metadata),
    )
