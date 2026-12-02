"""Durable summaries for the three target-based administrator batches."""

from ...core.errors import DomainError
from ..impart.legacy_state import crystal_progress_sum


_FIELDS = {
    "accessory": ("affected_quantity",),
    "impart_stone": ("applied_delta",),
    "item": ("added_quantity", "removed_quantity"),
}
_TOTALS = ("target_count", "completed", "affected_users", "primary_amount", "secondary_amount")


def _table(kind):
    if kind not in _FIELDS:
        raise ValueError("invalid administrator batch kind")
    return f"admin_{kind}_batch_targets"


def _available(uow):
    return uow.query_one("SELECT 1 FROM sqlite_master WHERE type='table' AND name='admin_batch_progress_summaries'") is not None


def read_summary(uow, kind, operation_id):
    _table(kind)
    if not _available(uow):
        return None
    row = uow.query_one("SELECT * FROM admin_batch_progress_summaries WHERE kind=? AND operation_id=? AND valid=1",
                        (kind, operation_id))
    return ({**row, **{key: int(row[key]) for key in _TOTALS}} if row is not None else None)


def _contribution(kind, row, action):
    completed = int(row["status"] != "pending")
    if kind == "impart_stone":
        primary = crystal_progress_sum((dict(row),))
        affected = int(completed and row["applied_delta"] != 0)
        secondary = 0
    else:
        primary = int(row[_FIELDS[kind][0]])
        secondary = int(row["removed_quantity"]) if kind == "item" else 0
        affected = int(completed and (secondary if kind == "item" and action == "destroy" else primary) > 0)
    return (1, completed, affected, primary, secondary)


def ensure_summary(uow, kind, operation_id, action=""):
    table = _table(kind)
    if not _available(uow):
        return None
    previous = read_summary(uow, kind, operation_id)
    if previous is not None:
        return previous
    totals = [0] * len(_TOTALS)
    cursor = uow.execute(f"SELECT user_id,status,{','.join(_FIELDS[kind])},result_json FROM {table} WHERE operation_id=?",
                         (operation_id,))
    try:
        for row in cursor:
            totals = [left + right for left, right in zip(totals, _contribution(kind, row, action))]
    finally:
        cursor.close()
    uow.execute(
        "INSERT INTO admin_batch_progress_summaries(kind,operation_id,target_count,completed,affected_users,primary_amount,secondary_amount,valid) "
        "VALUES(?,?,?,?,?,?,?,1) ON CONFLICT(kind,operation_id) DO UPDATE SET target_count=excluded.target_count,"
        "completed=excluded.completed,affected_users=excluded.affected_users,primary_amount=excluded.primary_amount,"
        "secondary_amount=excluded.secondary_amount,valid=1",
        (kind, operation_id, *totals[:3], str(totals[3]), str(totals[4])),
    )
    saved = read_summary(uow, kind, operation_id)
    if saved is None or tuple(saved[key] for key in _TOTALS) != tuple(totals):
        reject_progress("batch_summary_write_rejected", operation_id)
    return saved


def reject_progress(reason, subject):
    raise DomainError("admin_batch_progress_rejected", f"{reason}: {subject}", {"reason": reason, "subject": subject})


def save_batch_status(uow, kind, operation_id, result):
    if kind not in _FIELDS:
        raise ValueError("invalid administrator batch kind")
    table = f"admin_{kind}_batch_operations"
    status = "completed" if result.completed >= result.total else "running"
    updated = uow.execute(f"UPDATE {table} SET status=?,updated_at=CURRENT_TIMESTAMP WHERE operation_id=?",
                          (status, operation_id))
    saved = uow.query_one(f"SELECT status,total FROM {table} WHERE operation_id=?", (operation_id,))
    if updated.rowcount != 1 or saved != {"status": status, "total": result.total}:
        reject_progress("batch_status_write_rejected", operation_id)
    return status


def record_target(uow, kind, operation_id, user_id, values, *, action=""):
    table = _table(kind)
    if set(values) != {"status", "result_json", *_FIELDS[kind]}:
        raise ValueError("invalid batch progress fields")
    summary = ensure_summary(uow, kind, operation_id, action)
    previous = (uow.query_one(f"SELECT * FROM {table} WHERE operation_id=? AND user_id=?", (operation_id, user_id))
                if summary is not None else None)
    cursor = uow.execute(f"UPDATE {table} SET {','.join(key+'=?' for key in values)} "
                         "WHERE operation_id=? AND user_id=? AND status='pending'",
                         (*values.values(), operation_id, user_id))
    if summary is None:
        return
    if previous is None:
        reject_progress("batch_target_missing", user_id)
    if previous["status"] != "pending":
        return
    saved = uow.query_one(f"SELECT * FROM {table} WHERE operation_id=? AND user_id=?", (operation_id, user_id))
    revision = uow.query_one("SELECT generation,valid FROM admin_batch_progress_summaries WHERE kind=? AND operation_id=?",
                             (kind, operation_id))
    expected = dict(values)
    if kind == "impart_stone":
        expected["applied_delta"] = uow.query_one("SELECT CAST(? AS NUMERIC) AS value", (str(values["applied_delta"]),))["value"]
    if (cursor.rowcount != 1 or saved is None or any(saved[key] != value for key, value in expected.items())
            or revision is None or revision["generation"] != summary["generation"] + 1 or revision["valid"] != 0):
        reject_progress("batch_target_write_rejected", user_id)
    before = _contribution(kind, previous, action)
    after = _contribution(kind, saved, action)
    totals = [summary[key] - old + new for key, old, new in zip(_TOTALS, before, after)]
    updated = uow.execute(
        "UPDATE admin_batch_progress_summaries SET target_count=?,completed=?,affected_users=?,primary_amount=?,"
        "secondary_amount=?,valid=1 WHERE kind=? AND operation_id=? AND generation=? AND valid=0",
        (*totals[:3], str(totals[3]), str(totals[4]), kind, operation_id, revision["generation"]),
    )
    verified = read_summary(uow, kind, operation_id)
    if updated.rowcount != 1 or verified is None or tuple(verified[key] for key in _TOTALS) != tuple(totals):
        reject_progress("batch_summary_write_rejected", user_id)
