"""Verify the final projections before committing a Work transition."""

from ...core.errors import DomainError
from ...core.numeric import require_exact_integer


def reject(action: str, stage: str) -> None:
    reason = f"work_{action}_{stage}_write_rejected"
    raise DomainError(reason, "work transition was not saved", {"reason": reason, "subject": stage})


def changed(cursor, action: str, stage: str) -> None:
    if cursor.rowcount != 1:
        reject(action, stage)


def verify(uow, table, key_column, key, expected, action, stage):
    row = uow.query_one(f"SELECT * FROM {table} WHERE {key_column}=?", (key,))
    def equal(field, value):
        actual = row.get(field)
        if field == "work_num":
            return require_exact_integer(actual, field="work_num", subject="actor") == value
        return actual == value
    if row is None or any(not equal(field, value) for field, value in expected.items()):
        reject(action, stage)
