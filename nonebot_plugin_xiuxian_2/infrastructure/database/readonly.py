"""Read-only query facade for compatibility and Web projections."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Mapping

from ...core.numeric import adapt_sqlite_params
from . import backend as db_backend


class ReadOnlyQuery:
    """A deliberately small query-only boundary.

    It rejects statements other than SELECT/PRAGMA and opens SQLite in
    ``mode=ro`` so compatibility pages cannot accidentally write assets.
    """

    def __init__(self, database: str | Path) -> None:
        self.database = Path(database)

    def _connect(self):
        connection = db_backend.open_sqlite(self.database, read_only=True)
        connection.row_factory = db_backend.Row
        return connection

    @staticmethod
    def _validate(sql: str) -> None:
        statement = sql.lstrip().split(None, 1)[0].upper() if sql.strip() else ""
        if statement not in {"SELECT", "PRAGMA", "EXPLAIN"}:
            raise ValueError("read-only queries must be SELECT/PRAGMA/EXPLAIN statements")

    def one(self, sql: str, params: Any = ()) -> Mapping[str, Any] | None:
        self._validate(sql)
        with self._connect() as connection:
            row = connection.execute(sql, adapt_sqlite_params(params)).fetchone()
            return dict(row) if row is not None else None

    def all(self, sql: str, params: Any = ()) -> list[Mapping[str, Any]]:
        self._validate(sql)
        with self._connect() as connection:
            return [
                dict(row)
                for row in connection.execute(sql, adapt_sqlite_params(params)).fetchall()
            ]


__all__ = ["ReadOnlyQuery"]
