from datetime import datetime, timedelta
import sqlite3
from unittest.mock import patch

import pytest

from nonebot_plugin_xiuxian_2.features.logs.history_repository import MessageHistoryRepository
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


def _database(path, rows):
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE messages(id INTEGER PRIMARY KEY,adapter TEXT,scene TEXT,group_id TEXT,user_id TEXT,created_at TEXT)")
        db.executemany("INSERT INTO messages(adapter,scene,group_id,user_id,created_at) VALUES(?,?,?,?,?)", rows)


@pytest.mark.parametrize("scene", ("group", "private", "channel_group", "channel_private"))
def test_dates_stream_preserves_scope_order_labels_and_stops_at_sixty(tmp_path, scene):
    database = tmp_path / "messages.db"
    days = [(datetime(2026, 12, 3) - timedelta(days=index)).strftime("%Y-%m-%d") for index in range(70)]
    rows = [("QQ", scene, "hot", "hot", day + " 12:00:00") for day in days for _ in range(3)]
    rows += [("QQ", scene, "hot", "hot", None), ("QQ", scene, "hot", "hot", ""),
             ("QQ", "other", "hot", "hot", "zzz"), ("QQ", scene, "other", "other", "zzz"),
             ("Other", scene, "hot", "hot", "malformed date")]
    _database(database, rows)
    original_execute = DatabaseUnitOfWork.execute
    seen, closed = [], []

    class Cursor:
        def __init__(self, cursor):
            self.cursor = cursor

        def __iter__(self):
            for row in self.cursor:
                seen.append(row["created_at"])
                yield row

        def close(self):
            self.cursor.close()
            closed.append(True)

    def observe(uow, sql, params=()):
        cursor = original_execute(uow, sql, params)
        return Cursor(cursor) if sql.startswith("SELECT created_at FROM messages") else cursor

    repository = MessageHistoryRepository(database)
    with patch.object(DatabaseUnitOfWork, "execute", observe):
        result = repository.dates(scene=scene, target_id="hot", adapter="QQ", include_counts=False, today=days[0])
    assert len(result["rows"]) == 60
    assert [row["date"] for row in result["rows"]] == days[:60]
    assert result["rows"][0] == {"date": days[0], "label": "今天", "count": None}
    assert all(row["count"] is None for row in result["rows"])
    assert len(seen) == 178 and closed == [True]
    assert repository.dates(scene=scene, target_id="hot", adapter="", include_counts=False)["rows"][0] == {"date": "malformed ", "label": "malformed ", "count": None}


def test_dates_stream_retains_five_thousand_message_bound_and_closes_exhaustion(tmp_path):
    database = tmp_path / "messages.db"
    rows = [("QQ", "group", "hot", "hot", "2026-12-03 12:00:00")] * 5000
    rows += [("QQ", "group", "hot", "hot", "2026-12-02 12:00:00")]
    _database(database, rows)
    repository = MessageHistoryRepository(database)
    result = repository.dates(scene="group", target_id="hot", include_counts=False, today="2026-12-03")
    assert result == {"success": True, "rows": [{"date": "2026-12-03", "label": "今天", "count": None}]}
    with sqlite3.connect(database, timeout=0) as db:
        db.execute("DROP TABLE messages")


def test_dates_stream_closes_cursor_when_row_read_raises(tmp_path):
    database = tmp_path / "messages.db"
    _database(database, [("QQ", "group", "hot", "hot", "2026-12-03")])
    execute = DatabaseUnitOfWork.execute
    closed = []

    class BrokenCursor:
        def __iter__(self):
            raise sqlite3.OperationalError("read failed")

        def close(self):
            closed.append(True)

    def observe(uow, sql, params=()):
        return BrokenCursor() if sql.startswith("SELECT created_at FROM messages") else execute(uow, sql, params)

    with patch.object(DatabaseUnitOfWork, "execute", observe), pytest.raises(sqlite3.OperationalError, match="read failed"):
        MessageHistoryRepository(database).dates(scene="group", target_id="hot", include_counts=False)
    assert closed == [True]
