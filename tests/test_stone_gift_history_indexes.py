"""Indexed personal history keeps exact totals, tie order and current data."""
from datetime import datetime

from nonebot_plugin_xiuxian_2.features.stone_gift.history import (
    StoneGiftHistoryApplication,
    format_stone_gift_history,
)
from nonebot_plugin_xiuxian_2.features.stone_gift.migrations import (
    apply_stone_gift,
    apply_stone_gift_history_indexes,
)
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


class FixedClock:
    def now(self):
        return datetime(2026, 12, 2, 12)


def test_history_indexes_preserve_exact_summary_order_and_live_rows(tmp_path):
    database = tmp_path / "game.db"
    large = 10**45
    exact = lambda value: str(value).encode("ascii")
    with DatabaseUnitOfWork(database) as db:
        db.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,user_name TEXT)")
        db.executemany("INSERT INTO user_xiuxian VALUES(?,?)", [
            ("u", "actor"), ("a", "alpha"), ("b", "beta"), ("c", ""),
        ])
        apply_stone_gift(db)
        db.executemany(
            "INSERT INTO stone_gift_operations VALUES(?,?,?,?,?,?,?)", [
                ("s1", "u", "a", exact(large + 2), exact(large + 1), 1, "2026-12-01 12:00:00"),
                ("r1", "b", "u", exact(large + 4), exact(large + 3), 1, "2026-12-01 12:00:00"),
                ("s2", "u", "b", exact(large + 2), exact(large + 1), 1, "2026-12-01 12:00:00"),
                ("s3", "u", "c", 3, 2, 1, "2026-12-01 12:00:00"),
                ("future", "missing", "u", 8, 7, 1, "2026-12-03 12:00:00"),
                ("outside", "u", "a", 8, 7, 1, "2026-11-25 11:59:59"),
                ("other", "a", "b", 8, 7, 1, "2026-12-01 12:00:00"),
            ],
        )
    app = StoneGiftHistoryApplication(database, clock=FixedClock())
    expected = app.summary("u")
    assert expected["ok"] and expected["sent_gross"] == 2 * large + 7
    assert expected["received_net"] == large + 10
    assert [row["user_id"] for row in expected["top_sent"]] == ["a", "b", "c"]
    assert [(row["direction"], row["other"]) for row in expected["recent"]] == [
        ("received", "missing"), ("sent", "c"), ("sent", "b"), ("sent", "a"), ("received", "b"),
    ]
    with DatabaseUnitOfWork(database) as db:
        rows = db.query_all("SELECT rowid,* FROM stone_gift_operations ORDER BY rowid")
        apply_stone_gift_history_indexes(db)
        apply_stone_gift_history_indexes(db)
        assert db.query_all("SELECT rowid,* FROM stone_gift_operations ORDER BY rowid") == rows
        for field, index in (("sender_id", "idx_stone_gift_history_sender"),
                             ("recipient_id", "idx_stone_gift_history_recipient")):
            plan = db.query_all(
                f"EXPLAIN QUERY PLAN SELECT * FROM stone_gift_operations "
                f"WHERE {field}=? AND created_at>=? ORDER BY created_at DESC,rowid DESC",
                ("u", "2026-11-25 12:00:00"),
            )
            assert any("SEARCH" in row["detail"] and index in row["detail"] for row in plan)
            assert not any("TEMP B-TREE" in row["detail"] for row in plan)
    assert app.summary("u") == expected
    assert format_stone_gift_history(app.summary("u")) == format_stone_gift_history(expected)
    with DatabaseUnitOfWork(database) as db:
        db.execute("UPDATE user_xiuxian SET user_name='current-name' WHERE user_id='a'")
        db.execute("INSERT INTO stone_gift_operations VALUES(?,?,?,?,?,?,?)",
                   ("new", "u", "a", 10, 9, 1, "2026-12-02 12:00:00"))
    current = app.summary("u")
    assert current["sent_count"] == 4 and current["sent_net"] == expected["sent_net"] + 9
    assert current["names"]["a"] == "current-name"
    assert "current-name" in format_stone_gift_history(current)
    assert app.summary("unknown")["sent_count"] == app.summary("unknown")["received_count"] == 0


def test_history_index_partial_schema_and_game_database_ownership(tmp_path):
    from nonebot_plugin_xiuxian_2.plugin import build_migrations, migrations_for_database

    with DatabaseUnitOfWork(tmp_path / "partial.db") as db:
        apply_stone_gift_history_indexes(db)
        db.execute("CREATE TABLE stone_gift_operations(sender_id TEXT,created_at TEXT)")
        apply_stone_gift_history_indexes(db)
        assert not db.query_all("SELECT name FROM sqlite_master WHERE name LIKE 'idx_stone_gift_history_%'")
        db.execute("ALTER TABLE stone_gift_operations ADD COLUMN recipient_id TEXT")
        apply_stone_gift_history_indexes(db)
        assert len(db.query_all("SELECT name FROM sqlite_master WHERE name LIKE 'idx_stone_gift_history_%'")) == 2
    catalog = build_migrations()
    for scope in ("game_db", "player_db", "trade_db", "impart_db", "message_db"):
        assert any(m.version == "stone_gift.003" for m in migrations_for_database(catalog, scope)) == (scope == "game_db")
