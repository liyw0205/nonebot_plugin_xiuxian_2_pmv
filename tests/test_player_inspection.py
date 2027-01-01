from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace

import pytest

from nonebot_plugin_xiuxian_2.features.status.player_inspection import (
    inspect_player,
    search_players,
)
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


def _make_context(tmp_path: Path) -> SimpleNamespace:
    data_dir = tmp_path / "xiuxian"
    data_dir.mkdir(parents=True, exist_ok=True)
    paths_map = {
        "game_db": data_dir / "xiuxian.db",
        "player_db": data_dir / "player.db",
        "trade_db": data_dir / "trade.db",
        "impart_db": data_dir / "xiuxian_impart.db",
        "message_db": data_dir / "message.db",
    }

    class _Catalog:
        def path(self, key: str) -> Path:
            return paths_map[key]

    paths_obj = SimpleNamespace(
        game_db=paths_map["game_db"],
        player_db=paths_map["player_db"],
        trade_db=paths_map["trade_db"],
        impart_db=paths_map["impart_db"],
        message_db=paths_map["message_db"],
    )
    return SimpleNamespace(database=_Catalog(), paths=paths_obj)


def _create_player_schema(context: SimpleNamespace, player_count: int = 45) -> None:
    with DatabaseUnitOfWork(context.database.path("game_db")) as uow:
        uow.execute(
            "CREATE TABLE user_xiuxian ("
            "id INTEGER PRIMARY KEY, user_id TEXT NOT NULL, user_name TEXT, "
            "level TEXT, stone TEXT DEFAULT 0, hp INTEGER DEFAULT 0, mp INTEGER DEFAULT 0, "
            "sect_id INTEGER DEFAULT NULL)"
        )
        rows = [
            (
                index,
                f"10000{index:04d}",
                f"云游修士{index:03d}" if index % 3 else f"青岚剑仙{index:03d}",
                "筑基初期",
                str(1000 + index),
                5000 + index,
                2000 + index,
            )
            for index in range(1, player_count + 1)
        ]
        uow.executemany(
            "INSERT INTO user_xiuxian(user_id, user_name, level, stone, hp, mp) VALUES (?,?,?,?,?,?)",
            [r[1:] for r in rows],
        )
        uow.execute(
            "CREATE TABLE back (user_id TEXT, goods_id INTEGER, goods_name TEXT, "
            "goods_type TEXT, goods_num INTEGER, state INTEGER DEFAULT 0)"
        )
        uow.execute(
            "INSERT INTO back(user_id, goods_id, goods_name, goods_type, goods_num, state) "
            "VALUES ('100000001', 101, '聚灵丹', '丹药', 12, 0)"
        )
        uow.execute(
            "CREATE TABLE sects (sect_id INTEGER PRIMARY KEY, sect_name TEXT)"
        )
        uow.execute(
            "CREATE TABLE IF NOT EXISTS qq_identity_bindings ("
            "appid TEXT NOT NULL, openid TEXT NOT NULL, qq_id TEXT NOT NULL, "
            "active_user_id TEXT NOT NULL, created_at TEXT DEFAULT '', updated_at TEXT DEFAULT '', "
            "PRIMARY KEY(appid, openid))"
        )
        uow.execute(
            "INSERT INTO qq_identity_bindings(appid, openid, qq_id, active_user_id) "
            "VALUES ('wx_test_app', 'oOpenID_SECRET_ABCDEFGHIJ1234567890xyz', '12345678901', '100000001')"
        )

    with DatabaseUnitOfWork(context.database.path("player_db")) as uow:
        uow.execute(
            "CREATE TABLE avatar (user_id TEXT PRIMARY KEY, main_id TEXT, avatar_id TEXT, active_id TEXT)"
        )
        uow.execute(
            "INSERT INTO avatar(user_id, main_id, avatar_id, active_id) "
            "VALUES ('100000001', '100000001', 'av-1', '100000001')"
        )
        uow.execute(
            "CREATE TABLE partner (user_id TEXT PRIMARY KEY, partner_id TEXT)"
        )
        uow.execute("INSERT INTO partner(user_id, partner_id) VALUES ('100000001', '100000002')")


@contextmanager
def _count_sql():
    statements: list[str] = []
    import nonebot_plugin_xiuxian_2.infrastructure.database.uow as uow_module

    original_uow_sqlite_connect = uow_module.sqlite3.connect

    def traced_connect(*args, **kwargs):
        conn = original_uow_sqlite_connect(*args, **kwargs)
        conn.set_trace_callback(lambda sql: statements.append(str(sql).strip().upper()))
        return conn

    uow_module.sqlite3.connect = traced_connect
    try:
        yield statements
    finally:
        uow_module.sqlite3.connect = original_uow_sqlite_connect


def test_search_players_exact_and_substring(tmp_path: Path) -> None:
    context = _make_context(tmp_path)
    _create_player_schema(context, player_count=30)

    exact = search_players(context, "100000007")
    assert exact["total"] == 1
    assert len(exact["items"]) == 1
    item = exact["items"][0]
    for key in ("user_id", "user_name", "level", "stone", "hp", "mp"):
        assert key in item
    assert item["user_id"] == "100000007"
    assert item["stone"] == 1007
    assert item["hp"] == 5007

    by_name = search_players(context, "青岚剑仙", page=1, page_size=20)
    assert by_name["total"] == 10
    assert len(by_name["items"]) == 10
    assert all("青岚剑仙" in str(row["user_name"]) for row in by_name["items"])

    empty = search_players(context, "不存在的昵称xyz")
    assert empty["items"] == []
    assert empty["total"] == 0
    assert empty["has_more"] is False


def test_search_players_pagination_and_bounded_queries(tmp_path: Path) -> None:
    context = _make_context(tmp_path)
    _create_player_schema(context, player_count=45)

    first = search_players(context, "", page=1, page_size=20)
    second = search_players(context, "", page=2, page_size=20)
    assert first["page"] == 1 and first["page_size"] == 20
    assert first["total"] == 45
    assert len(first["items"]) == 20
    assert first["has_more"] is True
    assert len(second["items"]) == 20
    ids_1 = {row["user_id"] for row in first["items"]}
    ids_2 = {row["user_id"] for row in second["items"]}
    assert ids_1.isdisjoint(ids_2)

    last = search_players(context, "", page=3, page_size=20)
    assert len(last["items"]) == 5
    assert last["has_more"] is False

    # A 45-player page must not issue per-player follow-up queries (no N+1).
    with _count_sql() as statements:
        page = search_players(context, "", page=1, page_size=50)
    assert len(page["items"]) == 45
    selects = [s for s in statements if s.startswith("SELECT")]
    assert 1 <= len(selects) <= 12, f"unexpected query count for one page: {len(selects)}"


@pytest.mark.parametrize(
    "kwargs",
    [
        {"page": 0},
        {"page": -1},
        {"page": "abc"},
        {"page": None},
        {"page_size": 0},
        {"page_size": -5},
        {"page_size": 1000},
        {"page_size": "bad"},
    ],
)
def test_search_players_rejects_invalid_pagination(tmp_path: Path, kwargs: dict) -> None:
    context = _make_context(tmp_path)
    _create_player_schema(context, player_count=3)
    with pytest.raises((ValueError, TypeError)):
        search_players(context, "修士", **kwargs)


def test_search_players_rejects_overlong_query_and_caps_page_size(tmp_path: Path) -> None:
    context = _make_context(tmp_path)
    _create_player_schema(context, player_count=5)
    with pytest.raises(ValueError):
        search_players(context, "超" * 200)

    # Large page_size requests are either clamped to a cap or rejected with ValueError.
    try:
        capped = search_players(context, "", page_size=500)
    except ValueError:
        capped = None
    if capped is not None:
        assert capped["page_size"] <= 100
        assert len(capped["items"]) <= capped["page_size"]


def test_search_players_missing_table_returns_missing_marker(tmp_path: Path) -> None:
    context = _make_context(tmp_path)
    with DatabaseUnitOfWork(context.database.path("game_db")) as uow:
        uow.execute("CREATE TABLE unrelated(id INTEGER)")

    result = search_players(context, "任意")
    assert result["items"] == []
    assert result["total"] == 0
    assert "missing" in result or "missing" in json.dumps(result).lower()

    # Completely absent database file must not crash or create files.
    empty_dir = tmp_path / "absent"
    empty_dir.mkdir()
    empty_context = SimpleNamespace(
        database=SimpleNamespace(
            path=lambda key: empty_dir / f"{key}.db"
        )
    )
    result2 = search_players(empty_context, "任意")
    assert result2["items"] == []
    assert list(empty_dir.iterdir()) == []


def test_inspect_player_masks_openid_and_qq_id(tmp_path: Path) -> None:
    context = _make_context(tmp_path)
    _create_player_schema(context, player_count=5)
    secret_openid = "oOpenID_SECRET_ABCDEFGHIJ1234567890xyz"

    result = inspect_player(context, "100000001")
    assert isinstance(result, dict)
    serialized = json.dumps(result, ensure_ascii=False)
    assert secret_openid not in serialized
    assert "oOpenID_SECRET" not in serialized
    assert "12345678901" not in serialized
    assert "*" in serialized or "…" in serialized

    # A missing binding table must degrade with a missing marker instead of raising.
    with DatabaseUnitOfWork(context.database.path("game_db")) as uow:
        uow.execute("DROP TABLE qq_identity_bindings")
    result_no_bind = inspect_player(context, "100000001")
    assert isinstance(result_no_bind, dict)
    assert "missing" in json.dumps(result_no_bind, ensure_ascii=False).lower()


def test_inspect_player_aggregates_bounded_and_read_only(tmp_path: Path) -> None:
    context = _make_context(tmp_path)
    _create_player_schema(context, player_count=5)
    with DatabaseUnitOfWork(context.database.path("game_db")) as uow:
        uow.executemany(
            "INSERT INTO back(user_id, goods_id, goods_name, goods_type, goods_num, state) VALUES (?,?,?,?,?,?)",
            [
                ("100000001", 200 + i, f"物品{i}", "材料", i + 1, 0)
                for i in range(120)
            ],
        )

    with _count_sql() as statements:
        result = inspect_player(context, "100000001")

    assert isinstance(result, dict)
    serialized = json.dumps(result, ensure_ascii=False)
    forbidden = [
        s for s in statements
        if s.startswith(("CREATE TABLE", "CREATE INDEX", "INSERT", "UPDATE", "DELETE", "DROP", "ALTER"))
    ]
    assert forbidden == [], f"read-only inspection executed writes: {forbidden}"
    assert "100000001" in serialized
    # Detail aggregates backpack/inventory with a bounded item list and separate totals.
    bag = result.get("inventory") or result.get("backpack") or result.get("bag") or {}
    items = bag.get("items") if isinstance(bag, dict) else None
    if items is not None:
        assert isinstance(items, list)
        assert len(items) <= 50
    assert "missing" in result

    # Unknown player returns a graceful structure without raising.
    unknown = inspect_player(context, "99999999999")
    assert isinstance(unknown, dict)


def test_inspect_player_missing_relations_and_partial_schema(tmp_path: Path) -> None:
    context = _make_context(tmp_path)
    with DatabaseUnitOfWork(context.database.path("game_db")) as uow:
        uow.execute(
            "CREATE TABLE user_xiuxian (user_id TEXT PRIMARY KEY, user_name TEXT, level TEXT, stone INTEGER, hp INTEGER, mp INTEGER)"
        )
        uow.execute(
            "INSERT INTO user_xiuxian(user_id, user_name, level, stone, hp, mp) "
            "VALUES ('u-1', '孤修', '炼气一层', 10, 100, 50)"
        )

    result = inspect_player(context, "u-1")
    assert isinstance(result, dict)
    serialized = json.dumps(result, ensure_ascii=False)
    assert "u-1" in serialized
    assert "missing" in serialized.lower()

    with pytest.raises((ValueError, TypeError)):
        inspect_player(context, "")
