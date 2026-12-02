"""Public affection ordering preserves the complete legacy decoder and tie order."""
from contextlib import contextmanager
import json
import random
import sqlite3
from unittest.mock import patch

import pytest

from nonebot_plugin_xiuxian_2.core.numeric import as_int_like, sqlite_integer_field_sort_key
from nonebot_plugin_xiuxian_2.features.buff.migrations import apply_partner_rank_index
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.infrastructure.database import player_data_manager as module


def legacy_key(value):
    return as_int_like(module._decode_field("partner", "affection", value))


def legacy_values():
    return [None, "", "bad", "null", "true", "false", '"200"', '"1e45"', '"1\n"',
            "[]", "{}", "NaN", "Infinity", "-Infinity", b"123", b"\xff", "-12.9", "1.99",
            2**53 + 1, 2**53, str(10**45 + 1), str(10**45), "1e45", "0", "-1", "-2", 1.9]


def test_integer_field_key_matches_the_existing_decoder_and_safe_int():
    rng = random.Random(38001)
    values = legacy_values() + [str(rng.randrange(-10**45, 10**45)) for _ in range(300)]
    expected = sorted(values, key=legacy_key)
    assert sorted(values, key=sqlite_integer_field_sort_key) == expected
    for left, right in zip(expected, expected[1:]):
        assert (sqlite_integer_field_sort_key(left) == sqlite_integer_field_sort_key(right)) == (legacy_key(left) == legacy_key(right))


@contextmanager
def manager_at(directory):
    class IsolatedManager(module.PlayerDataManager):
        _instance = {}
        _has_init = {}

    with patch.object(module, "DATABASE", directory):
        manager = IsolatedManager()
    try:
        yield manager
    finally:
        manager.close()


def serialized(value):
    return json.dumps(value, sort_keys=True, default=lambda item: {"bytes": item.hex()})


@pytest.mark.parametrize("layout", ["normal", "duplicates", "without-rowid", "shadow-rowid"])
@pytest.mark.parametrize("indexed", [False, True])
def test_top_rows_match_the_old_full_stable_sort_for_legacy_tables(tmp_path, layout, indexed):
    primary = "PRIMARY KEY" if layout in {"normal", "without-rowid"} else ""
    shadow = ",rowid TEXT" if layout == "shadow-rowid" else ""
    suffix = " WITHOUT ROWID" if layout == "without-rowid" else ""
    with sqlite3.connect(tmp_path / "player.db") as db:
        db.execute(f"CREATE TABLE partner(user_id TEXT {primary},affection,partner_id TEXT{shadow}){suffix}")
        for index, value in enumerate(legacy_values() + ["7"] * 60):
            user = "duplicate" if layout == "duplicates" and index % 3 == 0 else f"user-{100 - index:03}"
            db.execute("INSERT INTO partner(user_id,affection,partner_id) VALUES(?,?,?)", (user, value, "mate"))
    with manager_at(tmp_path) as manager:
        original = manager.get_all_field_data("partner", "affection", cache_ttl=0)
        expected = sorted(original, key=lambda row: as_int_like(row[1]), reverse=True)
        if indexed:
            with DatabaseUnitOfWork(manager.database_path) as db:
                before = db.query_all("SELECT user_id,affection,partner_id FROM partner")
                apply_partner_rank_index(db)
                apply_partner_rank_index(db)
                assert db.query_all("SELECT user_id,affection,partner_id FROM partner") == before
        for limit in (0, 1, 7, 50, 500):
            assert serialized(manager.get_partner_affection_rank(limit)) == serialized(expected[:limit])


def test_indexed_rank_is_bounded_live_and_does_not_write(tmp_path):
    with DatabaseUnitOfWork(tmp_path / "player.db") as db:
        db.execute("CREATE TABLE partner(user_id TEXT PRIMARY KEY,affection TEXT)")
        apply_partner_rank_index(db)
        db.executemany("INSERT INTO partner(user_id,affection) VALUES(?,?)", ((str(i), i // 2) for i in range(2000)))
    with manager_at(tmp_path) as manager:
        raw = manager.conn._raw
        plan = " ".join(row[3] for row in raw.execute(
            "EXPLAIN QUERY PLAN SELECT user_id,affection FROM partner "
            "ORDER BY xiuxian_integer_field_sort_key(affection) DESC,rowid ASC LIMIT 50"))
        assert "partner_affection_order_idx" in plan and "TEMP B-TREE" not in plan
        changes = raw.total_changes
        assert manager.get_partner_affection_rank(2) == [("1998", 999), ("1999", 999)]
        assert raw.total_changes == changes
        with DatabaseUnitOfWork(manager.database_path) as db:
            db.execute("UPDATE partner SET affection=? WHERE user_id='0'", (str(10**45 + 1),))
        assert manager.get_partner_affection_rank(1) == [("0", 10**45 + 1)]
        with DatabaseUnitOfWork(manager.database_path) as db:
            db.execute("DELETE FROM partner WHERE user_id='0'")
        assert manager.get_partner_affection_rank(1) == [("1998", 999)]
        assert raw.execute("PRAGMA integrity_check").fetchone()[0] == "ok"


def test_migration_is_player_only_and_schema_rolls_back(tmp_path):
    from nonebot_plugin_xiuxian_2.plugin import build_migrations, migrations_for_database

    catalog = build_migrations()
    for owner in ("game_db", "trade_db", "player_db"):
        assert ("buff.018" in {item.version for item in migrations_for_database(catalog, owner)}) == (owner == "player_db")
    path = tmp_path / "player.db"
    with pytest.raises(RuntimeError, match="abort"):
        with DatabaseUnitOfWork(path) as db:
            apply_partner_rank_index(db)
            raise RuntimeError("abort")
    with DatabaseUnitOfWork(path) as db:
        assert db.query_all("SELECT name FROM sqlite_master") == []


@pytest.mark.parametrize("contract_name", [
    "test_settlement_replay_updates_all_projections_once",
    "test_failure_rolls_back_game_and_player_writes",
    "test_ignored_affection_write_names_the_party_and_rolls_back_every_table",
])
def test_indexed_affection_keeps_atomic_settlement_replay_and_specific_rejections(contract_name):
    from tests.test_partner_cultivation_application import PartnerCultivationApplicationTests

    contract = PartnerCultivationApplicationTests()
    contract.setUp()
    original = contract.legacy_affection_storage

    def index():
        with DatabaseUnitOfWork(contract.player) as db:
            apply_partner_rank_index(db)

    def legacy_indexed(*args, **kwargs):
        original(*args, **kwargs)
        index()

    contract.legacy_affection_storage = legacy_indexed
    try:
        index()
        getattr(contract, contract_name)()
        with DatabaseUnitOfWork(contract.player) as db:
            assert db.query_one("PRAGMA integrity_check") == {"integrity_check": "ok"}
    finally:
        contract.tearDown()
