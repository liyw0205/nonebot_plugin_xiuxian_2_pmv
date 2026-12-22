"""Shared backpack behavior not covered by the legacy rendering fixtures."""

from copy import deepcopy
from pathlib import Path
import sqlite3
import subprocess
import sys

import pytest

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.core.numeric import bind_sqlite_param
from nonebot_plugin_xiuxian_2.features.back.backpack_query import (
    BackpackQuery,
    BackpackRowsSqlReader,
    build_danyao_backpack_sections,
    build_main_backpack_sections,
    build_yaocai_backpack_sections,
)


def inventory_row(goods_id=1, name="stored name", kind="装备", **changes):
    row = dict(goods_id=goods_id, goods_name=name, goods_type=kind,
               goods_num=1, bind_num=0, state=0)
    row.update(changes)
    return row


def test_same_id_keeps_distinct_stored_names_and_types_without_mutating_inputs():
    rows = [
        inventory_row(name="first"),
        inventory_row(name="second"),
        inventory_row(name="first", kind="礼包"),
        inventory_row(goods_id=2, name="missing catalog"),
        inventory_row(goods_id=3, kind="丹药"),
        inventory_row(goods_id=4, kind="药材"),
        inventory_row(goods_id=5, kind="unrecognized"),
    ]
    original = deepcopy(rows)
    catalog = {"name": "catalog name", "item_type": "法器", "level": "下品符器"}
    sections = build_main_backpack_sections(
        rows, lambda item_id: None if item_id == 2 else catalog,
    )
    assert [(title, [(row["name"], row["count"]) for row in entries])
            for title, entries in sections] == [
        ("法器", [("first", 1), ("second", 1)]),
        ("礼包", [("first", 1)]),
    ]
    assert rows == original
    assert catalog == {"name": "catalog name", "item_type": "法器", "level": "下品符器"}


def test_special_backpack_sections_merge_names_and_keep_legacy_order():
    rows = [
        inventory_row(goods_id=1, name="回气丹", kind="丹药", goods_num=2, bind_num=1),
        inventory_row(goods_id=2, name="回气丹", kind="丹药", goods_num=3, bind_num=2),
        inventory_row(goods_id=3, name="未知丹", kind="丹药", goods_num=1),
        inventory_row(goods_id=4, name="二品草", kind="药材", goods_num=4, bind_num=1),
        inventory_row(goods_id=5, name="一品草", kind="药材", goods_num=1),
        inventory_row(goods_id=6, name="跳过", kind="药材", goods_num=8),
    ]
    catalog = {
        1: {"buff_type": "hp"}, 2: {"buff_type": "hp"}, 3: {"buff_type": "new_type"},
        4: {"level": "二品药材"}, 5: {"level": "一品药材"}, 6: {"level": "十品药材"},
    }

    pills = build_danyao_backpack_sections(rows, catalog.get)
    herbs = build_yaocai_backpack_sections(rows, catalog.get)

    assert pills == [
        ("气血回复丹药", [{"name": "回气丹", "goods_type": "丹药", "count": 5, "bind": 3}]),
        ("new_type类丹药", [{"name": "未知丹", "goods_type": "丹药", "count": 1, "bind": 0}]),
    ]
    assert herbs == [
        ("一品药材", [{"name": "一品草", "goods_type": "药材", "count": 1, "bind": 0}]),
        ("二品药材", [{"name": "二品草", "goods_type": "药材", "count": 4, "bind": 1}]),
    ]


def test_special_backpack_projection_rejects_unverifiable_counts():
    rows = [inventory_row(goods_id=9, kind="丹药", goods_num=0.5)]
    with pytest.raises(DomainError) as error:
        build_danyao_backpack_sections(rows, lambda _: {"buff_type": "hp"})
    assert error.value.code == "currency_precision_unavailable"
    assert error.value.details == {
        "reason": "goods_num_invalid_numeric_value", "subject": "9", "field": "goods_num",
    }


def test_sql_reader_is_live_owner_scoped_and_never_creates_or_writes_schema(tmp_path):
    database = tmp_path / "game.db"
    with sqlite3.connect(database) as connection:
        connection.execute("CREATE TABLE back(user_id,goods_id,goods_name,goods_type,goods_num,bind_num,state)")
        connection.executemany("INSERT INTO back VALUES(?,?,?,?,?,?,?)", [
            ("u", 1, "first", "装备", 2, 1, 0),
            ("u", 1, "second", "装备", 3, 0, 1),
            ("u", 2, "zero", "装备", 0, 0, 0),
            ("other", 1, "other", "装备", 99, 0, 0),
        ])
    before = database.read_bytes()
    reader = BackpackRowsSqlReader(database)
    rows = reader.read("u")
    assert [(row["goods_name"], row["goods_num"], row["state"]) for row in rows] == [
        ("first", 2, 0), ("second", 3, 1),
    ]
    assert set(rows[0]) == {"goods_id", "goods_name", "goods_type", "goods_num", "bind_num", "state"}
    assert reader.read("absent") == []
    assert database.read_bytes() == before
    rows[0]["goods_num"] = 1000
    with sqlite3.connect(database) as connection:
        connection.execute("UPDATE back SET goods_num=4,state=1 WHERE goods_name='first'")
        connection.execute("UPDATE back SET goods_num=0 WHERE goods_name='second'")
    assert reader.read("u") == [dict(
        goods_id=1, goods_name="first", goods_type="装备", goods_num=4, bind_num=1, state=1,
    )]

    missing = tmp_path / "missing.db"
    with pytest.raises(DomainError) as error:
        BackpackRowsSqlReader(missing).read("u")
    assert (error.value.code, error.value.details) == (
        "inventory_read_failed", {"reason": "inventory_read_failed", "subject": "backpack"},
    )
    assert isinstance(error.value.__cause__, sqlite3.Error)
    assert not missing.exists()
    with sqlite3.connect(database) as connection:
        connection.execute("ALTER TABLE back DROP COLUMN state")
    with pytest.raises(DomainError) as error:
        reader.read("u")
    assert error.value.code == "inventory_read_failed"
    assert isinstance(error.value.__cause__, sqlite3.Error)


def test_query_filters_before_paging_and_keeps_section_order():
    rows = [inventory_row(goods_id=index, name=f"target {index:02}") for index in range(16)]
    rows += [inventory_row(goods_id=17, name="excluded"),
             inventory_row(goods_id=18, name="target skill", kind="技能")]
    calls = []

    def read(owner):
        calls.append(owner)
        return rows

    query = BackpackQuery(read, lambda item_id: {
        "item_type": "功法" if item_id == 18 else "法器", "level": "无上",
    })
    page = query.page("u", "TARGET 99")
    assert calls == ["u"]
    assert (page.keyword, page.current_page, page.total_pages, page.total_entries) == ("TARGET", 2, 2, 17)
    assert [(title, [row["name"] for row in entries]) for title, entries in page.sections] == [
        ("法器", ["target 15"]), ("功法", ["target skill"]),
    ]
    assert query.page("u", "功法").total_entries == 1
    empty = query.page("u", "absent 9")
    assert (empty.sections, empty.current_page, empty.total_pages, empty.total_entries) == ([], 1, 1, 0)


def test_query_keeps_exact_blob_counts_nullable_binding_and_first_row_state(tmp_path):
    database = tmp_path / "game.db"
    count, bound = 10**20, 10**19
    with sqlite3.connect(database) as connection:
        connection.execute("CREATE TABLE back(user_id TEXT,goods_id INTEGER,goods_name TEXT,"
                           "goods_type TEXT,goods_num INTEGER,bind_num INTEGER,state INTEGER)")
        connection.executemany("INSERT INTO back VALUES(?,?,?,?,?,?,?)", [
            ("u", 1, "stored", "装备", bind_sqlite_param(count, exact=True),
             bind_sqlite_param(bound, exact=True), None),
            ("u", 1, "stored", "装备", 3, None, 1),
            ("u", 2, "negative", "装备", bind_sqlite_param(-count, exact=True), 0, 0),
            ("u", 3, "zero", "装备", b"0", 0, 0),
            ("u", 4, "null", "装备", None, 0, 0),
            ("other", 1, "unrelated", "装备", "broken", 0, 0),
        ])
    before = database.read_bytes()
    rows = BackpackRowsSqlReader(database).read("u")
    assert [(row["goods_id"], row["goods_num"]) for row in rows] == [(1, str(count).encode()), (1, 3)]
    page = BackpackQuery(BackpackRowsSqlReader(database).read, lambda _: {"item_type": "法器"}).page("u")
    assert (page.total_entries, page.total_pages) == (1, 1)
    entry, = page.sections[0][1]
    assert (entry["count"], entry["bind"], entry["is_equipped"]) == (count + 3, bound, False)
    assert database.read_bytes() == before


@pytest.mark.parametrize("field,value,suffix", [
    ("goods_num", 0.5, "invalid_numeric_value"),
    ("goods_num", 1.5, "invalid_numeric_value"),
    ("goods_num", "broken", "invalid_numeric_value"),
    ("goods_num", float("inf"), "invalid_numeric_value"),
    ("goods_num", float(2**63), "precision_lost_real"),
    ("bind_num", 1.5, "invalid_numeric_value"),
    ("bind_num", "broken", "invalid_numeric_value"),
    ("bind_num", float("inf"), "invalid_numeric_value"),
    ("bind_num", float(2**63), "precision_lost_real"),
])
@pytest.mark.parametrize("raw_rows", [False, True], ids=["sql-reader", "injected-rows"])
def test_query_rejects_unverifiable_counts_before_search_or_render(tmp_path, field, value, suffix, raw_rows):
    database = tmp_path / "game.db"
    with sqlite3.connect(database) as connection:
        connection.execute("CREATE TABLE back(user_id TEXT,goods_id INTEGER,goods_name TEXT,"
                           "goods_type TEXT,goods_num INTEGER,bind_num INTEGER,state INTEGER)")
        connection.execute("INSERT INTO back VALUES('u',7,'stored','装备',2,0,0)")
        connection.execute(f"UPDATE back SET {field}=?", (value,))
        connection.row_factory = sqlite3.Row
        stored_rows = [dict(row) for row in connection.execute("SELECT * FROM back WHERE user_id='u'")]
    before = database.read_bytes()
    reader = (lambda _: stored_rows) if raw_rows else BackpackRowsSqlReader(database).read
    query = BackpackQuery(reader, lambda _: {"item_type": "法器"})
    with pytest.raises(DomainError) as error:
        query.page("u", "absent")
    assert error.value.code == "currency_precision_unavailable"
    assert error.value.details == {"reason": f"{field}_{suffix}", "subject": "7", "field": field}
    assert database.read_bytes() == before


def test_missing_equipment_state_requires_an_explicit_legacy_reader():
    row = inventory_row()
    row.pop("state")
    with pytest.raises(DomainError) as error:
        build_main_backpack_sections([row], lambda _: {"item_type": "法器"})
    assert (error.value.code, error.value.details["subject"]) == ("inventory_state_unavailable", "1")


def test_query_import_and_execution_need_no_host_database_or_global_catalog():
    script = """
import sys, types
from pathlib import Path
package = types.ModuleType('nonebot_plugin_xiuxian_2')
package.__path__ = [str(Path.cwd() / 'nonebot_plugin_xiuxian_2')]
sys.modules[package.__name__] = package
class BlockHostImports:
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in {'nonebot', 'astrbot', 'flask', 'loguru'} or any(
            fullname.startswith('nonebot_plugin_xiuxian_2.' + part)
            for part in ('infrastructure', 'compatibility', 'adapters', 'paths')
        ):
            raise AssertionError(fullname)
sys.meta_path.insert(0, BlockHostImports())
from nonebot_plugin_xiuxian_2.features.back.backpack_query import BackpackQuery, BackpackRowsSqlReader
query = BackpackQuery(
    lambda owner: [dict(goods_id=1, goods_name='stored', goods_type='技能', goods_num=2, bind_num=0)],
    lambda item_id: {'item_type': '功法', 'level': '人阶下品'},
)
page = query.page('u', '功法 2')
assert (page.current_page, page.total_pages, page.total_entries) == (1, 1, 1)
assert page.sections[0][1][0]['name'] == 'stored'
assert 'nonebot_plugin_xiuxian_2.infrastructure.database' not in sys.modules
"""
    result = subprocess.run([sys.executable, "-S", "-c", script],
                            cwd=Path(__file__).resolve().parents[1],
                            text=True, capture_output=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr
