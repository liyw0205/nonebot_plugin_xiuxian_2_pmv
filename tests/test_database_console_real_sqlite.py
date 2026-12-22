from __future__ import annotations

import pytest
import nonebot
import tests

nonebot.init()
from nonebot_plugin_xiuxian_2.adapters.web import core, database, server as _web_server
from nonebot_plugin_xiuxian_2.features.database_console.application import DatabaseConsoleApplication
from nonebot_plugin_xiuxian_2.features.database_console.repository import DatabaseConsoleRepository
from nonebot_plugin_xiuxian_2.infrastructure.database import backend


@pytest.fixture
def console(tmp_path):
    path = tmp_path / "console.db"
    huge = 10**45 + 123
    with backend.connection(path) as connection:
        connection.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, user_name TEXT, stone INTEGER, rate REAL)")
        connection.execute("INSERT INTO users VALUES (1, %s, xiuxian_int_store(%s), 1.5)", ["000123", str(huge)])
        connection.execute("INSERT INTO users VALUES (2, 'other', 7, 0.5)")
        connection.execute("CREATE TABLE compound (first TEXT, second TEXT, amount INTEGER, PRIMARY KEY(first, second))")
        connection.execute("INSERT INTO compound VALUES ('user_with_underscore', 'card/with_underscore', 3)")
        connection.execute("CREATE TABLE readonly_rows (note TEXT)")
        connection.execute("INSERT INTO readonly_rows VALUES ('sample')")
        connection.commit()
    catalog = {"test": {"path": path, "tables": core.get_database_tables(path)}}
    repository = DatabaseConsoleRepository(
        tables_provider=lambda: catalog, dynamic_table_providers=(),
        database_tables_provider=core.get_database_tables,
        connection_factory=core.get_db_connection, execute_sql=core.execute_sql,
        sql_ident=core.sql_ident, sql_like_text=core.sql_like_text,
    )
    return DatabaseConsoleApplication(repository), path, catalog, huge


def test_pagination_clamps_out_of_range_and_keeps_total(console):
    app, path, _, huge = console
    result = app.table_data(path, "users", page=999, per_page=1)
    assert (result["total"], result["page"], result["total_pages"]) == (2, 2, 2)
    assert result["data"][0]["id"] == "2"
    exact = app.table_data(path, "users", search_field="stone", search_value=str(huge), search_condition="exact")
    assert exact["total"] == 1
    assert exact["data"][0]["id"] == "1"


def test_filters_cover_names_ids_and_exact_large_numbers(console):
    app, path, _, huge = console
    assert app.table_data(path, "users", search_value="000123")["total"] == 1
    assert app.table_data(path, "users", search_field="id", search_value="2", search_condition="exact")["total"] == 1
    assert app.table_data(path, "users", search_field="stone", search_value=str(huge - 1), search_condition=">")["total"] == 1
    assert app.table_data(path, "users", search_field="rate", search_value="1", search_condition=">")["total"] == 1
    assert app.table_data(path, "users", search_field="stone", search_value="NaN", search_condition=">")["error"] == "搜索值必须是数值"


def test_edit_and_batch_preserve_exact_integers_and_text(console):
    app, path, catalog, huge = console
    fields = catalog["test"]["tables"]["users"]["fields"]
    assert app.update_row(path, "users", fields, {"id": "1"}, {"stone": str(huge + 1), "user_name": "001e2"})["success"]
    row = app.read_row(path, "users", {"id": "1"})
    assert row["user_name"] == "001e2"
    assert int(row["stone"]) == huge + 1
    assert app.table_data(path, "users", search_field="id", search_value="1", search_condition="exact")["data"][0]["user_name"] == "001e2"
    result = app.batch_edit("users", {"batch_field": "stone", "operation": "add", "value": "1",
                                      "search_field": "id", "search_value": "1", "search_condition": "exact"})
    assert result["success"]
    assert int(app.read_row(path, "users", {"id": "1"})["stone"]) == huge + 2
    result = app.update_row(path, "users", fields, {"id": "999"}, {"stone": "5"})
    assert not result["success"]


def test_compound_key_roundtrip_is_unambiguous_and_keyless_tables_are_readonly(console):
    app, _, catalog, _ = console
    info = catalog["test"]["tables"]["compound"]
    row = {"first": "user_with_underscore", "second": "card/with_underscore"}
    key = app.row_identifier(info, row)
    assert app.row_key("compound", info, key)[0] == row
    assert app.row_identifier({"primary_key": None}, {"note": "sample"}) is None
    with pytest.raises(ValueError, match="主键"):
        app.row_key("compound", info, "key.invalid")


def test_real_database_routes_keep_return_context_and_render_compound_links(console, monkeypatch):
    _, _, catalog, _ = console
    monkeypatch.setattr(core, "ADMIN_IDS", {"test-admin"})
    monkeypatch.setattr(database, "get_tables", lambda: catalog)
    core.app.config.update(TESTING=True, SECRET_KEY="database-console-real-tests")
    client = core.app.test_client()
    with client.session_transaction() as session:
        session["admin_id"] = "test-admin"
        session["_csrf_token"] = "test-csrf"
    response = client.get("/table/compound?page=2&per_page=10")
    assert response.status_code == 200
    html = response.get_data(as_text=True)
    assert "/table/compound/key." in html
    assert "return_to=" in html
    assert "只读" in client.get("/table/readonly_rows").get_data(as_text=True)
    response = client.post("/table/users/1", data={"action": "update", "stone": str(10**60 + 9)}, headers={"X-CSRF-Token": "test-csrf"})
    assert response.get_json()["success"]
