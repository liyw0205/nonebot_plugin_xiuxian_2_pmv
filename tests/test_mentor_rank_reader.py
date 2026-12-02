"""Compare bounded standings against the original complete relationship oracle."""
import json
import random
import sqlite3
from unittest.mock import patch

import pytest

from nonebot_plugin_xiuxian_2.features.buff.mentor_rank_repository import load_mentor_rank_display
from nonebot_plugin_xiuxian_2.features.buff.relation_utils import _is_none_like, _normalize_id_list, safe_int
from tests.test_partner_rank_index import manager_at


FIELDS = ("培养出师徒弟", "师徒传功次数", "接受传功次数")


def original_display(manager, profiles):
    stats = manager.get_all_fields("statistics", FIELDS)
    mentors = {str(row.get("user_id") or ""): row for row in manager.get_all_fields(
        "mentor", ("mentor_id", "apprentice_ids")) if row.get("user_id") is not None}
    rows = []
    for row in stats:
        user = str(row.get("user_id", ""))
        if not user:
            continue
        apprentices = sum(1 for child in _normalize_id_list(mentors.get(user, {}).get("apprentice_ids"))
                          if child in mentors and not _is_none_like(mentors[child].get("mentor_id"))
                          and str(mentors[child].get("mentor_id")) == user)
        graduate, transmission, received = [safe_int(row.get(field)) for field in FIELDS]
        score = graduate * 1000 + apprentices * 100 + transmission
        if score <= 0 and apprentices <= 0:
            continue
        rows.append(dict(user_id=user, apprentice_count=apprentices, graduate_count=graduate,
                         transmission_count=transmission, receive_count=received, score=score))
    rows.sort(key=lambda row: (row["graduate_count"], row["apprentice_count"],
                               row["transmission_count"], row["receive_count"]), reverse=True)
    return [{**row, **profiles[row["user_id"]]} for row in rows if row["user_id"] in profiles][:20]


def create_database(path, layout="normal"):
    primary = "PRIMARY KEY" if layout != "duplicates" else ""
    shadow = ",rowid TEXT" if layout == "shadow-rowid" else ""
    suffix = " WITHOUT ROWID" if layout == "without-rowid" else ""
    with sqlite3.connect(path) as db:
        db.execute(f'CREATE TABLE statistics(user_id TEXT {primary},"{FIELDS[0]}","{FIELDS[1]}","{FIELDS[2]}"{shadow}){suffix}')
        db.execute(f"CREATE TABLE mentor(user_id TEXT {primary},mentor_id,apprentice_ids{shadow}){suffix}")


@pytest.mark.parametrize("layout", ["normal", "duplicates", "without-rowid", "shadow-rowid", "encoded-ids"])
def test_full_results_match_original_for_dirty_values_edges_and_legacy_layouts(tmp_path, layout):
    create_database(tmp_path / "player.db", "normal" if layout == "encoded-ids" else layout)
    rng = random.Random(39001)
    values = [None, "", "bad", "null", "true", "false", '"12"', '"1e45"', "[]", "{}",
              "-1", "-2000", str(10**45 + 1), "1e45", b"123", b"\xff", 2.9, "NaN"]
    users = [f"player-{i:04}" for i in range(160)]
    if layout == "encoded-ids":
        users[:12] = ["0", "1", "null", "true", '"1"', '"player-0000"', "1e2", "0001", "[]", "{}", "false", "None"]
    with sqlite3.connect(tmp_path / "player.db") as db:
        for index, user in enumerate(users):
            graduate, transmission, received = (rng.choice(values) for _ in FIELDS)
            db.execute('INSERT INTO statistics(user_id,"培养出师徒弟","师徒传功次数","接受传功次数") VALUES(?,?,?,?)',
                       (user, graduate, transmission, received))
            parent = users[index - index % 4] if index % 4 else None
            children = users[index + 1:index + 4] if not index % 4 else []
            if children:
                children += [children[0], "missing", None, "null", ""]
            encoded = json.dumps(children)
            if index % 12 == 0:
                encoded = json.dumps(encoded)
            elif index % 12 == 4:
                encoded = ",".join(str(child) for child in children)
            db.execute("INSERT INTO mentor(user_id,mentor_id,apprentice_ids) VALUES(?,?,?)", (user, parent, encoded))
        if layout == "duplicates":
            db.execute("INSERT INTO mentor VALUES(?,?,?)", (users[1], "wrong-parent", "[]"))
            db.execute("INSERT INTO statistics VALUES(?,?,?,?)", (users[3], "10", "20", "30"))
    with manager_at(tmp_path) as manager:
        profiles = {str(row["user_id"]): dict(user_name=f"name-{index}", level="realm")
                    for index, row in enumerate(manager.get_all_fields("statistics", ())) if index % 7}
        expected = original_display(manager, profiles)
        assert load_mentor_rank_display(manager, lambda ids: {user: profiles[user] for user in ids if user in profiles}) == expected


def test_bounded_reader_refills_missing_profiles_and_keeps_all_ties(tmp_path):
    create_database(tmp_path / "player.db")
    with sqlite3.connect(tmp_path / "player.db") as db:
        db.executemany('INSERT INTO statistics VALUES(?,?,?,?)',
                       ((f"p{i:04}", "10" if i < 900 else "0", str(i % 3), str(i % 5)) for i in range(1600)))
        db.executemany("INSERT INTO mentor VALUES(?,?,?)", ((f"p{i:04}", None, "[]") for i in range(1600)))
    profiles = {f"p{i:04}": dict(user_name=f"name-{i}", level="realm") for i in range(800, 1600)}
    with manager_at(tmp_path) as manager:
        expected = original_display(manager, profiles)
        requested = []

        def lookup(ids):
            assert len(ids) <= 400
            requested.extend(ids)
            return {user: profiles[user] for user in ids if user in profiles}

        changes = manager.conn._raw.total_changes
        with patch.object(manager, "get_all_fields", side_effect=AssertionError("full materialization")):
            actual = load_mentor_rank_display(manager, lookup)
        assert actual == expected and len(actual) == 20
        assert any(user.startswith("p08") for user in requested)
        assert max(int(user[1:]) for user in requested) < 1200
        assert manager.conn._raw.total_changes == changes
        with sqlite3.connect(tmp_path / "player.db") as db:
            db.execute('UPDATE statistics SET "培养出师徒弟"=? WHERE user_id=?', (str(10**45 + 1), "p1599"))
        assert load_mentor_rank_display(manager, lookup)[0]["user_id"] == "p1599"


def test_duplicate_apprentices_require_a_reciprocal_parent_and_negative_score_is_retained(tmp_path):
    create_database(tmp_path / "player.db")
    with sqlite3.connect(tmp_path / "player.db") as db:
        db.executemany("INSERT INTO statistics VALUES(?,?,?,?)", [("parent", "-2", "0", "0"), ("solo", "0", "1", "0")])
        db.executemany("INSERT INTO mentor VALUES(?,?,?)", [
            ("parent", None, '["child","child","wrong","orphan","missing"]'),
            ("child", "parent", "[]"), ("wrong", "other", "[]"), ("orphan", "null", "[]")])
    profiles = {user: dict(user_name=user, level="realm") for user in ("parent", "solo")}
    with manager_at(tmp_path) as manager:
        rows = load_mentor_rank_display(manager, lambda ids: {user: profiles[user] for user in ids if user in profiles})
        assert rows == original_display(manager, profiles)
        assert rows[1]["apprentice_count"] == 2 and rows[1]["score"] == -1800


@pytest.mark.parametrize("schema", ["empty", "partial", "case-columns", "covering-index"])
def test_missing_fields_and_original_index_scan_order_are_compatible(tmp_path, schema):
    if schema != "empty":
        with sqlite3.connect(tmp_path / "player.db") as db:
            if schema == "partial":
                db.execute('CREATE TABLE statistics(user_id TEXT PRIMARY KEY,"师徒传功次数" TEXT)')
                db.execute("INSERT INTO statistics VALUES('p','1')")
                db.execute("CREATE TABLE mentor(user_id TEXT PRIMARY KEY)")
            elif schema == "case-columns":
                db.execute('CREATE TABLE statistics(USER_ID TEXT PRIMARY KEY,"培养出师徒弟" TEXT)')
                db.execute("INSERT INTO statistics VALUES('p','1')")
                db.execute("CREATE TABLE mentor(user_id TEXT PRIMARY KEY)")
            else:
                db.execute('CREATE TABLE statistics(user_id TEXT,"培养出师徒弟","师徒传功次数","接受传功次数",extra TEXT)')
                db.executemany("INSERT INTO statistics VALUES(?,?,?,?,?)", ((f"p{100-i}", 1, 1, 1, "large" * 1000) for i in range(60)))
                db.execute('CREATE INDEX covering ON statistics(user_id,"培养出师徒弟","师徒传功次数","接受传功次数")')
                db.execute("CREATE TABLE mentor(user_id TEXT PRIMARY KEY,mentor_id TEXT,apprentice_ids TEXT)")
    with manager_at(tmp_path) as manager:
        profiles = {"p": dict(user_name="p", level="realm"), **{f"p{i}": dict(user_name=str(i), level="realm") for i in range(101)}}
        assert load_mentor_rank_display(manager, lambda ids: {user: profiles[user] for user in ids if user in profiles}) == original_display(manager, profiles)
