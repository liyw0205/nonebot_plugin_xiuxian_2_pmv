"""Read public mentor standings without materializing every player in Python."""
from itertools import islice
import heapq

from ...core.numeric import sqlite_int_sort_key
from ...infrastructure.database import backend
from ...infrastructure.database.player_data_manager import _decode_field
from .relation_utils import _is_none_like, _normalize_id_list, safe_int


_FIELDS = ("培养出师徒弟", "师徒传功次数", "接受传功次数")


def _graduate_key(value):
    return sqlite_int_sort_key(safe_int(_decode_field("statistics", _FIELDS[0], value)))


def _canonical_mentor_id(value):
    decoded = _decode_field("mentor", "user_id", value)
    return isinstance(value, str) and decoded is not None and str(decoded or "") == value


def _display_rows(batches, get_profiles):
    result = []
    for batch in batches:
        profiles = get_profiles([row["user_id"] for row in batch])
        for row in batch:
            profile = profiles.get(row["user_id"])
            if profile is None:
                continue
            result.append({**row, "user_name": profile["user_name"], "level": profile["level"]})
            if len(result) == 20:
                return result
    return result


def _legacy_rows(player_data, get_profiles):
    stats = player_data.get_all_fields("statistics", _FIELDS)
    mentors = player_data.get_all_fields("mentor", ("mentor_id", "apprentice_ids"))
    by_id = {str(row.get("user_id") or ""): row for row in mentors if row.get("user_id") is not None}
    ranked = []
    for row in stats:
        user_id = str(row.get("user_id", ""))
        if not user_id:
            continue
        apprentices = sum(
            1 for child in _normalize_id_list(by_id.get(user_id, {}).get("apprentice_ids"))
            if child in by_id and not _is_none_like(by_id[child].get("mentor_id"))
            and str(by_id[child].get("mentor_id")) == user_id
        )
        graduate, transmission, received = (safe_int(row.get(field)) for field in _FIELDS)
        score = graduate * 1000 + apprentices * 100 + transmission
        if score <= 0 and apprentices <= 0:
            continue
        ranked.append(dict(user_id=user_id, apprentice_count=apprentices, graduate_count=graduate,
                           transmission_count=transmission, receive_count=received, score=score))
    ranked.sort(key=lambda row: (row["graduate_count"], row["apprentice_count"],
                                  row["transmission_count"], row["receive_count"]), reverse=True)
    return _display_rows((ranked[offset:offset + 400] for offset in range(0, len(ranked), 400)), get_profiles)


def load_mentor_rank_display(player_data, get_profiles):
    """Preserve legacy decoding, reciprocal edges, ties and missing-name refill."""
    for table in ("statistics", "mentor"):
        player_data._ensure_table_exists(table)
    connection = backend.connect_readonly(player_data.database_path)
    try:
        columns = {table: set(connection.column_names(table)) for table in ("statistics", "mentor")}
        for table, available in columns.items():
            schema = connection.execute("SELECT sql FROM sqlite_master WHERE lower(name)=?", (table,)).fetchone()
            if "rowid" in {name.casefold() for name in available} or "WITHOUT ROWID" in str(schema[0]).upper():
                return _legacy_rows(player_data, get_profiles)
        if "user_id" not in columns["statistics"]:
            return []

        def field(table, name):
            return "NULL" if name not in columns[table] else backend.quote_ident(name)

        stats_fields = ",".join(field("statistics", name) for name in _FIELDS)
        original_order = connection.execute(
            f"EXPLAIN QUERY PLAN SELECT user_id,{stats_fields} FROM statistics"
        ).fetchall()
        if any("USING" in str(row[3]).upper() for row in original_order):
            return _legacy_rows(player_data, get_profiles)
        mentor_schema = connection.table_info("mentor")
        primary = [row for row in mentor_schema if row[5]]
        if (len(primary) != 1 or primary[0][1] != "user_id" or primary[0][2].upper() != "TEXT"
                or not {"mentor_id", "apprentice_ids"} <= columns["mentor"]):
            return _legacy_rows(player_data, get_profiles)
        raw = connection._raw
        raw.create_function("mentor_canonical_id", 1, _canonical_mentor_id, deterministic=True)
        if connection.execute(
            "SELECT 1 FROM mentor WHERE user_id IS NOT NULL AND NOT mentor_canonical_id(user_id) LIMIT 1"
        ).fetchone():
            return _legacy_rows(player_data, get_profiles)
        raw.create_function("mentor_graduate_key", 1, _graduate_key, deterministic=True)
        cursor = connection.execute(
            f"SELECT rowid,user_id,{stats_fields} FROM statistics "
            f"ORDER BY mentor_graduate_key({field('statistics', _FIELDS[0])}) DESC,rowid ASC"
        )
        rows, selected = iter(cursor), []
        while batch := list(islice(rows, 400)):
            decoded = [
                (position, str(_decode_field("statistics", "user_id", user)),
                 *(safe_int(_decode_field("statistics", field, value))
                   for field, value in zip(_FIELDS, values)))
                for position, user, *values in batch
            ]
            # Graduation count is the leading key; lower groups cannot enter a full top20.
            if len(selected) == 20:
                decoded = [row for row in decoded if row[2] >= selected[0][0][0]]
                if not decoded:
                    break
            mentors = player_data.get_fields_by_ids(
                "mentor", [row[1] for row in decoded], ("mentor_id", "apprentice_ids"), ensure_fields=False
            )
            apprentices = {user: _normalize_id_list(row.get("apprentice_ids")) for user, row in mentors.items()}
            children = player_data.get_fields_by_ids(
                "mentor", {child for ids in apprentices.values() for child in ids},
                ("mentor_id",), ensure_fields=False,
            )
            candidates = []
            for position, user_id, graduate, transmission, received in decoded:
                if not user_id:
                    continue
                count = sum(1 for child in apprentices.get(user_id, ()) if child in children
                            and not _is_none_like(children[child].get("mentor_id"))
                            and str(children[child].get("mentor_id")) == user_id)
                score = graduate * 1000 + count * 100 + transmission
                if score <= 0 and count <= 0:
                    continue
                key = (graduate, count, transmission, received, -position)
                if len(selected) < 20 or key > selected[0][0]:
                    candidates.append((key, dict(user_id=user_id, apprentice_count=count, graduate_count=graduate,
                                                 transmission_count=transmission, receive_count=received, score=score)))
            profiles = get_profiles([row["user_id"] for _, row in candidates]) if candidates else {}
            for key, row in candidates:
                profile = profiles.get(row["user_id"])
                if profile is not None:
                    value = (key, {**row, "user_name": profile["user_name"], "level": profile["level"]})
                    if len(selected) < 20:
                        heapq.heappush(selected, value)
                    elif key > selected[0][0]:
                        heapq.heapreplace(selected, value)
        return [row for _, row in sorted(selected, reverse=True)]
    finally:
        connection.close()
