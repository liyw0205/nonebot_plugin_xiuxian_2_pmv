from __future__ import annotations

import hashlib
import json
from contextlib import contextmanager
from datetime import date, datetime
from typing import Any, Iterable

try:
    from loguru import logger
except Exception:  # pragma: no cover
    logger = None

from ...infrastructure.filesystem.json_store import safe_json_dumps as _json_dumps
from ...infrastructure.filesystem.json_store import safe_json_loads as _json_loads
from ...core.periods import get_season_key
from .season_service import build_season_rank_key, normalize_season_mode
from ...infrastructure.database.game_storage import XiuxianDateManage
from ...infrastructure.database import DatabaseUnitOfWork, message_store
from ...core.numeric import as_int_like
from .indexed_ranking import (
    SEASON_SCORE_ORDER_INDEX, SEASON_SCORE_RANK_INDEX, rank_index_available,
)
from ...infrastructure.cache.shared_read_cache import process_read_cache, shared_snapshot_key

_sql_message_instance = None


def _sql_message():
    global _sql_message_instance
    if _sql_message_instance is None:
        _sql_message_instance = XiuxianDateManage()
    return _sql_message_instance

SeasonNow = date | datetime | None

SEASON_RANK_MODES = ("weekly", "monthly", "quarterly")
DEFAULT_SEASON_RANK_TYPES = ("交易活跃", "讨伐", "宗门贡献", "试炼", "战力")
_PERSONAL_RANK_BATCH_SIZE = 80

EVENT_SEASON_RANK_TYPES: dict[str, tuple[str, ...]] = {
    "trade_buy": ("交易活跃",),
    "trade_sell": ("交易活跃",),
    "boss_attack": ("讨伐",),
    "world_event_attack": ("讨伐",),
    "sect_task_complete": ("宗门贡献",),
    "sect_donate": ("宗门贡献",),
    "dungeon_clear": ("试炼",),
}

__all__ = [
    "DEFAULT_SEASON_RANK_TYPES",
    "SEASON_RANK_MODES",
    "add_season_rank_score",
    "ensure_season_rank_table",
    "get_top_season_rank",
    "get_user_current_season_entries",
    "get_user_season_rank",
    "record_event_season_scores",
]


def _log_warning(message: str) -> None:
    if logger:
        logger.warning(message)


def _to_int(value: Any, default: int = 0) -> int:
    return as_int_like(value, default)


def _now_text() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _normalize_modes(raw_modes: Any = None) -> tuple[str, ...]:
    if raw_modes is None:
        return SEASON_RANK_MODES
    if isinstance(raw_modes, str):
        candidates = [part.strip() for part in raw_modes.replace("，", ",").split(",")]
    elif isinstance(raw_modes, Iterable):
        candidates = list(raw_modes)
    else:
        candidates = [raw_modes]

    modes: list[str] = []
    for mode in candidates:
        normalized = normalize_season_mode(str(mode))
        if normalized not in modes:
            modes.append(normalized)
    return tuple(modes) or SEASON_RANK_MODES


def _normalize_subject(
    *,
    user_id: str | int | None,
    sect_id: str | int | None,
) -> tuple[str, int]:
    user_id_text = "" if user_id in (None, "") else str(user_id)
    sect_id_int = 0 if sect_id in (None, "") else _to_int(sect_id, 0)
    return user_id_text, sect_id_int


def ensure_season_rank_table() -> bool:
    """Verify the season-rank table; `message.001` owns the DDL.

    Returns ``False`` when the message database has not been migrated, so the
    callers degrade to "no rank data" instead of creating the table themselves.
    """
    manager = _sql_message()
    with manager.lock:
        database = getattr(manager, "database_path", None)
        if database is None:
            return message_store.table_ready(
                manager.conn,
                "season_rank",
                message_store.SEASON_RANK_COLUMNS,
            )
        version_row = manager.conn.execute("PRAGMA schema_version").fetchone()
        schema_version = int(version_row[0]) if version_row is not None else -1
        key = shared_snapshot_key(
            database, "season-rank-schema-v1", schema_version
        )
        columns = process_read_cache.get_or_load(
            key,
            database_path=database,
            ttl=60 * 60,
            snapshot=True,
            loader=lambda: message_store.table_columns(manager.conn, "season_rank"),
        )
    return bool(columns) and all(
        name.casefold() in columns for name in message_store.SEASON_RANK_COLUMNS
    )


def _build_rank_identity(
    rank_type: str,
    mode: str = "monthly",
    now: SeasonNow = None,
) -> tuple[str, str, str]:
    normalized_mode = normalize_season_mode(mode)
    period_key = get_season_key(now=now, mode=normalized_mode)
    rank_key = build_season_rank_key(rank_type, normalized_mode, now=now)
    return rank_key, normalized_mode, period_key


def add_season_rank_score(
    *,
    rank_type: str,
    score: int,
    mode: str = "monthly",
    user_id: str | int | None = None,
    sect_id: str | int | None = None,
    extra: dict[str, Any] | None = None,
    event_id: str | None = None,
    now: SeasonNow = None,
) -> dict[str, Any] | None:
    score_value = _to_int(score)
    if score_value <= 0:
        return None

    rank_type_text = str(rank_type or "").strip()
    if not rank_type_text:
        return None

    user_id_text, sect_id_int = _normalize_subject(user_id=user_id, sect_id=sect_id)
    if not user_id_text and not sect_id_int:
        return None

    if not ensure_season_rank_table():
        return None
    rank_key, normalized_mode, period_key = _build_rank_identity(rank_type_text, mode, now)
    extra_text = _json_dumps(extra, {})
    updated_at = _now_text()

    if event_id:
        from ...paths import get_paths

        event_payload = json.dumps(
            {
                "rank_key": rank_key,
                "rank_type": rank_type_text,
                "score": score_value,
                "user_id": user_id_text,
                "sect_id": sect_id_int,
            },
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        payload_hash = hashlib.sha256(event_payload.encode("utf-8")).hexdigest()
        with DatabaseUnitOfWork(get_paths().game_db, immediate=True) as uow:
            receipt = uow.query_one(
                "SELECT payload_hash FROM season_rank_event_receipts WHERE event_id=?",
                (str(event_id),),
            )
            if receipt is not None:
                if str(receipt["payload_hash"]) != payload_hash:
                    raise ValueError(f"season score event payload conflict: {event_id}")
                return {
                    "rank_key": rank_key,
                    "mode": normalized_mode,
                    "period_key": period_key,
                    "rank_type": rank_type_text,
                    "user_id": user_id_text,
                    "sect_id": sect_id_int,
                    "score": score_value,
                    "replayed": True,
                }
            cursor = uow.execute(
                "UPDATE season_rank SET score=CAST(COALESCE(score,0) AS REAL)+CAST(? AS REAL),"
                "extra=?,updated_at=? WHERE rank_key=? AND user_id=? AND sect_id=?",
                (score_value, extra_text, updated_at, rank_key, user_id_text, sect_id_int),
            )
            if cursor.rowcount <= 0:
                uow.execute(
                    "INSERT INTO season_rank(rank_key,mode,period_key,rank_type,user_id,sect_id,"
                    "score,extra,updated_at) VALUES(?,?,?,?,?,?,?,?,?)",
                    (
                        rank_key, normalized_mode, period_key, rank_type_text,
                        user_id_text, sect_id_int, score_value, extra_text, updated_at,
                    ),
                )
            uow.execute(
                "INSERT INTO season_rank_event_receipts(event_id,payload_hash,created_at) VALUES(?,?,?)",
                (str(event_id), payload_hash, updated_at),
            )
        return {
            "rank_key": rank_key,
            "mode": normalized_mode,
            "period_key": period_key,
            "rank_type": rank_type_text,
            "user_id": user_id_text,
            "sect_id": sect_id_int,
            "score": score_value,
        }

    with _sql_message().lock:
        cur = _sql_message().conn.cursor()
        cur.execute(
            """
            UPDATE season_rank
            SET score=CAST(COALESCE(score,0) AS REAL)+CAST(%s AS REAL),
                extra = %s,
                updated_at = %s
            WHERE rank_key = %s AND user_id = %s AND sect_id = %s
            """,
            (score_value, extra_text, updated_at, rank_key, user_id_text, sect_id_int),
        )
        if cur.rowcount <= 0:
            cur.execute(
                """
                INSERT INTO season_rank (
                    rank_key, mode, period_key, rank_type,
                    user_id, sect_id, score, extra, updated_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    rank_key,
                    normalized_mode,
                    period_key,
                    rank_type_text,
                    user_id_text,
                    sect_id_int,
                    score_value,
                    extra_text,
                    updated_at,
                ),
            )
        _sql_message()._commit_write()

    return {
        "rank_key": rank_key,
        "mode": normalized_mode,
        "period_key": period_key,
        "rank_type": rank_type_text,
        "user_id": user_id_text,
        "sect_id": sect_id_int,
        "score": score_value,
    }


def _hydrate_rank_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    hydrated: list[dict[str, Any]] = []
    for index, row in enumerate(rows, 1):
        next_row = dict(row)
        next_row["rank"] = index
        next_row["score"] = _to_int(next_row.get("score"))
        next_row["extra_data"] = _json_loads(next_row.get("extra"), {})
        hydrated.append(next_row)
    return hydrated


@contextmanager
def _season_rank_reader(spec):
    manager = _sql_message()
    database = getattr(manager, "database_path", None)
    factory = getattr(manager, "_repository_read_connection", None)
    if database is None or not callable(factory):
        yield False, manager._read_query
        return
    # The proof and business query must inspect the same open database file,
    # including readers retained across an atomic pathname replacement.
    with factory() as connection:
        indexed = rank_index_available(connection, database, spec)

        def read(sql, params=(), *, dict_row=True):
            cursor = connection.cursor()
            try:
                cursor.execute(sql, params)
                columns = [column[0] for column in cursor.description]
                return [dict(zip(columns, row)) for row in cursor.fetchall()]
            finally:
                cursor.close()

        yield indexed, read


def get_top_season_rank(
    rank_type: str,
    mode: str = "monthly",
    *,
    limit: int = 10,
    now: SeasonNow = None,
) -> list[dict[str, Any]]:
    if not ensure_season_rank_table():
        return []
    rank_type_text = str(rank_type or "").strip()
    if not rank_type_text:
        return []

    rank_key, _, _ = _build_rank_identity(rank_type_text, mode, now)
    limit_value = max(1, min(_to_int(limit, 10), 100))
    manager = _sql_message()

    def load_rows():
        with _season_rank_reader(SEASON_SCORE_ORDER_INDEX) as (indexed_order, read):
            return _load_top_season_rank(read, indexed_order, rank_key, limit_value)

    database = getattr(manager, "database_path", None)
    if database is None:
        return load_rows()
    key = shared_snapshot_key(
        database, "season-rank-v1", rank_key, limit_value
    )
    return process_read_cache.get_or_load(
        key,
        database_path=database,
        ttl=60 * 60,
        loader=load_rows,
        snapshot=True,
    )


def _load_top_season_rank(read, indexed_order, rank_key, limit_value):
    order_key = (
        SEASON_SCORE_ORDER_INDEX.key.replace('"score"', 'r."score"')
        if indexed_order
        else "xiuxian_int_text(r.score) COLLATE xiuxian_integer"
    )
    # The legacy rank-key primary-index traversal resolves otherwise equal
    # score/time rows by subject, then sect. Keep that order explicitly.
    tie_order = ", r.user_id ASC, r.sect_id ASC" if indexed_order else ""
    rows = read(
        """
            SELECT
                r.rank_key,
                r.mode,
                r.period_key,
                r.rank_type,
                r.user_id,
                r.sect_id,
                r.score,
                r.extra,
                r.updated_at,
                COALESCE(u.user_name, r.user_id) AS user_name,
                COALESCE(s.sect_name, CAST(r.sect_id AS TEXT)) AS sect_name
            FROM season_rank AS r
            LEFT JOIN user_xiuxian AS u ON u.user_id = r.user_id AND r.user_id <> ''
            LEFT JOIN sects AS s ON s.sect_id = r.sect_id AND r.sect_id <> 0
            WHERE r.rank_key = %s
            ORDER BY {order_key} DESC, r.updated_at ASC{tie_order}
            LIMIT %s
        """.format(order_key=order_key, tie_order=tie_order),
        (rank_key, limit_value),
        dict_row=True,
    )
    return _hydrate_rank_rows(rows)


def get_user_season_rank(
    user_id: str | int,
    rank_type: str,
    mode: str = "monthly",
    *,
    now: SeasonNow = None,
) -> dict[str, Any] | None:
    if not ensure_season_rank_table():
        return None
    rank_type_text = str(rank_type or "").strip()
    if not rank_type_text:
        return None

    rank_key, _, _ = _build_rank_identity(rank_type_text, mode, now)
    return _read_live_user_ranks(str(user_id), (rank_key,)).get(rank_key)


def _read_live_user_ranks(
    user_id: str,
    rank_keys: Iterable[str],
) -> dict[str, dict[str, Any]]:
    keys = tuple(dict.fromkeys(rank_keys))
    if not keys:
        return {}
    with _season_rank_reader(SEASON_SCORE_RANK_INDEX) as (indexed, read):
        return _read_live_user_rank_batch(user_id, keys, indexed, read)


def _read_live_user_rank_batch(user_id, keys, indexed, read):
    result: dict[str, dict[str, Any]] = {}
    target_tie = ", r.sect_id ASC" if indexed else ""
    comparison = "xiuxian_int_cmp(ranked.score, targets._rank_score) > 0"
    if indexed:
        key = SEASON_SCORE_RANK_INDEX.key.replace('"score"', 'ranked."score"')
        comparison = f"{key} > xiuxian_int_sort_key_compact(targets._rank_score)"
    for start in range(0, len(keys), _PERSONAL_RANK_BATCH_SIZE):
        branches: list[str] = []
        params: list[Any] = []
        for ordinal, rank_key in enumerate(keys[start:start + _PERSONAL_RANK_BATCH_SIZE]):
            branches.append(
                f"""
                SELECT {ordinal} AS _rank_ordinal, selected.*,
                    COALESCE(xiuxian_int_text(selected.score), '0') AS _rank_score
                FROM (
                    SELECT
                        r.rank_key, r.mode, r.period_key, r.rank_type,
                        r.user_id, r.sect_id, r.score, r.extra, r.updated_at,
                        COALESCE(u.user_name, r.user_id) AS user_name
                    FROM season_rank AS r
                    LEFT JOIN user_xiuxian AS u
                        ON u.user_id = r.user_id AND r.user_id <> ''
                    WHERE r.rank_key = %s AND r.user_id = %s
                    ORDER BY xiuxian_int_text(r.score) COLLATE xiuxian_integer DESC,
                        r.updated_at ASC{target_tie}
                    LIMIT 1
                ) AS selected
                """
            )
            params.extend((rank_key, user_id))
        # Keep each selected score and its exact competition rank in one live
        # SQL snapshot; bounded branches retain legacy duplicate-row selection.
        sql = """
            WITH targets AS MATERIALIZED ({branches})
            SELECT targets.*, (
                SELECT COUNT(1) + 1 FROM season_rank AS ranked
                WHERE ranked.rank_key = targets.rank_key
                    AND {comparison}
            ) AS rank
            FROM targets
            ORDER BY _rank_ordinal
        """.format(branches=" UNION ALL ".join(branches), comparison=comparison)
        rows = read(sql, tuple(params), dict_row=True)
        for row in rows:
            hydrated = dict(row)
            requested_key = keys[start + hydrated.pop("_rank_ordinal")]
            hydrated.pop("_rank_score", None)
            hydrated["rank"] = _to_int(hydrated.get("rank"), 1)
            hydrated["score"] = _to_int(hydrated.get("score"))
            hydrated["extra_data"] = _json_loads(hydrated.get("extra"), {})
            result[requested_key] = hydrated
    return result


def get_user_current_season_entries(
    user_id: str | int,
    *,
    modes: Iterable[str] | None = None,
    rank_types: Iterable[str] | None = None,
    now: SeasonNow = None,
) -> list[dict[str, Any]]:
    selected_types = tuple(rank_types) if rank_types else DEFAULT_SEASON_RANK_TYPES
    selected_modes = _normalize_modes(modes)
    if not selected_types or not ensure_season_rank_table():
        return []
    rank_keys: list[str] = []
    for mode in selected_modes:
        for rank_type in selected_types:
            rank_type_text = str(rank_type or "").strip()
            if rank_type_text:
                rank_keys.append(_build_rank_identity(rank_type_text, mode, now)[0])
    rows = _read_live_user_ranks(str(user_id), rank_keys)
    result: list[dict[str, Any]] = []
    for key in rank_keys:
        if key in rows:
            row = dict(rows[key])
            row["extra_data"] = _json_loads(row.get("extra"), {})
            result.append(row)
    return result


def _score_from_event(event_key: str, amount: int, meta: dict[str, Any]) -> int:
    if event_key in {"trade_buy", "trade_sell"}:
        return abs(_to_int(meta.get("stone_delta"))) or amount
    if event_key in {"sect_task_complete", "sect_donate"}:
        return abs(_to_int(meta.get("sect_contribution_delta"))) or amount
    return amount


def _iter_explicit_score_items(raw_scores: Any, amount: int) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    if isinstance(raw_scores, dict):
        for rank_type, value in raw_scores.items():
            if isinstance(value, dict):
                item = dict(value)
                item.setdefault("rank_type", rank_type)
                item.setdefault("score", item.get("amount", amount))
            else:
                item = {"rank_type": rank_type, "score": value}
            items.append(item)
        return items

    if isinstance(raw_scores, (list, tuple, set)):
        for value in raw_scores:
            if isinstance(value, dict):
                item = dict(value)
                item.setdefault("score", item.get("amount", amount))
                items.append(item)
            elif isinstance(value, (list, tuple)) and value:
                item = {"rank_type": value[0], "score": value[1] if len(value) > 1 else amount}
                items.append(item)
            elif value:
                items.append({"rank_type": value, "score": amount})
    return items


def _build_event_score_items(
    event_key: str,
    amount: int,
    meta: dict[str, Any],
) -> list[dict[str, Any]]:
    raw_scores = meta.get("season_scores")
    explicit_items = _iter_explicit_score_items(raw_scores, amount) if raw_scores is not None else []
    if explicit_items:
        return explicit_items

    score = _score_from_event(event_key, amount, meta)
    return [
        {"rank_type": rank_type, "score": score}
        for rank_type in EVENT_SEASON_RANK_TYPES.get(event_key, ())
    ]


def record_event_season_scores(
    user_id: str | int,
    event_key: str,
    amount: int = 1,
    meta: dict[str, Any] | None = None,
    *,
    idempotency_key: str | None = None,
    now: SeasonNow = None,
) -> list[dict[str, Any]]:
    meta = meta or {}
    if meta.get("skip_season_rank") is True:
        return []

    amount_value = max(0, _to_int(amount, 1))
    if amount_value <= 0:
        return []

    event_key_text = str(event_key)
    entries: list[dict[str, Any]] = []
    for item in _build_event_score_items(event_key_text, amount_value, meta):
        rank_type = str(item.get("rank_type") or item.get("type") or "").strip()
        score = _to_int(item.get("score"), amount_value)
        if not rank_type or score <= 0:
            continue

        target = str(item.get("target") or "").strip().lower()
        item_user_id: str | int | None = item.get("user_id", user_id)
        item_sect_id: str | int | None = None
        if target == "sect" or (item.get("sect_id") not in (None, "") and item.get("user_id") in (None, "")):
            item_user_id = None
            item_sect_id = item.get("sect_id", meta.get("sect_id"))

        extra = {
            "event_key": event_key_text,
            "amount": amount_value,
            "source": meta.get("source"),
            "action": meta.get("action"),
            "sect_id": meta.get("sect_id"),
        }
        item_extra = item.get("extra")
        if isinstance(item_extra, dict):
            extra.update(item_extra)

        for mode in _normalize_modes(item.get("modes", item.get("mode"))):
            try:
                entry = add_season_rank_score(
                    rank_type=rank_type,
                    score=score,
                    mode=mode,
                    user_id=item_user_id,
                    sect_id=item_sect_id,
                    extra=extra,
                    event_id=(f"{idempotency_key}:{_build_rank_identity(rank_type, mode, now)[0]}" if idempotency_key else None),
                    now=now,
                )
                if entry:
                    entries.append(entry)
            except Exception as exc:
                if idempotency_key:
                    raise
                _log_warning(
                    f"记录赛季积分失败：user_id={user_id}, event={event_key_text}, "
                    f"rank_type={rank_type}, mode={mode}, error={exc}"
                )
    return entries
