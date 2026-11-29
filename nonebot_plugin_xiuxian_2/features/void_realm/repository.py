"""Atomic owner-scoped save, unlock and receipt, using the existing SQLite UOW."""

import json
from hashlib import sha256
from pathlib import Path

from ...infrastructure.database import DatabaseUnitOfWork
from .content import EQUIPMENT, IDENTITIES, ITEMS, SKILLS, TITLES
from .schemas import Rejection
from .run import Gain, Run

MAX_STATE_BYTES = 1024 * 1024


def encode(value):
    result = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)
    if len(result.encode("utf-8")) > MAX_STATE_BYTES:
        raise Rejection("saved_state_size_limit")
    return result


class VoidRealmRepository:
    def __init__(self, database: str | Path):
        self.database = Path(database)

    def _uow(self, writable=False):
        if not self.database.is_file():
            raise Rejection("void_realm_schema_missing")
        return DatabaseUnitOfWork(self.database, read_only=not writable, immediate=writable,
                                  require_exists=True, timeout=5)

    def require_schema(self, uow):
        expected = {"void_realm_runs", "void_realm_catalog", "void_realm_operations", "void_realm_profiles"}
        tables = {r["name"] for r in uow.query_all("SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'void_realm_%'")}
        if not expected <= tables:
            raise Rejection("void_realm_schema_missing")

    def _decode_run(self, row, owner):
        if row is None:
            return None
        try:
            run = Run.from_dict(json.loads(row["state_json"]))
        except (ValueError, TypeError, KeyError) as exc:
            raise Rejection("run_save_corrupt", str(row["run_id"])) from exc
        if run.owner != owner or row["owner"] != owner or run.id != row["run_id"]:
            raise Rejection("wrong_owner", str(row["run_id"]))
        return run, int(row["version"])

    def active(self, owner):
        with self._uow() as uow:
            self.require_schema(uow)
            row = uow.query_one("SELECT * FROM void_realm_runs WHERE owner=? AND json_extract(state_json,'$.phase')<>'terminal'", (owner,))
            return self._decode_run(row, owner)

    def get_run(self, owner, run_id):
        with self._uow() as uow:
            self.require_schema(uow)
            row = uow.query_one("SELECT * FROM void_realm_runs WHERE run_id=?", (run_id,))
            if row is None:
                raise Rejection("run_missing", run_id)
            return self._decode_run(row, owner)

    def catalog(self, owner):
        with self._uow() as uow:
            self.require_schema(uow)
            return [dict(r) for r in uow.query_all("SELECT kind,definition,rank FROM void_realm_catalog WHERE owner=? ORDER BY kind,definition", (owner,))]

    def records(self, owner, limit=10):
        with self._uow() as uow:
            self.require_schema(uow)
            return [json.loads(r["summary"]) for r in uow.query_all(
                "SELECT json_extract(state_json,'$.summary') AS summary FROM void_realm_runs WHERE owner=? AND json_extract(state_json,'$.phase')='terminal' ORDER BY updated_at DESC,run_id LIMIT ?", (owner, min(50, max(1, limit))))]

    def receipt(self, owner, operation):
        with self._uow() as uow:
            self.require_schema(uow)
            row = uow.query_one("SELECT request_json,result_json FROM void_realm_operations WHERE owner=? AND operation=?", (owner, operation))
            return None if row is None else (json.loads(row["request_json"]), json.loads(row["result_json"]))

    def profile(self, owner):
        with self._uow() as uow:
            self.require_schema(uow)
            row = uow.query_one("SELECT display_title FROM void_realm_profiles WHERE owner=?", (owner,))
            return row["display_title"] if row else ""

    def display_title(self, owner, operation, title, now, input_text=""):
        expected = []

        def verify(uow):
            row = uow.query_one("SELECT display_title FROM void_realm_profiles WHERE owner=?", (owner,))
            if row is None or row["display_title"] != expected[0]:
                raise Rejection("title_save_projection_changed", title)

        def apply(active, uow):
            if title:
                if title not in TITLES or not uow.query_one("SELECT 1 FROM void_realm_catalog WHERE owner=? AND kind='title' AND definition=?", (owner, title)):
                    raise Rejection("title_not_unlocked", title)
            cursor = uow.execute("INSERT INTO void_realm_profiles(owner,display_title) VALUES (?,?) ON CONFLICT(owner) DO UPDATE SET display_title=excluded.display_title", (owner, title))
            if cursor.rowcount != 1:
                raise Rejection("title_save_rejected", title)
            expected.append(title)
            verify(uow)
            return [], [], {"status": "success", "title": title}

        return self.operate(owner, operation, {"command": "display_title", "args": {"title": title, "_input": input_text}}, now, apply, verify)

    def leaderboard(self, dimensions, limit=20, namespace=""):
        allowed = ("content_version", "rules_version", "map_profile", "difficulty", "identity", "risk_stages")
        if set(dimensions) != set(allowed):
            raise Rejection("leaderboard_dimension_invalid")
        where = " AND ".join(f"json_extract(state_json,'$.summary.{key}')=?" for key in allowed)
        with self._uow() as uow:
            self.require_schema(uow)
            rows = uow.query_all(
                "SELECT owner,MAX(CAST(json_extract(state_json,'$.summary.score') AS INTEGER)) AS score FROM void_realm_runs WHERE json_extract(state_json,'$.phase')='terminal' AND json_extract(state_json,'$.summary.score') IS NOT NULL AND substr(owner,1,?)=? AND " + where + " GROUP BY owner ORDER BY score DESC,owner LIMIT ?",
                (len(namespace), namespace, *[dimensions[k] for k in allowed], min(50, max(1, limit))))
            result, previous, rank = [], None, 0
            for position, row in enumerate(rows, 1):
                if row["score"] != previous:
                    rank = position
                previous = row["score"]
                result.append({"owner": row["owner"], "score": row["score"], "rank": rank})
            return result

    def _save(self, uow, run, old_version, now):
        payload = encode(run.to_dict())
        version = old_version + 1
        if old_version:
            cursor = uow.execute("UPDATE void_realm_runs SET version=?,state_json=?,updated_at=? WHERE run_id=? AND owner=? AND version=?",
                                 (version, payload, now, run.id, run.owner, old_version))
        else:
            cursor = uow.execute("INSERT INTO void_realm_runs(run_id,owner,version,state_json,created_at,updated_at) VALUES (?,?,?,?,?,?)",
                                 (run.id, run.owner, version, payload, now, now))
        if cursor.rowcount != 1:
            raise Rejection("run_save_rejected", run.id)
        actual = uow.query_one("SELECT * FROM void_realm_runs WHERE run_id=?", (run.id,))
        if actual is None or (actual["owner"], actual["version"], actual["state_json"], actual["updated_at"]) != (run.owner, version, payload, now):
            raise Rejection("run_save_projection_changed", run.id)
        return version

    def _gain(self, uow, owner, run_id, operation, gain: Gain):
        definitions = {"identity": IDENTITIES, "skill": SKILLS, "equipment": EQUIPMENT,
                       "item": ITEMS, "title": TITLES}
        if gain.kind not in definitions or gain.definition not in definitions[gain.kind] or not 1 <= gain.rank <= 5:
            raise Rejection("catalog_gain_invalid", gain.definition)
        old = uow.query_one("SELECT * FROM void_realm_catalog WHERE owner=? AND kind=? AND definition=?", (owner, gain.kind, gain.definition))
        if old is not None and old["rank"] >= gain.rank:
            return dict(old)
        first_run = old["first_run"] if old else run_id
        first_operation = old["first_operation"] if old else operation
        cursor = uow.execute(
            "INSERT INTO void_realm_catalog(owner,kind,definition,rank,first_run,first_operation,highest_operation) VALUES (?,?,?,?,?,?,?) ON CONFLICT(owner,kind,definition) DO UPDATE SET rank=excluded.rank,highest_operation=excluded.highest_operation",
            (owner, gain.kind, gain.definition, gain.rank, first_run, first_operation, operation))
        if cursor.rowcount != 1:
            raise Rejection("catalog_unlock_rejected", gain.definition)
        actual = uow.query_one("SELECT * FROM void_realm_catalog WHERE owner=? AND kind=? AND definition=?", (owner, gain.kind, gain.definition))
        expected = (owner, gain.kind, gain.definition, gain.rank, first_run, first_operation, operation)
        if actual is None or tuple(actual[k] for k in ("owner", "kind", "definition", "rank", "first_run", "first_operation", "highest_operation")) != expected:
            raise Rejection("catalog_unlock_projection_changed", gain.definition)
        return dict(actual)

    def operate(self, owner, operation, request, now, callback, verify=None):
        if not owner or not operation:
            raise Rejection("operation_identity_missing")
        digest = sha256(encode(request).encode("utf-8")).hexdigest()
        with self._uow(True) as uow:
            self.require_schema(uow)
            receipt = uow.query_one("SELECT * FROM void_realm_operations WHERE owner=? AND operation=?", (owner, operation))
            if receipt is not None:
                if receipt["request_hash"] != digest:
                    raise Rejection("operation_conflict", operation)
                result = json.loads(receipt["result_json"])
                result["replayed"] = True
                return result
            row = uow.query_one("SELECT * FROM void_realm_runs WHERE owner=? AND json_extract(state_json,'$.phase')<>'terminal'", (owner,))
            active = self._decode_run(row, owner)
            writes, gains, result = callback(active, uow)
            expected_runs = []
            for run, old_version in writes:
                if run.owner != owner:
                    raise Rejection("wrong_owner", run.id)
                version = self._save(uow, run, old_version, now)
                expected_runs.append((run.id, version, encode(run.to_dict())))
                if run.id == result.get("run_id"):
                    result["version"] = version
            gain_run = result.get("run_id", "profile")
            expected_catalog = {}
            for gain in gains:
                projection = self._gain(uow, owner, gain_run, operation, gain)
                expected_catalog[(gain.kind, gain.definition)] = projection
            payload, request_payload = encode(result), encode(request)
            cursor = uow.execute("INSERT INTO void_realm_operations(owner,operation,request_hash,request_json,result_json,created_at) VALUES (?,?,?,?,?,?)",
                                 (owner, operation, digest, request_payload, payload, now))
            if cursor.rowcount != 1:
                raise Rejection("operation_receipt_rejected", operation)
            actual = uow.query_one("SELECT request_hash,request_json,result_json FROM void_realm_operations WHERE owner=? AND operation=?", (owner, operation))
            if actual is None or (actual["request_hash"], actual["request_json"], actual["result_json"]) != (digest, request_payload, payload):
                raise Rejection("operation_receipt_projection_changed", operation)
            # A late trigger on the receipt must not rewrite an earlier save.
            for run_id, version, state in expected_runs:
                check = uow.query_one("SELECT owner,version,state_json FROM void_realm_runs WHERE run_id=?", (run_id,))
                if check is None or (check["owner"], check["version"], check["state_json"]) != (owner, version, state):
                    raise Rejection("run_save_projection_changed", run_id)
            for (kind, definition), expected in expected_catalog.items():
                check = uow.query_one("SELECT * FROM void_realm_catalog WHERE owner=? AND kind=? AND definition=?", (owner, kind, definition))
                if check is None or dict(check) != expected:
                    raise Rejection("catalog_unlock_projection_changed", definition)
            if verify is not None:
                verify(uow)
            uow.commit()
            return result
