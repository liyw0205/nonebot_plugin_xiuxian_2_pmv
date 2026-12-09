"""Atomic owner-scoped save, unlock and receipt, using the existing SQLite UOW."""

import json
from hashlib import sha256
from pathlib import Path

from ...infrastructure.database import DatabaseUnitOfWork
from .content import EQUIPMENT, IDENTITIES, ITEMS, SKILLS, TITLES, saved_versions
from .schemas import Rejection
from .run import Gain, Run

MAX_STATE_BYTES = 1024 * 1024


def owner_namespace_filter(column, namespace):
    # Increment the last non-maximal code point for an exact BINARY prefix range.
    # Unlike LIKE/GLOB, tenant names containing wildcard characters stay literal.
    for index in range(len(namespace) - 1, -1, -1):
        if ord(namespace[index]) < 0x10ffff:
            upper = namespace[:index] + chr(ord(namespace[index]) + 1)
            return f"{column}>=? AND {column}<?", (namespace, upper)
    return f"{column}>=?", (namespace,)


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
        expected = {"void_realm_runs", "void_realm_catalog", "void_realm_operations", "void_realm_profiles", "void_realm_previews"}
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
        owner_filter, owner_params = owner_namespace_filter("owner", namespace)
        with self._uow() as uow:
            self.require_schema(uow)
            rows = uow.query_all(
                "SELECT owner,MAX(CAST(json_extract(state_json,'$.summary.score') AS INTEGER)) AS score FROM void_realm_runs WHERE json_extract(state_json,'$.phase')='terminal' AND COALESCE(json_extract(state_json,'$.mode'),'roam')='roam' AND json_extract(state_json,'$.summary.score') IS NOT NULL AND " + owner_filter + " AND " + where + " GROUP BY owner ORDER BY score DESC,owner LIMIT ?",
                (*owner_params, *[dimensions[k] for k in allowed], min(50, max(1, limit))))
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

    @staticmethod
    def preview_context(run, version, allowed, now):
        return {"run_id": run.id, "version": version, "node": "" if run.phase == "route" else run.branch_key,
                "state_hash": sha256(encode(run.to_dict()).encode()).hexdigest(),
                "content_version": run.content_version, "allowed": allowed, "issued_at": now}

    def open_preview(self, owner, operation, scene, context, now, raw):
        expected = []
        def apply(active, uow):
            if active is None or self.preview_context(active[0], active[1], context["allowed"], context["issued_at"]) != context:
                raise Rejection("preview_stale")
            expected.append(self._store_preview(uow, owner, scene, context, now))
            return [], [], {"status": "success", "preview": True}

        # The owner key bounds pending storage to one object per player; expired rows
        # are removed in small batches rather than scanning all players on a click.
        def verify(uow):
            row = uow.query_one("SELECT * FROM void_realm_previews WHERE owner=?", (owner,))
            if row is None or dict(row) != expected[0]:
                raise Rejection("preview_save_rejected")
            saved = uow.query_one("SELECT * FROM void_realm_runs WHERE run_id=?", (context["run_id"],))
            active = self._decode_run(saved, owner)
            if active is None or self.preview_context(active[0], active[1], context["allowed"], context["issued_at"]) != context:
                raise Rejection("preview_stale")
        return self.operate(owner, operation, {"command": "preview", "args": {"_input": raw}}, now, apply, verify)

    @staticmethod
    def _store_preview(uow, owner, scene, context, now):
        old = uow.query_one("SELECT * FROM void_realm_previews WHERE owner=?", (owner,))
        if old is not None:
            if old["expires_at"] < now:
                raise Rejection("preview_expired")
            saved = json.loads(old["context_json"])
            if old["scene"] != scene or {k: v for k, v in saved.items() if k != "issued_at"} != {k: v for k, v in context.items() if k != "issued_at"}:
                raise Rejection("preview_pending")
            return dict(old)
        payload = encode(context)
        cursor = uow.execute("INSERT INTO void_realm_previews VALUES (?,?,?,?)", (owner, scene, payload, now + 900))
        if cursor.rowcount != 1:
            raise Rejection("preview_save_rejected")
        return dict(owner=owner, scene=scene, context_json=payload, expires_at=now + 900)

    def open_surrender_preview(self, owner, operation, scene, match_id, version, now, raw):
        expected = []
        def apply(active, uow):
            row = uow.query_one("SELECT * FROM void_realm_matches WHERE match_id=?", (match_id,))
            if row is None:
                raise Rejection("pvp_match_missing")
            state = json.loads(row["state_json"])
            saved_versions(state)
            if owner not in state["owners"]:
                raise Rejection("pvp_match_not_participant")
            if row["version"] != version or state["result"]:
                raise Rejection("pvp_match_stale")
            context = {"match": match_id, "version": version, "state_hash": sha256(encode(state).encode()).hexdigest(), "content_version": state["content_version"],
                       "issued_at": now, "allowed": [{"command": "surrender", "args": {"match": match_id}}]}
            expected.append(self._store_preview(uow, owner, scene, context, now))
            return [], [], {"status": "success", "preview": True}
        def verify(uow):
            row = uow.query_one("SELECT * FROM void_realm_previews WHERE owner=?", (owner,))
            if row is None or dict(row) != expected[0]:
                raise Rejection("preview_save_rejected")
            match = uow.query_one("SELECT * FROM void_realm_matches WHERE match_id=?", (match_id,))
            context = json.loads(expected[0]["context_json"])
            if match is None or match["version"] != version or sha256(encode(json.loads(match["state_json"])).encode()).hexdigest() != context["state_hash"]:
                raise Rejection("preview_stale")
        return self.operate(owner, operation, {"command": "preview", "args": {"_input": raw}}, now, apply, verify)

    def confirm_surrender(self, uow, owner, scene, match_id, version, now):
        row = uow.query_one("SELECT * FROM void_realm_previews WHERE owner=?", (owner,))
        if row is None:
            raise Rejection("preview_required")
        if row["scene"] != scene:
            raise Rejection("preview_wrong_scene")
        context = json.loads(row["context_json"])
        if row["expires_at"] < now or context["issued_at"] > now + 30:
            raise Rejection("preview_expired")
        if context.get("match") != match_id or context.get("version") != version:
            raise Rejection("preview_stale")
        match = uow.query_one("SELECT state_json FROM void_realm_matches WHERE match_id=?", (match_id,))
        if match is None or sha256(encode(json.loads(match["state_json"])).encode()).hexdigest() != context["state_hash"]:
            raise Rejection("preview_stale")
        saved_content, _ = saved_versions(json.loads(match["state_json"]))
        if context.get("content_version") != saved_content and not (saved_content == "vr_1" and context.get("content_version") == "vr_2"):
            raise Rejection("preview_stale")
        if uow.execute("DELETE FROM void_realm_previews WHERE owner=? AND context_json=?", (owner, row["context_json"])).rowcount != 1:
            raise Rejection("preview_consume_rejected")

    def cancel_preview(self, owner, operation, scene, now, raw):
        def apply(active, uow):
            old = uow.query_one("SELECT scene FROM void_realm_previews WHERE owner=?", (owner,))
            if old and old["scene"] != scene:
                raise Rejection("preview_wrong_scene")
            uow.execute("DELETE FROM void_realm_previews WHERE owner=?", (owner,))
            return [], [], {"status": "success", "preview_cancelled": True}
        def verify(uow):
            if uow.query_one("SELECT 1 FROM void_realm_previews WHERE owner=?", (owner,)):
                raise Rejection("preview_consume_rejected")
        return self.operate(owner, operation, {"command": "cancel_preview", "args": {"_input": raw}}, now, apply, verify)

    def pending_args(self, owner, scene, command, supplied=None):
        with self._uow() as uow:
            row = uow.query_one("SELECT * FROM void_realm_previews WHERE owner=?", (owner,))
            if row is None:
                raise Rejection("preview_required")
            if row["scene"] != scene:
                raise Rejection("preview_wrong_scene")
            allowed = json.loads(row["context_json"])["allowed"]
            matches = [v["args"] for v in allowed if v["command"] == command and all(v["args"].get(k) == value for k, value in (supplied or {}).items())]
            if len(matches) != 1:
                raise Rejection("preview_object_mismatch")
            return dict(matches[0])

    def confirm_preview(self, uow, owner, scene, run, version, command, args, now):
        row = uow.query_one("SELECT * FROM void_realm_previews WHERE owner=?", (owner,))
        if row is None:
            raise Rejection("preview_required")
        if row["scene"] != scene:
            raise Rejection("preview_wrong_scene")
        context = json.loads(row["context_json"])
        if row["expires_at"] < now or context["issued_at"] > now + 30:
            raise Rejection("preview_expired")
        actual = self.preview_context(run, version, context["allowed"], context["issued_at"])
        # Before per-run previews, vr_1 sessions used the global vr_2 menu marker.
        if run.content_version == "vr_1" and context.get("content_version") == "vr_2":
            actual["content_version"] = "vr_2"
        if actual != context:
            raise Rejection("preview_stale")
        choice = {"command": command, "args": {k: v for k, v in args.items() if not k.startswith("_")}}
        if choice not in context["allowed"]:
            raise Rejection("preview_object_mismatch")
        cursor = uow.execute("DELETE FROM void_realm_previews WHERE owner=? AND scene=? AND context_json=?", (owner, scene, row["context_json"]))
        if cursor.rowcount != 1:
            raise Rejection("preview_consume_rejected")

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
            uow.execute("DELETE FROM void_realm_previews WHERE owner IN (SELECT owner FROM void_realm_previews WHERE expires_at<? AND owner<>? ORDER BY expires_at LIMIT 32)", (now, owner))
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
