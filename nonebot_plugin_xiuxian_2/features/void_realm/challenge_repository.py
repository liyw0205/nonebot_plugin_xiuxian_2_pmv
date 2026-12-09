"""Daily definition persistence; entry and result writes share the run UOW."""

from dataclasses import asdict
import json

from .challenge_domain import ChallengeDefinition, namespace_for
from .run import Gain
from .schemas import Rejection


class ChallengeRepository:
    def __init__(self, runs):
        self.runs = runs

    @staticmethod
    def read(unit, namespace, day_key):
        row = unit.query_one("SELECT * FROM void_realm_challenges WHERE namespace=? AND day_key=?", (namespace, day_key))
        if row is None:
            return None
        try:
            definition = ChallengeDefinition(**row)
            definition.initial()
        except (TypeError, ValueError) as exc:
            raise Rejection("challenge_definition_corrupt") from exc
        return definition

    def get(self, namespace, day_key):
        with self.runs._uow() as unit:
            return self.read(unit, namespace, day_key)

    def publish(self, candidate):
        candidate.initial()
        with self.runs._uow(True) as unit:
            prior = self.read(unit, candidate.namespace, candidate.day_key)
            if prior is not None:
                return prior
            values = asdict(candidate)
            fields = ",".join(values)
            placeholders = ",".join("?" for _ in values)
            changed = unit.execute(f"INSERT INTO void_realm_challenges({fields}) VALUES({placeholders})", tuple(values.values()))
            saved = self.read(unit, candidate.namespace, candidate.day_key)
            if changed.rowcount != 1 or saved != candidate:
                raise Rejection("challenge_definition_write_rejected")
            return saved

    @staticmethod
    def entry(unit, owner, day_key):
        row = unit.query_one("SELECT * FROM void_realm_challenge_entries WHERE owner=? AND day_key=?", (owner, day_key))
        return dict(row) if row is not None else None

    @staticmethod
    def result(unit, owner, run_id):
        row = unit.query_one("SELECT * FROM void_realm_challenge_results WHERE owner=? AND run_id=?", (owner, run_id))
        return dict(row) if row is not None else None

    @staticmethod
    def can_hard(unit, owner):
        # A terminal save alone is not a receipt: require its committed summary.
        row = unit.query_one(
            "SELECT r.* FROM void_realm_runs r WHERE r.owner=? "
            "AND json_extract(r.state_json,'$.phase')='terminal' "
            "AND json_extract(r.state_json,'$.summary.result')='clear' "
            "AND json_extract(r.state_json,'$.summary.difficulty')='normal' "
            "AND json_extract(r.state_json,'$.summary.counts.resolved')=30 "
            "AND json_extract(r.state_json,'$.summary.counts.stage_boss')=3 "
            "AND json_extract(r.state_json,'$.summary.counts.skipped')=0 "
            "AND EXISTS(SELECT 1 FROM void_realm_operations o WHERE o.owner=r.owner "
            "AND json_extract(o.result_json,'$.run_id')=r.run_id "
            "AND json_extract(o.result_json,'$.summary')=json_extract(r.state_json,'$.summary')) LIMIT 1", (owner,))
        if row is None:
            return False
        from .run import Run
        run = Run.from_dict(json.loads(row["state_json"]))
        history = run.summary.get("history", [])
        return (run.owner == owner and run.id == row["run_id"] and run.difficulty == "normal"
                and history == run.history and len(history) == 30
                and len({h["node"] for h in history}) == 30
                and all(h["outcome"] in ("won", "resolved") for h in history)
                and sum(h["kind"] == "stage_boss" and h["outcome"] == "won" for h in history) == 3)

    @staticmethod
    def _insert(unit, table, values, reason, subject):
        cursor = unit.execute(f"INSERT INTO {table}({','.join(values)}) VALUES({','.join('?' for _ in values)})", tuple(values.values()))
        if cursor.rowcount != 1:
            raise Rejection(reason, subject)

    @classmethod
    def verify(cls, unit, expectations):
        for table, expected in expectations:
            row = unit.query_one(f"SELECT * FROM {table} WHERE run_id=?", (expected["run_id"],))
            if row is None or dict(row) != expected:
                raise Rejection("challenge_projection_changed", expected["run_id"])

    def register(self, unit, definition, run, now, expectations):
        values = dict(owner=run.owner, day_key=definition.day_key, run_id=run.id,
                      challenge_id=definition.challenge_id, difficulty=run.difficulty, status="active",
                      finish_deadline=definition.finish_deadline, started_at=now, finished_at=None)
        self._insert(unit, "void_realm_challenge_entries", values, "challenge_entry_write_rejected", run.id)
        expectations.append(("void_realm_challenge_entries", values))
        self.verify(unit, expectations)

    def active_entry(self, unit, run):
        entry = self.entry(unit, run.owner, run.challenge_day)
        definition = self.read(unit, namespace_for(run.owner), run.challenge_day)
        if (entry is None or definition is None or entry["status"] != "active"
                or (entry["run_id"], entry["challenge_id"], entry["difficulty"], entry["finish_deadline"]) !=
                   (run.id, run.challenge_id, run.difficulty, definition.finish_deadline)
                or (run.challenge_version, run.content_version, run.rules_version, run.map_profile) !=
                   (definition.challenge_version, definition.content_version, definition.rules_version, definition.map_profile)):
            raise Rejection("challenge_entry_corrupt", run.id)
        return entry

    def settle(self, unit, run, now, expectations):
        entry = self.active_entry(unit, run)
        summary = run.summary
        outcome = summary["result"]
        full_clear = outcome == "clear"
        eligible = summary["score"] is not None and outcome in ("clear", "loss", "draw", "mutual_death", "erosion_loss")
        values = dict(run_id=run.id, owner=run.owner, namespace=namespace_for(run.owner), day_key=run.challenge_day,
                      challenge_id=run.challenge_id, difficulty=run.difficulty, score=summary["score"],
                      full_clear=int(full_clear), eligible_score=int(eligible), resolved_nodes=summary["counts"]["resolved"],
                      result=outcome, content_version=run.content_version, rules_version=run.rules_version,
                      map_profile=run.map_profile, challenge_version=run.challenge_version, finished_at=now)
        self._insert(unit, "void_realm_challenge_results", values, "challenge_result_write_rejected", run.id)
        status = outcome if outcome in ("clear", "finished_with_skips", "abandoned", "expired") else "defeated"
        if unit.execute("UPDATE void_realm_challenge_entries SET status=?,finished_at=? WHERE run_id=? AND owner=? AND status='active'",
                        (status, now, run.id, run.owner)).rowcount != 1:
            raise Rejection("challenge_entry_write_rejected", run.id)
        entry.update(status=status, finished_at=now)
        expectations.extend((("void_realm_challenge_results", values), ("void_realm_challenge_entries", entry)))
        from datetime import date, timedelta
        day = date.fromisoformat(run.challenge_day)
        monday = day - timedelta(days=day.weekday())
        count = unit.query_one("SELECT COUNT(*) AS n FROM void_realm_challenge_results WHERE owner=? AND day_key>=? AND day_key<? AND full_clear=1",
                               (run.owner, monday.isoformat(), (monday + timedelta(days=7)).isoformat()))["n"]
        titles = []
        if full_clear and run.difficulty == "hard":
            titles.append("vr_title_daily")
        if full_clear and count >= 3:
            titles.append("vr_title_week_three")
        if full_clear and count >= 5:
            titles.append("vr_title_week_five")
        unlocked = [title for title in titles if not unit.query_one(
            "SELECT 1 FROM void_realm_catalog WHERE owner=? AND kind='title' AND definition=?", (run.owner, title))]
        summary["titles"] = list(dict.fromkeys(summary["titles"] + titles))
        summary["challenge_titles_unlocked"] = unlocked
        summary["eligible_score"] = bool(eligible)
        self.verify(unit, expectations)
        return [Gain("title", title) for title in unlocked]
