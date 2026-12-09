"""Daily cycle over the existing PVE engine and its single transaction boundary."""

from datetime import date, timedelta
import logging
import uuid

from .challenge_domain import build_definition, day_window, namespace_for
from .challenge_repository import ChallengeRepository
from .run import expire_run, new_run
from .schemas import Rejection

logger = logging.getLogger(__name__)


class DailyChallengeApplication:
    def __init__(self, pve, *, enabled=lambda: False, grace_minutes=lambda: 120):
        self.pve, self.runs, self.clock = pve, pve.repository, pve.clock
        self.repository = ChallengeRepository(self.runs)
        self.enabled, self.grace_minutes = enabled, grace_minutes

    def status(self, owner):
        now = int(self.clock())
        day, start, close, deadline = day_window(now, self.grace_minutes())
        namespace = namespace_for(owner)
        with self.runs._uow() as unit:
            definition = self.repository.read(unit, namespace, day)
            entry = self.repository.entry(unit, owner, day)
            active = self.runs._decode_run(unit.query_one(
                "SELECT * FROM void_realm_runs WHERE owner=? AND json_extract(state_json,'$.phase')<>'terminal'", (owner,)), owner)
            result = self.repository.result(unit, owner, entry["run_id"]) if entry else None
            if entry and ((entry["status"] == "active") == (result is not None)):
                raise Rejection("challenge_entry_corrupt", entry["run_id"])
            if entry and entry["status"] == "active" and (active is None or active[0].id != entry["run_id"]):
                raise Rejection("challenge_entry_corrupt", entry["run_id"])
            active_deadline = None
            if active and active[0].mode == "daily":
                active_deadline = self.repository.active_entry(unit, active[0])["finish_deadline"]
            return dict(day_key=day, enabled=bool(self.enabled()), identity=definition.identity if definition else None,
                        content_version=definition.content_version if definition else None,
                        challenge_id=definition.challenge_id if definition else None,
                        start_at=definition.start_at if definition else start,
                        close_at=definition.close_at if definition else close,
                        finish_deadline=definition.finish_deadline if definition else deadline,
                        entry=entry, result=result, active=active, active_deadline=active_deadline,
                        hard_unlocked=self.repository.can_hard(unit, owner))

    def start(self, owner, operation, difficulty, *, input_text="", challenge_id="", issued_at=None,
              content_version=None, display_name="旅人"):
        now = int(self.clock())
        day = day_window(now, self.grace_minutes())[0]
        namespace = namespace_for(owner)
        request = {"command": "daily_start", "args": {"difficulty": difficulty, "_input": input_text},
                   "challenge_id": challenge_id, "issued_at": issued_at, "content_version": content_version}
        prior = self.runs.receipt(owner, operation)
        if prior is None:
            if difficulty not in ("normal", "hard"):
                raise Rejection("difficulty_invalid", str(difficulty))
            if not self.enabled():
                raise Rejection("challenge_disabled", day)
            definition = self.repository.get(namespace, day)
            if definition is None:
                definition = self.repository.publish(build_definition(namespace, now, self.pve.seed_factory(), grace_minutes=self.grace_minutes()))
        else:
            definition = None
        expectations, bounds = [], []

        def apply(active, unit):
            current = int(self.clock())
            if not self.enabled():
                raise Rejection("challenge_disabled", day)
            if definition is None or not definition.start_at <= current < definition.close_at:
                raise Rejection("challenge_start_closed", day)
            if issued_at is not None and (type(issued_at) is not int or issued_at > current + 30 or current - issued_at > 900):
                raise Rejection("button_expired", day)
            if challenge_id and challenge_id != definition.challenge_id:
                raise Rejection("challenge_menu_expired", day)
            if content_version is not None and content_version != definition.content_version:
                raise Rejection("button_content_version_expired", content_version)
            if self.repository.entry(unit, owner, day) is not None:
                raise Rejection("challenge_daily_chance_used", day)
            if active is not None:
                raise Rejection("active_run_exists", active[0].id)
            if difficulty == "hard" and not self.repository.can_hard(unit, owner):
                raise Rejection("challenge_hard_locked", day)
            new_id = uuid.uuid5(uuid.NAMESPACE_URL, owner + "/" + operation).hex
            run, gains = new_run(new_id, owner, definition.seed, display_name, difficulty,
                                 content_version=definition.content_version, challenge_id=definition.challenge_id,
                                 challenge_day=day, frozen_initial=definition.initial())
            self.repository.register(unit, definition, run, current, expectations)
            bounds.append(definition.close_at)
            return [(run, 0)], gains, dict(status="success", command="daily_start", run_id=run.id,
                                           mode="daily", day_key=day, difficulty=difficulty)

        def verify(unit):
            self.repository.verify(unit, expectations)
            if expectations and self.repository.read(unit, namespace, day) != definition:
                raise Rejection("challenge_definition_corrupt", day)
            if bounds and int(self.clock()) >= bounds[0]:
                raise Rejection("challenge_start_closed", day)

        return self.runs.operate(owner, operation, request, now, apply, verify)

    def ranking(self, owner, difficulty="normal"):
        if difficulty not in ("normal", "hard"):
            raise Rejection("difficulty_invalid", str(difficulty))
        now = int(self.clock())
        day, namespace = day_window(now)[0], namespace_for(owner)
        where = "namespace=? AND day_key=? AND difficulty=? AND eligible_score=1"
        params = (namespace, day, difficulty)
        with self.runs._uow() as unit:
            rows = unit.query_all("SELECT owner,score FROM void_realm_challenge_results WHERE " + where + " ORDER BY score DESC,owner LIMIT 20", params)
            top, previous, rank = [], None, 0
            for position, row in enumerate(rows, 1):
                if row["score"] != previous:
                    rank = position
                top.append(dict(owner=row["owner"], score=row["score"], rank=rank))
                previous = row["score"]
            mine = unit.query_one("SELECT score FROM void_realm_challenge_results WHERE " + where + " AND owner=?", (*params, owner))
            mine = (dict(score=mine["score"], rank=1 + unit.query_one("SELECT COUNT(*) AS n FROM void_realm_challenge_results WHERE " + where + " AND score>?", (*params, mine["score"]))["n"])
                    if mine else None)
            return dict(day_key=day, difficulty=difficulty, top=top, mine=mine, updated_at=now)

    def history(self, owner, page=1):
        if type(page) is not int or not 1 <= page <= 10000:
            raise Rejection("challenge_page_invalid", str(page))
        day = date.fromisoformat(day_window(int(self.clock()))[0])
        with self.runs._uow() as unit:
            rows = unit.query_all("SELECT * FROM void_realm_challenge_results WHERE owner=? AND day_key>=? AND day_key<=? ORDER BY day_key DESC LIMIT 6 OFFSET ?",
                                  (owner, (day - timedelta(days=6)).isoformat(), day.isoformat(), (page - 1) * 5))
            return dict(page=page, rows=[dict(row) for row in rows[:5]], has_next=len(rows) > 5)

    def weekly(self, owner):
        day = date.fromisoformat(day_window(int(self.clock()))[0])
        monday = day - timedelta(days=day.weekday())
        with self.runs._uow() as unit:
            rows = unit.query_all("SELECT day_key FROM void_realm_challenge_results WHERE owner=? AND day_key>=? AND day_key<? AND full_clear=1 ORDER BY day_key",
                                  (owner, monday.isoformat(), (monday + timedelta(days=7)).isoformat()))
            titles = {row["definition"] for row in unit.query_all("SELECT definition FROM void_realm_catalog WHERE owner=? AND kind='title' AND definition IN ('vr_title_daily','vr_title_week_three','vr_title_week_five')", (owner,))}
            return dict(week=monday.isoformat(), clear_days=[row["day_key"] for row in rows], titles=titles)

    def expire_due(self, max_items=50):
        if type(max_items) is not int or max_items < 0:
            raise Rejection("parameters_invalid", "max_items")
        limit = min(50, max(0, max_items))
        now = int(self.clock())
        with self.runs._uow() as unit:
            rows = unit.query_all("SELECT e.owner,e.run_id,r.version FROM void_realm_challenge_entries e JOIN void_realm_runs r ON r.run_id=e.run_id AND r.owner=e.owner WHERE e.status='active' AND e.finish_deadline<=? ORDER BY e.finish_deadline,e.run_id LIMIT ?", (now, limit))
        results = []
        for row in rows:
            owner, run_id, version = row["owner"], row["run_id"], row["version"]
            expectations = []
            def apply(active, unit):
                saved = self.runs._decode_run(unit.query_one("SELECT * FROM void_realm_runs WHERE run_id=?", (run_id,)), owner)
                if saved is None:
                    raise Rejection("run_missing", run_id)
                run, actual = saved
                if run.phase == "terminal":
                    result = self.repository.result(unit, owner, run_id)
                    if result is None:
                        raise Rejection("challenge_entry_corrupt", run_id)
                    return [], [], dict(status="success", run_id=run_id, version=actual, summary=run.summary)
                if actual != version:
                    raise Rejection("stale_state", run_id)
                entry = self.repository.active_entry(unit, run)
                if int(self.clock()) < entry["finish_deadline"]:
                    raise Rejection("challenge_not_due", run_id)
                run = expire_run(run)
                gains = self.repository.settle(unit, run, int(self.clock()), expectations)
                return [(run, actual)], gains, dict(status="success", run_id=run.id, summary=run.summary)
            try:
                results.append(self.runs.operate(owner, f"daily-expire:{run_id}:{version}",
                                                {"command": "daily_expire", "run_id": run_id, "version": version}, now,
                                                apply, lambda unit: self.repository.verify(unit, expectations)))
            except Rejection as exc:
                if exc.reason not in ("stale_state", "challenge_not_due"):
                    logger.warning("void_realm.daily expiration rejected: reason=%s run=%s", exc.reason, run_id)
            except Exception:
                logger.exception("void_realm.daily expiration failed: run=%s", run_id)
        return results
