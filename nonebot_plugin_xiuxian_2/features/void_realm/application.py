"""Trusted command application: versions and expiry precede every transition."""

import time
import uuid

from .content import CONTENT_VERSION, SUPPORTED_CONTENT_VERSIONS, menu_content_matches
from .schemas import Rejection
from .repository import VoidRealmRepository
from .run import expire_run, new_run, transition


class VoidRealmApplication:
    def __init__(self, repository: VoidRealmRepository, *, clock=None, seed_factory=None):
        self.repository = repository
        self.clock = clock or time.time
        self.seed_factory = seed_factory or (lambda: uuid.uuid4().hex)

    def current(self, owner):
        return self.repository.active(owner)

    def execute(self, owner, operation, command, args=None, *, run_id="", version=0,
                issued_at=None, content_version=None, display_name="旅人"):
        args = dict(args or {})
        now = int(self.clock())
        explicit_content = content_version is not None
        if not explicit_content:
            prior = self.repository.receipt(owner, operation)
            if prior and "content_version" not in prior[0]:
                raise Rejection("saved_version_missing", "receipt.content_version")
            content_version = prior[0]["content_version"] if prior else CONTENT_VERSION
        request = {"command": command, "args": args, "run_id": run_id, "version": version,
                   "issued_at": issued_at, "content_version": content_version}
        expectations, deadlines = [], []

        def _settle_daily(unit, run, gains):
            if run.mode == "daily" and run.phase == "terminal":
                from .challenge_repository import ChallengeRepository
                gains.extend(ChallengeRepository(self.repository).settle(unit, run, int(self.clock()), expectations))

        def apply(active, uow):
            if content_version not in SUPPORTED_CONTENT_VERSIONS:
                raise Rejection("button_content_version_expired", content_version)
            if issued_at is not None and (not isinstance(issued_at, int) or isinstance(issued_at, bool) or issued_at > now + 30 or now - issued_at > 900):
                raise Rejection("button_expired")
            if command == "start":
                if explicit_content and content_version != CONTENT_VERSION:
                    raise Rejection("button_content_version_expired", content_version)
                if active is not None:
                    raise Rejection("active_run_exists", active[0].id)
                if run_id or version:
                    raise Rejection("stale_state", run_id)
                new_id = uuid.uuid5(uuid.NAMESPACE_URL, owner + "/" + operation).hex
                run, gains = new_run(new_id, owner, self.seed_factory(), display_name, args.get("difficulty", "normal"))
                return [(run, 0)], gains, {"status": "success", "run_id": run.id, "command": command}
            if active is None:
                raise Rejection("active_run_missing")
            run, actual_version = active
            if explicit_content and not menu_content_matches(run.content_version, content_version):
                raise Rejection("button_content_version_expired", content_version)
            if run_id != run.id:
                raise Rejection("wrong_run", run_id)
            if not isinstance(version, int) or isinstance(version, bool) or version != actual_version:
                raise Rejection("stale_state", run_id)
            if run.mode == "daily":
                from .challenge_repository import ChallengeRepository
                entry = ChallengeRepository(self.repository).active_entry(uow, run)
                if int(self.clock()) >= entry["finish_deadline"]:
                    expired, gains = expire_run(run), []
                    _settle_daily(uow, expired, gains)
                    uow.execute("DELETE FROM void_realm_previews WHERE owner=?", (owner,))
                    return [(expired, actual_version)], gains, {"status": "success", "run_id": run.id, "command": command, "summary": expired.summary}
                deadlines.append((entry["finish_deadline"], run.challenge_day))
            if args.get("_confirmation"):
                self.repository.confirm_preview(uow, owner, args.get("_scene", owner), run, actual_version, command, args, now)
            if command == "restart":
                old, old_gains = transition(run, "end", {"confirmed": args.get("confirmed")})
                _settle_daily(uow, old, old_gains)
                new_id = uuid.uuid5(uuid.NAMESPACE_URL, owner + "/" + operation).hex
                new, gains = new_run(new_id, owner, self.seed_factory(), display_name, args.get("difficulty", "normal"))
                return [(old, actual_version), (new, 0)], old_gains + gains, {"status": "success", "run_id": new.id, "ended_run_id": old.id, "command": command}
            updated, gains = transition(run, command, args)
            _settle_daily(uow, updated, gains)
            result = {"status": "success", "run_id": updated.id, "command": command}
            if updated.stage != run.stage:
                result["map_stage_changed"] = True
            if updated.phase == "terminal":
                result["summary"] = updated.summary
            return [(updated, actual_version)], gains, result

        def verify(uow):
            if expectations:
                from .challenge_repository import ChallengeRepository
                ChallengeRepository.verify(uow, expectations)
            if args.get("_confirmation") and uow.query_one("SELECT 1 FROM void_realm_previews WHERE owner=?", (owner,)):
                raise Rejection("preview_consume_rejected")
            if deadlines and int(self.clock()) >= deadlines[0][0]:
                raise Rejection("challenge_deadline_reached", deadlines[0][1])

        return self.repository.operate(owner, operation, request, now, apply, verify)
