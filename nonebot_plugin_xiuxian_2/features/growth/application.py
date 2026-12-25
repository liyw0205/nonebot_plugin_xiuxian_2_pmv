from __future__ import annotations

import json
import logging
import time

from ...core.errors import DomainError
from ...infrastructure.database import DatabaseUnitOfWork
from .domain import CATALOG, GOALS, MINUTE_SOURCES, OPTIONAL, VERSION, GoalStatus, GrowthStatus, goal_key, reject
from .repository import GrowthRepository, encode, require_write
from .sources import source_event, statistics_history


logger = logging.getLogger(__name__)


class GrowthGuideApplication:
    def __init__(self, player_database, game_database, *, clock, enabled=None, step_reward=None, graduation_reward=None):
        self.clock = clock
        self.repository = GrowthRepository(player_database, game_database, clock=clock)
        self.enabled = enabled or (lambda: True)
        self.step_reward = step_reward or (lambda: 5000000)
        self.graduation_reward = graduation_reward or (lambda: 10000000)

    def status(self, actor, category=None):
        if category not in (None, "basic", "optional", "records") and category not in CATALOG:
            reject("growth_category_invalid", "category")
        profile, progress = self.repository.player_status(actor.user_id)
        claim_rows = self.repository.claims(actor.user_id)
        claims = {row["goal_key"] for row in claim_rows}
        history = json.loads(profile["history_state_json"]) if profile else {}
        enabled = bool(self.enabled())
        statuses = []
        for goal in GOALS:
            reason, subject = self.repository.blocked(goal.key, claims, progress)
            if goal.key in claims:
                state, reason, subject = "applied", "", ""
            else:
                state = "blocked" if reason else "available"
                if not profile:
                    reason, subject, state = "growth_not_initialized", "growth", "blocked"
                elif not enabled:
                    reason, subject, state = "growth_disabled", "growth", "blocked"
            count = len(claims) if goal.kind == "graduation" else progress.get(goal.key, 0)
            statuses.append(GoalStatus(goal.key, min(goal.target, count), history.get(goal.key, "history_unknown"), state, reason, subject))
        selected = tuple(row for row in statuses if category in (None, "records") or category == row.goal_key or CATALOG[row.goal_key].kind == category)
        graduation = next(row.claim_state for row in statuses if row.goal_key == "graduation")
        rewards = tuple((row["goal_key"], json.loads(row["reward_json"])["stone"]) for row in claim_rows)
        return GrowthStatus(profile is not None, selected, sum(key in claims for key in OPTIONAL), graduation,
                            claimed_rewards=rewards, category=category, enabled=enabled)

    def initialize(self, actor, operation_id):
        if not isinstance(operation_id, str) or not operation_id.strip():
            reject("operation_invalid", "operation")
        with DatabaseUnitOfWork(self.repository.player_database, immediate=True, require_exists=True) as unit:
            prior = unit.query_one("SELECT initialize_operation_id FROM growth_profiles WHERE user_id=?", (actor.user_id,))
            if prior is not None:
                return prior["initialize_operation_id"]
            if not self.enabled():
                reject("growth_disabled", "growth")
            amounts, history = statistics_history(unit, actor.user_id)
            watermarks, minute_events = {}, []
            with DatabaseUnitOfWork(self.repository.game_database, read_only=True, require_exists=True) as source:
                limit = source.query_one("SELECT COALESCE(MAX(sequence),0) AS n FROM growth_source_events")["n"]
                rows = source.query_all("SELECT s.sequence,o.* FROM growth_source_events AS s JOIN domain_outbox AS o ON o.event_id=s.event_id "
                                        "WHERE s.user_id=? AND s.sequence<=? ORDER BY s.sequence DESC LIMIT 200", (actor.user_id, limit))
                originals = source.query_all("SELECT * FROM domain_outbox WHERE aggregate_id=? "
                                             "AND event_type IN ('sign_in.effects','buff.closing.effects') ORDER BY created_at DESC LIMIT 50",
                                             (actor.user_id,))
                seen, minutes = set(), 0
                invalid = False
                for row in (*rows, *originals):
                    try:
                        event = source_event(row)
                    except (DomainError, ValueError, KeyError, TypeError):
                        invalid = True
                        logger.warning("Growth history source invalid: event=%s", row["event_id"], exc_info=True)
                        continue
                    for key, increment in event.contributions().items():
                        identity = (event.source_operation_id, key)
                        if identity in seen:
                            continue
                        seen.add(identity)
                        if key == "cultivate_30":
                            contribution = min(30 - minutes, increment)
                            if contribution:
                                minute_events.append((event, contribution))
                            minutes += contribution
                        else:
                            amounts[key], history[key] = 1, "known"
                if minutes == 30 or (len(rows) < 200 and len(originals) < 50 and not invalid):
                    amounts["cultivate_30"] = minutes
                    history["cultivate_30"] = "known" if minutes else "history_unknown"
                    watermarks = {key: {"state": "known", "kind": "commit_sequence", "value": limit,
                                        "captured_at": self.clock.now().isoformat()} for key in MINUTE_SOURCES}
                else:
                    minute_events = []
                    history["cultivate_30"] = "source_unavailable" if invalid else "history_unknown"
                sign = source.query_one("SELECT 1 FROM sqlite_master WHERE type='table' AND name='sign_in_statistics_projection'")
                if sign and source.query_one("SELECT 1 FROM sign_in_statistics_projection WHERE user_id=? AND event_key='修仙签到' AND value>0", (actor.user_id,)):
                    amounts["sign_once"], history["sign_once"] = 1, "known"
            now = self.clock.now().isoformat()
            self.repository.ledger.begin(unit, operation_id, "growth.initialize", dict(namespace=actor.namespace, user_id=actor.user_id))
            require_write(unit.execute("INSERT INTO growth_profiles VALUES(?,?,?,?,?,?,?)", (actor.user_id, actor.namespace,
                                       operation_id, now, VERSION, encode(history), encode(watermarks))), "profile")
            for key, amount in amounts.items():
                require_write(unit.execute("INSERT INTO growth_progress VALUES(?,?,?,?,?)", (actor.user_id, key, amount,
                                           now if amount >= CATALOG[key].target else None, "history")), "progress")
            for event, increment in minute_events:
                require_write(unit.execute("INSERT INTO growth_events VALUES(?,?,?,?,?,?)", (actor.user_id, event.source_operation_id,
                                           "cultivate_30", event.event_id, increment, event.occurred_at)), "event")
            from ...core.result import OperationOutcome

            self.repository.ledger.finish(unit, OperationOutcome.applied(operation_id, "growth.initialize",
                                          data={"user_id": actor.user_id, "definition_version": VERSION}, audit_category="growth"))
            return operation_id

    def project(self, event):
        if not self.enabled():
            return 0
        with DatabaseUnitOfWork(self.repository.game_database, read_only=True, require_exists=True) as source:
            if source.query_one("SELECT 1 FROM growth_claims WHERE user_id=? AND goal_key='graduation'", (event.user_id,)):
                return 0
        with DatabaseUnitOfWork(self.repository.player_database, immediate=True, require_exists=True) as unit:
            profile = unit.query_one("SELECT source_watermarks_json FROM growth_profiles WHERE user_id=?", (event.user_id,))
            if profile is None:
                return 0
            watermarks = json.loads(profile["source_watermarks_json"])
            changed = 0
            for key, increment in event.contributions().items():
                row = unit.query_one("SELECT amount FROM growth_progress WHERE user_id=? AND goal_key=?", (event.user_id, key))
                before = row["amount"] if row else 0
                target = CATALOG[key].target
                if before >= target:
                    continue
                watermark = watermarks.get(event.source_key, {})
                if key == "cultivate_30" and event.sequence is not None and watermark.get("state") == "known" and event.sequence <= watermark["value"]:
                    continue
                prior = unit.query_one("SELECT 1 FROM growth_events WHERE user_id=? AND source_operation_id=? AND goal_key=?",
                                       (event.user_id, event.source_operation_id, key))
                if prior:
                    continue
                after = min(target, before + increment)
                if after == before:
                    continue
                require_write(unit.execute("INSERT INTO growth_events VALUES(?,?,?,?,?,?)", (event.user_id, event.source_operation_id,
                                           key, event.event_id, after - before, event.occurred_at)), "event")
                require_write(unit.execute("INSERT INTO growth_progress VALUES(?,?,?,?,?) ON CONFLICT(user_id,goal_key) "
                                           "DO UPDATE SET amount=excluded.amount,completed_at=excluded.completed_at,source_event_id=excluded.source_event_id",
                                           (event.user_id, key, after, event.occurred_at if after == target else None, event.event_id)), "progress")
                changed += 1
            return changed

    def claim(self, actor, operation_id, key):
        key = goal_key(key)
        prior = self.repository.replay(actor, operation_id, key)
        if prior is not None:
            return prior
        profile, progress = self.repository.player_status(actor.user_id)
        reward = self.graduation_reward() if key == "graduation" else self.step_reward()
        enabled = self.enabled()
        if profile is not None and enabled:
            reward = self.repository.prepare_reward(actor, operation_id, key, reward)
        else:
            reward = 0
        return self.repository.claim(actor, operation_id, key, progress, initialized=profile is not None,
                                     enabled=enabled, reward=reward)

    def recover(self, *, limit=50, monotonic=time.monotonic):
        if type(limit) is not int or not 0 <= limit <= 50:
            raise ValueError("growth recovery is limited to 50 rows")
        if not self.enabled():
            return 0
        deadline, processed = monotonic() + 10, 0
        with DatabaseUnitOfWork(self.repository.game_database, read_only=True, require_exists=True) as unit:
            rows = unit.query_all("SELECT s.sequence,o.* FROM growth_source_events AS s JOIN domain_outbox AS o ON o.event_id=s.event_id "
                                  "WHERE s.status='pending' AND s.retry_at<=? ORDER BY s.sequence LIMIT ?", (self.clock.now().timestamp(), limit))
        for row in rows:
            if monotonic() >= deadline:
                break
            try:
                event = source_event(row)
            except Exception:
                logger.exception("Invalid growth source: event=%s", row["event_id"])
                status, reason = "invalid", "growth_source_invalid"
            else:
                try:
                    self.project(event)
                except Exception:
                    logger.exception("Growth projection pending: event=%s", row["event_id"])
                    status, reason = "pending", "growth_projection_pending"
                else:
                    status, reason = "done", ""
            with DatabaseUnitOfWork(self.repository.game_database, immediate=True, require_exists=True) as unit:
                require_write(unit.execute("UPDATE growth_source_events SET status=?,retry_at=?,last_error=? WHERE event_id=?",
                                           (status, self.clock.now().timestamp() + 60 if reason else 0, reason, row["event_id"])), "source")
            processed += 1
        return processed

    def on_outbox_event(self, record):
        with DatabaseUnitOfWork(self.repository.game_database, read_only=True, require_exists=True) as unit:
            row = unit.query_one("SELECT s.sequence,o.* FROM growth_source_events AS s JOIN domain_outbox AS o ON o.event_id=s.event_id "
                                 "WHERE s.event_id=?", (record["event_id"],))
        if row is None:
            reject("growth_source_invalid", "source")
        return self.project(source_event(row))

    def dispatch(self, event_id):
        """Project a committed source without changing its gameplay settlement."""
        if not self.enabled():
            return False
        try:
            with DatabaseUnitOfWork(self.repository.game_database, read_only=True, require_exists=True) as unit:
                row = unit.query_one("SELECT s.sequence,o.* FROM growth_source_events AS s JOIN domain_outbox AS o ON o.event_id=s.event_id "
                                     "WHERE s.event_id=?", (event_id,))
            if row is None:
                return False
            self.project(source_event(row))
            with DatabaseUnitOfWork(self.repository.game_database, immediate=True, require_exists=True) as unit:
                unit.execute("UPDATE growth_source_events SET status='done',retry_at=0,last_error='' WHERE event_id=?", (event_id,))
        except Exception:
            logger.exception("Growth source remains queued: event=%s", event_id)
            return False
        return True
