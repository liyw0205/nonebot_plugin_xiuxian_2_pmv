from __future__ import annotations

import json
import logging
import time
from collections import deque

from ...core.errors import DomainError
from ...core.result import OperationOutcome
from ...infrastructure.clock import SystemClock
from ...infrastructure.database import DatabaseUnitOfWork, OperationLedger
from ..title.repository import TitleRepository
from .season_reward_domain import RANK_TYPES, local_time, month, month_end, period, rank_type, reject, rules
from .season_reward_repository import SeasonRewardRepository, apply_score, exact_score


logger = logging.getLogger(__name__)
ACTION = "season.reward"


class SeasonRewardApplication:
    def __init__(self, game_database, player_database, *, clock=None, enabled=lambda: False, rule_settings=rules):
        self.game_database, self.player_database = str(game_database), str(player_database)
        self.clock = clock or SystemClock()
        self.enabled, self.rule_settings = enabled, rule_settings
        self.repository, self.titles = SeasonRewardRepository(), TitleRepository()
        self.ledger = OperationLedger(clock=self.clock)

    def now(self):
        return local_time(self.clock.now())

    def _period(self, uow, requested):
        if requested is not None:
            return period(requested, self.now())
        row = uow.query_one("SELECT period_key FROM season_reward_cycles WHERE state='sealed' ORDER BY period_key DESC LIMIT 1")
        return row["period_key"] if row else month(self.now())

    def advance_cycle(self, key, max_rows=200):
        key = period(key, self.now())
        timestamp = self.now().timestamp()
        try:
            with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
                cycle = self.repository.cycle(uow, key)
                if cycle is None:
                    if not self.enabled():
                        return {"period_key": key, "state": "disabled"}
                    cycle = self.repository.open_cycle(uow, key, self.rule_settings())
                if cycle["state"] == "sealed" or timestamp < month_end(key):
                    return cycle
                if cycle["state"] == "open":
                    uow.execute("UPDATE season_reward_cycles SET state='closing' WHERE period_key=? AND state='open'", (key,))
                    cycle = self.repository.cycle(uow, key)
                if cycle["state"] == "closing":
                    grace = json.loads(cycle["rules_json"])["grace_seconds"]
                    if timestamp < max(month_end(key) + grace, cycle["next_attempt_at"]):
                        return cycle
                    pending = self.repository.pending(uow, key)
                    if pending is None or pending:
                        reason = "season_source_unavailable" if pending is None else f"season_pending_projections:{pending}"
                        delay = (60, 120, 240, 480, 900)[min(cycle["retry_count"], 4)]
                        uow.execute("UPDATE season_reward_cycles SET failure_reason=?,retry_count=retry_count+1,next_attempt_at=? "
                                    "WHERE period_key=? AND state='closing'", (reason, timestamp + delay, key))
                        log = logger.error if timestamp - month_end(key) > 3600 else logger.warning
                        log("Season closure waiting: period=%s source=game_event.projection reason=%s", key, reason)
                        return self.repository.cycle(uow, key)
                    self.repository.freeze(uow, cycle, timestamp)
                    return self.repository.cycle(uow, key)
                cursors = self.repository.copy_batch(uow, cycle, max(1, min(int(max_rows), 200)))
                if all(cursor["done"] for cursor in cursors.values()):
                    self.repository.seal(uow, cycle, cursors, timestamp)
                return self.repository.cycle(uow, key)
        except Exception as exc:
            reason = exc.details.get("reason", exc.code) if isinstance(exc, DomainError) else "season_snapshot_write_failed"
            subject = exc.details.get("subject", "") if isinstance(exc, DomainError) else ""
            with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
                uow.execute("UPDATE season_reward_cycles SET failure_reason=? WHERE period_key=? AND state<>'sealed'",
                            (f"{reason}:{subject}" if subject else reason, key))
            logger.exception("Season closure failed: period=%s reason=%s subject=%s", key, reason, subject)
            raise

    def status(self, actor, requested=None):
        with DatabaseUnitOfWork(self.game_database, read_only=True) as uow:
            key = self._period(uow, requested)
            cycle = self.repository.cycle(uow, key)
            state = cycle["state"] if cycle else "open" if self.enabled() else "disabled"
            settings = json.loads(cycle["rules_json"]) if cycle else self.rule_settings()
            entries = []
            for name in RANK_TYPES:
                saved = self.repository.claim(uow, actor.user_id, key, name)
                if state == "sealed":
                    row = self.repository.snapshot(uow, cycle, actor.user_id, name)
                else:
                    row = uow.query_one("SELECT score FROM season_rank WHERE period_key=? AND rank_type=? "
                                        "AND mode='monthly' AND user_id=? AND sect_id=0", (key, name, actor.user_id))
                    if row:
                        score = exact_score(row["score"], actor.user_id)
                        days = int(uow.query_one("SELECT COUNT(*) AS total FROM season_participation_days "
                                                "WHERE user_id=? AND period_key=? AND rank_type=?", (actor.user_id, key, name))["total"])
                        row = {"score_text": str(score), "active_days": days, "eligible": int(score > 0 and days >= settings["min_days"])}
                entry = {"rank_type": name, "score_text": "0", "active_days": 0, "eligible": 0, "reward_key": "", **(row or {})}
                if saved:
                    entry["claim_state"] = saved["status"]
                elif state == "sealed" and entry["eligible"]:
                    entry["claim_state"] = "expired" if self.now().timestamp() >= cycle["expire_at"] else "claimable"
                else:
                    entry["claim_state"] = "unavailable"
                entry["reason"] = "" if entry["eligible"] else "season_score_zero" if int(entry["score_text"]) <= 0 else "season_days_insufficient"
                entries.append(entry)
            return {"period_key": key, "state": state, "rules": settings, "entries": entries,
                    "expire_at": cycle["expire_at"] if cycle else None, "failure_reason": cycle["failure_reason"] if cycle else ""}

    def _finish(self, uow, operation_id, data):
        if data["status"] == "completed":
            outcome = OperationOutcome.applied(operation_id, ACTION, data=data, clock=self.clock)
        else:
            outcome = OperationOutcome.rejected(operation_id, ACTION, data.get("reason", ""),
                                                code=data.get("reason", "rejected"), data=data, clock=self.clock)
        self.ledger.finish(uow, outcome)
        return data

    def claim(self, actor, operation_id, name, requested=None):
        name = rank_type(name)
        if requested is not None:
            period(requested, self.now())
        if not str(operation_id).strip() or not str(actor.user_id).strip():
            reject("season_request_missing")
        request = {"user_id": actor.user_id, "rank_type": name, "period": requested}
        with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
            old = self.ledger.begin(uow, operation_id, ACTION, request)
            if old and old.outcome():
                return {**old.outcome().data, "replayed": True}
            mapping = uow.query_one("SELECT period_key FROM season_reward_requests WHERE operation_id=?", (operation_id,))
            key = mapping["period_key"] if mapping else self._period(uow, requested)
            if mapping is None:
                changed = uow.execute("INSERT INTO season_reward_requests VALUES(?,?)", (operation_id, key))
                if changed.rowcount != 1:
                    raise RuntimeError("season request period was not saved")
            plan = self.repository.claim(uow, actor.user_id, key, name)
            if plan is None:
                cycle = self.repository.cycle(uow, key)
                reason = "season_not_sealed" if cycle is None or cycle["state"] != "sealed" else ""
                if not reason and self.now().timestamp() >= cycle["expire_at"]:
                    reason = "season_claim_expired"
                row = self.repository.snapshot(uow, cycle, actor.user_id, name) if not reason else None
                if not reason and (row is None or int(row["score_text"]) <= 0):
                    reason = "season_score_zero"
                if not reason and not row["eligible"]:
                    reason = "season_days_insufficient"
                if reason:
                    return self._finish(uow, operation_id, {"status": "rejected", "reason": reason, "subject": name, "period_key": key})
                changed = uow.execute("INSERT INTO season_reward_claims(user_id,period_key,rank_type,operation_id,snapshot_id,"
                                      "reward_key,rank,status) VALUES(?,?,?,?,?,?,?,'prepared')",
                                      (actor.user_id, key, name, operation_id, cycle["snapshot_id"], row["reward_key"], row["rank"]))
                plan = self.repository.claim(uow, actor.user_id, key, name)
                if (changed.rowcount != 1 or plan is None or plan["status"] != "prepared"
                        or plan["reward_key"] != row["reward_key"] or plan["rank"] != row["rank"]
                        or plan["snapshot_id"] != cycle["snapshot_id"] or plan["operation_id"] != operation_id):
                    raise RuntimeError("season reward plan was not saved")
        result = self._complete(plan)
        with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
            return self._finish(uow, operation_id, {**result, "replayed": bool(old or plan["operation_id"] != operation_id)})

    def _complete(self, plan):
        if plan["status"] == "completed":
            return json.loads(plan["result_json"])
        # The accepted game plan and player grant have separate commit boundaries.
        # A persisted player source is authoritative even if game confirmation failed.
        with DatabaseUnitOfWork(self.player_database, immediate=True) as uow:
            self.titles.grant_season(uow, plan=plan, applied_at=self.now().timestamp())
        with DatabaseUnitOfWork(self.player_database, read_only=True) as uow:
            source = self.titles.season_source(uow, plan)
        if source is None:
            raise RuntimeError("season title source was not committed")
        result = {"status": "completed", "period_key": plan["period_key"], "rank_type": plan["rank_type"],
                  "rank": plan["rank"], "title_id": plan["reward_key"], "claimed_at": source["applied_at"]}
        with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
            encoded = json.dumps(result, sort_keys=True)
            changed = uow.execute("UPDATE season_reward_claims SET status='completed',result_json=?,claimed_at=? "
                                  "WHERE user_id=? AND period_key=? AND rank_type=? AND status='prepared'",
                                  (encoded, source["applied_at"], plan["user_id"], plan["period_key"], plan["rank_type"]))
            saved = self.repository.claim(uow, plan["user_id"], plan["period_key"], plan["rank_type"])
            if (changed.rowcount not in {0, 1} or saved is None or saved["status"] != "completed"
                    or json.loads(saved["result_json"]) != result
                    or any(saved[key] != plan[key] for key in ("operation_id", "snapshot_id", "reward_key", "rank"))):
                raise RuntimeError("season title confirmation was not saved")
        return result

    def history(self, actor, page=1):
        if type(page) is not int or not 1 <= page <= 10000:
            reject("season_invalid_page")
        with DatabaseUnitOfWork(self.game_database, read_only=True) as uow:
            rows = uow.query_all("SELECT * FROM season_reward_claims WHERE user_id=? ORDER BY period_key DESC,rank_type "
                                 "LIMIT 6 OFFSET ?", (actor.user_id, (page - 1) * 5))
        return {"page": page, "entries": rows[:5], "has_more": len(rows) > 5}

    def snapshot(self, actor, key, name=RANK_TYPES[0]):
        key, name = period(key, self.now()), rank_type(name)
        with DatabaseUnitOfWork(self.game_database, read_only=True) as uow:
            cycle = self.repository.cycle(uow, key)
            if cycle is None or cycle["state"] != "sealed":
                reject("season_not_sealed", key)
            rows = uow.query_all("SELECT * FROM season_rank_snapshots WHERE snapshot_id=? AND rank_type=? "
                                 "ORDER BY rank,user_id LIMIT 20", (cycle["snapshot_id"], name))
            return {"period_key": key, "rank_type": name, "entries": rows,
                    "self": self.repository.snapshot(uow, cycle, actor.user_id, name)}

    def recover(self):
        if self.enabled():
            self.advance_cycle(month(self.now()))
        with DatabaseUnitOfWork(self.game_database, read_only=True) as uow:
            cycles = uow.query_all("SELECT period_key FROM season_reward_cycles WHERE state<>'sealed' "
                                   "AND period_key<? ORDER BY period_key LIMIT 3", (month(self.now()),))
            claims = uow.query_all("SELECT * FROM season_reward_claims WHERE status='prepared' ORDER BY operation_id LIMIT 10")
        queue = deque(cycles)
        deadline, advanced = time.monotonic() + 8, 0
        while queue and time.monotonic() < deadline and advanced < 500:
            cycle = queue.popleft()
            try:
                result = self.advance_cycle(cycle["period_key"])
                advanced += 1
                if result["state"] == "freezing":
                    queue.append(cycle)
                time.sleep(0)
            except Exception:
                logger.exception("Season cycle recovery failed: period=%s", cycle["period_key"])
        for plan in claims:
            try:
                self._complete(plan)
            except Exception:
                logger.exception("Season claim recovery failed: operation=%s", plan["operation_id"])
        with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
            events = uow.query_all("SELECT e.* FROM season_late_events e JOIN season_reward_cycles c USING(period_key) "
                                   "WHERE e.applied_to_history=0 AND c.state='sealed' ORDER BY e.event_id LIMIT 50")
            for event in events:
                apply_score(uow, json.loads(event["payload_json"]))
                changed = uow.execute("UPDATE season_late_events SET applied_to_history=1 WHERE event_id=? AND applied_to_history=0",
                                      (event["event_id"],))
                if changed.rowcount != 1:
                    raise RuntimeError("season late history receipt was not saved")
        return {"cycles": len(cycles), "batches": advanced, "claims": len(claims), "late_events": len(events)}
