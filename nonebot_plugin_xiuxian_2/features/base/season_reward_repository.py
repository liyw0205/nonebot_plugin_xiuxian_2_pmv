from __future__ import annotations

import json
from uuid import uuid4

from ...core.numeric import bind_sqlite_param, require_exact_integer
from .season_reward_domain import RANK_TYPES, SOURCE_MONTH_SQL, local_time, reward
from ...core.numeric import as_int_like


def exact_score(value, subject):
    return require_exact_integer(value, field="season_score", subject=subject)


def apply_score(uow, entry):
    key = (entry["rank_key"], entry["user_id"], entry["sect_id"])
    row = uow.query_one("SELECT score FROM season_rank WHERE rank_key=? AND user_id=? AND sect_id=?", key)
    total = exact_score(row["score"], entry["user_id"]) + entry["score"] if row else entry["score"]
    stored = bind_sqlite_param(total, exact=True)
    if row is None:
        cursor = uow.execute("INSERT INTO season_rank(rank_key,mode,period_key,rank_type,user_id,sect_id,"
                             "score,extra,updated_at) VALUES(?,?,?,?,?,?,?,?,?)",
                             (entry["rank_key"], entry["mode"], entry["period_key"], entry["rank_type"],
                              entry["user_id"], entry["sect_id"], stored, entry["extra"], entry["updated_at"]))
    else:
        cursor = uow.execute("UPDATE season_rank SET score=?,extra=?,updated_at=? "
                             "WHERE rank_key=? AND user_id=? AND sect_id=?",
                             (stored, entry["extra"], entry["updated_at"], *key))
    saved = uow.query_one("SELECT score FROM season_rank WHERE rank_key=? AND user_id=? AND sect_id=?", key)
    if cursor.rowcount != 1 or saved is None or exact_score(saved["score"], entry["user_id"]) != total:
        raise RuntimeError(f"season score write verification failed: {entry['user_id']}")


class SeasonRewardRepository:
    def cycle(self, uow, period):
        return uow.query_one("SELECT * FROM season_reward_cycles WHERE period_key=?", (period,))

    def open_cycle(self, uow, period, rules):
        uow.execute("INSERT OR IGNORE INTO season_reward_cycles(period_key,state,rules_json,snapshot_id) "
                    "VALUES(?,'open',?,?)", (period, json.dumps(rules, sort_keys=True), uuid4().hex))
        return self.cycle(uow, period)

    def record(self, uow, entry, *, event_id, occurred_at, qualifying, rules):
        supported = entry["mode"] == "monthly" and entry["rank_type"] in RANK_TYPES
        ready = uow.query_one("SELECT name FROM sqlite_master WHERE type='table' AND name='season_reward_cycles'")
        cycle = self.cycle(uow, entry["period_key"]) if supported and ready else None
        personal = bool(entry["user_id"]) and entry["sect_id"] == 0
        if supported and personal and rules is not None and ready and cycle is None:
            cycle = self.open_cycle(uow, entry["period_key"], rules)
        if personal and cycle is not None and cycle["state"] in {"freezing", "sealed"}:
            late_id = str(event_id or f"unkeyed:{uuid4().hex}")
            cursor = uow.execute("INSERT INTO season_late_events(event_id,period_key,rank_type,user_id,payload_json) "
                                 "VALUES(?,?,?,?,?)", (late_id, entry["period_key"], entry["rank_type"],
                                                       entry["user_id"], json.dumps(entry, sort_keys=True)))
            if cursor.rowcount != 1:
                raise RuntimeError("season late event was not saved")
            return "recorded_late"
        apply_score(uow, entry)
        if cycle is not None and personal and qualifying and event_id:
            day = local_time(occurred_at).strftime("%Y-%m-%d")
            # A single writer transaction bounds the proof to five distinct days.
            count = int(uow.query_one("SELECT COUNT(*) AS total FROM season_participation_days "
                                      "WHERE user_id=? AND period_key=? AND rank_type=?",
                                      (entry["user_id"], entry["period_key"], entry["rank_type"]))["total"])
            uow.execute("INSERT OR IGNORE INTO season_participation_days "
                        "SELECT ?,?,?,?,?,? WHERE (SELECT COUNT(*) FROM season_participation_days "
                        "WHERE user_id=? AND period_key=? AND rank_type=?)<5",
                        (entry["user_id"], entry["period_key"], entry["rank_type"], day,
                         event_id, local_time(occurred_at).isoformat(), entry["user_id"], entry["period_key"], entry["rank_type"]))
            if count < 5 and uow.query_one("SELECT first_event_id FROM season_participation_days "
                                           "WHERE user_id=? AND period_key=? AND rank_type=? AND day_key=?",
                                           (entry["user_id"], entry["period_key"], entry["rank_type"], day)) is None:
                raise RuntimeError("season participation proof was not saved")
        return "recorded"

    def pending(self, uow, period):
        if uow.query_one("SELECT name FROM sqlite_master WHERE type='table' AND name='domain_outbox'") is None:
            return None
        return int(uow.query_one(f"SELECT COUNT(*) AS total FROM domain_outbox "
                                 f"WHERE event_type='game_event.projection' AND status<>'sent' "
                                 f"AND (({SOURCE_MONTH_SQL})=? OR ({SOURCE_MONTH_SQL}) IS NULL) "
                                 "AND CASE WHEN json_valid(payload_json) THEN "
                                 "COALESCE(json_extract(payload_json,'$.meta.skip_season_rank'),0)<>1 "
                                 "AND (json_extract(payload_json,'$.event_key') IN "
                                 "('boss_attack','world_event_attack','dungeon_clear','sect_task_complete','sect_donate') "
                                 "OR json_type(payload_json,'$.meta.season_scores') IS NOT NULL "
                                 "OR json_extract(payload_json,'$.event_key') IS NULL) ELSE 1 END", (period,))["total"])

    def source_count(self, uow, period, rank_type):
        return int(uow.query_one("SELECT COUNT(*) AS total FROM season_rank WHERE period_key=? AND rank_type=? "
                                 "AND mode='monthly' AND sect_id=0 AND user_id<>''", (period, rank_type))["total"])

    def freeze(self, uow, cycle, timestamp):
        cursors = {name: {"count": self.source_count(uow, cycle["period_key"], name), "processed": 0,
                          "score": None, "user_id": "", "rank": 0, "done": False} for name in RANK_TYPES}
        changed = uow.execute("UPDATE season_reward_cycles SET state='freezing',freeze_at=?,cursor_json=?,"
                              "failure_reason='' WHERE period_key=? AND state='closing'",
                              (timestamp, json.dumps(cursors), cycle["period_key"]))
        if changed.rowcount != 1:
            raise RuntimeError("season freeze state was not saved")
        saved = self.cycle(uow, cycle["period_key"])
        if (saved["state"] != "freezing" or saved["snapshot_id"] != cycle["snapshot_id"]
                or saved["freeze_at"] != timestamp or json.loads(saved["cursor_json"]) != cursors):
            raise RuntimeError("season frozen cursor verification failed")

    def copy_batch(self, uow, cycle, limit):
        cursors = json.loads(cycle["cursor_json"])
        name = next((name for name in RANK_TYPES if not cursors[name]["done"]), None)
        if name is None:
            return cursors
        cursor = cursors[name]
        params = [cycle["period_key"], name]
        after = ""
        if cursor["score"] is not None:
            after = " AND xiuxian_int_sort_key_compact(score)<=xiuxian_int_sort_key_compact(?) "
            after += "AND (xiuxian_int_sort_key_compact(score)<xiuxian_int_sort_key_compact(?) "
            after += "OR (xiuxian_int_sort_key_compact(score)=xiuxian_int_sort_key_compact(?) AND user_id>?))"
            params.extend((cursor["score"], cursor["score"], cursor["score"], cursor["user_id"]))
        rows = uow.query_all("SELECT r.user_id,r.score,(SELECT COUNT(*) FROM season_participation_days d "
                             "WHERE d.user_id=r.user_id AND d.period_key=r.period_key AND d.rank_type=r.rank_type) AS days "
                             "FROM season_rank r WHERE period_key=? AND rank_type=? "
                             "AND mode='monthly' AND sect_id=0 AND user_id<>''" + after +
                             " ORDER BY xiuxian_int_sort_key_compact(score) DESC,user_id LIMIT ?", (*params, limit))
        minimum = json.loads(cycle["rules_json"])["min_days"]
        for row in rows:
            score = exact_score(row["score"], row["user_id"])
            days = int(row["days"])
            if not 0 <= days <= 5:
                raise RuntimeError("season participation proof exceeds five days")
            position = cursor["rank"] if cursor["score"] is not None and score == as_int_like(cursor['score']) else cursor["processed"] + 1
            eligible = score > 0 and days >= minimum
            expected = (cycle["snapshot_id"], name, row["user_id"], str(score), position, days, int(eligible),
                        reward(name, position) if eligible else "")
            changed = uow.execute("INSERT INTO season_rank_snapshots VALUES(?,?,?,?,?,?,?,?)", expected)
            saved = uow.query_one("SELECT * FROM season_rank_snapshots WHERE snapshot_id=? AND rank_type=? AND user_id=?", expected[:3])
            if changed.rowcount != 1 or tuple(saved.values()) != expected:
                raise RuntimeError("season snapshot row was not saved")
            cursor.update(processed=cursor["processed"] + 1, score=str(score), user_id=row["user_id"], rank=position)
        if cursor["processed"] > cursor["count"]:
            raise RuntimeError("season frozen source grew during copying")
        if len(rows) < limit or cursor["processed"] == cursor["count"]:
            if cursor["processed"] != cursor["count"]:
                raise RuntimeError("season frozen source count changed")
            cursor["done"] = True
        changed = uow.execute("UPDATE season_reward_cycles SET cursor_json=?,failure_reason='' WHERE period_key=? "
                              "AND state='freezing' AND snapshot_id=?", (json.dumps(cursors), cycle["period_key"], cycle["snapshot_id"]))
        if changed.rowcount != 1:
            raise RuntimeError("season snapshot cursor was not saved")
        if json.loads(self.cycle(uow, cycle["period_key"])["cursor_json"]) != cursors:
            raise RuntimeError("season snapshot cursor verification failed")
        return cursors

    def seal(self, uow, cycle, cursors, timestamp):
        for name in RANK_TYPES:
            count = int(uow.query_one("SELECT COUNT(*) AS total FROM season_rank_snapshots WHERE snapshot_id=? AND rank_type=?",
                                     (cycle["snapshot_id"], name))["total"])
            if not cursors[name]["done"] or count != cursors[name]["count"] or count != self.source_count(uow, cycle["period_key"], name):
                raise RuntimeError("season snapshot completion could not be verified")
        expire = timestamp + json.loads(cycle["rules_json"])["claim_seconds"]
        changed = uow.execute("UPDATE season_reward_cycles SET state='sealed',sealed_at=?,expire_at=?,failure_reason='' "
                              "WHERE period_key=? AND state='freezing' AND snapshot_id=?", (timestamp, expire, cycle["period_key"], cycle["snapshot_id"]))
        if changed.rowcount != 1:
            raise RuntimeError("season sealed state was not saved")
        saved = self.cycle(uow, cycle["period_key"])
        if saved["state"] != "sealed" or saved["sealed_at"] != timestamp or saved["expire_at"] != expire:
            raise RuntimeError("season sealed state verification failed")

    def snapshot(self, uow, cycle, user_id, rank_type):
        return uow.query_one("SELECT * FROM season_rank_snapshots WHERE snapshot_id=? AND user_id=? AND rank_type=?",
                             (cycle["snapshot_id"], user_id, rank_type))

    def claim(self, uow, user_id, period, rank_type):
        return uow.query_one("SELECT * FROM season_reward_claims WHERE user_id=? AND period_key=? AND rank_type=?",
                             (user_id, period, rank_type))
