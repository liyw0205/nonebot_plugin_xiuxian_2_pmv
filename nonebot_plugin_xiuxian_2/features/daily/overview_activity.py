from __future__ import annotations

from ..activity.activity_rules import _activity_pass_config, _task_scope_key, get_activity_tasks, iter_gameplay_activity_rows
from ..activity.boss_reward_rules import boss_reward_rows
from ..activity.claim_candidates import validate_claim_config
from ..activity.presentation.activity_config import _activity_config_key, activity_rank_config, activity_runtime_state, activity_state
from ..activity.rank import rewards_for_board, tier_for_position
from ..activity.read_model_repository import ActivityReadModelSqlRepository
from ..activity.stage import ENDED, stage_timeline, stage_window_bounds
from ..activity.stage_participation import ActivityStageParticipationRepository
from .domain import encode
from .overview import EntryCollection, OverviewReadError
from .overview_sources import BUSINESS_ZONE, entry, integer


class SqlActivityEntries:
    def __init__(self, unit, sql, params):
        self.unit, self.sql, self.params = unit, sql, tuple(params)

    def counts(self):
        return {row["state"]: row["n"] for row in self.unit.query_all(
            self.sql + " SELECT state,COUNT(*) AS n FROM entries GROUP BY state", self.params,
        )}

    def page(self, state, offset, limit):
        rows = self.unit.query_all(self.sql + " SELECT * FROM entries WHERE state=? ORDER BY instance_key LIMIT ? OFFSET ?",
                                  (*self.params, state, limit, offset))
        return tuple(entry("activity", row["instance_key"], row["title"], row["state"],
                           progress=integer(row["progress"], "activity_progress") if row["progress"] is not None else None,
                           target=integer(row["target"], "activity_target") if row["target"] is not None else None,
                           reason=row["reason"] or "") for row in rows)


def _valid_number(expression):
    return (f"((typeof({expression})='integer' AND {expression}>=0) OR "
            f"(typeof({expression})='text' AND length({expression})>0 AND {expression} NOT GLOB '*[^0-9]*'))")


def read_activity(request):
    config = request.application.activity_config_loader()
    validate_claim_config(config)
    now = request.now.astimezone(BUSINESS_ZONE).replace(tzinfo=None)
    runtime = activity_runtime_state(config, at_time=now)
    if not runtime["ok"] or "claim" not in runtime["features"]:
        return EntryCollection((entry("activity", "availability", "活动中心", "unavailable", reason="activity_claim_closed"),))
    activity_key, uid = _activity_config_key(config), request.actor.user_id
    unit = request.uow("game_db")
    catalog, branches, params = [], [], []

    def fixed(key, title, state, reason=""):
        catalog.append(dict(kind="fixed", instance_key=key, title=title, state=state, reason=reason))

    tasks = get_activity_tasks(config)
    if tasks:
        request.require("game_db", "activity_task_progress", ("activity_key", "user_id", "scope_type", "scope_key", "task_key", "progress", "target", "claimed"))
        for task in tasks:
            scope_key = _task_scope_key(task["scope_type"], now)
            catalog.append(dict(kind="task", instance_key=f"task:{task['scope_type']}:{task['key']}", title=task["name"],
                                key=task["key"], scope_type=task["scope_type"], scope_key=scope_key, target=task["target"]))
        valid = f"({_valid_number('p.progress')} AND {_valid_number('p.target')} AND {_valid_number('p.claimed')} AND CAST(p.claimed AS INTEGER) IN (0,1) AND CAST(p.target AS INTEGER)=d.target)"
        branches.append(f"SELECT d.instance_key,d.title,CASE WHEN p.task_key IS NULL THEN 'available' "
                        f"WHEN NOT {valid} THEN 'unavailable' WHEN CAST(p.claimed AS INTEGER)=1 THEN 'claimed' "
                        "WHEN CAST(p.progress AS INTEGER)>=d.target THEN 'claimable' WHEN CAST(p.progress AS INTEGER)>0 THEN 'running' ELSE 'available' END AS state,"
                        f"CASE WHEN p.task_key IS NULL THEN 0 WHEN {valid} THEN p.progress ELSE NULL END AS progress,d.target,"
                        f"CASE WHEN p.task_key IS NOT NULL AND NOT {valid} THEN 'source_data_invalid' ELSE '' END AS reason "
                        "FROM defs AS d LEFT JOIN activity_task_progress AS p ON p.activity_key=? AND p.user_id=? "
                        "AND p.scope_type=d.scope_type AND p.scope_key=d.scope_key AND p.task_key=d.item_key WHERE d.kind='task'")
        params.extend((activity_key, uid))

    pass_config = _activity_pass_config(config)
    if pass_config["enabled"] and pass_config["level_rewards"]:
        request.require("game_db", "activity_pass_balance", ("activity_key", "user_id", "total_exp"))
        request.require("game_db", "activity_pass_reward_claim", ("activity_key", "user_id", "level"))
        for reward in pass_config["level_rewards"]:
            catalog.append(dict(kind="pass", instance_key=f"pass:{reward['level']:08d}", title=f"{pass_config['name']}·{reward['name']}", target=reward["level"]))
        level = f"MIN({pass_config['max_level']},CAST(COALESCE(p.total_exp,0) AS INTEGER)/{pass_config['level_exp']})"
        valid = _valid_number("p.total_exp")
        branches.append(f"SELECT d.instance_key,d.title,CASE WHEN p.user_id IS NOT NULL AND NOT {valid} THEN 'unavailable' "
                        f"WHEN c.level IS NOT NULL THEN 'claimed' WHEN {level}>=d.target THEN 'claimable' "
                        f"WHEN {level}>0 THEN 'running' ELSE 'available' END AS state,"
                        f"CASE WHEN p.user_id IS NULL OR {valid} THEN {level} ELSE NULL END AS progress,d.target,"
                        f"CASE WHEN p.user_id IS NOT NULL AND NOT {valid} THEN 'source_data_invalid' ELSE '' END AS reason "
                        "FROM defs AS d LEFT JOIN activity_pass_balance AS p ON p.activity_key=? AND p.user_id=? "
                        "LEFT JOIN activity_pass_reward_claim AS c ON c.activity_key=? AND c.user_id=? AND c.level=d.target WHERE d.kind='pass'")
        params.extend((activity_key, uid, activity_key, uid))

    _stage_entries(request, config, activity_key, now, fixed)
    _rank_entries(request, config, activity_key, fixed)
    _boss_entries(request, config, now, fixed)
    if any(row["kind"] == "fixed" for row in catalog):
        branches.append("SELECT instance_key,title,state,NULL AS progress,NULL AS target,reason FROM defs WHERE kind='fixed'")
    if not catalog:
        return EntryCollection(())
    if len({row["instance_key"] for row in catalog}) != len(catalog):
        raise OverviewReadError("source_duplicate_definition", "activity")
    sql = ("WITH defs AS (SELECT json_extract(value,'$.kind') AS kind,json_extract(value,'$.instance_key') AS instance_key,"
           "json_extract(value,'$.title') AS title,json_extract(value,'$.key') AS item_key,"
           "json_extract(value,'$.scope_type') AS scope_type,json_extract(value,'$.scope_key') AS scope_key,"
           "json_extract(value,'$.target') AS target,json_extract(value,'$.state') AS state,"
           "json_extract(value,'$.reason') AS reason FROM json_each(?)),entries AS (" + " UNION ALL ".join(branches) + ")")
    return SqlActivityEntries(unit, sql, (encode(catalog), *params))


def _stage_entries(request, config, activity_key, now, add):
    timeline = stage_timeline(config, now)
    stages = [row for row in timeline["stages"] if row["reward_rows"]]
    if not stages:
        return
    unit = request.require("game_db", "activity_stage_claim", ("activity_key", "user_id", "stage_key"))
    claimed = {row["stage_key"] for row in unit.query_all("SELECT stage_key FROM activity_stage_claim WHERE activity_key=? AND user_id=?",
                                                        (activity_key, request.actor.user_id))}
    ended = [row for row in stages if row["status"] == ENDED]
    participation = ActivityStageParticipationRepository(request.application.databases["game_db"])
    participated = participation.participated_stages_in_uow(unit, request.actor.user_id, activity_key,
                                                          [(row["key"], *stage_window_bounds(row)) for row in ended])
    for row in stages:
        state = ("claimed" if row["key"] in claimed else "claimable" if row["key"] in participated
                 else "locked" if row["status"] == ENDED else "running" if row["status"] == "进行中" else "available")
        add(f"stage:{row['key']}", f"阶段礼·{row['name']}", state, "stage_not_participant" if state == "locked" else "")


def _rank_entries(request, config, activity_key, add):
    ranks = activity_rank_config(config)
    if not ranks["rewards"]:
        return
    unit = request.require("game_db", "activity_rank_claim", ("activity_key", "user_id", "board_key", "tier_key"))
    claimed = {(row["board_key"], row["tier_key"]) for row in unit.query_all(
        "SELECT board_key,tier_key FROM activity_rank_claim WHERE activity_key=? AND user_id=?", (activity_key, request.actor.user_id))}
    model = ActivityReadModelSqlRepository(request.application.databases["game_db"])
    for board in ranks["boards"]:
        tiers = rewards_for_board(ranks["rewards"], board)
        if not tiers:
            continue
        position, _ = model.board_position_in_uow(unit, board["source"], activity_key, request.actor.user_id)
        tier = tier_for_position(tiers, position)
        key = board["key"]
        state = "claimed" if tier and (key, tier["key"]) in claimed else "claimable" if tier else "available"
        add(f"rank:{key}", f"排行礼·{board['label']}", state, "rank_not_reached" if not tier else "")


def _boss_entries(request, config, now, add):
    from ..activity.activity_boss import normalize_activity_boss

    for _, key, kind, raw in iter_gameplay_activity_rows(config):
        if kind != "activity_boss":
            continue
        if not activity_state(normalize_activity_boss(raw, 1, key), at_time=now)[0]:
            continue
        tiers, milestones = boss_reward_rows(raw)
        if len(milestones) != len(raw.get("server_milestones") or []):
            raise OverviewReadError("source_definition_missing", key)
        if milestones:
            unit = request.require("game_db", "activity_boss_milestone", ("activity_key", "milestone_key"))
            request.require("game_db", "activity_boss_milestone_claim", ("activity_key", "user_id", "milestone_key"))
            unlocked = {row["milestone_key"] for row in unit.query_all("SELECT milestone_key FROM activity_boss_milestone WHERE activity_key=?", (key,))}
            claimed = {row["milestone_key"] for row in unit.query_all("SELECT milestone_key FROM activity_boss_milestone_claim WHERE activity_key=? AND user_id=?", (key, request.actor.user_id))}
            for row in milestones:
                state = "claimed" if row["key"] in claimed else "claimable" if row["key"] in unlocked else "running"
                add(f"boss_milestone:{key}:{row['key']}", f"首领战功·{row['name']}", state)
        if tiers:
            unit = request.require("game_db", "activity_boss_damage", ("activity_key", "user_id", "total_damage"))
            request.require("game_db", "activity_boss_rank_claim", ("activity_key", "user_id", "tier_key"))
            # Preserve the original ORDER BY while keeping the ranking cursor entirely inside SQLite.
            own = unit.query_one("SELECT position FROM (SELECT user_id,ROW_NUMBER() OVER (ORDER BY total_damage DESC) AS position "
                                 "FROM activity_boss_damage WHERE activity_key=? ORDER BY total_damage DESC LIMIT ?) WHERE user_id=?",
                                 (key, max(tier['rank_max'] for tier in tiers), request.actor.user_id))
            if own is None:
                state, reason = "available", "rank_not_reached"
            else:
                tier = next((tier for tier in tiers if tier["rank_min"] <= own["position"] <= tier["rank_max"]), None)
                if tier is None:
                    state, reason = "available", "rank_not_reached"
                else:
                    claimed = unit.query_one("SELECT 1 AS found FROM activity_boss_rank_claim WHERE activity_key=? AND user_id=? AND tier_key=?",
                                             (key, request.actor.user_id, f"{tier['rank_min']}-{tier['rank_max']}"))
                    state, reason = ("claimed", "") if claimed else ("claimable", "")
            add(f"boss_rank:{key}", f"首领排行·{raw.get('name') or key}", state, reason)
