from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from ...core.numeric import require_exact_integer
from ...core.periods import get_daily_key, get_weekly_key
from ...infrastructure.clock_parsing import parse_cd_datetime
from ..sect.definitions import SECT_WEEKLY_GOALS
from ..tasks.definitions import TASKS
from ..tasks.progress import TasksProgressRepository
from ..world_events.reward_rules import record_reward_ready
from .overview import EntryCollection, OverviewReadError
from .overview_domain import DETAIL_COMMANDS, DailyEntry


BUSINESS_ZONE = ZoneInfo("Asia/Shanghai")


def integer(value, subject, *, minimum=0):
    if isinstance(value, bool):
        raise OverviewReadError("source_data_invalid", subject)
    result = require_exact_integer(value, field=subject, subject=subject)
    if result < minimum:
        raise OverviewReadError("source_data_invalid", subject)
    return result


def structured(value, expected, subject):
    result = json.loads(value) if isinstance(value, str) else value
    if not isinstance(result, expected):
        raise OverviewReadError("source_data_invalid", subject)
    return result


def timestamp(value, subject, *, zone=BUSINESS_ZONE):
    result = parse_cd_datetime(value)
    if result is None:
        raise OverviewReadError("source_time_invalid", subject)
    if result.tzinfo is None:
        result = result.replace(tzinfo=zone)
    return result.timestamp()


def entry(source, key, title, state, **kwargs):
    return DailyEntry(source, str(key), str(title), state, detail_command=DETAIL_COMMANDS[source], **kwargs)


def periods(now):
    day = now.astimezone(BUSINESS_ZONE).date()
    return {"daily": get_daily_key(day), "weekly": get_weekly_key(day)}


def read_tasks(request):
    current = periods(request.now)
    fields = tuple(f"{cycle}_{part}" for cycle in current for part in ("period", "progress", "claimed"))
    row = request.one("player_db", "xiuxian_tasks", fields)
    states = {}
    for cycle, period in current.items():
        if row and str(row[f"{cycle}_period"] or "") > period:
            raise OverviewReadError("source_period_ahead", cycle)
        states[cycle] = TasksProgressRepository._cycle_state(row or {}, cycle, period, strict=True)
    rights = request.require("player_db", "daily_task_entitlements", ("user_id", "period", "task_key", "status"))
    entitlements = {item["task_key"]: item["status"] for item in rights.query_all(
        "SELECT task_key,status FROM daily_task_entitlements WHERE user_id=? AND period=?",
        (request.actor.user_id, current["daily"]),
    )}
    result = []
    day = request.now.astimezone(BUSINESS_ZONE)
    reset_daily = datetime.combine(day.date() + timedelta(days=1), datetime.min.time(), BUSINESS_ZONE).timestamp()
    reset_weekly = reset_daily + (6 - day.weekday()) * 86400
    for task in TASKS:
        progress, claimed = states[task.cycle]
        value = integer(progress.get(task.key, 0), task.key)
        right = entitlements.get(task.key) if task.cycle == "daily" else None
        state = ("claimed" if task.key in claimed or right == "applied" else "locked" if right == "reserved"
                 else "claimable" if value >= task.target else "running" if value else "available")
        result.append(entry("tasks", f"{task.cycle}:{task.key}", task.name, state, progress=value, target=task.target,
                            reset_at=reset_daily if task.cycle == "daily" else reset_weekly,
                            reason="reward_in_progress" if right == "reserved" else ""))
    return EntryCollection(result)


def read_sect(request):
    sect_id = request.profile.get("sect_id")
    if not sect_id:
        return EntryCollection((entry("sect_weekly", "membership", "宗门周常", "locked", reason="sect_membership_required"),))
    unit = request.require("game_db", "sect_weekly_goal", ("sect_id", "week_key", "goal_key", "progress", "target", "claimed_users"))
    rows = unit.query_all("SELECT goal_key,progress,target,claimed_users FROM sect_weekly_goal "
                         "WHERE sect_id=? AND week_key=? ORDER BY goal_key", (sect_id, periods(request.now)["weekly"]))
    by_key = {row["goal_key"]: row for row in rows}
    if len(by_key) != len(rows):
        raise OverviewReadError("source_duplicate_record", "sect_weekly_goal")
    result = []
    for goal in SECT_WEEKLY_GOALS:
        row = by_key.get(goal.key)
        progress, claimed = 0, set()
        if row:
            progress = integer(row["progress"], goal.key)
            if integer(row["target"], goal.key, minimum=1) != goal.target:
                raise OverviewReadError("source_definition_changed", goal.key)
            users = structured(row["claimed_users"], list, "claimed_users")
            if any(type(value) not in (str, int) for value in users):
                raise OverviewReadError("source_data_invalid", "claimed_users")
            claimed = {str(value) for value in users}
        state = ("claimed" if request.actor.user_id in claimed else "claimable" if progress >= goal.target
                 else "running" if progress else "available")
        result.append(entry("sect_weekly", goal.key, goal.name, state, progress=progress, target=goal.target))
    return EntryCollection(result)


def read_pet(request):
    row = request.one("player_db", "player_pet", ("travel",))
    if not row or not row["travel"]:
        return EntryCollection((entry("pet_travel", "travel", "宠物游历", "available", reason="no_active_travel"),))
    travel = structured(row["travel"], dict, "travel")
    uid = str(travel.get("pet_uid") or "")
    if not uid:
        raise OverviewReadError("source_data_invalid", "pet_uid")
    pet = request.one("player_db", "player_pet_item", ("uid",), "user_id=? AND uid=?", (request.actor.user_id, uid))
    if pet is None:
        raise OverviewReadError("source_instance_missing", "travel_pet")
    start, end = integer(travel.get("start_at"), "start_at"), integer(travel.get("end_at"), "end_at")
    if end < start:
        raise OverviewReadError("source_time_invalid", "travel")
    return EntryCollection((entry("pet_travel", f"travel:{uid}:{start}", "宠物游历", "claimable" if end <= request.now.timestamp() else "running", due_at=end),))


def read_work(request):
    cd = request.one("game_db", "user_cd", ("type", "create_time", "scheduled_time"))
    offer_row = request.one("game_db", "work_offer_snapshots", ("snapshot",))
    active_row = request.one("game_db", "work_active_snapshots", ("snapshot",))
    offer = structured(offer_row["snapshot"], dict, "work_offer") if offer_row else None
    active = structured(active_row["snapshot"], dict, "work_active") if active_row else None
    if cd and integer(cd["type"], "cooldown_type") == 2:
        name = str(cd["scheduled_time"] or "")
        task = structured((active or offer or {}).get("tasks"), dict, "work_tasks").get(name)
        if not isinstance(task, dict):
            raise OverviewReadError("source_instance_missing", "work_task")
        due = timestamp(cd["create_time"], "work_start", zone=timezone.utc) + integer(task.get("time"), "work_duration", minimum=1) * 60
        return EntryCollection((entry("work", "active", name or "当前悬赏", "claimable" if due <= request.now.timestamp() else "running", due_at=due),))
    if offer and integer(offer.get("status"), "work_status") == 1:
        due = timestamp(offer.get("refresh_time"), "work_refresh", zone=timezone.utc) + 1800
        return EntryCollection((entry("work", "offer", "悬赏令", "available" if due > request.now.timestamp() else "unavailable",
                                     due_at=due, reason="" if due > request.now.timestamp() else "work_offer_expired"),))
    return EntryCollection((entry("work", "offer", "悬赏令", "available", reason="work_offer_required"),))


def read_map(request):
    status = request.one("player_db", "map_explore_status", ("running", "node_name", "start_time", "duration_min"))
    mission = request.one("player_db", "map_mission", ("date", "mission_type", "target", "claimed"))
    limits = request.one("player_db", "map_daily_limit", ("date", "gather_count", "combat_count", "explore_count"))
    result = []
    if status and integer(status["running"], "explore_running") == 1:
        due = timestamp(status["start_time"], "explore_start") + integer(status["duration_min"], "explore_duration", minimum=1) * 60
        result.append(entry("map", "explore", f"探索·{status['node_name']}", "claimable" if due <= request.now.timestamp() else "running", due_at=due))
    else:
        result.append(entry("map", "explore", "地图探索", "available"))
    if mission and str(mission["date"]) == periods(request.now)["daily"]:
        fields = {"gather": "gather_count", "combat": "combat_count", "explore": "explore_count"}
        key = fields.get(mission["mission_type"])
        if key is None:
            raise OverviewReadError("source_definition_missing", "map_mission")
        progress = integer(limits[key], key) if limits and str(limits["date"]) == str(mission["date"]) else 0
        target = integer(mission["target"], "mission_target", minimum=1)
        state = "claimed" if integer(mission["claimed"], "mission_claimed") else "claimable" if progress >= target else "running"
        result.append(entry("map", "mission", "地图委托", state, progress=progress, target=target))
    else:
        result.append(entry("map", "mission", "地图委托", "available", reason="map_mission_required"))
    return EntryCollection(result)


def read_dongfu(request):
    row = request.one("player_db", "dongfu_status", ("built", "plant_slots", "planting", "plant_seed_id", "plant_finish"))
    if not row or integer(row["built"], "dongfu_built") != 1:
        return EntryCollection((entry("dongfu", "build", "洞府灵田", "locked", reason="dongfu_required"),))
    slots = structured(row["plant_slots"] or "[]", list, "plant_slots")
    if any(not isinstance(slot, dict) for slot in slots):
        raise OverviewReadError("source_data_invalid", "plant_slots")
    if not any(integer(slot.get("seed_id", 0), "seed_id") for slot in slots) and integer(row["planting"], "planting"):
        slots = [{"seed_id": row["plant_seed_id"], "plant_finish": row["plant_finish"]}]
    result = []
    for index, slot in enumerate(slots, 1):
        seed_id = integer(slot.get("seed_id", 0), "seed_id")
        if seed_id:
            item = request.application.item_reader(seed_id)
            if not item or not item.get("name"):
                raise OverviewReadError("source_definition_missing", f"seed:{seed_id}")
            due = timestamp(slot.get("plant_finish"), "plant_finish")
            result.append(entry("dongfu", f"plot:{index:04d}", f"灵田·{item['name']}", "claimable" if due <= request.now.timestamp() else "running", due_at=due))
        else:
            result.append(entry("dongfu", f"plot:{index:04d}", f"灵田第{index}块", "available"))
    return EntryCollection(result or (entry("dongfu", "plant", "洞府灵田", "available"),))


def read_demon(request):
    unit = request.require("player_db", "world_event_state", ("user_id", "event_id", "status", "participants", "bosses", "claimed"))
    # Filter historical global JSON inside SQLite; do not materialize all participants in Python.
    rows = unit.query_all("SELECT event_id,status,json_valid(participants) AS participants_ok,"
                          "json_type(CASE WHEN json_valid(participants) THEN participants ELSE '{}' END) AS participants_type,"
                          "json_valid(bosses) AS bosses_ok,json_valid(claimed) AS claimed_ok "
                          "FROM world_event_state WHERE user_id='global' LIMIT 2")
    if len(rows) > 1:
        raise OverviewReadError("source_duplicate_record", "world_event_state")
    if not rows or rows[0]["status"] not in {"active", "finished"} or not rows[0]["event_id"]:
        return EntryCollection((entry("demon_reward", "event", "魔修战功", "unavailable", reason="demon_reward_no_event"),))
    state = rows[0]
    if not all(state[key] for key in ("participants_ok", "bosses_ok", "claimed_ok")) or state["participants_type"] != "object":
        raise OverviewReadError("source_data_invalid", "world_event_state")
    records = unit.query_all("SELECT member.key,member.value FROM world_event_state AS world,json_each(world.participants) AS member "
                             "WHERE world.user_id='global' AND member.type='object' "
                             "AND CAST(json_extract(member.value,'$.user_id') AS TEXT)=? ORDER BY member.key", (request.actor.user_id,))
    records = [(row["key"], structured(row["value"], dict, "participant")) for row in records]
    records = [(key, record) for key, record in records if integer(record.get("damage", 0), "damage") > 0]
    claimed = unit.query_one("SELECT EXISTS(SELECT 1 FROM json_each(claimed) WHERE (key=? OR substr(key,-length(?)-1)=?) "
                             "AND CASE WHEN type='text' THEN length(value)>0 ELSE COALESCE(value,0)<>0 END) AS claimed "
                             "FROM world_event_state WHERE user_id='global'", (request.actor.user_id, request.actor.user_id, ':' + request.actor.user_id))
    if claimed["claimed"]:
        status, reason = "claimed", ""
    elif not records:
        status, reason = "available", "demon_reward_no_contribution"
    else:
        bosses = {}
        for realm in {str(record.get("realm") or "") for _, record in records}:
            boss = unit.query_one("SELECT value FROM world_event_state,json_each(bosses) WHERE user_id='global' AND key=?", (realm,))
            if boss:
                bosses[realm] = structured(boss["value"], dict, "boss")
        ready = all(record_reward_ready({"status": state["status"], "bosses": bosses}, record) for _, record in records)
        status, reason = ("claimable", "") if ready else ("running", "demon_reward_pending")
    return EntryCollection((entry("demon_reward", str(state["event_id"]), "魔修战功", status, reason=reason),))
