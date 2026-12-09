"""Read concrete reward candidates without initializing gameplay state."""

import json

from ...core.errors import DomainError, OperationConflictError
from ...core.numeric import require_exact_integer
from ...infrastructure.database import DatabaseUnitOfWork
from ..activity_reward.boss_rank_claim_repository import ActivityBossRankClaimRepository
from .activity_pass import _calc_pass_level
from .activity_rules import (
    _activity_pass_config, _task_scope_key, get_activity_tasks, iter_gameplay_activity_rows,
)
from .boss_reward_rules import boss_reward_rows
from .fixed_claim_repository import ActivityFixedClaimRepository, refuse
from .presentation.activity_config import _activity_config_key, activity_state


_MANUAL_OPERATION_TABLES = {
    "task": "activity_task_reward_claim_operations", "pass": "activity_pass_reward_claim_operations",
    "boss_milestone": "activity_boss_milestone_claim_operations", "boss_rank": "activity_boss_rank_claim_operations",
}


def read_manual_claim_request(application, kind, operation_id, user_id, query):
    if not operation_id:
        return None
    repository = ActivityFixedClaimRepository(application.game_database)
    plans = repository.request_plans(operation_id, str(user_id), kind, query)
    if plans is not None:
        return plans
    table = _MANUAL_OPERATION_TABLES[kind]
    with DatabaseUnitOfWork(application.game_database, read_only=True) as uow:
        row = uow.query_one(f"SELECT payload,request_json FROM {table} WHERE operation_id=?", (operation_id,))
    if row is None:
        return None
    try:
        request = (application.repository._read_request(row) if kind in {"task", "pass"}
                   else json.loads(row["request_json"]))
        if str(request["user_id"]) != str(user_id):
            raise OperationConflictError(operation_id, application.action)
        # Legacy requests have no selector; only accept a choice proven by their frozen instances.
        if not query:
            raise DomainError("activity_reward_request_unreadable", "原活动领奖请求缺少全部领取的选择记录，请核对原请求。",
                              {"subject": "request"})
        if query:
            if kind == "task":
                matches = all(query in {task["key"], task["name"], task["scope_type"],
                                        {"daily": "每日", "weekly": "每周"}.get(task["scope_type"])}
                              or query in task["name"] for task in request["tasks"])
            elif kind == "pass":
                matches = all(query in {str(level["level"]), f"Lv.{level['level']}", f"lv.{level['level']}", level["name"]}
                              or query in level["name"] for level in request["levels"])
            else:
                matches = query == request["activity_key"]
            if not matches:
                raise OperationConflictError(operation_id, application.action)
    except (ValueError, KeyError, TypeError) as exc:
        raise DomainError("activity_reward_request_unreadable", "原活动领奖请求无法核对，请查询原领取记录。",
                          {"subject": "request"}) from exc
    return None


def bind_manual_claim_request(application, kind, operation_id, user_id, query, plans):
    if operation_id:
        ActivityFixedClaimRepository(application.game_database).prepare(operation_id, str(user_id), kind, query, plans)


def resume_manual_claim(application, kind, operation_id, user_id):
    if not operation_id:
        return None
    with DatabaseUnitOfWork(application.game_database, read_only=True) as uow:
        row = uow.query_one(f"SELECT status FROM {_MANUAL_OPERATION_TABLES[kind]} WHERE operation_id=?", (operation_id,))
    if row is not None and row["status"] == "granted":
        return application.resume_pending(operation_id, str(user_id))
    return application.get_result(operation_id, str(user_id))


def _integer(value, field):
    if isinstance(value, bool):
        refuse("activity_claim_state_invalid", "活动记录中的数值类型异常。", field)
    result = require_exact_integer(value, field=field, subject="activity")
    if result < 0:
        refuse("activity_claim_state_invalid", "活动记录中的数值不能为负数。", field)
    return result


def _rows(value, field):
    if value is None:
        return []
    if not isinstance(value, list) or any(not isinstance(row, dict) for row in value):
        refuse("activity_claim_config_invalid", "活动奖励配置格式异常，请联系管理员核对。", field)
    return value


def validate_claim_config(config):
    if not isinstance(config, dict):
        refuse("activity_claim_config_invalid", "活动配置不是有效对象。", "activity")
    for key in ("daily_tasks", "weekly_tasks", "gameplay_activities"):
        _rows(config.get(key), key)
    extensions = config.get("extensions", {})
    if not isinstance(extensions, dict):
        refuse("activity_claim_config_invalid", "活动扩展配置格式异常。", "extensions")
    pass_config = extensions.get("activity_pass", {})
    if not isinstance(pass_config, dict):
        refuse("activity_claim_config_invalid", "活动战令配置格式异常。", "activity_pass")
    rewards = _rows(pass_config.get("level_rewards"), "level_rewards")
    levels = [_integer(row.get("level", 0), "level") for row in rewards]
    if any(level <= 0 for level in levels) or len(set(levels)) != len(levels):
        refuse("activity_claim_config_invalid", "战令奖励等级缺失或重复。", "level_rewards")
    for row in config.get("gameplay_activities") or []:
        if row.get("type") == "activity_boss":
            for key in ("rank_rewards", "server_milestones"):
                _rows(row.get(key), key)


def read_claim_candidates(database, user_id, config, now, parse_rewards, limit, *, kinds=None):
    supported = {"task", "pass", "boss_milestone", "boss_rank"}
    kinds = supported if kinds is None else set(kinds)
    if not kinds or not kinds.issubset(supported):
        refuse("activity_claim_kind_invalid", "活动奖励类型无效。", "activity")
    activity_key = _activity_config_key(config)
    candidates = []

    def add(kind, key, keys, request, evidence):
        candidates.append(dict(kind=kind, user_id=user_id, activity_key=key, keys=keys,
                               parent_activity_key=activity_key, request=request,
                               evidence={"user_id": str(user_id), **evidence}, max_goods_num=limit))

    with DatabaseUnitOfWork(database, read_only=True) as uow:
        def reuse(kind, key, keys):
            plan = ActivityFixedClaimRepository.saved_plan_in_uow(uow, user_id, key, kind, keys)
            if plan is None:
                return False
            candidates.append({**plan, "parent_activity_key": activity_key})
            return True

        if "task" in kinds:
            tasks = get_activity_tasks(config)
            rows = uow.query_all(
                "SELECT * FROM activity_task_progress WHERE activity_key=? AND user_id=?",
                (activity_key, user_id),
            ) if tasks else []
            states = {(row["scope_type"], row["scope_key"], row["task_key"]): row for row in rows}
            if len(states) != len(rows):
                refuse("activity_claim_state_invalid", "同一活动任务存在重复进度记录。", "tasks")
            for task in tasks:
                keys = [task["scope_type"], _task_scope_key(task["scope_type"], now), task["key"]]
                state = states.get(tuple(keys))
                if state is None:
                    continue
                progress = _integer(state["progress"], "progress")
                target = max(1, _integer(state["target"], "target"))
                if _integer(state["claimed"], "claimed") or progress < target:
                    continue
                if reuse("task", activity_key, keys):
                    continue
                reward = task["reward"]
                row = [task["key"], keys[0], keys[1], target, reward, parse_rewards(reward), task["name"]]
                add("task", activity_key, keys, {"tasks": [row]}, {"progress": progress, "target": target})

        if "pass" in kinds:
            pass_config = _activity_pass_config(config)
        else:
            pass_config = {"enabled": False}
        if pass_config["enabled"]:
            balance = uow.query_one(
                "SELECT total_exp,level FROM activity_pass_balance WHERE activity_key=? AND user_id=?",
                (activity_key, user_id),
            )
            if balance is not None:
                total_exp = _integer(balance["total_exp"], "total_exp")
                level = _calc_pass_level(total_exp, pass_config["level_exp"], pass_config["max_level"])
                claimed_rows = uow.query_all(
                    "SELECT level FROM activity_pass_reward_claim WHERE activity_key=? AND user_id=?",
                    (activity_key, user_id),
                )
                claimed = {_integer(row["level"], "claimed_level") for row in claimed_rows}
                for reward in pass_config["level_rewards"]:
                    if reward["level"] <= level and reward["level"] not in claimed:
                        if reuse("pass", activity_key, [reward["level"]]):
                            continue
                        row = {**reward, "reward_items": parse_rewards(reward["reward"])}
                        add("pass", activity_key, [reward["level"]],
                            {"current_level": level, "rewards": [row]}, {"total_exp": total_exp})

        boss_rows = iter_gameplay_activity_rows(config) if kinds & {"boss_milestone", "boss_rank"} else ()
        for _, key, kind, boss in boss_rows:
            if kind != "activity_boss":
                continue
            from .activity_boss import normalize_activity_boss

            normalized_boss = normalize_activity_boss(boss, 1, key)
            if not activity_state(normalized_boss, at_time=now)[0]:
                continue
            tiers, milestones = boss_reward_rows(boss)
            if len(milestones) != len(boss.get("server_milestones") or []):
                refuse("activity_claim_config_invalid", "首领进度奖励配置无效。", key)
            if len({row["key"] for row in milestones}) != len(milestones):
                refuse("activity_claim_config_invalid", "首领进度奖励标识重复。", key)
            unlocked = {str(row["milestone_key"]) for row in uow.query_all(
                "SELECT milestone_key FROM activity_boss_milestone WHERE activity_key=?", (key,),
            )} if "boss_milestone" in kinds else set()
            claimed = {str(row["milestone_key"]) for row in uow.query_all(
                "SELECT milestone_key FROM activity_boss_milestone_claim WHERE activity_key=? AND user_id=?",
                (key, user_id),
            )} if "boss_milestone" in kinds else set()
            for milestone in milestones if "boss_milestone" in kinds else ():
                if milestone["key"] in unlocked and milestone["key"] not in claimed:
                    if reuse("boss_milestone", key, [milestone["key"]]):
                        continue
                    row = {**milestone, "reward_items": parse_rewards(milestone["reward"])}
                    add("boss_milestone", key, [milestone["key"]], {"milestones": [row]}, {"unlocked": True})
            if tiers and "boss_rank" in kinds:
                request = dict(activity_key=key, user_id=user_id, max_goods_num=limit,
                               tiers=[{**tier, "reward_items": []} for tier in tiers])
                rank, reason, snapshot = ActivityBossRankClaimRepository._rank_snapshot(uow, request)
                if not reason:
                    if reuse("boss_rank", key, [snapshot["tier_key"]]):
                        continue
                    tier = next(row for row in tiers if row["rank_min"] <= rank <= row["rank_max"])
                    row = {**tier, "reward_items": parse_rewards(tier["reward"])}
                    frozen_request = {**request, "tiers": [row]}
                    add("boss_rank", key, [snapshot["tier_key"]], frozen_request, {"rank": rank})
    return candidates


def freeze_manual_claim_candidates(database, user_id, kind, config, now, parse_rewards, limit, identities, *, candidates=None):
    identities = tuple((str(activity_key), tuple(keys)) for activity_key, keys in identities)
    if not identities:
        return ()
    if candidates is None:
        candidates = read_claim_candidates(
            database, str(user_id), config, now, parse_rewards, limit, kinds={kind},
        )
    by_identity = {
        (candidate["activity_key"], tuple(candidate["keys"])): candidate
        for candidate in candidates
    }
    plans = []
    for identity in identities:
        candidate = by_identity.get(identity)
        if candidate is None:
            refuse("activity_claim_candidate_missing", "指定奖励没有可核对的领取资格，请重新查询该奖励。", f"{kind}:{identity[1][-1]}")
        candidate = dict(candidate)
        candidate.pop("parent_activity_key", None)
        plans.append(candidate)
    return ActivityFixedClaimRepository(database).freeze_plans(str(user_id), kind, plans)
