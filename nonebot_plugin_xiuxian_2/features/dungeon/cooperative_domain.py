from copy import deepcopy
from hashlib import sha256

from ...core.errors import DomainError
from ...core.numeric import require_exact_integer
from ..daily.domain import encode
from ..daily.configuration import exact_integer


RULE_VERSION = 1
DEFAULT_ENTRY_STONE = 10000
DEFAULT_CLEAR_STONE = 3000000
STAGE_MULTIPLIERS = ((4000, 1800), (5000, 2000), (6000, 2200))
PARTY_ATTACK_BP = {2: 7000, 3: 11000, 4: 13000}
ROLES = ("破阵", "护持", "辅灵")
STAGES = {1: ("破门", ("猛攻", "稳守")), 2: ("灵阵", ("击破", "绕行")), 3: ("守关", ("速决", "持久"))}
TERMINAL = frozenset(("cleared", "failed", "aborted"))
REASONS = {
    "disabled": "仙途共闯尚未开放，请待来日再与道友同行。", "team_missing": "独行难闯三关，请先组建队伍。",
    "not_leader": "请由队长召集道友、确认入境。", "member_count": "共闯仙途需2至4人，且不能超过队伍人数上限。",
    "realm_gap": "队员的大境界最多相差一档。", "profile_missing": "该队员的角色资料不完整。",
    "template_missing": "当前境界的守关资料缺失，请联系管理员补齐。",
    "active_trial": "队伍或队员仍在另一场仙途共闯中，请先结束旧局。", "trial_missing": "尚无这场闯关记录，可查看仙途共闯或由队长发起。",
    "not_member": "你并未与这支队伍同行。", "scene_mismatch": "请回到召集道友的群中操作，或私聊查看本人的闯关记录。",
    "version_changed": "这份闯关消息已过期，请重新查看仙途共闯。", "phase_invalid": "当前闯关阶段不能进行这项操作，请先查看仙途共闯。",
    "prepare_expired": "道友集结的时限已过，请由队长重新发起。", "team_changed": "同行名单或队长已变，请先退出本次集结，再由当前队长重新发起。",
    "role_invalid": "职责请选择破阵、护持或辅灵。", "role_required": "请先选择职责再准备。",
    "already_ready": "你已整装待发，请先取消准备再改选职责。", "not_ready": "尚有道友未准备，暂不能入境。",
    "breaker_required": "队中至少需要一名破阵修士领阵。", "daily_used": "该道友今日已入境闯关，请明日再来。",
    "stone_insufficient": "该道友的灵石不足以支付入境费用。", "stone_write_rejected": "该道友的灵石入账失败，本次全队扣费或发奖已撤销，请联系管理员。",
    "vote_invalid": "请选择本关列出的破关之法。", "vote_expired": "本关议策已结束，请查看战报。",
    "inactive_member": "你已离队或在本局倒下，不能参与本关议策。", "settling_fixed": "通关获赏名单已定，不能再退出本局。",
    "report_missing": "本关尚无战报，交战结束后再来查看。", "arguments_invalid": "指令参数不正确，请查看仙途共闯帮助。",
    "operation_conflict": "这条消息已用于另一项操作，请重新发送。", "request_missing": "缺少消息标识，请重新发送指令。",
    "battle_state_invalid": "本关气血或战果记录异常，闯关暂缓；请联系管理员核对。", "rule_unsupported": "当前无法按这场闯关原有的规则继续，请联系管理员处理。",
    "cooperative_write_rejected": "闯关记录保存失败，本次操作已撤销，请联系管理员。",
    "cooperative_projection_mismatch": "闯关记录与本次操作不一致，本次操作已撤销，请联系管理员。",
    "cooperative_receipt_mismatch": "这次操作的记录与结果对不上，本次操作已撤销，请联系管理员核对。",
}


def reject(reason, subject=""):
    raise DomainError(reason, REASONS.get(reason, reason), {"reason": reason, "subject": str(subject)})


def integer(value, field, subject=""):
    number = require_exact_integer(value, field=field, subject=str(subject))
    if number < 0:
        reject("battle_state_invalid", subject)
    return number


def window(value):
    number = exact_integer(value)
    if not 30 <= number <= 600:
        raise ValueError("seconds must be from 30 to 600")
    return number


def eligible(members):
    return [member for member in members if member["status"] != "withdrawn" and member["state"].get("hp", 0) > 0]


def decision(stage, members, votes, host):
    options = STAGES[stage][1]
    valid = {m["user_id"] for m in eligible(members)}
    ballot = {uid: choice for uid, choice in votes.items() if uid in valid and choice in options}
    counts = [sum(choice == option for choice in ballot.values()) for option in options]
    if counts[0] == counts[1]:
        return ballot.get(host, options[1])
    return options[0 if counts[0] > counts[1] else 1]


def stage_plan(trial, members, choice):
    if trial["rule_version"] != RULE_VERSION:
        reject("rule_unsupported", trial["trial_id"])
    stage = trial["stage"]
    current = eligible(members)
    roles = [member["role"] for member in current]
    enemy = deepcopy(trial["snapshot"]["enemies"][stage - 1])
    count = len(trial["snapshot"]["players"])
    hp_bp, attack_bp = STAGE_MULTIPLIERS[stage - 1]
    hp = integer(enemy["总血量"], "hp") * (10000 + 6500 * (count - 1)) // 10000
    attack = integer(enemy["攻击"], "attack") * PARTY_ATTACK_BP[count] // 10000
    hp, attack = hp * hp_bp // 10000, attack * attack_bp // 10000
    player_bp, heal_bp = 10000, 0
    if choice == "猛攻":
        player_bp, attack = 11000, attack * 11000 // 10000
    elif choice == "稳守":
        attack = attack * 9000 // 10000
    elif choice == "击破":
        hp = hp * (8500 if roles.count("破阵") >= 2 else 11500) // 10000
    elif choice == "绕行":
        attack = attack * (8500 if "护持" in roles and "辅灵" in roles else 11000) // 10000
    elif choice == "速决":
        player_bp, attack = 11500, attack * 11500 // 10000
    elif choice == "持久":
        heal_bp, hp = 1000, hp * 11500 // 10000
    else:
        reject("vote_invalid")
    enemy.update({"总血量": max(1, hp), "气血": max(1, hp), "攻击": max(1, attack * (10000 - min(2, roles.count("护持")) * 800) // 10000)})
    monster_input = deepcopy(enemy["battle_data"])
    monster_input["属性"].update(max_hp=enemy["总血量"], current_hp=enemy["气血"], attack=enemy["攻击"])
    players = {}
    for member in current:
        uid, state = member["user_id"], member["state"]
        player = deepcopy(trial["snapshot"]["players"][uid])
        attributes = player["属性"]
        attributes["attack"] = integer(attributes["attack"], "attack", uid) * (11500 if member["role"] == "破阵" else 10000) // 10000
        attributes["attack"] = max(1, attributes["attack"] * player_bp // 10000)
        attributes["current_hp"] = min(state["max_hp"], state["hp"] + state["max_hp"] * heal_bp // 10000)
        attributes["current_mp"] = state["mp"]
        players[uid] = player
    plan = {"trial_id": trial["trial_id"], "stage": stage, "decision": choice, "players": players,
            "enemy": enemy, "monster_input": monster_input, "seed": f"{trial['seed']}:{stage}", "rule_version": RULE_VERSION}
    plan["plan_hash"] = sha256(encode(plan).encode()).hexdigest()
    return plan


def validate_result(plan, result):
    if result.get("plan_hash") != plan["plan_hash"] or type(result.get("winner")) is not int or result["winner"] not in (0, 1, 2):
        reject("battle_state_invalid", plan["trial_id"])
    if set(result.get("states", {})) != set(plan["players"]):
        reject("battle_state_invalid", plan["trial_id"])
    for uid, state in result["states"].items():
        attributes = plan["players"][uid]["属性"]
        for field, maximum in (("hp", "max_hp"), ("mp", "max_mp")):
            if integer(state.get(field), field, uid) > attributes[maximum]:
                reject("battle_state_invalid", uid)


def validate_plan(plan):
    frozen = {key: value for key, value in plan.items() if key != "plan_hash"}
    if sha256(encode(frozen).encode()).hexdigest() != plan.get("plan_hash"):
        reject("battle_state_invalid", plan.get("trial_id", ""))
    if plan.get("rule_version") != RULE_VERSION:
        reject("rule_unsupported", plan.get("trial_id", ""))
