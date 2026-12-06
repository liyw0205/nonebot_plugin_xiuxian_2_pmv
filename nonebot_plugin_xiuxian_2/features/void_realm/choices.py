"""Read-only choice previews calculated from the current authoritative run."""

from .content import CAPACITIES, COIN_RANGES, EQUIPMENT_CAPS, ITEMS, events_for
from .map import enemy_fighter
from .schemas import Rejection
from .screens import Screen, command, equipment_name, fighter_lines, reward_name, token


def accident_preview(run, version, now, choice, instance_id=""):
    if run.phase != "accident":
        raise Rejection("action_unavailable_in_current_view", run.phase)
    event = events_for(run.content_version)[run.node["event"]]
    if not 1 <= choice <= len(event.options):
        raise Rejection("event_choice_invalid")
    option = event.options[choice - 1]
    op, p, actor = option.op, dict(option.params), run.actor
    lines = [event.name + " · " + option.label]
    for resource, key in (("hp", "hp_cost_bp"), ("energy", "energy_cost_bp")):
        if p.get(key):
            current = getattr(actor, resource)
            available = max(0, current - 1) if resource == "hp" else current
            loss = min(available, max(1, actor.stats()["max_" + resource] * p[key] // 10000))
            lines.append(f"开候选时扣{'生命' if resource == 'hp' else '能量'} {loss}：{current} → {current - loss}；只扣一次，弃选不返还。")
    buttons = []
    if op == "coin":
        lines.append(f"获得 {p['amount']} 幻境币。")
    elif op == "lose_hp":
        loss = min(max(1, actor.stats()["max_hp"] * p["bp"] // 10000), max(0, actor.hp - 1))
        lines.append(f"失去最大生命的{p['bp'] / 100:g}%，实际扣 {loss}，生命 {actor.hp} → {actor.hp - loss}；至少留1。")
    elif op == "lose_coin":
        loss = run.coin * p["bp"] // 10000
        lines.append(f"失去当前幻境币的{p['bp'] / 100:g}%，实际扣 {loss}，余额 {run.coin - loss}。")
    elif op == "pending_weakness":
        lines.append(f"下一战攻击降低{p['bp'] / 100:g}%，持续{p['turns']}回合；可净化。")
    elif op == "lose_item_or_energy" and actor.items.get(p["definition"], 0):
        lines.append(f"失去 {ITEMS[p['definition']].name} ×1，余 {actor.items[p['definition']] - 1}。")
    elif op in ("lose_item_or_energy", "energy_for_coin"):
        bp = p.get("energy_bp", p.get("bp"))
        loss = min(actor.energy, max(1, actor.stats()["max_energy"] * bp // 10000))
        lines.append(f"失去最大能量的{bp / 100:g}%，实际扣 {loss}，能量 {actor.energy} → {actor.energy - loss}。")
        if op == "energy_for_coin":
            lines.append(f"获得 {p['amount']} 幻境币。")
        else:
            lines.append("没有小还生露，按上述能量代价替代。")
    elif op == "lose_equipment_or_coin":
        if run.equipment_bag:
            selected = next((e for e in run.equipment_bag if e["id"] == instance_id), None) if instance_id else run.equipment_bag[0]
            if selected is None:
                raise Rejection("equipment_missing", instance_id)
            from .content import EQUIPMENT_SELL, GRADES
            instance_id = selected["id"]
            lines.append(f"失去背包中的 {equipment_name(selected)}（商店售价{EQUIPMENT_SELL[GRADES.index(selected['grade'])]}币）。")
            lines.append("只交出所选背包装备，穿戴不受影响。")
            buttons.append(("换一件背包装备", command("事故物品 " + str(choice))))
        else:
            loss = run.coin * p["coin_bp"] // 10000
            lines.append(f"没有背包装备，改扣当前幻境币的{p['coin_bp'] / 100:g}%：{loss}币，余额{run.coin - loss}。")
    elif op == "battle":
        enemy = enemy_fighter(p["enemy"], run.stage, run.depth, p["tier"], "enemy", run.difficulty)
        lines.append("进入战斗，战败会结束本局；成功撤退将跳过本节点，不能完整通关。")
        lines.extend(fighter_lines(enemy))
        low, high = COIN_RANGES[p["tier"]][run.stage - 1]
        lines.append(f"只有打赢才获得 {low}～{high} 幻境币，无额外掉落。")
    elif op == "equipment_offer":
        lines.append("获得三个装备候选，选择一件；最低灵器。未选装备不解锁。")
    elif op == "theme_books":
        lines.append("从本节点主题随机取两本不同技能书，择一；不保证缺件，满技能槽只能出售，不替换已学技能。")
    elif op == "item" and option.probability_bp == 10000:
        lines.append(f"获得 {ITEMS[p['definition']].name} ×1；随后可接收或明确放弃，满包可先整理。")
    elif op == "nothing":
        lines.append("碑上记着一位旅人离去的背影。读过便继续前行。" if event.id == "vr_ev_falling_star" and choice == 1 else "你绕过残影，继续前行。" if event.id == "vr_ev_falling_star" else "无事通过。")
        lines.append("没有奖励或战斗。")
    if option.probability_bp < 10000:
        lines.append(f"{option.probability_bp / 100:g}%获得{ITEMS[p['definition']].name} ×1，{(10000 - option.probability_bp) / 100:g}%无事；没有额外生命惩罚。")
    target = f"事故确认 {choice}" + (" " + instance_id if instance_id else "")
    buttons.insert(0, ("确认此选择", command(target, token(run.id, version, now))))
    buttons.extend([("返回两项选择", command("局面")), ("整理", command("背包")), ("道具", command("道具"))])
    return Screen(lines, buttons)


def reward_preview(run, version, now, choice):
    if run.phase != "reward":
        raise Rejection("action_unavailable_in_current_view", run.phase)
    offers = run.node_state["offer"]
    if not 1 <= choice <= len(offers):
        raise Rejection("reward_choice_invalid")
    reward = offers[choice - 1]
    kind, actor = reward["kind"], run.actor
    lines, buttons = [reward_name(reward)], []
    if kind == "book":
        from .content import SKILLS, V2_SKILL_IDS
        from .descriptions import skill_description
        if reward["definition"] not in V2_SKILL_IDS:
            lines.append(skill_description(SKILLS[reward["definition"]].at(1)))
    mark = token(run.id, version, now)
    full = (len(run.books) >= CAPACITIES["books"] if kind == "book" else
            len(run.equipment_bag) >= CAPACITIES["equipment"] if kind == "equipment" else
            sum(actor.items.values()) + reward.get("amount", 1) > CAPACITIES["items"] if kind == "item" else False)
    locked = kind == "book" and (reward["definition"] in actor.skills or len(actor.skills) >= 4)
    if not full and not locked:
        buttons.append(("接收", command(f"奖励 {choice} 接收", mark)))
    if locked:
        lines.append("该技能已学会或额外槽已满，新书只能出售；不会改变已学技能。")
    if full:
        lines.append("对应背包已满，可先整理再回来；候选不重抽。")
    if kind == "book":
        value = 8 if reward["definition"] in actor.skills else 6
        lines.append(f"接收即出售获得{value}币并解锁第1阶段；直接放弃只得4币，不解锁。")
        buttons.append(("接收即出售", command(f"奖励 {choice} 出售", mark)))
    if kind != "coin":
        value = 8 if kind == "equipment" else 4
        buttons.append((f"放弃，得{value}币", command(f"奖励 {choice} 放弃", mark)))
    buttons.extend([("整理", command("背包")), ("返回候选", command("局面"))])
    return Screen(lines, buttons)


def equipment_contributions(actor):
    from .descriptions import STAT_NAMES
    lines = []
    for key, raw in actor.stats()["equipment_raw"].items():
        effective = min(raw, EQUIPMENT_CAPS.get(key, raw))
        suffix = f"，超额{raw - effective}" if raw > effective else ""
        shown = lambda n: f"{n / 100:g}%" if key == "crit_bp" else str(n)
        lines.append(f"装备{STAT_NAMES[key]}：原始{shown(raw)}，有效{shown(effective)}{suffix}")
    return lines
