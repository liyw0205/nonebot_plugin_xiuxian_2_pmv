"""Small current-object previews; gameplay validation remains in transitions."""

from .choices import accident_preview, reward_preview
from .content import EQUIPMENT_SELL, GRADES, SKILLS, UPGRADE_COST, ITEMS
from .descriptions import reward_summary, skill_summary
from .screens import Screen, command, equipment_name, reward_name
from .schemas import Rejection


def choice(command_name, **args):
    return {"command": command_name, "args": args}


def preview(run, version, now, kind, args):
    allowed = []
    if kind == "reward":
        index = args["choice"]
        screen = reward_preview(run, version, now, index)
        for label, target in screen.buttons:
            if target.startswith(command("奖励 ")):
                mode = {"接收": "receive", "出售": "sell", "放弃": "abandon"}[target.split()[-1]]
                allowed.append(choice("take", choice=index, mode=mode))
        screen.lines.insert(1, reward_summary(run.node_state["offer"][index - 1]))
    elif kind == "accident":
        index = args["choice"]
        screen = accident_preview(run, version, now, index, args.get("equipment", ""))
        payload = dict(args)
        target = screen.buttons[0][1].split()
        if len(target) == 4:
            payload["equipment"] = target[-1]
        allowed = [{"command": "accident", "args": payload}]
        screen.buttons[0] = ("确认此选择", command(f"事故确认 {index}"))
    elif kind in ("end", "restart"):
        screen = Screen(["确认结束并重新开始？" if kind == "restart" else "确认结束当前幻境？",
                         f"第{run.stage}轮 · 第{run.depth}处 · 幻境币{run.coin}",
                         "本局生命、装备和未选奖励不会带到新局，永久解锁保留。"],
                        [("确认重开" if kind == "restart" else "确认结束", command("重开 确认" if kind == "restart" else "结束 确认"))])
        allowed = [choice(kind, confirmed=True)]
    elif kind == "buy":
        if run.phase != "shop":
            raise Rejection("action_unavailable_in_current_view", run.phase)
        stock = next((s for s in run.node_state["stock"] if s["id"] == args["stock"]), None)
        if stock is None:
            raise Rejection("shop_stock_missing")
        if not stock["stock"]:
            raise Rejection("shop_stock_sold_out", stock["id"])
        if run.coin < stock["price"]:
            raise Rejection("insufficient_coin", stock["id"])
        screen = Screen(["确认购买 · " + reward_name(stock["reward"]), reward_summary(stock["reward"]),
                         f"购买一份 · 库存{stock['stock']} · 花费{stock['price']}币",
                         f"幻境币 {run.coin} → {run.coin - stock['price']}"], [("确认购买", command("确认购买"))])
        allowed = [choice("buy", **args)]
    elif kind == "refresh":
        if run.phase != "shop":
            raise Rejection("action_unavailable_in_current_view", run.phase)
        if run.node_state["refresh_used"]:
            raise Rejection("shop_refresh_already_used")
        if run.coin < 8:
            raise Rejection("insufficient_coin", "shop_refresh")
        screen = Screen(["确认刷新货架？", f"幻境币 {run.coin} → {run.coin - 8}",
                         "每店仅一次：更换仍有库存的商品，售罄商品不补货；确认后不能恢复原货架。"], [("确认刷新", command("确认刷新商店"))])
        allowed = [choice("refresh")]
    elif kind == "upgrade":
        skill_id = args["skill"]
        if run.phase != "event":
            raise Rejection("action_unavailable_in_current_view", run.phase)
        level = run.actor.skills.get(skill_id, 0)
        if not level:
            raise Rejection("skill_not_learned", skill_id)
        if level >= min(5, run.stage + 2):
            raise Rejection("skill_stage_locked", skill_id)
        cost = UPGRADE_COST[level]
        if run.coin < cost:
            raise Rejection("insufficient_coin", skill_id)
        skill = SKILLS[skill_id]
        screen = Screen(["确认强化技能？", skill.at(level).name + " → " + skill.at(level + 1).name,
                         skill_summary(skill.at(level + 1)), f"幻境币 {run.coin} → {run.coin - cost}"], [("确认强化", command("确认强化"))])
        allowed = [choice("upgrade", **args)]
    elif kind == "grade_up":
        from .content import GRADE_NAMES
        from .map import grade_limit
        instance = next((v for v in [*run.actor.equipment, *run.equipment_bag] if v and v["id"] == args["equipment"]), None)
        if instance is None:
            raise Rejection("equipment_missing")
        rank = GRADES.index(instance["grade"])
        if rank >= grade_limit(run.stage, run.depth):
            raise Rejection("equipment_grade_locked", instance["definition"])
        screen = Screen(["确认装备升品？", equipment_name(instance), f"{GRADE_NAMES[rank]} → {GRADE_NAMES[rank + 1]}",
                         "消耗本次奇遇的免费选择；只提升所选这件，新增上限不会补满生命或能量。"], [("确认升品", command("确认升品"))])
        allowed = [choice("event", **args)]
    elif kind in ("discard", "sell_book", "sell_equipment", "learn"):
        if run.phase == "battle":
            raise Rejection("battle_equipment_frozen", run.id)
        if kind == "sell_equipment" and run.phase != "shop":
            raise Rejection("action_unavailable_in_current_view", run.phase)
        item_kind = args.get("kind", "book" if kind in ("sell_book", "learn") else "equipment")
        instance = args.get("instance", args.get("book", args.get("equipment")))
        if item_kind == "item":
            if run.actor.items.get(instance, 0) <= 0:
                raise Rejection("consumable_missing", instance)
            label = ITEMS[instance].name + " ×1"
        else:
            item = next((v for v in (run.books if item_kind == "book" else run.equipment_bag) if v["id"] == instance), None)
            if item is None:
                raise Rejection("book_missing" if item_kind == "book" else "equipment_missing", instance)
            label = "技能书·" + SKILLS[item["definition"]].at(1).name if item_kind == "book" else equipment_name(item)
        verb = {"discard": "丢弃", "sell_book": "出售", "sell_equipment": "出售", "learn": "学习"}[kind]
        lines = ["确认" + verb + " · " + label]
        if kind.startswith("sell"):
            amount = (8 if item["definition"] in run.actor.skills else 6) if kind == "sell_book" else EQUIPMENT_SELL[GRADES.index(item["grade"])]
            lines.append(f"获得{amount}幻境币 · 余额 {run.coin} → {run.coin + amount}")
        elif kind == "learn":
            lines.extend([skill_summary(SKILLS[item["definition"]].at(1)), "消耗这本书；本局学会后不能遗忘或换技。"])
        else:
            lines.append("只丢弃所选一件，不获得幻境币；永久解锁与穿戴装备不受影响。")
        screen = Screen(lines, [("确认" + verb, command({"discard": "确认丢弃", "sell_book": "确认卖书", "sell_equipment": "确认卖装", "learn": "确认学习"}[kind]))])
        allowed = [choice(kind, **args)]
    else:
        raise Rejection("parameters_invalid")
    screen.buttons.append(("取消确认", command("取消确认")))
    screen.lines.append("确认前可取消；局面或对象变化后需重新预览。")
    return screen, allowed
