"""Transport-neutral compact views; adapters own Markdown and keyboards."""

from dataclasses import dataclass, field

from .content import COIN_RANGES, CONTENT_VERSION, EQUIPMENT, EVENTS, GRADE_NAMES, GRADES, IDENTITIES, ITEMS, SKILLS, THEMES

KINDS = {"normal": "普通战", "elite": "精英战", "risk_elite": "险路精英", "route_boss": "险路首领",
         "stage_boss": "轮末首领", "fortune": "福缘", "accident": "事故", "shop": "商店", "encounter": "奇遇"}
PHASES = {"route": "选线", "branch": "分叉", "node": "待进入", "battle": "战斗", "reward": "领奖",
          "event": "奇遇", "accident": "事故", "shop": "商店", "boss_regroup": "首领整理", "terminal": "已结束"}
SLOTS = ("武器", "防具", "饰品一", "饰品二", "饰品三")
RESULTS = {"clear": "三轮通关", "finished_with_skips": "抵达终点（有跳过）", "abandoned": "主动结束",
           "loss": "战败", "draw": "平局", "mutual_death": "相灭", "won": "胜利", "erosion_loss": "侵蚀终结"}


@dataclass
class Screen:
    lines: list[str]
    buttons: list[tuple[str, str]] = field(default_factory=list)
    links: list[tuple[str, str]] = field(default_factory=list)
    reason: str = ""
    subject: str = ""


def command(text, token=""):
    return "虚空幻境 " + text + (" " + token if token else "")


def token(scope, version, now):
    return f"@{scope}.{version}.{int(now)}.{CONTENT_VERSION}"


def equipment_name(instance):
    return "空" if instance is None else f"{GRADE_NAMES[GRADES.index(instance['grade'])]}·{EQUIPMENT[instance['definition']].name}"


def reward_name(reward):
    kind = reward["kind"]
    if kind == "equipment":
        return equipment_name(reward["instance"])
    if kind == "book":
        return "技能书·" + SKILLS[reward["definition"]].at(1).name
    if kind == "item":
        return f"{ITEMS[reward['definition']].name} ×{reward.get('amount', 1)}"
    return f"幻境币 ×{reward['amount']}"


def fighter_lines(actor):
    s = actor.stats()
    result = [f"{actor.name}  HP {actor.hp}/{s['max_hp']}  能量 {actor.energy}/{s['max_energy']}  盾 {actor.shield_total()}",
              f"攻击 {s['attack']}  防御 {s['defense']}  速度 {s['speed']}"]
    state = []
    for kind, layers in actor.dots.items():
        if layers:
            state.append(f"{'毒' if kind == 'poison' else '火'} {len(layers)}层")
    labels = {"control": "硬控", "slow": "迟缓", "weakness": "虚弱", "mirage": "迷", "guard": "防守"}
    for key, value in actor.statuses.items():
        name = labels.get(key, SKILLS[key].at(actor.skills.get(key, 1)).name if key in SKILLS else ITEMS[key].name if key in ITEMS else "增益")
        state.append(name + ("·" + {"stun": "晕", "petrify": "石化", "ice": "冰"}[value["kind"]] if key == "control" else ""))
    if actor.charge:
        state.append("蓄力中")
    if actor.delayed:
        state.append("清明待结算")
    if state:
        result.append("状态：" + "、".join(state))
    return result


def run_screen(run, version, now):
    if run.phase == "terminal":
        summary = run.summary
        return Screen([RESULTS.get(summary["result"], summary["result"]),
                       f"有效节点 {summary['counts']['resolved']}/30 · 战斗 {summary['counts']['turns']}回合",
                       f"成绩 {summary['score'] if summary['score'] is not None else '不计榜'}"],
                      [("再入幻境", command("开始")), ("战绩", command("战绩"))])
    mark = token(run.id, version, now)
    lines = [f"第{run.stage}轮 · {run.depth}/10 · {PHASES[run.phase]} · 幻境币 {run.coin}"]
    lines.extend(fighter_lines(run.actor))
    links = [("状态详情", command("状态")), ("技能说明", command("技能")), ("本轮路线", command("路线"))]
    buttons = []
    if run.phase == "route":
        lines.append("A 蚀棘道 · B 镜影道 · C 星陨险路")
        lines.append("A、B各两处分叉，选一边后回本线；C前四处准备，5～8处连续战斗、奖励更高。")
        buttons = [("蚀棘道", command("选线 A", mark)), ("镜影道", command("选线 B", mark)), ("星陨险路", command("选线 C", mark))]
    elif run.phase == "branch":
        choices = [n for n in run.map[str(run.stage)] if n["route"] == run.route and n["depth"] == run.depth]
        for node in choices:
            lines.append(f"{'左' if node['side'] == 'left' else '右'}：{THEMES[node['theme']][0]} · {KINDS[node['kind']]}")
            lines.extend(node_preview(run, node))
        buttons = [("走左侧", command("分叉 左", mark)), ("走右侧", command("分叉 右", mark))]
    elif run.phase == "node":
        lines.append(KINDS[run.node["kind"]])
        lines.extend(node_preview(run, run.node))
        buttons = [("进入", command("进入", mark)), ("整理", command("背包"))]
    elif run.phase == "battle":
        from .content import ENEMIES
        battle = run.battle
        lines.append(f"第{battle.turn}回合 · {ENEMIES[battle.enemy_definition].name} · 意图：{battle.enemy_action.get('name', '普攻')}")
        lines.extend(fighter_lines(battle.actors[1]))
        lines.extend(trace_lines(battle.trace[-5:]))
        if "control" in run.actor.statuses:
            buttons = [("度过回合", command("等待", mark))]
        elif run.actor.charge:
            buttons = [("释放", command("释放", mark)), ("取消蓄力", command("取消蓄力", mark))]
        else:
            probability = (10, 30, 50, 70, 90, 100)[min(battle.turn - 1, 5)]
            lines.append(f"本回合撤退成功率 {probability}%")
            buttons = [("普攻", command("攻击", mark)), ("防守", command("防守", mark)),
                       ("施放技能", command("技能 行动")), ("用道具", command("道具")),
                       ("凝神", command("凝神", mark)), ("撤退", command("撤退", mark))]
    elif run.phase == "boss_regroup":
        lines.append("首领遭遇已保存；续战沿原回合结算，不能重抽。")
        buttons = [("续战", command("续战", mark)), ("整理", command("背包")), ("道具", command("道具"))]
    elif run.phase == "reward":
        offers = run.node_state["offer"]
        for i, reward in enumerate(offers, 1):
            lines.append(f"{i}. {reward_name(reward)}")
            buttons.append((f"选择 {i}", command(f"奖励选择 {i}")))
        buttons.append(("整理", command("背包")))
    elif run.phase in ("event", "accident"):
        event = EVENTS[run.node["event"]]
        lines.append(event.name)
        if not run.node_state.get("free_used"):
            for i, option in enumerate(event.options, 1):
                lines.append(f"{i}. {option.label}" + ("（50%获得补给）" if option.probability_bp < 10000 else ""))
                buttons.append((option.label, command(f"事件 {i}" if option.op != "grade_up" else f"升品选择 {i}", mark if run.phase != "accident" and option.op != "grade_up" else "")))
        if run.phase == "event":
            buttons.extend([("强化技能", command("强化")), ("离开", command("离开", mark))])
    elif run.phase == "shop":
        buttons = [("货架", command("商店")), ("背包装备", command("背包")), ("离开", command("离开", mark))]
    if len(buttons) < 6:
        buttons.append(("结束本局", command("结束")))
    return Screen(lines, buttons, links)


def node_preview(run, node):
    if "enemy" not in node:
        return ["书、装备与补给三选一；主题提高对应构筑出现机会。"] if node["kind"] == "fortune" else []
    from .map import enemy_fighter
    enemy = enemy_fighter(node["enemy"], run.stage, node["depth"], node["kind"], "enemy", run.difficulty)
    stats = enemy.stats()
    low, high = COIN_RANGES[node["kind"]][run.stage - 1]
    lines = [f"{enemy.name} · 生命{enemy.hp} 攻{stats['attack']} 防{stats['defense']} 速{stats['speed']}",
             f"毒抗{enemy.resists['poison'] / 100:g}% 火抗{enemy.resists['fire'] / 100:g}% · 胜利{low}～{high}币"]
    if enemy.immune:
        lines.append("免疫：" + "、".join({"stun": "晕", "petrify": "石化", "ice": "冰"}.get(k, k) for k in enemy.immune))
    if node["kind"] != "stage_boss":
        lines.append("胜后书、装备与币或道具三选一；撤退无奖励。")
    return lines


def trace_lines(trace):
    result = []
    for row in trace:
        prefix = f"{row['turn']} · " + {"player": "你", "enemy": "敌方", "0": "甲", "1": "乙"}.get(row["actor"], row["actor"]) + " "
        event = row["event"]
        if event == "damage":
            text = f"造成{row['amount']}伤害，实际扣血{row['hp_loss']}"
        elif event in ("shield", "heal", "energy"):
            text = {"shield": "获得护盾", "heal": "恢复生命", "energy": "恢复能量"}[event] + str(row["amount"])
        elif event == "skill":
            text = SKILLS[row["skill"]].at(row["level"]).name + f" · 消耗{row['cost']}能量"
        elif event == "item_used":
            text = "使用" + ITEMS[row["item"]].name
        elif event == "retreat":
            text = f"撤退{'成功' if row['success'] else '失败'}（{row['probability'] / 100:g}%）"
        elif event == "dot_added":
            text = f"增加{'毒' if row['kind'] == 'poison' else '火'}{row['amount']}层"
        elif event == "automatic_decision":
            continue
        else:
            text = {"guard": "防守", "action_skipped": "本回合无法行动", "charge_start": "开始蓄力",
                    "charge_interrupted": "蓄力被打断", "controlled": "受到硬控", "cleanse": "净化负面", "miss": "攻击落空", "status": "状态变化"}.get(event, event)
        result.append(prefix + text)
    return result
