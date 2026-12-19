"""Transport-neutral compact views; adapters own Markdown and keyboards."""

from dataclasses import dataclass, field

from .content import COIN_RANGES, CONTENT_VERSION, EQUIPMENT, EVENTS, GRADE_NAMES, GRADES, IDENTITIES, ITEMS, SKILLS, THEMES, events_for
from .map import MAP_PROFILE
from .themes import theme_name

KINDS = {"normal": "普通战", "elite": "精英战", "risk_elite": "险路精英", "route_boss": "险路首领",
         "stage_boss": "轮末首领", "fortune": "福缘", "accident": "事故", "shop": "商店", "encounter": "奇遇"}
PHASES = {"route": "选线", "branch": "分叉", "node": "待进入", "battle": "战斗", "reward": "领奖",
          "event": "奇遇", "accident": "事故", "shop": "商店", "boss_regroup": "首领整理", "terminal": "已结束"}
SLOTS = ("武器", "防具", "饰品一", "饰品二", "饰品三")
RESULTS = {"clear": "三轮通关", "finished_with_skips": "抵达终点（有跳过）", "abandoned": "主动结束",
           "loss": "战败", "draw": "平局", "mutual_death": "相灭", "won": "胜利", "erosion_loss": "侵蚀终结", "expired": "挑战到期"}


@dataclass
class Screen:
    lines: list[str]
    buttons: list[tuple[str, str]] = field(default_factory=list)
    links: list[tuple[str, str]] = field(default_factory=list)
    reason: str = ""
    subject: str = ""
    headings: set[int] = field(default_factory=lambda: {0})
    inline: dict[int, tuple[str, str]] = field(default_factory=dict)
    route_map: dict | None = None
    auto_map: bool = False
    evict_map_run: str = ""

    def heading(self, text):
        self.headings.add(len(self.lines))
        self.lines.append(text)

    def action(self, label, target, description=""):
        self.inline[len(self.lines)] = (label, target)
        self.lines.append(label + ("：" + description if description else ""))

    def prepend(self, text):
        self.lines.insert(0, text)
        self.headings = {i + 1 for i in self.headings}
        self.inline = {i + 1: value for i, value in self.inline.items()}


def command(text, token=""):
    """New menus use natural text; legacy state tokens remain input-only."""
    return "虚空幻境 " + text


def token(scope, version, now, content_version=CONTENT_VERSION):
    return f"@{scope}.{version}.{int(now)}.{content_version}"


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
    result = [f"{actor.name} · 生命 {actor.hp}/{s['max_hp']} · 能量 {actor.energy}/{s['max_energy']} · 护盾 {actor.shield_total()}",
              f"攻击 {s['attack']}  防御 {s['defense']}  速度 {s['speed']}"]
    state = []
    for kind, layers in actor.dots.items():
        if layers:
            state.append(f"{'毒' if kind == 'poison' else '火'} {len(layers)}层")
    labels = {"control": "无法行动", "slow": "迟缓", "weakness": "虚弱", "mirage": "迷惑", "guard": "防守", "mark": "猎星标记"}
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
        screen = Screen([RESULTS.get(summary["result"], summary["result"]),
                       f"已完成 {summary['counts']['resolved']}/30关 · 战斗 {summary['counts']['turns']}回合",
                       f"成绩 {summary['score'] if summary['score'] is not None else '不计榜'}"],
                      [("再入幻境", command("开始")), ("战绩", command("战绩"))])
        if run.mode == "daily":
            from .content import TITLES
            screen.prepend("每日挑战 · " + run.challenge_day + (" · 普通" if run.difficulty == "normal" else " · 困难"))
            if not summary.get("eligible_score"):
                screen.lines[3] = "本局不计入每日榜。"
            unlocked = summary.get("challenge_titles_unlocked", [])
            if unlocked:
                screen.lines.append("获得称号：" + "、".join(TITLES[title][0] for title in unlocked))
            screen.lines.append("每日机会已使用，明日可再次挑战。")
            screen.buttons = [("每日挑战", command("每日")), ("开始漫游", command("开始"))]
            screen.links = [("每日榜", command("每日榜 " + ("普通" if run.difficulty == "normal" else "困难"))), ("周挑战", command("周挑战"))]
        return screen
    from .descriptions import PASSIVES, event_summary, reward_summary, skill_summary
    from .schemas import Rejection
    from .replies import REASONS
    screen = Screen(["虚空幻境 · " + PHASES[run.phase],
                     f"{IDENTITIES[run.actor.identity].name} · 第{run.stage}/3轮 · 第{run.depth}/10处 · 幻境币 {run.coin}"])
    if run.mode == "daily":
        screen.lines[0] = "每日挑战 · " + run.challenge_day + " · " + PHASES[run.phase]
    screen.lines.extend(fighter_lines(run.actor))
    screen.links = [("状态详情", command("状态")), ("已学技能", command("技能")), ("本轮路线", command("路线"))]
    lines, buttons = screen.lines, screen.buttons
    if run.phase == "route":
        screen.heading("选择本轮路线")
        for route, label in (("A", "蚀棘道"), ("B", "镜影道"), ("C", "星陨险路")):
            nodes = [n for n in run.map[str(run.stage)] if n["route"] == route]
            themes = "、".join(dict.fromkeys(theme_name(n["theme"], run.content_version) for n in nodes))
            if run.map_profile == MAP_PROFILE:
                forks = sorted({n["depth"] for n in nodes if n.get("side")})
                screen.action(themes, command("选线 " + route), f"第{forks[0]}、{forks[1]}处分叉")
            else:
                screen.action(label, command("选线 " + route), themes + ("；前四处准备，第5～7处连续险战" if route == "C" else "；第2、6处左右二选一"))
        lines.append("第10处为主题首领；选定后不能换线。" if run.map_profile == MAP_PROFILE else
                     "第8处三线交汇，第10处为本轮首领；选定后不能换线。")
        buttons.append(("整理", command("背包")))
    elif run.phase == "branch":
        choices = [n for n in run.map[str(run.stage)] if n["route"] == run.route and n["depth"] == run.depth]
        for node in choices:
            side = "左" if node["side"] == "left" else "右"
            affinity = theme_name(node.get("reward_theme", node["theme"]), run.content_version)
            screen.action("走" + side + "侧", command("分叉 " + side), f"{affinity} · {KINDS[node['kind']]}")
            lines.extend(node_preview(run, node))
        lines.append("只进入所选一边，下一处回到本线。")
        buttons.append(("整理", command("背包")))
    elif run.phase == "node":
        lines.append(KINDS[run.node["kind"]])
        lines.extend(node_preview(run, run.node))
        screen.action("进入", command("进入"), "开始当前遭遇")
        buttons.append(("整理", command("背包")))
    elif run.phase == "battle":
        from .content import ENEMIES
        battle = run.battle
        lines.append(f"第{battle.turn}回合 · {ENEMIES[battle.enemy_definition].name} · 意图：{battle.enemy_action.get('name', '普攻')}")
        if ENEMIES[battle.enemy_definition].notes:
            lines.append(ENEMIES[battle.enemy_definition].notes)
        lines.extend(fighter_lines(battle.actors[1]))
        previous = [row for row in battle.trace if row["turn"] == battle.turn - 1]
        if previous:
            screen.heading("上回合")
            lines.extend(trace_lines(previous))
        screen.heading("本回合行动")
        if "control" in run.actor.statuses:
            screen.action("度过回合", command("等待"), "你现在无法行动；本回合敌方照常出手，毒火也会生效，不能撤退")
        elif run.actor.charge:
            screen.action("释放", command("释放"), "完成蓄力技能，占本回合行动")
            screen.action("取消蓄力", command("取消蓄力"), "改为防守，不返还能量；蓄力中不能撤退")
        else:
            probability = retreat_probability(battle.turn) // 100
            screen.action("攻击", command("攻击"), "普通攻击，不消耗能量")
            for skill_id, level in run.actor.skills.items():
                stage = SKILLS[skill_id].at(level)
                detail = skill_summary(stage) + f"；耗{battle.skill_cost(run.actor, stage.energy)}能量"
                try:
                    battle.validate_action(run.actor, {"op": "skill", "skill": skill_id})
                    screen.action(stage.name, command("施放 " + stage.name), detail)
                except Rejection as exc:
                    reason = f"冷却还剩{run.actor.ready[skill_id] - battle.turn}回合" if exc.reason == "skill_cooling_down" else REASONS[exc.reason]
                    lines.append(stage.name + "：" + detail + "；" + reason)
            lines.append("身份特性：" + PASSIVES[IDENTITIES[run.actor.identity].passive])
            screen.action("防守", command("防守"), "本回合直接攻击伤害减少35%，不减少毒火伤害")
            screen.action("凝神", command("凝神"), "恢复3能量，占本回合行动")
            lines.append(f"本回合可撤退{probability}%；每完成一回合提高20个百分点，最高100%。")
            buttons.extend([("撤退（" + str(probability) + "%）", command("撤退")), ("战斗道具", command("道具"))])
    elif run.phase == "boss_regroup":
        lines.append(f"第{run.battle.turn}回合暂时离开首领；当前生命、敌人状态和毒火都会保留。继续打时会先处理完这一回合，敌人不会额外多打一次。")
        buttons.extend([("续战", command("续战")), ("整理", command("背包")), ("道具", command("道具"))])
    elif run.phase == "reward":
        offers = run.node_state["offer"]
        for i, reward in enumerate(offers, 1):
            screen.action(reward_name(reward), command(f"奖励选择 {i}"), reward_summary(reward))
        lines.append("只能选一项，其余的放弃；只是打开预览还不算拿到奖励。")
        buttons.append(("整理", command("背包")))
    elif run.phase in ("event", "accident"):
        event = events_for(run.content_version)[run.node["event"]]
        lines.append(event.name)
        if not run.node_state.get("free_used"):
            for i, option in enumerate(event.options, 1):
                screen.action(option.label, command(f"事件 {i}" if option.op != "grade_up" else f"升品选择 {i}"), event_summary(option))
        else:
            lines.append("本次免费选择已完成，可整理或继续前行。")
        if run.phase == "event":
            buttons.extend([("强化技能", command("强化")), ("离开", command("离开"))])
    elif run.phase == "shop":
        buttons.extend([("货架", command("商店")), ("背包装备", command("背包")), ("离开", command("离开"))])
    if run.phase != "battle":
        screen.links.append(("结束本局", command("结束")))
    return screen


def retreat_probability(turn):
    from .battle import retreat_probability as probability
    return probability(turn)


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
    from .content import ENEMIES
    if ENEMIES[node["enemy"]].notes:
        lines.append(ENEMIES[node["enemy"]].notes)
    if node["kind"] != "stage_boss":
        lines.append("打赢后从技能书、装备和幻境币或道具里三选一；撤退没有奖励。")
    return lines


def trace_lines(trace):
    result = []
    for row in trace:
        prefix = f"第{row['turn']}回合 · " + {"player": "你", "enemy": "敌方", "0": "甲", "1": "乙"}.get(row["actor"], "参战者") + " "
        event = row["event"]
        if event == "damage":
            text = f"造成{row['amount']}伤害，实际扣血{row['hp_loss']}"
        elif event in ("shield", "heal", "energy"):
            text = {"shield": "获得护盾", "heal": "恢复生命", "energy": "恢复能量"}[event] + str(row["amount"])
        elif event == "skill":
            text = SKILLS[row["skill"]].at(row["level"]).name + f" · 消耗{row['cost']}能量"
        elif event == "item_used":
            text = "使用" + ITEMS[row["item"]].name
        elif event == "shield_sunder":
            text = f"拆除敌方护盾{row['amount']}，不扣生命"
        elif event == "retreat":
            text = f"撤退{'成功' if row['success'] else '失败'}（{row['probability'] / 100:g}%）"
        elif event == "dot_added":
            text = f"增加{'毒' if row['kind'] == 'poison' else '火'}{row['amount']}层"
        elif event == "boss_phase":
            text = "首领进入第二阶段"
        elif event == "shield_spent":
            text = f"消耗自身护盾{row['amount']}增强攻击"
        elif event in ("mark_added", "mark_consumed", "mirage_converted"):
            text = {"mark_added": "留下标记", "mark_consumed": "攻击消耗旧标记", "mirage_converted": "将迷转为虚弱"}[event]
        elif event == "automatic_decision":
            continue
        else:
            text = {"guard": "防守", "action_skipped": "本回合无法行动", "charge_start": "开始蓄力",
                    "charge_interrupted": "蓄力被打断", "controlled": "暂时无法行动", "cleanse": "净化负面", "miss": "攻击落空", "status": "状态变化"}.get(event, "效果结算")
            if event == "action_skipped":
                if row.get("fallback_attack"):
                    text = "道具条件失效，改用普攻"
                text += {"hard_control": "（被控住了）", "charge_interrupted": "（蓄力被打断）", "action_condition_lost": "（先手行动后条件不再满足）",
                         "consumable_target_not_charging": "（敌已不在蓄力，道具未消耗）",
                         "consumable_target_has_no_shield": "（敌已无盾，道具未消耗）"}.get(row.get("reason"), "")
        result.append(prefix + text)
    return result
