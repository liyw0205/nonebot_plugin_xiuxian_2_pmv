"""Strict command parsing and player views over the persistent applications."""

import re
from copy import deepcopy

from .battle import validate_item
from .choices import accident_preview, equipment_contributions, reward_preview
from .content import (
    BUILDS, CONTENT_VERSION, EQUIPMENT, GRADE_NAMES, GRADES, IDENTITIES, ITEMS,
    SKILL_CODES, SKILLS, TITLES, UPGRADE_COST,
)
from .map import MAP_PROFILE
from .schemas import Rejection
from .pvp import default_build, replay_match
from .screens import (
    KINDS, RESULTS, SLOTS, Screen, command, equipment_name, fighter_lines,
    reward_name, run_screen, token, trace_lines,
)
from .strategy import STRATEGIES

HELP = {
    "路线": ["每局随机身份，三轮连续探索，生命与物品跨轮保留。", "A、B各有两处分叉，二选一后回本线；C前四处准备，随后精英、精英、首领。", "第8处交汇，每轮第10处为首领，击败后才可跨轮。", "虚空幻境 选线 A/B/C；虚空幻境 分叉 左/右；虚空幻境 进入"],
    "战斗": ["每回合一个行动：普攻、防守、技能、药品或凝神。战后不自动回血。", "防守减伤35%；盾先承伤，盾上限为最大生命的一半。", "毒火与控制按回合结算；技能冷却、能量和目标条件决定能否施放。", "撤退率随本场回合为10/30/50/70/90/100%，与尝试次数无关。", "普通遭遇撤退会跳过，轮末首领保存原遭遇供续战；结束本局不掷概率。", "虚空幻境 攻击/防守/凝神/撤退；虚空幻境 施放 S01；虚空幻境 续战"],
    "技能": ["普攻常驻，身份专属固定，额外技能最多三个。", "学会后不能遗忘或换技，满槽新书只能出售。技能五阶段会改名。", "奇遇中用幻境币强化，升级费用为8/14/24/36，三轮最高阶段3/4/5。", "虚空幻境 学习 <书实例ID>；虚空幻境 卖书 <书实例ID>；虚空幻境 强化 S01"],
    "装备": ["武器1、防具1、饰品3；同一饰品不能重复佩戴。", "五品阶为凡、灵、法、宝、仙；装备有固定机制和品阶数量的副词条。", "非战斗任意界面可整理、换装、用道具；战斗中装备与技能冻结。", "六种药恢复最大生命或能量的25/35/50%，向下取整且至少1。战中喝药占一个行动。", "虚空幻境 装备 <实例ID> <1..5>；虚空幻境 卸下 <1..5>；虚空幻境 用物 <道具ID>"],
    "PVP": ["仅可选本人真实获得过的身份、技能阶段、装备品阶和道具。预览与未选奖励不解锁。", "PVP使用标准装备、满生命、初始能量3，不携带PVE实物、幻境币、当前血蓝或局内叠层。", "专属加最多三额外技能，五装备槽，最多三种道具各一件一次。技能和道具整场自动。", "邀请→对方应战→邀请者确认，邀请15分钟过期。确认后后台继续，断线或重启不重抽。", "虚空幻境 PVP 保存；PVP 身份 <ID>；PVP 专属 <阶段>；PVP 技能 <1..3> <S01> <阶段>", "PVP 装备 <1..5> <装备ID> <凡/灵/法/宝/仙>；PVP 道具 <1..3> <道具ID>；空槽用 空", "PVP 策略 均衡/进攻/防守；PVP 技能顺序 S01,S02；PVP 道具顺序 <ID,ID>", "虚空幻境 PVP 邀请 <用户ID或@>；PVP 应战/确认/拒绝 <邀请ID>；PVP 观战 <对局ID>"],
    "战绩": ["有效节点优先计分，再计轮末、险路首领、精英与完整通关，剩余药币不加分。", "按规则版本、地图、难度、身份和进入险路轮数分榜，同分并列；弃局不入榜。", "称号只展示，不改变主游戏属性；PVP是独立友谊战记录，不提供修仙资源或排位积分。", "虚空幻境 榜 <普通/困难> <身份ID> <风险轮数0..3>；虚空幻境 称号 <称号ID/空>"],
}


def integer(value, low, high, reason="parameters_invalid"):
    if not re.fullmatch(r"[0-9]{1,3}", value) or not low <= int(value) <= high:
        raise Rejection(reason)
    return int(value)


def arity(values, low, high=None):
    if not low <= len(values) <= (low if high is None else high):
        raise Rejection("parameters_invalid")


def definition(value, definitions):
    if value in definitions:
        return value
    if definitions is SKILLS and value.upper() in SKILL_CODES:
        return SKILL_CODES[value.upper()]
    for key, item in definitions.items():
        if definitions is SKILLS and any(s.name == value for s in item.stages):
            return key
        if getattr(item, "name", None) == value or isinstance(item, tuple) and item[0] == value:
            return key
    raise Rejection("definition_missing", value)


def grade(value):
    aliases = dict(zip(("凡", "灵", "法", "宝", "仙"), GRADES))
    aliases.update(zip(GRADE_NAMES, GRADES))
    result = aliases.get(value, value)
    if result not in GRADES:
        raise Rejection("equipment_definition_invalid", value)
    return result


class VoidRealmCommands:
    def __init__(self, pve, pvp, names=None):
        self.pve, self.pvp, self.repository = pve, pvp, pve.repository
        self.names = names or (lambda owner, fallback="": fallback or "旅人")

    def _active(self, owner):
        value = self.pve.current(owner)
        if value is None:
            raise Rejection("active_run_missing")
        return value

    def _mark(self, owner):
        run, version = self._active(owner)
        return token(run.id, version, self.pve.clock())

    def _scope(self, mark, scope, version):
        if mark is None:
            return scope, version, None
        saved_scope, saved_version, issued = mark
        if saved_scope != (scope or "new"):
            raise Rejection("wrong_run", saved_scope)
        return scope, saved_version, issued

    def menu(self, owner):
        active = self.pve.current(owner)
        catalog = self.repository.catalog(owner)
        title = self.repository.profile(owner)
        lines = ["虚空幻境 · " + self.names(owner, active[0].actor.name if active else "")]
        if title in TITLES:
            lines.append(TITLES[title][0])
        if active:
            run = active[0]
            lines.append(f"第{run.stage}轮 {run.depth}/10 · {PHASE_LABEL(run.phase)} · 幻境币 {run.coin}")
            lines.extend(fighter_lines(run.actor)[:1])
            buttons = [("继续本局", command("局面")), ("结束并重开", command("重开")), ("PVP", command("PVP")), ("战绩", command("战绩"))]
        else:
            lines.append("暂无进行中的幻境")
            buttons = [("开始漫游", command("开始", token("new", 0, self.pve.clock()))), ("PVP构筑", command("PVP")), ("战绩", command("战绩")), ("分组帮助", command("帮助"))]
        lines.append("已获得 " + " · ".join(f"{label}{sum(r['kind'] == kind for r in catalog)}/{count}" for kind, label, count in
                      (("identity", "身份", 6), ("skill", "技能", 31), ("equipment", "装备", 24), ("item", "道具", 18))))
        return Screen(lines, buttons, [("解锁目录", command("目录")), ("构筑建议", command("构筑建议"))])

    def handle(self, owner, operation, text="", nickname=""):
        raw = " ".join(str(text).split())
        if len(raw) > 2048:
            raise Rejection("parameters_invalid")
        words = raw.split()
        mark = None
        if words and words[-1].startswith("@"):
            parts = words.pop()[1:].split(".")
            if len(parts) != 4 or not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", parts[0]):
                raise Rejection("button_token_invalid")
            if parts[3] != CONTENT_VERSION:
                raise Rejection("button_content_version_expired", parts[3])
            if not re.fullmatch(r"[0-9]{1,9}", parts[1]) or not re.fullmatch(r"[0-9]{1,12}", parts[2]):
                raise Rejection("button_token_invalid")
            mark = (parts[0], int(parts[1]), int(parts[2]))
        if not words:
            return self.menu(owner)
        action, args = words[0], words[1:]
        if action in ("帮助", "help"):
            arity(args, 0, 1)
            if args:
                if args[0] not in HELP:
                    raise Rejection("parameters_invalid")
                return Screen(["幻境 · " + args[0]] + HELP[args[0]], [("返回", command("帮助"))])
            return Screen(["虚空幻境"], [(name, command("帮助 " + name)) for name in HELP])
        if action in ("局面", "战斗", "继续"):
            arity(args, 0)
            run, version = self._active(owner)
            return run_screen(run, version, self.pve.clock())
        if action == "状态":
            arity(args, 0)
            run, _ = self._active(owner)
            lines = fighter_lines(run.actor)
            lines.extend(f"{SLOTS[i]}：{equipment_name(e)}" for i, e in enumerate(run.actor.equipment))
            lines.extend(equipment_contributions(run.actor))
            if run.actor.next_effects:
                lines.append("待下战生效：" + "、".join(ITEMS[k].name if k in ITEMS else "事故负面" for k in run.actor.next_effects))
            return Screen(lines, [("返回局面", command("局面")), ("装备栏", command("装备栏"))])
        if action == "路线":
            arity(args, 0)
            run, _ = self._active(owner)
            lines = [f"第{run.stage}轮 · 当前{run.depth}/10"]
            for route in ("A", "B", "C"):
                route_nodes = [n for n in run.map[str(run.stage)] if n["route"] in (route, "common")]
                lines.append(route + "：" + " → ".join(f"{d}{KINDS[next(n for n in route_nodes if n['depth'] == d)['kind']]}" for d in range(1, 11)))
            return Screen(lines, [("返回局面", command("局面"))], [("路线与风险", command("帮助 路线"))])
        if action == "技能":
            arity(args, 0, 1)
            return self.skills(owner, args[0] if args else "")
        if action == "奖励选择":
            arity(args, 1)
            run, version = self._active(owner)
            return reward_preview(run, version, self.pve.clock(), integer(args[0], 1, 3, "reward_choice_invalid"))
        if action == "事件" and self._active(owner)[0].phase == "accident":
            arity(args, 1, 2)
            run, version = self._active(owner)
            return accident_preview(run, version, self.pve.clock(), integer(args[0], 1, 2, "event_choice_invalid"), args[1] if len(args) == 2 else "")
        if action == "事故物品":
            arity(args, 1, 2)
            run, _ = self._active(owner)
            if run.phase != "accident" or run.node["event"] != "vr_ev_sealed_gate" or args[0] != "1":
                raise Rejection("action_unavailable_in_current_view", run.phase)
            page = integer(args[1], 1, 999, "page_invalid") if len(args) == 2 else 1
            return self._page(run.equipment_bag, page, "事故物品 1", equipment_name,
                              lambda e: ("选择", command("事件 1 " + e["id"])), "选择交出的背包装备")
        if action in ("道具详情", "装备详情", "身份详情", "战绩详情"):
            arity(args, 1)
            from .descriptions import PASSIVES, equipment_description, item_description
            if action == "战绩详情":
                saved, _ = self.repository.get_run(owner, args[0])
                if saved.phase != "terminal":
                    raise Rejection("action_unavailable_in_current_view", saved.phase)
                summary = saved.summary
                return Screen([RESULTS.get(summary["result"], summary["result"])] +
                              [f"第{h['stage']}轮 {h['depth']}/10 · {KINDS[h['kind']]} · {h['outcome']} · {h['turns']}回合" for h in summary["history"]], [("返回战绩", command("战绩"))])
            if action == "道具详情":
                item = ITEMS[definition(args[0], ITEMS)]
                buttons = []
                active = self.pve.current(owner)
                if active and active[0].actor.items.get(item.id, 0):
                    run, version = active
                    mark_text = token(run.id, version, self.pve.clock())
                    try:
                        validate_item(run.actor, item.id, run.battle is not None)
                        buttons.append(("使用", command("用物 " + item.id, mark_text)))
                    except Rejection:
                        pass
                    if run.phase != "battle":
                        buttons.append(("丢弃一件", command("丢弃 道具 " + item.id, mark_text)))
                return Screen([item.name, item_description(item)], buttons + [("道具", command("道具"))])
            if action == "装备详情":
                equipment = EQUIPMENT[definition(args[0], EQUIPMENT)]
                return Screen([equipment.name, equipment_description(equipment)], [("装备目录", command("目录 装备"))])
            identity = IDENTITIES[definition(args[0], IDENTITIES)]
            return Screen([identity.name, f"生命{identity.hp} 攻击{identity.attack} 防御{identity.defense} 速度{identity.speed}",
                           "专属：" + SKILLS[identity.special].at(1).name, PASSIVES[identity.passive]], [("身份目录", command("目录 身份"))])
        if action in ("背包", "道具", "商店", "装备栏", "装备选择", "书选择", "强化", "升品选择"):
            if action == "强化" and args and args[0] not in ("菜单",):
                pass
            else:
                return self.inventory_view(owner, action, args)
        if action in ("目录", "构筑建议", "战绩", "榜", "称号"):
            if action != "称号" or not args:
                return self.collection_view(owner, action, args)
        if action.upper() == "PVP":
            return self.pvp_command(owner, operation, args, mark, raw)
        if action in ("结束", "重开") and not args:
            mark_text = self._mark(owner)
            return Screen(["结束当前幻境？", "已有永久解锁保留，未选择的奖励不会获得。"],
                          [("确认结束并重开" if action == "重开" else "确认结束", command(action + " 确认", mark_text)), ("返回局面", command("局面"))])
        self._require_operation(owner, operation, raw)
        previous = self.repository.receipt(owner, operation)
        if previous:
            return self._result_screen(owner, previous[1], True)
        if action == "称号":
            arity(args, 1)
            selected = "" if args[0] == "空" else definition(args[0], TITLES)
            result = self.repository.display_title(owner, operation, selected, int(self.pve.clock()), raw)
            return self._result_screen(owner, result)
        mapped, payload = self._pve_action(owner, action, args)
        payload["_input"] = raw
        active = self.pve.current(owner)
        scope, version = (active[0].id, active[1]) if active else ("", 0)
        scope, version, issued = self._scope(mark, scope, version)
        result = self.pve.execute(owner, operation, mapped, payload, run_id=scope, version=version,
                                  issued_at=issued, display_name=self.names(owner, nickname))
        return self._result_screen(owner, result)

    def _require_operation(self, owner, operation, raw):
        if not operation:
            raise Rejection("operation_identity_missing")
        prior = self.repository.receipt(owner, operation)
        if prior and prior[0].get("args", {}).get("_input") != raw:
            raise Rejection("operation_conflict", operation)

    def _result_screen(self, owner, result, replayed=False):
        if result.get("run_id"):
            run, version = self.repository.get_run(owner, result["run_id"])
            screen = run_screen(run, version, self.pve.clock())
        else:
            screen = self.menu(owner)
        if replayed:
            screen.lines.insert(0, "此操作已完成，未重复执行。")
        return screen

    def _pve_action(self, owner, action, args):
        if action == "开始":
            arity(args, 0, 1)
            return "start", {"difficulty": {"普通": "normal", "困难": "hard"}.get(args[0], args[0]) if args else "normal"}
        if action in ("结束", "重开"):
            arity(args, 1)
            if args[0] != "确认":
                raise Rejection("end_confirmation_required")
            return "end" if action == "结束" else "restart", {"confirmed": True}
        if action == "选线":
            arity(args, 1)
            return "route", {"route": args[0].upper()}
        if action == "分叉":
            arity(args, 1)
            return "branch", {"side": {"左": "left", "右": "right"}.get(args[0], args[0])}
        simple = {"进入": "enter", "续战": "resume_boss", "离开": "leave", "刷新商店": "refresh"}
        if action in simple:
            arity(args, 0)
            return simple[action], {}
        battle = {"攻击": "attack", "防守": "guard", "凝神": "focus", "撤退": "retreat", "等待": "wait", "释放": "release", "取消蓄力": "cancel"}
        if action in battle:
            arity(args, 0)
            return "act", {"op": battle[action]}
        if action == "施放":
            arity(args, 1)
            return "act", {"op": "skill", "skill": definition(args[0], SKILLS)}
        if action == "用物":
            arity(args, 1)
            item = definition(args[0], ITEMS)
            return ("act", {"op": "item", "item": item}) if self._active(owner)[0].phase == "battle" else ("use", {"item": item})
        if action == "奖励":
            arity(args, 1, 2)
            mode = {"接收": "receive", "出售": "sell", "放弃": "abandon"}.get(args[1], args[1]) if len(args) == 2 else "receive"
            return "take", {"choice": integer(args[0], 1, 3, "reward_choice_invalid"), "mode": mode}
        if action in ("事件", "事故确认"):
            arity(args, 1, 2)
            return "accident" if action == "事故确认" else "event", {"choice": integer(args[0], 1, 3, "event_choice_invalid"), **({"equipment": args[1]} if len(args) == 2 else {})}
        if action == "购买":
            arity(args, 1)
            return "buy", {"stock": str(integer(args[0], 1, 12, "shop_stock_missing"))}
        if action == "强化":
            arity(args, 1)
            return "upgrade", {"skill": definition(args[0], SKILLS)}
        if action == "装备":
            arity(args, 2)
            return "equip", {"equipment": args[0], "slot": integer(args[1], 1, 5, "equipment_slot_invalid") - 1}
        if action == "卸下":
            arity(args, 1)
            return "unequip", {"slot": integer(args[0], 1, 5, "equipment_slot_invalid") - 1}
        if action in ("学习", "卖书", "卖装"):
            arity(args, 1)
            return {"学习": "learn", "卖书": "sell_book", "卖装": "sell_equipment"}[action], {"equipment" if action == "卖装" else "book": args[0]}
        if action == "丢弃":
            arity(args, 2)
            return "discard", {"kind": {"装备": "equipment", "技能书": "book", "道具": "item"}.get(args[0], args[0]), "instance": args[1]}
        raise Rejection("run_command_invalid", action)

    def skills(self, owner, selection=""):
        if selection and selection != "行动":
            from .descriptions import skill_description
            skill = SKILLS[definition(selection, SKILLS)]
            return Screen([skill.code] + [f"{i}. {s.name} · {s.energy}能量 · 冷却{s.cooldown}回合\n{skill_description(s)}" for i, s in enumerate(skill.stages, 1)], [("返回技能", command("技能"))])
        run, version = self._active(owner)
        mark = token(run.id, version, self.pve.clock())
        lines, buttons, links = ["技能 · " + IDENTITIES[run.actor.identity].name], [], []
        for skill_id, level in run.actor.skills.items():
            skill, stage = SKILLS[skill_id], SKILLS[skill_id].at(level)
            suffix = ""
            if run.battle:
                suffix = f" · 冷却余{max(0, run.actor.ready.get(skill_id, 0) - run.battle.turn)}回合"
            lines.append(f"{skill.code} {stage.name} L{level} · {stage.energy}能量{suffix}")
            links.append((stage.name + "详情", command("技能 " + skill.code)))
            if run.phase == "battle":
                try:
                    run.battle.validate_action(run.actor, {"op": "skill", "skill": skill_id})
                    buttons.append((stage.name, command("施放 " + skill.code, mark)))
                except Rejection:
                    pass
        lines.append(f"额外槽 {len(run.actor.skills) - 1}/3")
        buttons.append(("返回局面", command("局面")))
        return Screen(lines, buttons, links)

    def inventory_view(self, owner, action, args):
        run, version = self._active(owner)
        mark = token(run.id, version, self.pve.clock())
        if action == "强化":
            arity(args, 0, 1)
            lines, buttons = [f"强化 · 幻境币 {run.coin}"], []
            for skill_id, level in run.actor.skills.items():
                skill = SKILLS[skill_id]
                lines.append(f"{skill.code} {skill.at(level).name} L{level}" + (f" → {skill.at(level + 1).name} · {UPGRADE_COST[level]}币" if level < 5 else " · 已满阶"))
                if level < min(5, run.stage + 2):
                    buttons.append(("强化 " + skill.code, command("强化 " + skill.code, mark)))
            buttons.append(("返回局面", command("局面")))
            return Screen(lines, buttons)
        if action in ("装备选择", "书选择"):
            arity(args, 1)
            bag = run.equipment_bag if action == "装备选择" else run.books
            item = next((e for e in bag if e["id"] == args[0]), None)
            if item is None:
                raise Rejection("equipment_missing" if action == "装备选择" else "book_missing")
            if action == "书选择":
                lines = ["技能书 · " + SKILLS[item["definition"]].at(1).name]
                buttons = [] if item["definition"] in run.actor.skills or len(run.actor.skills) >= 4 else [("学习", command("学习 " + item["id"], mark))]
                buttons.append(("出售", command("卖书 " + item["id"], mark)))
            else:
                from .descriptions import equipment_description
                lines = [equipment_name(item), equipment_description(EQUIPMENT[item["definition"]])]
                slot = EQUIPMENT[item["definition"]].slot
                slots = [0] if slot == "weapon" else [1] if slot == "armor" else [2, 3, 4]
                buttons = [("装入" + SLOTS[i], command(f"装备 {item['id']} {i + 1}", mark)) for i in slots]
                if run.phase == "shop":
                    buttons.append(("出售", command("卖装 " + item["id"], mark)))
            buttons.extend([("丢弃", command(f"丢弃 {'装备' if action == '装备选择' else '技能书'} {item['id']}", mark)), ("返回背包", command("背包"))])
            return Screen(lines, buttons)
        if action == "装备栏":
            arity(args, 0)
            return Screen([f"{i + 1}. {SLOTS[i]} · {equipment_name(e)}" for i, e in enumerate(run.actor.equipment)],
                          [("卸下" + SLOTS[i], command(f"卸下 {i + 1}", mark)) for i, e in enumerate(run.actor.equipment) if e] + [("背包", command("背包"))])
        if action == "升品选择":
            arity(args, 1, 2)
            choice = integer(args[0], 1, 3)
            page = integer(args[1], 1, 999, "page_invalid") if len(args) == 2 else 1
            rows = [e for e in [*run.actor.equipment, *run.equipment_bag] if e]
            return self._page(rows, page, f"升品选择 {choice}", lambda e: equipment_name(e), lambda e: ("升品", command(f"事件 {choice} {e['id']}", mark)), "选择装备")
        arity(args, 0, 1)
        page = integer(args[0], 1, 999, "page_invalid") if args else 1
        if action == "背包":
            rows = [("装备选择", e) for e in run.equipment_bag] + [("书选择", b) for b in run.books]
            screen = self._page(rows, page, action,
                                lambda row: equipment_name(row[1]) if row[0] == "装备选择" else "技能书·" + SKILLS[row[1]["definition"]].at(1).name,
                                lambda row: ("查看", command(row[0] + " " + row[1]["id"])), "背包")
            screen.links.extend([("道具", command("道具")), ("装备栏", command("装备栏")), ("当前局面", command("局面"))])
            return screen
        if action == "道具":
            rows = [item for item, count in run.actor.items.items() if count > 0]
            def usable(item):
                try:
                    validate_item(run.actor, item, run.phase == "battle")
                    return ("使用 " + ITEMS[item].name, command("用物 " + item, mark))
                except Rejection:
                    return ("道具说明", command("道具详情 " + item))
            screen = self._page(rows, page, action, lambda item: f"{ITEMS[item].name} ×{run.actor.items[item]}", usable, "道具")
            visible_page = min(page, max(1, (len(rows) + 3) // 4))
            screen.links.extend((ITEMS[item].name + "详情", command("道具详情 " + item))
                                for item in rows[(visible_page - 1) * 4:visible_page * 4])
            return screen
        if action == "商店":
            if run.phase != "shop":
                raise Rejection("action_unavailable_in_current_view", run.phase)
            screen = self._page(run.node_state["stock"], page, action,
                                lambda row: self.stock_label(run, row),
                                lambda row: ("购买 " + row["id"], command("购买 " + row["id"], mark)) if row["stock"] else None, f"商店 · {run.coin}币")
            screen.links.extend([("刷新货架（8币）", command("刷新商店", mark)), ("返回局面", command("局面"))])
            return screen
        raise Rejection("run_command_invalid", action)

    def stock_label(self, run, row):
        reward, actor = row["reward"], run.actor
        text = f"{row['id']}. {reward_name(reward)} · {row['price']}币 · 剩{row['stock']}"
        if reward["kind"] == "item" and ITEMS[reward["definition"]].op == "recover":
            from .battle import recovery_amount
            target = ITEMS[reward["definition"]].params["target"]
            amount = min(recovery_amount(actor, reward["definition"]), actor.stats()["max_" + target] - getattr(actor, target))
            text += f" · 当前使用实际恢复{'生命' if target == 'hp' else '能量'}{amount}"
        if reward["kind"] == "book" and (len(actor.skills) >= 4 or reward["definition"] in actor.skills):
            text += " · 只能收藏后出售，不能学习"
        return text

    def _page(self, rows, page, path, label, button, title):
        pages = max(1, (len(rows) + 3) // 4)
        page = min(page, pages)
        lines, buttons = [f"{title} · {page}/{pages}"], []
        for row in rows[(page - 1) * 4:page * 4]:
            lines.append(label(row))
            selected = button(row)
            if selected:
                buttons.append(selected)
        if not rows:
            lines.append("暂无内容")
        if page > 1:
            buttons.append(("上一页", command(f"{path} {page - 1}")))
        if page < pages:
            buttons.append(("下一页", command(f"{path} {page + 1}")))
        return Screen(lines, buttons, [("主菜单", "虚空幻境")])

    def collection_view(self, owner, action, args):
        if action == "构筑建议":
            arity(args, 0, 1)
            index = integer(args[0], 1, len(BUILDS)) - 1 if args else 0
            build = BUILDS[index]
            return Screen([build.name, "身份：" + IDENTITIES[build.identity].name,
                           "额外技能：" + "、".join(SKILLS[s].at(1).name for s in build.extras),
                           "装备：" + "、".join(EQUIPMENT[e].name for e in build.equipment)],
                          [(b.name, command(f"构筑建议 {i}")) for i, b in enumerate(BUILDS, 1)])
        if action == "称号":
            arity(args, 0)
            unlocked = [r["definition"] for r in self.repository.catalog(owner) if r["kind"] == "title"]
            return Screen(["展示称号"] + [TITLES[t][0] for t in unlocked], [(TITLES[t][0], command("称号 " + t)) for t in unlocked] + [("不显示", command("称号 空"))])
        if action == "目录":
            arity(args, 0, 2)
            kinds = {"身份": ("identity", IDENTITIES), "技能": ("skill", SKILLS), "装备": ("equipment", EQUIPMENT), "道具": ("item", ITEMS)}
            if not args:
                return Screen(["永久解锁"], [(k, command("目录 " + k)) for k in kinds] + [("称号", command("称号"))])
            if args[0] not in kinds:
                raise Rejection("parameters_invalid")
            kind, definitions = kinds[args[0]]
            catalog = {r["definition"]: r["rank"] for r in self.repository.catalog(owner) if r["kind"] == kind}
            page = integer(args[1], 1, 999, "page_invalid") if len(args) == 2 else 1
            def label(key):
                rank = catalog.get(key, 0)
                name = definitions[key].at(1).name if kind == "skill" else definitions[key].name
                return key + " · " + name + (f" · 已获得{'L' + str(rank) if kind == 'skill' else GRADE_NAMES[rank - 1] if kind == 'equipment' else ''}" if rank else " · 未获得")
            return self._page(list(definitions), page, "目录 " + args[0], label,
                              lambda key: ("查看详情", command("技能 " + key if kind == "skill" else "道具详情 " + key if kind == "item" else "装备详情 " + key if kind == "equipment" else "身份详情 " + key)), "目录 · " + args[0])
        if action == "战绩":
            arity(args, 0)
            records = self.repository.records(owner, 6)
            return Screen(["幻境战绩"] + [f"{RESULTS.get(r['result'], r['result'])} · {IDENTITIES[r['identity']].name} · 有效{r['counts']['resolved']}/30 · {r['score'] if r['score'] is not None else '不计榜'}" for r in records],
                          [("查看战绩" + str(i), command("战绩详情 " + r["run_id"])) for i, r in enumerate(records, 1)], [("分榜", command("榜")), ("展示称号", command("称号")), ("PVP战绩", command("PVP 战绩"))])
        if action == "榜":
            arity(args, 0, 3)
            if not args:
                return Screen(["幻境分榜"], [(i.name, command("榜 普通 " + i.id + " 0")) for i in IDENTITIES.values()])
            arity(args, 3)
            difficulty = {"普通": "normal", "困难": "hard"}.get(args[0], args[0])
            if difficulty not in ("normal", "hard"):
                raise Rejection("difficulty_invalid")
            identity = definition(args[1], IDENTITIES)
            risk = integer(args[2], 0, 3)
            namespace = owner.rsplit(":", 1)[0] + ":"
            rows = self.repository.leaderboard(dict(content_version=CONTENT_VERSION, rules_version=CONTENT_VERSION, map_profile=MAP_PROFILE, difficulty=difficulty, identity=identity, risk_stages=risk), namespace=namespace)
            lines = [f"{'普通' if difficulty == 'normal' else '困难'} · {IDENTITIES[identity].name} · 险路{risk}轮"]
            lines.extend(f"{r['rank']}. {self.names(r['owner'])} {r['score']}" for r in rows if r["owner"].startswith(namespace))
            return Screen(lines, [("返回分榜", command("榜"))])
        raise Rejection("run_command_invalid", action)

    def pvp_command(self, owner, operation, args, mark, raw):
        action, args = (args[0], args[1:]) if args else ("配置", [])
        namespace = owner.rsplit(":", 1)[0] + ":"
        if action == "编辑":
            return self.pvp_edit(owner, args)
        if action == "道友":
            arity(args, 0, 1)
            page = integer(args[0], 1, 999, "page_invalid") if args else 1
            return self._page(self.pvp.opponents(owner), page, "PVP 道友", self.names,
                              lambda target: ("邀请 " + self.names(target), command("PVP 邀请 " + target.split(":", 2)[-1], token("build", self.pvp.build(owner)[1] if self.pvp.build(owner) else 0, self.pvp.clock()))), "可邀请道友")
        if action in ("配置", "构筑"):
            arity(args, 0)
            return self.pvp_screen(owner)
        if action == "邀请列表":
            arity(args, 0)
            lines, buttons = ["PVP邀请", "标准装备词条 · 全自动友谊战 · 规则 " + CONTENT_VERSION], []
            for invite in self.pvp.invitations(owner)[:3]:
                state = invite["state"]
                lines.append(f"{invite['id']} · {'待应战' if state['phase'] == 'invited' else '待邀请者确认'}")
                for index, build in enumerate(state["builds"]):
                    if build:
                        lines.extend(self.build_lines(build, "甲" if index == 0 else "乙"))
                mark_text = token(invite["id"], invite["version"], self.pvp.clock())
                if owner == state["owners"][1] and state["phase"] == "invited":
                    buttons.extend([("应战", command("PVP 应战 " + invite["id"], mark_text)), ("拒绝", command("PVP 拒绝 " + invite["id"], mark_text))])
                elif owner == state["owners"][0] and state["phase"] == "accepted":
                    buttons.append(("确认开战", command("PVP 确认 " + invite["id"], mark_text)))
            return Screen(lines, buttons, [("PVP配置", command("PVP"))])
        if action in ("战况", "战报", "重放", "观战", "观战战报"):
            spectator = action in ("观战", "观战战报")
            report = action in ("战报", "观战战报")
            arity(args, 1 if spectator or action == "重放" else 0, 2 if report else 1)
            match_id = args[0] if args else ""
            if spectator:
                state, version = self.pvp.spectate(namespace, match_id), 0
            else:
                value = self.pvp.match(owner, match_id)
                if value is None:
                    raise Rejection("pvp_match_missing")
                state, version = value
                match_id = state["battle"]["id"]
            if action == "重放":
                replayed = replay_match(state).to_dict()
                if state["end_reason"] == "surrender":
                    same = all(replayed[k] == state["battle"][k] for k in replayed if k not in ("result", "phase"))
                else:
                    same = replayed == state["battle"]
                return Screen(["重放校验：" + ("一致" if same else "不一致"), f"已回放{replayed['turns_committed']}回合"], [("返回战况", command("PVP 战况 " + match_id))])
            from .schemas import Fighter
            view = state["battle"]
            report_path = ("PVP 观战战报 " if spectator else "PVP 战报 ") + match_id
            if report:
                page = integer(args[1], 1, 999, "page_invalid") if len(args) == 2 else 1
                return self._page(trace_lines(view["trace"]), page, report_path, str, lambda row: None, "自动战报")
            lines = [f"PVP · 第{view['turn']}回合 · {RESULTS.get(state['result'], '进行中')}"]
            for actor in view["actors"]:
                lines.extend(fighter_lines(Fighter.from_dict(actor)))
            lines.extend(trace_lines(view["trace"][-6:]))
            buttons = [("完整战报", command(report_path))]
            if not spectator:
                buttons.append(("重放校验", command("PVP 重放 " + match_id)))
                if not state["result"]:
                    buttons.append(("认输", command("PVP 认输 " + match_id)))
            return Screen(lines, buttons, [("PVP构筑", command("PVP"))])
        if action == "战绩":
            arity(args, 0)
            rows = self.pvp.records(owner, 6)
            lines = ["PVP友谊战绩"]
            for row in rows:
                state = row["state"]
                result = state["result"]
                if state["owners"][1] == owner and result != "draw":
                    result = "loss" if result == "won" else "won"
                lines.append(f"{RESULTS[result]} · {state['battle']['turns_committed']}回合 · {row['id']}")
            return Screen(lines, [("战报" + str(i), command("PVP 战况 " + row["id"])) for i, row in enumerate(rows, 1)], [("友谊榜", command("PVP 榜"))])
        if action == "榜":
            arity(args, 0)
            return Screen(["PVP友谊战 · 胜场记录"] + [f"{r['rank']}. {self.names(r['owner'])} · {r['wins']}胜 {r['draws']}平 / {r['games']}场" for r in self.pvp.leaderboard(namespace)], [("PVP构筑", command("PVP"))])
        self._require_operation(owner, operation, raw)
        previous = self.repository.receipt(owner, operation)
        if previous:
            screen = self.pvp_screen(owner)
            screen.lines.insert(0, "此操作已完成，未重复执行。")
            return screen
        if action in ("应战", "确认", "拒绝"):
            arity(args, 1)
            if mark:
                scope, version, issued = self._scope(mark, args[0], 0)
            else:
                invite = self.pvp.invitation(owner, args[0])
                scope, version, issued = args[0], invite["version"], None
            result = self.pvp.execute(owner, operation, {"应战": "accept", "确认": "confirm", "拒绝": "decline"}[action], {"invite": scope, "_input": raw}, version=version, issued_at=issued)
            if result.get("match_id"):
                return self.pvp_command(owner, "", ["战况", result["match_id"]], None, "")
            return self.pvp_command(owner, "", ["邀请列表"], None, "")
        if action == "认输":
            arity(args, 1, 2)
            state, version = self.pvp.match(owner, args[0])
            if len(args) == 1:
                return Screen(["确认认输？PVE存档不受影响。"], [("确认认输", command("PVP 认输 " + args[0] + " 确认", token(args[0], version, self.pvp.clock()))), ("返回战况", command("PVP 战况 " + args[0]))])
            if args[1] != "确认":
                raise Rejection("parameters_invalid")
            scope, version, issued = self._scope(mark, args[0], version)
            self.pvp.execute(owner, operation, "surrender", {"match": scope, "_input": raw}, version=version, issued_at=issued)
            return self.pvp_command(owner, "", ["战况", scope], None, "")
        current = self.pvp.build(owner)
        build, version = deepcopy(current) if current else (default_build(self.repository.catalog(owner)), 0)
        scope, version, issued = self._scope(mark, "build", version)
        if action == "邀请":
            arity(args, 1)
            self.pvp.execute(owner, operation, "invite", {"target": namespace + args[0], "_input": raw}, version=version, issued_at=issued)
            return self.pvp_command(owner, "", ["邀请列表"], None, "")
        if action == "保存":
            arity(args, 0)
        elif action == "身份":
            arity(args, 1)
            build["identity"] = definition(args[0], IDENTITIES)
            special = IDENTITIES[build["identity"]].special
            rank = next((r["rank"] for r in self.repository.catalog(owner) if r["kind"] == "skill" and r["definition"] == special), 1)
            build["special_level"] = rank
            build["extras"] = [s for s in build["extras"] if s["skill"] != special]
            build["skill_order"] = [special] + [s["skill"] for s in build["extras"]]
        elif action == "专属":
            arity(args, 1)
            build["special_level"] = integer(args[0], 1, 5)
        elif action == "技能":
            arity(args, 2, 3)
            index = integer(args[0], 1, 3) - 1
            if args[1] == "空":
                if index < len(build["extras"]):
                    build["extras"].pop(index)
            else:
                arity(args, 3)
                value = {"skill": definition(args[1], SKILLS), "level": integer(args[2], 1, 5)}
                if index > len(build["extras"]):
                    raise Rejection("pvp_skill_selection_invalid")
                if index == len(build["extras"]):
                    build["extras"].append(value)
                else:
                    build["extras"][index] = value
            build["skill_order"] = [IDENTITIES[build["identity"]].special] + [s["skill"] for s in build["extras"]]
        elif action == "装备":
            arity(args, 2, 3)
            index = integer(args[0], 1, 5) - 1
            if args[1] == "空":
                build["equipment"][index] = None
            else:
                arity(args, 3)
                build["equipment"][index] = {"definition": definition(args[1], EQUIPMENT), "grade": grade(args[2])}
        elif action == "道具":
            arity(args, 2)
            index = integer(args[0], 1, 3) - 1
            if args[1] == "空":
                if index < len(build["items"]):
                    build["items"].pop(index)
            else:
                item = definition(args[1], ITEMS)
                if index > len(build["items"]):
                    raise Rejection("pvp_item_slots_invalid")
                if index == len(build["items"]):
                    build["items"].append(item)
                else:
                    build["items"][index] = item
            build["item_order"] = list(build["items"])
        elif action == "策略":
            arity(args, 1)
            build["strategy"] = {"均衡": "balanced", "进攻": "aggressive", "防守": "defensive"}.get(args[0], args[0])
        elif action in ("技能顺序", "道具顺序"):
            arity(args, 1)
            build["skill_order" if action == "技能顺序" else "item_order"] = [definition(s, SKILLS if action == "技能顺序" else ITEMS) for s in args[0].split(",")]
        else:
            raise Rejection("pvp_command_invalid", action)
        self.pvp.execute(owner, operation, "save_build", {"build": build, "_input": raw}, version=version, issued_at=issued)
        return self.pvp_screen(owner)

    def build_lines(self, build, label=""):
        skills = [(IDENTITIES[build["identity"]].special, build["special_level"])] + [(s["skill"], s["level"]) for s in build["extras"]]
        return [label + " · " + IDENTITIES[build["identity"]].name,
                "技能：" + "、".join(SKILLS[s].at(l).name + f" L{l}" for s, l in skills),
                "五槽：" + " / ".join(equipment_name(e) for e in build["equipment"]),
                "道具：" + ("、".join(ITEMS[i].name for i in build["items"]) or "空"),
                "策略：" + dict(zip(STRATEGIES, ("均衡", "进攻", "防守")))[build["strategy"]],
                "技能顺序：" + "、".join(SKILLS[s].code for s in build["skill_order"]),
                "道具顺序：" + ("、".join(ITEMS[i].name for i in build["item_order"]) or "空")]

    def pvp_screen(self, owner):
        current = self.pvp.build(owner)
        try:
            build, version = current if current else (default_build(self.repository.catalog(owner)), 0)
        except Rejection as exc:
            if exc.reason != "pvp_no_identity_unlocked":
                raise
            return Screen(["PVP · 尚未解锁身份"], [("开始漫游", command("开始"))], [("PVP与解锁", command("帮助 PVP"))])
        lines = ["PVP构筑" + (" · 已保存" if current else " · 尚未保存")] + self.build_lines(build)
        buttons = [("自定义", command("PVP 编辑")), ("保存构筑", command("PVP 保存", token("build", version, self.pvp.clock()))),
                   ("邀请道友", command("PVP 道友")), ("邀请列表", command("PVP 邀请列表")), ("自动战况", command("PVP 战况")), ("战绩", command("PVP 战绩"))]
        return Screen(lines, buttons, [("PVP与解锁", command("帮助 PVP")), ("解锁目录", command("目录"))])

    def pvp_edit(self, owner, args):
        arity(args, 0, 4)
        if not args:
            return Screen(["PVP自定义"], [(name, command("PVP 编辑 " + name)) for name in ("身份", "技能", "装备", "道具", "策略", "顺序")])
        category, values = args[0], args[1:]
        catalog = self.repository.catalog(owner)
        current = self.pvp.build(owner)
        build, version = current if current else (default_build(catalog), 0)
        mark = token("build", version, self.pvp.clock())
        if category == "策略":
            arity(values, 0)
            return Screen(["自动策略"], [(name, command("PVP 策略 " + name, mark)) for name in ("均衡", "进攻", "防守")])
        if category == "顺序":
            arity(values, 0)
            skills = [SKILLS[s].code for s in build["skill_order"]]
            items = build["item_order"]
            buttons = [("技能首项移到末尾", command("PVP 技能顺序 " + ",".join(skills[1:] + skills[:1]), mark)),
                       ("反转技能顺序", command("PVP 技能顺序 " + ",".join(reversed(skills)), mark))]
            if items:
                buttons.extend([("道具首项移到末尾", command("PVP 道具顺序 " + ",".join(items[1:] + items[:1]), mark)),
                                ("反转道具顺序", command("PVP 道具顺序 " + ",".join(reversed(items)), mark))])
            return Screen(self.build_lines(build), buttons)
        if category == "专属":
            arity(values, 0)
            special = IDENTITIES[build["identity"]].special
            rank = next(r["rank"] for r in catalog if r["kind"] == "skill" and r["definition"] == special)
            return Screen(["专属阶段"], [(SKILLS[special].at(i).name, command(f"PVP 专属 {i}", mark)) for i in range(1, rank + 1)])
        if category in ("技能", "装备", "道具") and not values:
            count = 5 if category == "装备" else 3
            buttons = [(SLOTS[i - 1] if category == "装备" else category + str(i), command(f"PVP 编辑 {category} {i}")) for i in range(1, count + 1)]
            if category == "技能":
                buttons.insert(0, ("专属", command("PVP 编辑 专属")))
            return Screen(["选择" + category + "槽"], buttons)
        if category not in ("身份", "技能", "装备", "道具"):
            raise Rejection("parameters_invalid")
        kind, definitions = {"身份": ("identity", IDENTITIES), "技能": ("skill", SKILLS), "装备": ("equipment", EQUIPMENT), "道具": ("item", ITEMS)}[category]
        slot = integer(values[0], 1, 5 if kind == "equipment" else 3) if kind != "identity" else 0
        if kind == "identity":
            arity(values, 0, 1)
            page = integer(values[0], 1, 999, "page_invalid") if values else 1
        else:
            arity(values, 1, 3)
            page = integer(values[1], 1, 999, "page_invalid") if len(values) == 2 and values[1].isdigit() else 1
        rows = [r for r in catalog if r["kind"] == kind]
        if kind == "equipment":
            slot_name = "weapon" if slot == 1 else "armor" if slot == 2 else "accessory"
            rows = [r for r in rows if EQUIPMENT[r["definition"]].slot == slot_name]
        if kind == "skill":
            rows = [r for r in rows if r["definition"] != IDENTITIES[build["identity"]].special]
        if kind in ("skill", "equipment") and len(values) == 2 and not values[1].isdigit():
            selected = definition(values[1], definitions)
            record = next((r for r in rows if r["definition"] == selected), None)
            if record is None:
                raise Rejection("pvp_skill_stage_not_unlocked" if kind == "skill" else "pvp_equipment_grade_not_unlocked", selected)
            return Screen(["选择阶段" if kind == "skill" else "选择品阶"],
                          [(SKILLS[selected].at(i).name if kind == "skill" else GRADE_NAMES[i - 1],
                            command(f"PVP {category} {slot} {selected} {i if kind == 'skill' else GRADES[i - 1]}", mark)) for i in range(1, record["rank"] + 1)])
        def label(row):
            item = definitions[row["definition"]]
            return item.at(1).name if kind == "skill" else item.name
        def select(row):
            key = row["definition"]
            if kind == "identity":
                target = "PVP 身份 " + key
            elif kind == "item":
                target = f"PVP 道具 {slot} {key}"
            else:
                target = f"PVP 编辑 {category} {slot} {key}"
            return label(row), command(target, mark if kind in ("identity", "item") else "")
        path = "PVP 编辑 " + category + (" " + str(slot) if slot else "")
        screen = self._page(rows, page, path, label, select, "已获得" + category)
        if slot:
            screen.links.append(("清空此槽", command(f"PVP {category} {slot} 空", mark)))
        return screen


def PHASE_LABEL(phase):
    from .screens import PHASES
    return PHASES[phase]
