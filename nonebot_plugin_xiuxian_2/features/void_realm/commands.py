"""Strict command parsing and player views over the persistent applications."""

import re
from copy import deepcopy

from .battle import validate_item
from .choices import accident_preview, equipment_contributions, reward_preview
from .content import (
    BUILDS, CONTENT_VERSION, EQUIPMENT, GRADE_NAMES, GRADES, IDENTITIES, ITEMS,
    SKILL_CODES, SKILLS, TITLES, UPGRADE_COST, SUPPORTED_CONTENT_VERSIONS, menu_content_matches,
)
from .map import map_profile_for
from .schemas import Rejection
from .pvp import default_build, replay_match
from .build_guides import SECTIONS, build_screen
from .content import RULES_VERSION, events_for
from .screens import (
    KINDS, RESULTS, SLOTS, Screen, command, equipment_name, fighter_lines,
    reward_name, run_screen, token, trace_lines,
)
from .strategy import STRATEGIES

_RECEIPT_UNSET = object()

HELP = {
    "每日": ["每日挑战和漫游的战斗方式相同，今天同服玩家的身份和三轮路线都相同，你的选择会影响结局。", "普通和困难每天共用一次机会，进局后不能重开刷成绩；想打困难要先完整通关一次普通。", "当天可以开始，默认次日02:00截止，实际时间请看每日菜单；中途放弃或到点没打完都不上榜，称号只在幻境里展示。", "虚空幻境 每日；虚空幻境 每日开始 普通；虚空幻境 每日榜 普通/困难。", "虚空幻境 每日记录；虚空幻境 周挑战：一周里在三个或五个不同日期完整通关可得称号。"],
    "路线": ["每局随机一个身份，三轮连着闯，生命和物品跨轮保留。", "新局每轮从十种主题里抽三条路线，同一轮不会重复，上一轮的主题后面还能再遇到。", "每条路十关、两处分叉；左或右二选一后回到主线，第十关是本轮首领，打败后才能进下一轮。", "主题只决定会遇到什么样的关卡、奖励和敌人，不保证出指定的技能或装备；旧局继续走原来的路线。", "虚空幻境 路线图：看本轮完整地图；虚空幻境 路线：用文字看路线。", "虚空幻境 选线 A（或B、C）；虚空幻境 分叉 左（或右）；虚空幻境 进入"],
    "战斗": ["每回合只能做一件事：攻击、防守、放技能、用道具、凝神或撤退，打完不会自动回血。", "防守减少35%的直接攻击伤害，不减少毒火的持续伤害；有护盾时先扣护盾，护盾最多等于生命上限的一半。", "毒和火按回合造成持续伤害，被控住会跳过行动；技能还在冷却、能量不够或目标条件不符时放不出来。", "撤退成功率按本场回合数依次为10/30/50/70/90/100%，跟试过几次没关系。", "普通、精英及支线战斗撤退会跳过这一关；轮末首领撤退后保存战斗进度，可以接着打。主动结束本局会直接结束，不用尝试撤退。", "虚空幻境 攻击/防守/凝神/撤退；虚空幻境 施放 S01；虚空幻境 续战"],
    "技能": ["攻击一直能用，身份专属技能固定，另外最多再学三个；学会后不能忘掉或换掉。", "技能分五段，强化后会改名；用旧名、新名或技能编号都能认出当前学到的版本。", "只能在奇遇里花币强化，费用是8/14/24/36币，三轮里最高能升到第3/4/5段，选了会先给你看效果再确认。", "虚空幻境 技能：看已学技能；虚空幻境 技能 棘毒刺：看详情；虚空幻境 施放 棘毒刺：出手。", "虚空幻境 学习 1；虚空幻境 卖书 1：选当前书单第一本，先看预览再确认。", "虚空幻境 强化 棘毒刺：预览下一段；以前用过的技能编号和技能书原名也还能用。"],
    "装备": ["武器1件、防具1件、饰品3件；同一种饰品不能戴两件。", "装备分凡、灵、法、宝、仙五档；不在战斗时随时能整理、换装、用道具，打起来就不能换装备和技能了。", "六种药能回生命或能量的25/35/50%，算出来不足1点按1点；战斗中喝药要占一次行动。", "虚空幻境 背包：看当前装备和技能书；虚空幻境 装备选择 1：看第一件背包里的装备。", "虚空幻境 装备 1 1：把第一件背包装到武器栏；虚空幻境 卸下 1：卸下武器。", "虚空幻境 用物 小还生露：直接用，不再确认；虚空幻境 丢弃 道具 小还生露：先预览。", "出售、丢弃、购买和重开都会先确认对象；虚空幻境 取消确认：取消后再选别的。"],
    "PVP": ["只能用自己拿到过的身份、技能阶段、装备品阶和道具，没领取的奖励不会解锁。", "全自动友谊赛：装备使用标准属性，不带漫游里的随机属性；满血开打、开局3点能量，不消耗漫游物品和幻境币，也不改变漫游的生命与能量。", "专属技能外加最多三个技能、五个装备位、最多三种道具各用一次；全程自动，不能手动攻击或撤退。", "你邀请→对方应战→你确认开打，邀请15分钟过期；关闭聊天后仍继续战斗，重启后会从保存的进度继续。", "虚空幻境 PVP 编辑：按分类选自己已获得的内容；虚空幻境 PVP 保存：保存搭配。", "虚空幻境 PVP 邀请 <对方用户编号或@>；虚空幻境 PVP 应战 1（或确认、拒绝）：处理当前第一份邀请。", "虚空幻境 PVP 战况；虚空幻境 PVP 战报 当前；虚空幻境 PVP 认输 当前：认输前会再确认。", "以前的写法也能用，例如 PVP 技能 1 棘毒刺 1；PVP 装备 1 朴素剑 凡。"],
    "战绩": ["成绩先比较真正完成的关卡数，再看打败首领、精英和完整通关；跳过的关不计入完成数，剩下的药和币不加分。", "相同玩法规则和地图下，按难度、身份和走险路的轮数分榜，分数一样就并列；中途放弃不上榜。", "称号仅供展示，不改变主游戏属性；PVP 是单独的友谊赛记录，不给修仙资源和排位分。", "虚空幻境 榜 <普通/困难> <身份名称> <走险路的轮数0..3>；虚空幻境 称号 <称号名称/空>"],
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
    matches = [key for key, item in definitions.items() if
               definitions is SKILLS and any(s.name == value for s in item.stages) or
               getattr(item, "name", None) == value or isinstance(item, tuple) and item[0] == value]
    if len(matches) > 1:
        raise Rejection("definition_ambiguous", value)
    if matches:
        return matches[0]
    raise Rejection("definition_missing", value)


def grade(value):
    aliases = dict(zip(("凡", "灵", "法", "宝", "仙"), GRADES))
    aliases.update(zip(GRADE_NAMES, GRADES))
    result = aliases.get(value, value)
    if result not in GRADES:
        raise Rejection("equipment_definition_invalid", value)
    return result


class VoidRealmCommands:
    def __init__(self, pve, pvp, names=None, daily=None):
        self.pve, self.pvp, self.repository = pve, pvp, pve.repository
        self.names = names or (lambda owner, fallback="": fallback or "旅人")
        self.daily = daily

    def _names(self, owners):
        owners = tuple(dict.fromkeys(owners))
        many = getattr(self.names, "many", None)
        return many(owners) if callable(many) else {owner: self.names(owner) for owner in owners}

    def _active(self, owner):
        value = self.pve.current(owner)
        if value is None:
            raise Rejection("active_run_missing")
        return value

    def _mark(self, owner):
        run, version = self._active(owner)
        return token(run.id, version, self.pve.clock(), run.content_version)

    def _scope(self, mark, scope, version):
        if mark is None:
            return scope, version, None
        saved_scope, saved_version, issued, _ = mark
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
            buttons = [("开始漫游", command("开始", token("new", 0, self.pve.clock()))), ("PVP搭配", command("PVP")), ("战绩", command("战绩")), ("分组帮助", command("帮助"))]
        lines.append("已获得 " + " · ".join(f"{label}{sum(r['kind'] == kind for r in catalog)}/{count}" for kind, label, count in
                      (("identity", "身份", len(IDENTITIES)), ("skill", "技能", len(SKILLS)), ("equipment", "装备", len(EQUIPMENT)), ("item", "道具", len(ITEMS)))))
        links = [("解锁目录", command("目录")), ("搭配推荐", command("构筑建议"))]
        if self.daily is not None:
            links.append(("每日挑战", command("每日")))
        return Screen(lines, buttons, links)

    def handle(self, owner, operation, text="", nickname="", scene=""):
        scene = scene or owner
        raw = " ".join(str(text).split())
        if len(raw) > 2048:
            raise Rejection("parameters_invalid")
        words = raw.split()
        mark = None
        if words and words[-1].startswith("@"):
            parts = words.pop()[1:].split(".")
            if len(parts) != 4 or not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", parts[0]):
                raise Rejection("button_token_invalid")
            if parts[3] not in SUPPORTED_CONTENT_VERSIONS:
                raise Rejection("button_content_version_expired", parts[3])
            if not re.fullmatch(r"[0-9]{1,9}", parts[1]) or not re.fullmatch(r"[0-9]{1,12}", parts[2]):
                raise Rejection("button_token_invalid")
            mark = (parts[0], int(parts[1]), int(parts[2]), parts[3])
        if not words:
            return self.menu(owner)
        action, args = words[0], words[1:]
        previous = self.repository.receipt(owner, operation) if action.upper() != "PVP" and operation else None
        if previous:
            self._require_operation(owner, operation, raw, previous)
            return self._result_screen(owner, previous[1], True)
        if action in ("每日", "每日开始", "每日榜", "每日记录", "周挑战"):
            return self.daily_command(owner, operation, action, args, mark, raw, nickname)
        if action == "取消确认":
            arity(args, 0)
            self._require_operation(owner, operation, raw, previous)
            result = self.repository.cancel_preview(owner, operation, scene, int(self.pve.clock()), raw)
            screen = self.menu(owner)
            screen.prepend("已取消待确认的选择。")
            return screen
        if action in ("帮助", "help"):
            arity(args, 0, 1)
            if args:
                if args[0] not in HELP:
                    raise Rejection("parameters_invalid")
                return Screen(["虚空幻境帮助 · " + args[0]] + HELP[args[0]], [("返回当前局面", command("局面"))], [("分组帮助", command("帮助"))])
            screen = Screen(["虚空幻境帮助", "三轮连续漫游，生命与物品跨轮保留。"], [("返回当前局面", command("局面"))])
            for name in HELP:
                screen.action({"每日": "每日与周挑战", "路线": "路线与风险", "战斗": "战斗与撤退", "技能": "技能与强化", "装备": "装备与道具", "PVP": "PVP友谊战", "战绩": "战绩与称号"}[name], command("帮助 " + name))
            return screen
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
        if action in ("路线", "路线图"):
            arity(args, 0)
            run, _ = self._active(owner)
            from .route_map import project_route_map, route_text
            screen = Screen(route_text(project_route_map(run)), [("返回局面", command("局面"))], [("路线与风险", command("帮助 路线"))])
            if action == "路线图":
                screen.route_map = run.to_dict()
            else:
                screen.buttons.append(("查看路线图", command("路线图")))
            return screen
        if action == "技能":
            return self.skills(owner, " ".join(args))
        if action == "奖励选择":
            arity(args, 1)
            run, version = self._active(owner)
            return self._preview(owner, operation, scene, raw, run, version, "reward", {"choice": integer(args[0], 1, 3, "reward_choice_invalid")}, mark, previous=previous)
        if action == "事件" and self._active(owner)[0].phase == "accident":
            arity(args, 1, 2)
            run, version = self._active(owner)
            payload = {"choice": integer(args[0], 1, 2, "event_choice_invalid")}
            if len(args) == 2:
                payload["equipment"] = self._instance(run.equipment_bag, args[1], "equipment_missing")
            return self._preview(owner, operation, scene, raw, run, version, "accident", payload, mark, previous=previous)
        if action == "事故物品":
            arity(args, 1, 2)
            run, _ = self._active(owner)
            if run.phase != "accident" or run.node["event"] != "vr_ev_sealed_gate" or args[0] != "1":
                raise Rejection("action_unavailable_in_current_view", run.phase)
            page = integer(args[1], 1, 999, "page_invalid") if len(args) == 2 else 1
            return self._page(run.equipment_bag, page, "事故物品 1", equipment_name,
                              lambda e: (equipment_name(e), command("事件 1 " + str(run.equipment_bag.index(e) + 1))), "选择交出的背包装备")
        if action in ("道具详情", "装备详情", "身份详情", "战绩详情"):
            arity(args, 1)
            from .descriptions import PASSIVES, equipment_description, item_description
            if action == "战绩详情":
                reference = args[0]
                if reference.isascii() and reference.isdigit():
                    records = self.repository.records(owner, 6)
                    reference = records[integer(reference, 1, len(records), "run_missing") - 1]["run_id"]
                saved, _ = self.repository.get_run(owner, reference)
                if saved.phase != "terminal":
                    raise Rejection("action_unavailable_in_current_view", saved.phase)
                summary = saved.summary
                return Screen([RESULTS.get(summary["result"], summary["result"])] +
                              [f"第{h['stage']}轮 {h['depth']}/10 · {KINDS[h['kind']]} · " + {"won": "胜利", "resolved": "已完成", "skipped": "已跳过", "failed": "战败", "abandoned": "结束时离开"}.get(h["outcome"], "记录未确认") + f" · {h['turns']}回合" for h in summary["history"]], [("返回战绩", command("战绩"))])
            if action == "道具详情":
                item = ITEMS[definition(args[0], ITEMS)]
                buttons = []
                active = self.pve.current(owner)
                if active and active[0].actor.items.get(item.id, 0):
                    run, version = active
                    mark_text = token(run.id, version, self.pve.clock())
                    try:
                        validate_item(run.actor, item.id, run.battle is not None,
                                      run.battle.other(run.actor) if run.phase == "battle" else None)
                        buttons.append(("使用", command("用物 " + item.name)))
                    except Rejection:
                        pass
                    if run.phase != "battle":
                        buttons.append(("丢弃一件", command("丢弃 道具 " + item.name)))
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
            return self.pvp_command(owner, operation, args, mark, raw, scene)
        if action in ("结束", "重开") and not args:
            run, version = self._active(owner)
            return self._preview(owner, operation, scene, raw, run, version, "restart" if action == "重开" else "end", {}, mark, previous=previous)
        self._require_operation(owner, operation, raw, previous)
        if action == "称号":
            arity(args, 1)
            selected = "" if args[0] == "空" else definition(args[0], TITLES)
            result = self.repository.display_title(owner, operation, selected, int(self.pve.clock()), raw)
            return self._result_screen(owner, result)
        confirmations = {"确认购买": "buy", "确认刷新商店": "refresh", "确认强化": "upgrade", "确认升品": "event", "确认丢弃": "discard", "确认卖书": "sell_book", "确认卖装": "sell_equipment", "确认学习": "learn"}
        if action in confirmations:
            arity(args, 0)
            mapped = confirmations[action]
            payload = self.repository.pending_args(owner, scene, mapped)
        else:
            mapped, payload = self._pve_action(owner, action, args)
        if mark is None and mapped in ("buy", "refresh", "upgrade", "discard", "sell_book", "sell_equipment", "learn") and action not in confirmations:
            run, version = self._active(owner)
            return self._preview(owner, operation, scene, raw, run, version, mapped, payload, previous=previous)
        if mark is None and mapped == "event" and "equipment" in payload and action not in confirmations:
            run, version = self._active(owner)
            options = events_for(run.content_version)[run.node["event"]].options if run.phase == "event" else ()
            if 1 <= payload["choice"] <= len(options) and options[payload["choice"] - 1].op == "grade_up":
                return self._preview(owner, operation, scene, raw, run, version, "grade_up", payload, previous=previous)
        if mark is None and (action in confirmations or mapped in ("take", "accident", "end", "restart")):
            payload = self.repository.pending_args(owner, scene, mapped, payload)
            payload["_confirmation"] = True
            payload["_scene"] = scene
        payload["_input"] = raw
        active = self.pve.current(owner)
        scope, version = (active[0].id, active[1]) if active else ("", 0)
        scope, version, issued = self._scope(mark, scope, version)
        result = self.pve.execute(owner, operation, mapped, payload, run_id=scope, version=version,
                                  issued_at=issued, content_version=mark[3] if mark else active[0].content_version if active else CONTENT_VERSION,
                                  display_name=self.names(owner, nickname))
        return self._result_screen(owner, result)

    def _preview(self, owner, operation, scene, raw, run, version, kind, args, mark=None, *, previous=_RECEIPT_UNSET):
        from .interaction import preview
        self._require_operation(owner, operation, raw, previous)
        now = int(self.pve.clock())
        if mark is not None:
            if not menu_content_matches(run.content_version, mark[3]):
                raise Rejection("button_content_version_expired", mark[3])
            _, saved_version, issued = self._scope(mark, run.id, version)
            if issued > now + 30 or now - issued > 900:
                raise Rejection("button_expired")
            if saved_version != version:
                raise Rejection("stale_state", run.id)
        screen, allowed = preview(run, version, now, kind, args)
        context = self.repository.preview_context(run, version, allowed, now)
        result = self.repository.open_preview(owner, operation, scene, context, now, raw)
        if result.get("replayed"):
            return self._result_screen(owner, result, True)
        return screen

    @staticmethod
    def _instance(bag, reference, reason):
        if any(item["id"] == reference for item in bag):
            return reference
        if reference.isascii() and reference.isdigit() and 1 <= int(reference) <= len(bag):
            return bag[int(reference) - 1]["id"]
        raise Rejection(reason, reference)

    def _require_operation(self, owner, operation, raw, prior=_RECEIPT_UNSET):
        if not operation:
            raise Rejection("operation_identity_missing")
        if prior is _RECEIPT_UNSET:
            prior = self.repository.receipt(owner, operation)
        if prior and prior[0].get("args", {}).get("_input") != raw:
            raise Rejection("operation_conflict", operation)
        return prior

    def _result_screen(self, owner, result, replayed=False):
        replayed = replayed or result.get("replayed", False)
        if result.get("run_id"):
            run, version = self.repository.get_run(owner, result["run_id"])
            screen = run_screen(run, version, self.pve.clock())
            screen.evict_map_run = run.id if run.phase == "terminal" or result.get("map_stage_changed") else result.get("ended_run_id", "")
            if result.get("command") in ("start", "restart", "daily_start") and not replayed and run.phase != "terminal":
                screen.route_map = run.to_dict()
                screen.auto_map = True
            if run.phase != "terminal" and result.get("command") in ("act", "resume_boss", "take", "event", "accident", "leave"):
                screen.buttons.append(("查看路线图", command("路线图")))
        else:
            screen = self.menu(owner)
        if replayed:
            screen.prepend("此操作已完成，未重复执行。")
        return screen

    def daily_command(self, owner, operation, action, args, mark, raw, nickname):
        from datetime import datetime
        from .challenge_domain import BUSINESS_ZONE, definition_id, namespace_for
        if self.daily is None:
            raise Rejection("challenge_disabled")
        difficulty = lambda value: {"普通": "normal", "困难": "hard"}.get(value, value)
        links = [("每日榜", command("每日榜")), ("周挑战", command("周挑战")), ("每日记录", command("每日记录"))]
        if action == "每日开始":
            arity(args, 1)
            self._require_operation(owner, operation, raw)
            if mark is not None and mark[1] != 0:
                raise Rejection("challenge_menu_expired")
            result = self.daily.start(owner, operation, difficulty(args[0]), input_text=raw,
                                      challenge_id=mark[0] if mark else "", issued_at=mark[2] if mark else None,
                                      content_version=mark[3] if mark else None, display_name=self.names(owner, nickname))
            return self._result_screen(owner, result)
        if mark is not None:
            raise Rejection("parameters_invalid")
        if action == "每日":
            arity(args, 0)
            state = self.daily.status(owner)
            lines = ["每日挑战 · " + state["day_key"]]
            if state["identity"]:
                lines.append("今日身份：" + IDENTITIES[state["identity"]].name)
            else:
                lines.append("今日身份与路线在首次开启时确定，同服玩家相同。")
            finish = datetime.fromtimestamp(state["finish_deadline"], BUSINESS_ZONE).strftime("%m月%d日 %H:%M")
            lines.append("当天可开始，结束时间 " + finish)
            buttons = []
            if state["result"]:
                result = state["result"]
                lines.append("今日结果：" + RESULTS.get(result["result"], result["result"]))
                lines.append("成绩：" + (str(result["score"]) if result["eligible_score"] else "不入榜"))
                buttons.append(("继续本局", command("局面")) if state["active"] else ("开始漫游", command("开始")))
            elif state["active"]:
                run = state["active"][0]
                lines.append("正在挑战 " + run.challenge_day if run.mode == "daily" else "漫游尚未结束，请继续或确认结束后再参加每日。")
                if state["active_deadline"] is not None:
                    lines.append("本局截止 " + datetime.fromtimestamp(state["active_deadline"], BUSINESS_ZONE).strftime("%m月%d日 %H:%M"))
                buttons.append(("继续本局", command("局面")))
            elif state["entry"]:
                lines.append("今日机会已使用。")
            elif state["enabled"]:
                lines.append("今日机会：1次，普通与困难共用。")
                key = state["challenge_id"] or definition_id(namespace_for(owner), state["day_key"])
                mark_text = token(key, 0, self.pve.clock(), state["content_version"] or CONTENT_VERSION)
                buttons.append(("普通挑战", command("每日开始 普通") + " " + mark_text))
                if state["hard_unlocked"]:
                    buttons.append(("困难挑战", command("每日开始 困难") + " " + mark_text))
                else:
                    lines.append("困难未解锁：需完整通关一次普通局。")
            if not state["enabled"]:
                lines.append("今日暂不开放新挑战，已开局仍可在截止前继续。")
            return Screen(lines, buttons, links)
        if action == "每日榜":
            arity(args, 0, 1)
            board = self.daily.ranking(owner, difficulty(args[0]) if args else "normal")
            names = self._names(row["owner"] for row in board["top"])
            label = "普通" if board["difficulty"] == "normal" else "困难"
            lines = ["每日榜 · " + board["day_key"] + " · " + label]
            lines.extend(f"{row['rank']}. {names[row['owner']]} · {row['score']}" for row in board["top"])
            if not board["top"]:
                lines.append("暂无成绩。")
            lines.append(f"本人：第{board['mine']['rank']}名 · {board['mine']['score']}" if board["mine"] else "本人：暂无入榜成绩。")
            lines.append("更新 " + datetime.fromtimestamp(board["updated_at"], BUSINESS_ZONE).strftime("%H:%M:%S"))
            return Screen(lines, [("返回每日", command("每日"))], [("困难榜" if label == "普通" else "普通榜", command("每日榜 " + ("困难" if label == "普通" else "普通")))])
        if action == "每日记录":
            arity(args, 0, 1)
            if args and not re.fullmatch(r"[0-9]{1,5}", args[0]):
                raise Rejection("challenge_page_invalid", args[0])
            history = self.daily.history(owner, int(args[0]) if args else 1)
            lines = [f"每日记录 · 第{history['page']}页 · 最近七天"]
            lines.extend(row["day_key"] + (" · 普通 · " if row["difficulty"] == "normal" else " · 困难 · ") + RESULTS.get(row["result"], row["result"]) + f" · 已完成{row['resolved_nodes']}/30关 · " + (str(row["score"]) if row["eligible_score"] else "不入榜") for row in history["rows"])
            if not history["rows"]:
                lines.append("暂无记录。")
            buttons = [("返回每日", command("每日"))]
            if history["page"] > 1:
                buttons.append(("上一页", command(f"每日记录 {history['page'] - 1}")))
            if history["has_next"]:
                buttons.append(("下一页", command(f"每日记录 {history['page'] + 1}")))
            return Screen(lines, buttons)
        arity(args, 0)
        week = self.daily.weekly(owner)
        count = len(week["clear_days"])
        lines = ["周挑战 · " + week["week"] + "起", f"本周完整通关 {count}/7 个不同日期"]
        for title, target in (("vr_title_week_three", 3), ("vr_title_week_five", 5)):
            lines.append(TITLES[title][0] + (" · 已拥有" if title in week["titles"] else f" · {min(count, target)}/{target}"))
        lines.append("每日破界者 · " + ("已拥有" if "vr_title_daily" in week["titles"] else "首次完整通关困难每日挑战获得"))
        return Screen(lines, [("返回每日", command("每日"))], [("挑战记录", command("每日记录"))])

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
            arity(args, 1, 64)
            return "act", {"op": "skill", "skill": definition(" ".join(args), SKILLS)}
        if action == "用物":
            arity(args, 1, 64)
            item = definition(" ".join(args), ITEMS)
            return ("act", {"op": "item", "item": item}) if self._active(owner)[0].phase == "battle" else ("use", {"item": item})
        if action == "奖励":
            arity(args, 1, 2)
            mode = {"接收": "receive", "出售": "sell", "放弃": "abandon"}.get(args[1], args[1]) if len(args) == 2 else "receive"
            return "take", {"choice": integer(args[0], 1, 3, "reward_choice_invalid"), "mode": mode}
        if action in ("事件", "事故确认"):
            arity(args, 1, 2)
            payload = {"choice": integer(args[0], 1, 3, "event_choice_invalid")}
            if len(args) == 2:
                run = self._active(owner)[0]
                payload["equipment"] = self._instance([v for v in [*run.actor.equipment, *run.equipment_bag] if v] if action == "事件" else run.equipment_bag, args[1], "equipment_missing")
            return "accident" if action == "事故确认" else "event", payload
        if action == "购买":
            arity(args, 1)
            return "buy", {"stock": str(integer(args[0], 1, 12, "shop_stock_missing"))}
        if action == "强化":
            arity(args, 1)
            return "upgrade", {"skill": definition(args[0], SKILLS)}
        if action == "装备":
            arity(args, 2)
            return "equip", {"equipment": self._instance(self._active(owner)[0].equipment_bag, args[0], "equipment_missing"), "slot": integer(args[1], 1, 5, "equipment_slot_invalid") - 1}
        if action == "卸下":
            arity(args, 1)
            return "unequip", {"slot": integer(args[0], 1, 5, "equipment_slot_invalid") - 1}
        if action in ("学习", "卖书", "卖装"):
            arity(args, 1)
            run = self._active(owner)[0]
            reference = self._instance(run.equipment_bag if action == "卖装" else run.books, args[0], "equipment_missing" if action == "卖装" else "book_missing")
            return {"学习": "learn", "卖书": "sell_book", "卖装": "sell_equipment"}[action], {"equipment" if action == "卖装" else "book": reference}
        if action == "丢弃":
            arity(args, 2, 64)
            kind = {"装备": "equipment", "技能书": "book", "道具": "item"}.get(args[0], args[0])
            reference = " ".join(args[1:])
            run = self._active(owner)[0]
            reference = definition(reference, ITEMS) if kind == "item" else self._instance(run.books if kind == "book" else run.equipment_bag, reference, "book_missing" if kind == "book" else "equipment_missing")
            return "discard", {"kind": kind, "instance": reference}
        raise Rejection("run_command_invalid", action)

    def skills(self, owner, selection=""):
        if selection and selection != "行动":
            from .descriptions import skill_description
            skill = SKILLS[definition(selection, SKILLS)]
            return Screen(["技能详情 · " + skill.at(1).name] + [f"第{i}阶段 · {s.name} · {s.energy}能量 · 冷却{s.cooldown}回合\n{skill_description(s)}" for i, s in enumerate(skill.stages, 1)], [("返回技能", command("技能"))])
        run, version = self._active(owner)
        mark = token(run.id, version, self.pve.clock(), run.content_version)
        from .descriptions import skill_summary
        from .replies import REASONS
        screen = Screen(["已学技能 · " + IDENTITIES[run.actor.identity].name,
                         f"第{run.stage}轮 · 第{run.depth}处" + (f" · 第{run.battle.turn}回合" if run.battle else "")])
        for skill_id, level in run.actor.skills.items():
            skill, stage = SKILLS[skill_id], SKILLS[skill_id].at(level)
            suffix = ""
            if run.battle:
                suffix = f" · 冷却余{max(0, run.actor.ready.get(skill_id, 0) - run.battle.turn)}回合"
            detail = skill_summary(stage) + f"；第{level}阶段 · 耗{run.battle.skill_cost(run.actor, stage.energy) if run.battle else stage.energy}能量" + suffix
            screen.links.append((stage.name + "详情", command("技能 " + stage.name)))
            if run.phase == "battle":
                try:
                    run.battle.validate_action(run.actor, {"op": "skill", "skill": skill_id})
                    screen.action(stage.name, command("施放 " + stage.name), detail)
                except Rejection as exc:
                    screen.lines.append(stage.name + "：" + detail + "；" + REASONS[exc.reason])
            else:
                screen.lines.append(stage.name + "：" + detail)
        screen.lines.append(f"额外技能 {len(run.actor.skills) - 1}/3")
        screen.buttons.append(("返回局面", command("局面")))
        return screen

    def inventory_view(self, owner, action, args):
        run, version = self._active(owner)
        mark = token(run.id, version, self.pve.clock(), run.content_version)
        if action == "强化":
            arity(args, 0, 1)
            from .descriptions import skill_summary
            screen = Screen([f"技能强化 · 幻境币 {run.coin}", f"第{run.stage}轮最高第{min(5, run.stage + 2)}阶段；仅在奇遇中强化。"])
            for skill_id, level in run.actor.skills.items():
                skill = SKILLS[skill_id]
                detail = f"第{level}阶段" + (f" → {skill.at(level + 1).name} · {UPGRADE_COST[level]}币；" + skill_summary(skill.at(level + 1)) if level < 5 else " · 已满阶")
                if level < min(5, run.stage + 2) and run.phase == "event" and run.coin >= UPGRADE_COST[level]:
                    screen.action(skill.at(level).name, command("强化 " + skill.at(level).name), detail)
                else:
                    screen.lines.append(skill.at(level).name + "：" + detail + ("；本轮阶段已达上限" if level >= min(5, run.stage + 2) else "；幻境币不足" if run.coin < UPGRADE_COST[level] else "；需进入奇遇"))
            screen.buttons.append(("返回局面", command("局面")))
            return screen
        if action in ("装备选择", "书选择"):
            arity(args, 1)
            bag = run.equipment_bag if action == "装备选择" else run.books
            reference = self._instance(bag, args[0], "equipment_missing" if action == "装备选择" else "book_missing")
            item = next((e for e in bag if e["id"] == reference), None)
            if item is None:
                raise Rejection("equipment_missing" if action == "装备选择" else "book_missing")
            if action == "书选择":
                from .descriptions import skill_summary
                number = str(bag.index(item) + 1)
                lines = ["技能书 · " + SKILLS[item["definition"]].at(1).name, skill_summary(SKILLS[item["definition"]].at(1))]
                buttons = [] if item["definition"] in run.actor.skills or len(run.actor.skills) >= 4 else [("学习", command("学习 " + number))]
                if not buttons:
                    lines.append("技能已学会或额外槽已满，只能出售或丢弃。")
                buttons.append(("出售", command("卖书 " + number)))
            else:
                from .descriptions import equipment_description
                lines = [equipment_name(item), equipment_description(EQUIPMENT[item["definition"]])]
                slot = EQUIPMENT[item["definition"]].slot
                slots = [0] if slot == "weapon" else [1] if slot == "armor" else [2, 3, 4]
                number = str(bag.index(item) + 1)
                from .descriptions import STAT_NAMES
                count = (0, 1, 1, 2, 2)[GRADES.index(item["grade"])]
                lines.append("属性：" + ("、".join(STAT_NAMES[k] + (f"+{v / 100:g}%" if k == "crit_bp" else f"+{v}") for k, v in item["affixes"][:count]) or "无"))
                lines.extend(SLOTS[i] + "当前：" + equipment_name(run.actor.equipment[i]) for i in slots)
                buttons = [("装入" + SLOTS[i], command(f"装备 {number} {i + 1}")) for i in slots] if run.phase != "battle" else []
                if run.phase == "shop":
                    buttons.append(("出售", command("卖装 " + number)))
            if run.phase != "battle":
                buttons.append(("丢弃", command(f"丢弃 {'装备' if action == '装备选择' else '技能书'} {number}")))
            else:
                buttons = []
                lines.append("战斗中不能换装、学习或丢弃。")
            buttons.append(("返回背包", command("背包")))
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
            return self._page(rows, page, f"升品选择 {choice}", lambda e: equipment_name(e), lambda e: (equipment_name(e), command(f"事件 {choice} {rows.index(e) + 1}")), "选择升品装备")
        arity(args, 0, 1)
        page = integer(args[0], 1, 999, "page_invalid") if args else 1
        if action == "背包":
            rows = [("装备选择", e) for e in run.equipment_bag] + [("书选择", b) for b in run.books]
            screen = self._page(rows, page, action,
                                lambda row: equipment_name(row[1]) if row[0] == "装备选择" else "技能书·" + SKILLS[row[1]["definition"]].at(1).name,
                                lambda row: ((equipment_name(row[1]) if row[0] == "装备选择" else "技能书·" + SKILLS[row[1]["definition"]].at(1).name), command(row[0] + " " + str((run.equipment_bag if row[0] == "装备选择" else run.books).index(row[1]) + 1))), "背包")
            screen.links.extend([("道具", command("道具")), ("装备栏", command("装备栏")), ("当前局面", command("局面"))])
            return screen
        if action == "道具":
            from .battle import retreat_probability
            from .descriptions import item_description
            from .replies import REASONS
            rows = [item for item, count in run.actor.items.items() if count > 0]
            def usable(item):
                try:
                    if run.phase == "battle":
                        run.battle.validate_action(run.actor, {"op": "item", "item": item})
                    else:
                        validate_item(run.actor, item, False)
                    return ("用" + ITEMS[item].name, command("用物 " + ITEMS[item].name))
                except Rejection:
                    return None
            def label(item):
                text = f"{ITEMS[item].name} ×{run.actor.items[item]}：" + item_description(ITEMS[item])
                try:
                    if run.phase == "battle":
                        run.battle.validate_action(run.actor, {"op": "item", "item": item})
                    else:
                        validate_item(run.actor, item, False)
                except Rejection as exc:
                    text += " " + REASONS[exc.reason]
                if ITEMS[item].op == "recover":
                    from .battle import recovery_amount
                    target = ITEMS[item].params["target"]
                    amount = min(recovery_amount(run.actor, item), run.actor.stats()["max_" + target] - getattr(run.actor, target))
                    text += f" 本次实际恢复{amount}。"
                return text
            screen = self._page(rows, page, action, label, usable, "战斗道具" if run.phase == "battle" else "幻境道具", row_buttons=True)
            context = ["非战斗使用不推进回合。"]
            if run.phase == "battle":
                retreat = "受控中，不能撤退" if "control" in run.actor.statuses else "蓄力中，不能撤退" if run.actor.charge else f"本回合撤退率{retreat_probability(run.battle.turn) // 100}%"
                context = [f"第{run.battle.turn}回合 · {retreat}", "使用占本回合行动；打开此页不消耗回合。"]
            screen.lines[1:1] = fighter_lines(run.actor)[:1] + context
            visible_page = min(page, max(1, (len(rows) + 3) // 4))
            screen.links.extend((ITEMS[item].name + "详情", command("道具详情 " + ITEMS[item].name))
                                for item in rows[(visible_page - 1) * 4:visible_page * 4])
            screen.buttons.append(("返回战斗" if run.phase == "battle" else "返回局面", command("局面")))
            return screen
        if action == "商店":
            if run.phase != "shop":
                raise Rejection("action_unavailable_in_current_view", run.phase)
            screen = self._page(run.node_state["stock"], page, action,
                                lambda row: self.stock_label(run, row),
                                lambda row: (reward_name(row["reward"]), command("购买 " + row["id"])) if row["stock"] and run.coin >= row["price"] else None, f"幻境商店 · {run.coin}币")
            if not run.node_state["refresh_used"] and run.coin >= 8:
                screen.buttons.append(("刷新货架（8币）", command("刷新商店")))
            else:
                screen.lines.append("本店刷新已用过。" if run.node_state["refresh_used"] else "刷新需8幻境币，当前余额不足。")
            screen.buttons.append(("离开", command("离开")))
            return screen
        raise Rejection("run_command_invalid", action)

    def stock_label(self, run, row):
        reward, actor = row["reward"], run.actor
        from .descriptions import reward_summary
        text = f"{reward_name(reward)} · {row['price']}币 · 剩{row['stock']}；" + reward_summary(reward)
        if not row["stock"]:
            text += "；已售罄"
        elif run.coin < row["price"]:
            text += "；幻境币不足"
        if reward["kind"] == "item" and ITEMS[reward["definition"]].op == "recover":
            from .battle import recovery_amount
            target = ITEMS[reward["definition"]].params["target"]
            amount = min(recovery_amount(actor, reward["definition"]), actor.stats()["max_" + target] - getattr(actor, target))
            text += f" · 当前使用实际恢复{'生命' if target == 'hp' else '能量'}{amount}"
        if reward["kind"] == "book" and (len(actor.skills) >= 4 or reward["definition"] in actor.skills):
            text += " · 只能收藏后出售，不能学习"
        return text

    def _page(self, rows, page, path, label, button, title, row_buttons=False):
        pages = max(1, (len(rows) + 3) // 4)
        page = min(page, pages)
        screen = Screen([f"{title} · 第{page}/{pages}页"])
        lines, buttons = screen.lines, screen.buttons
        for row in rows[(page - 1) * 4:page * 4]:
            text = label(row)
            selected = button(row)
            if selected and not row_buttons:
                display = text if selected[0] in ("查看", "选择", "查看详情") else selected[0]
                screen.action(display, selected[1], text.removeprefix(display).lstrip(" ·：；"))
            else:
                lines.append(text)
            if selected and row_buttons:
                buttons.append(selected)
        if not rows:
            lines.append("暂无内容")
        if page > 1:
            buttons.append(("上一页", command(f"{path} {page - 1}")))
        if page < pages:
            buttons.append(("下一页", command(f"{path} {page + 1}")))
        screen.links.append(("主菜单", "虚空幻境"))
        return screen

    def collection_view(self, owner, action, args):
        if action == "构筑建议":
            arity(args, 0, 2)
            index = integer(args[0], 1, len(BUILDS)) - 1 if args else 0
            build = BUILDS[index]
            section = args[1] if len(args) == 2 else "联动"
            if section not in SECTIONS:
                raise Rejection("parameters_invalid")
            current = self.repository.active(owner)
            screen = build_screen(build, index + 1, section, current[0] if current else None, self.repository.catalog(owner))
            start = index // 4 * 4
            screen.buttons = [(b.name, command(f"构筑建议 {i} {section}"))
                              for i, b in enumerate(BUILDS[start:start + 4], start + 1)]
            if start:
                screen.buttons.append(("上一组", command(f"构筑建议 {start - 3} {section}")))
            if start + 4 < len(BUILDS):
                screen.buttons.append(("下一组", command(f"构筑建议 {start + 5} {section}")))
            return screen
        if action == "称号":
            arity(args, 0)
            unlocked = [r["definition"] for r in self.repository.catalog(owner) if r["kind"] == "title"]
            return Screen(["展示称号"] + [TITLES[t][0] for t in unlocked], [(TITLES[t][0], command("称号 " + TITLES[t][0])) for t in unlocked] + [("不显示", command("称号 空"))])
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
                return name + (f" · 已获得{'第' + str(rank) + '阶段' if kind == 'skill' else GRADE_NAMES[rank - 1] if kind == 'equipment' else ''}" if rank else " · 未获得")
            return self._page(list(definitions), page, "目录 " + args[0], label,
                              lambda key: ("查看详情", command("技能 " + definitions[key].at(1).name if kind == "skill" else "道具详情 " + definitions[key].name if kind == "item" else "装备详情 " + definitions[key].name if kind == "equipment" else "身份详情 " + definitions[key].name)), "目录 · " + args[0])
        if action == "战绩":
            arity(args, 0)
            records = self.repository.records(owner, 6)
            return Screen(["幻境战绩"] + [f"{RESULTS.get(r['result'], r['result'])} · {IDENTITIES[r['identity']].name} · 已完成{r['counts']['resolved']}/30关 · {r['score'] if r['score'] is not None else '不计榜'}" for r in records],
                          [("查看战绩" + str(i), command("战绩详情 " + str(i))) for i, r in enumerate(records, 1)], [("分榜", command("榜")), ("展示称号", command("称号")), ("PVP战绩", command("PVP 战绩"))])
        if action == "榜":
            arity(args, 0, 3)
            if not args:
                return Screen(["幻境分榜"], [(i.name, command("榜 普通 " + i.name + " 0")) for i in IDENTITIES.values()])
            arity(args, 3)
            difficulty = {"普通": "normal", "困难": "hard"}.get(args[0], args[0])
            if difficulty not in ("normal", "hard"):
                raise Rejection("difficulty_invalid")
            identity = definition(args[1], IDENTITIES)
            risk = integer(args[2], 0, 3)
            namespace = owner.rsplit(":", 1)[0] + ":"
            rows = self.repository.leaderboard(dict(content_version=CONTENT_VERSION, rules_version=RULES_VERSION, map_profile=map_profile_for(CONTENT_VERSION), difficulty=difficulty, identity=identity, risk_stages=risk), namespace=namespace)
            names = self._names(r["owner"] for r in rows)
            lines = [f"{'普通' if difficulty == 'normal' else '困难'} · {IDENTITIES[identity].name} · 险路{risk}轮"]
            lines.extend(f"{r['rank']}. {names[r['owner']]} {r['score']}" for r in rows if r["owner"].startswith(namespace))
            return Screen(lines, [("返回分榜", command("榜"))])
        raise Rejection("run_command_invalid", action)

    def pvp_command(self, owner, operation, args, mark, raw, scene=""):
        scene = scene or owner
        action, args = (args[0], args[1:]) if args else ("配置", [])
        namespace = owner.rsplit(":", 1)[0] + ":"
        if action == "编辑":
            return self.pvp_edit(owner, args)
        if action == "道友":
            arity(args, 0, 1)
            page = integer(args[0], 1, 999, "page_invalid") if args else 1
            opponents = self.pvp.opponents(owner)
            page = min(page, max(1, (len(opponents) + 3) // 4))
            names = self._names(opponents[(page - 1) * 4:page * 4])
            build = self.pvp.build(owner) if opponents else None
            mark_text = token("build", build[1] if build else 0, self.pvp.clock())
            return self._page(opponents, page, "PVP 道友", names.__getitem__,
                              lambda target: ("邀请 " + names[target], command("PVP 邀请 " + target.split(":", 2)[-1], mark_text)), "可邀请道友")
        if action in ("配置", "构筑"):
            arity(args, 0)
            return self.pvp_screen(owner)
        if action == "邀请列表":
            arity(args, 0)
            lines, buttons = ["PVP邀请", "统一装备属性 · 全自动友谊赛 · 邀请15分钟内有效"], []
            invitations = self.pvp.invitations(owner)[:3]
            names = self._names(participant for invite in invitations for participant in invite["state"]["owners"])
            for number, invite in enumerate(invitations, 1):
                state = invite["state"]
                lines.append(f"邀请{number} · {names[state['owners'][0]]}邀请{names[state['owners'][1]]} · {'待应战' if state['phase'] == 'invited' else '待邀请者确认'}")
                for index, build in enumerate(state["builds"]):
                    if build:
                        lines.extend(self.build_lines(build, "甲" if index == 0 else "乙"))
                mark_text = token(invite["id"], invite["version"], self.pvp.clock())
                if owner == state["owners"][1] and state["phase"] == "invited":
                    buttons.extend([("应战" + str(number), command("PVP 应战 " + str(number))), ("拒绝" + str(number), command("PVP 拒绝 " + str(number)))])
                elif owner == state["owners"][0] and state["phase"] == "accepted":
                    buttons.append(("确认开战" + str(number), command("PVP 确认 " + str(number))))
            return Screen(lines, buttons, [("PVP搭配", command("PVP"))])
        if action in ("战况", "战报", "重放", "观战", "观战战报"):
            spectator = action in ("观战", "观战战报")
            report = action in ("战报", "观战战报")
            arity(args, 1 if spectator or action == "重放" else 0, 2 if report else 1)
            match_id = args[0] if args else ""
            if match_id == "当前":
                match_id = ""
            elif not spectator and match_id.isascii() and match_id.isdigit():
                records = self.pvp.records(owner, 6)
                match_id = records[integer(match_id, 1, len(records), "pvp_match_missing") - 1]["id"]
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
                return Screen(["回看对局：" + ("与原战报一致" if same else "与原战报不一致，请联系管理员"), f"已回放{replayed['turns_committed']}回合"], [("返回战况", command("PVP 战况 " + (args[0] if args else "当前")))])
            from .schemas import Fighter
            view = state["battle"]
            reference = match_id if spectator else (args[0] if args else "当前")
            report_path = ("PVP 观战战报 " if spectator else "PVP 战报 ") + reference
            if report:
                page = integer(args[1], 1, 999, "page_invalid") if len(args) == 2 else 1
                return self._page(trace_lines(view["trace"]), page, report_path, str, lambda row: None, "自动战报")
            lines = [f"PVP · 第{view['turn']}回合 · {RESULTS.get(state['result'], '进行中')}"]
            for actor in view["actors"]:
                lines.extend(fighter_lines(Fighter.from_dict(actor)))
            lines.extend(trace_lines(view["trace"][-6:]))
            buttons = [("完整战报", command(report_path))]
            if not spectator:
                buttons.append(("回看对局", command("PVP 重放 " + reference)))
                if not state["result"]:
                    buttons.append(("认输", command("PVP 认输 当前")))
            return Screen(lines, buttons, [("PVP搭配", command("PVP"))])
        if action == "战绩":
            arity(args, 0)
            rows = self.pvp.records(owner, 6)
            lines = ["PVP友谊战绩"]
            for row in rows:
                state = row["state"]
                result = state["result"]
                if state["owners"][1] == owner and result != "draw":
                    result = "loss" if result == "won" else "won"
                lines.append(f"{RESULTS[result]} · {state['battle']['turns_committed']}回合")
            return Screen(lines, [("战报" + str(i), command("PVP 战况 " + str(i))) for i, row in enumerate(rows, 1)], [("友谊榜", command("PVP 榜"))])
        if action == "榜":
            arity(args, 0)
            rows = self.pvp.leaderboard(namespace)
            names = self._names(r["owner"] for r in rows)
            return Screen(["PVP友谊战 · 胜场记录"] + [f"{r['rank']}. {names[r['owner']]} · {r['wins']}胜 {r['draws']}平 / {r['games']}场" for r in rows], [("PVP搭配", command("PVP"))])
        previous = self._require_operation(owner, operation, raw)
        if previous:
            screen = self.pvp_screen(owner)
            screen.prepend("此操作已完成，未重复执行。")
            return screen
        if action in ("应战", "确认", "拒绝"):
            arity(args, 1)
            if args[0].isascii() and args[0].isdigit():
                invitations = self.pvp.invitations(owner)[:3]
                args = [invitations[integer(args[0], 1, len(invitations), "pvp_invitation_missing") - 1]["id"]]
            if mark:
                scope, version, issued = self._scope(mark, args[0], 0)
            else:
                invite = self.pvp.invitation(owner, args[0])
                scope, version, issued = args[0], invite["version"], None
            result = self.pvp.execute(owner, operation, {"应战": "accept", "确认": "confirm", "拒绝": "decline"}[action], {"invite": scope, "_input": raw}, version=version, issued_at=issued)
            if result.get("match_id"):
                return self.pvp_command(owner, "", ["战况"], None, "")
            return self.pvp_command(owner, "", ["邀请列表"], None, "")
        if action == "认输":
            arity(args, 1, 2)
            value = self.pvp.match(owner, "" if args[0] == "当前" else args[0])
            if value is None:
                raise Rejection("pvp_match_missing")
            state, version = value
            match_id = state["battle"]["id"]
            if mark and not menu_content_matches(state["content_version"], mark[3]):
                raise Rejection("button_content_version_expired", mark[3])
            if len(args) == 1:
                self.repository.open_surrender_preview(owner, operation, scene, match_id, version, int(self.pvp.clock()), raw)
                return Screen(["确认认输？", f"当前自动对局 · 第{state['battle']['turn']}回合", "确认后本场算输，不影响你的漫游进度。"], [("确认认输", command("PVP 认输 当前 确认")), ("取消确认", command("取消确认"))])
            if args[1] != "确认":
                raise Rejection("parameters_invalid")
            scope, version, issued = self._scope(mark, match_id, version)
            payload = {"match": scope, "_input": raw}
            if mark is None:
                payload.update(_confirmation=True, _scene=scene)
            self.pvp.execute(owner, operation, "surrender", payload, version=version, issued_at=issued)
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
                "技能：" + "、".join(SKILLS[s].at(l).name + f"（第{l}阶段）" for s, l in skills),
                "五槽：" + " / ".join(equipment_name(e) for e in build["equipment"]),
                "道具：" + ("、".join(ITEMS[i].name for i in build["items"]) or "空"),
                "策略：" + dict(zip(STRATEGIES, ("均衡", "进攻", "防守")))[build["strategy"]],
                "技能顺序：" + "、".join(SKILLS[s].at(next(level for skill, level in skills if skill == s)).name for s in build["skill_order"]),
                "道具顺序：" + ("、".join(ITEMS[i].name for i in build["item_order"]) or "空")]

    def pvp_screen(self, owner):
        current = self.pvp.build(owner)
        try:
            build, version = current if current else (default_build(self.repository.catalog(owner)), 0)
        except Rejection as exc:
            if exc.reason != "pvp_no_identity_unlocked":
                raise
            return Screen(["PVP · 尚未解锁身份"], [("开始漫游", command("开始"))], [("PVP与解锁", command("帮助 PVP"))])
        lines = ["PVP搭配" + (" · 已保存" if current else " · 尚未保存")] + self.build_lines(build)
        buttons = [("自定义", command("PVP 编辑")), ("保存搭配", command("PVP 保存", token("build", version, self.pvp.clock()))),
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
            items = [ITEMS[item].name for item in build["item_order"]]
            buttons = []
            for kind, order in (("技能", skills), ("道具", items)):
                rotated, reversed_order = order[1:] + order[:1], list(reversed(order))
                if rotated != order:
                    buttons.append((kind + "首项移到末尾", command("PVP " + kind + "顺序 " + ",".join(rotated), mark)))
                if reversed_order != order and reversed_order != rotated:
                    buttons.append(("反转" + kind + "顺序", command("PVP " + kind + "顺序 " + ",".join(reversed_order), mark)))
            return Screen(["调整自动使用顺序", "每回合从前往后选第一个当前能用的技能，不是轮流施放；没有冷却的专属技能放前面，可能让后面的技能一直用不上。",
                           "不会自动等毒火叠满，也不会猜敌人下一步；只有你先出手且敌人正在蓄力时才用断势符，敌方护盾至少6时才用裂盾砂。",
                           "急救、净化、回能药优先于战术道具；均衡、进攻、防守分别在生命不高于50%/25%/65%时喝生命药，净化顺序固定为解厄→澄心→明目。"] + self.build_lines(build), buttons + [("返回搭配", command("PVP"))], [("搭配参考", command("构筑建议 1 PVP"))])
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
                            command(f"PVP {category} {slot} {SKILLS[selected].at(i).name if kind == 'skill' else EQUIPMENT[selected].name} {i if kind == 'skill' else GRADE_NAMES[i - 1]}", mark)) for i in range(1, record["rank"] + 1)])
        def label(row):
            item = definitions[row["definition"]]
            return item.at(1).name if kind == "skill" else item.name
        def select(row):
            key = row["definition"]
            if kind == "identity":
                target = "PVP 身份 " + label(row)
            elif kind == "item":
                target = f"PVP 道具 {slot} {label(row)}"
            else:
                target = f"PVP 编辑 {category} {slot} {label(row)}"
            return label(row), command(target, mark if kind in ("identity", "item") else "")
        path = "PVP 编辑 " + category + (" " + str(slot) if slot else "")
        screen = self._page(rows, page, path, label, select, "已获得" + category)
        if slot:
            screen.links.append(("清空此槽", command(f"PVP {category} {slot} 空", mark)))
        return screen


def PHASE_LABEL(phase):
    from .screens import PHASES
    return PHASES[phase]
