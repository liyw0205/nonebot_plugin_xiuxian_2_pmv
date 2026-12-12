import json
import re

from ...core.messaging import TextReply
from .cooperative_domain import REASONS, ROLES, STAGES, eligible
from ...core.number_format import number_to


STAGE_TITLES = {1: "叩山门", 2: "穿灵阵", 3: "战守将"}
STAGE_FLAVOR = {
    1: "山门已至，众道友当先商定进退，再合力叩关。",
    2: "灵阵横亘前路，是合力击破，还是寻隙绕行？",
    3: "守将挡道，三关成败在此一战。",
}


def reply(lines, *, links=(), buttons=(), reason="", subject=""):
    value = TextReply(tuple(lines), tuple(links), tuple(buttons), reason, subject)
    fallbacks = tuple(re.sub(r" 凭证 [a-f0-9]{32} [0-9]+ [0-9]+", "", command)
                      for _, command in value.buttons)
    link_fallbacks = tuple(re.sub(r" 凭证 [a-f0-9]{32} [0-9]+ [0-9]+", "", f"{label}：{command}")
                           for label, command in value.links)
    return TextReply(value.lines, value.links, value.buttons, value.reason, value.subject, fallbacks, link_fallbacks)


def token(view):
    return f"凭证 {view['trial_id']} {view['version']} {view['stage']}"


def help_message():
    return reply(("【仙途共闯】", "结伴叩山门、穿灵阵、战守将，三关共进退。", "",
                  "【结伴入境】", "2至4人，大境界最多相差一档。各选职责、整装准备，至少一名破阵。",
                  "队长发起，全员准备后确认入场。每日限入境一次，费用与通关赏赐以集结时所示为准。", "",
                  "【闯关之法】", "每关先议破关之法，再自动交战；多数决定，平票优先领队之选，否则取稳妥之策。",
                  "入境时本局气血、真元充盈，过关后余量保留；不影响角色原本的气血、真元。",
                  "三关尽破，未主动离队的道友皆得灵石。落败或离队不返费用与今日次数。",
                  "默认集结10分钟、每关议策5分钟，服主可调整；议策时限已过便按已有选择开战。", "",
                  "【三职同心】", "破阵先行、护持御敌、辅灵续息，各司其职。"),
                 links=(("破阵·自身攻击增加15%", "仙途共闯 职责 破阵"),
                        ("护持·敌方攻击降低8%，最多16%", "仙途共闯 职责 护持"),
                        ("辅灵·战胜后回复5%气血，最多10%", "仙途共闯 职责 辅灵")),
                 buttons=(("召集道友", "仙途共闯 发起"), ("闯关近况", "仙途共闯")))


def failure(reason, subject=""):
    from ...core.player_reasons import reason_text

    text = REASONS.get(reason) or reason_text(reason) or f"闯关记录需要核对（原因：{reason}），请联系管理员。"
    return reply(("【仙途共闯】", text, *((f"相关道友：{subject}",) if subject else ())),
                 buttons=(("闯关近况", "仙途共闯"),), reason=reason, subject=subject)


def status_message(view, uid):
    if view["status"] == "entry":
        rules = view["rules"]
        return reply(("【仙途共闯】", "仙途共闯尚未开放。" if not view["enabled"] else "仙途险远，不妨邀三两道友，一同闯过山门三关。",
                      "每日可入境一次，破阵、护持、辅灵共进退。", "",
                      f"入境所需：每人{number_to(rules['entry'])}灵石",
                      f"三关赏赐：每人{number_to(rules['reward'])}灵石"),
                     buttons=(("召集道友", "仙途共闯 发起"), ("共闯须知", "仙途共闯帮助")) if view["enabled"] else (("共闯须知", "仙途共闯帮助"),))
    state, stage = view["status"], view["stage"]
    own = next(m for m in view["members"] if m["user_id"] == uid)
    labels = {"preparing": "道友集结", "ready": "整装待发", "voting": "共议破关", "battling": "合力交战",
              "settling": "三关尽破 · 赏赐待入账", "cleared": "三关尽破", "failed": "此番止步", "aborted": "此行已散"}
    lines = [f"【仙途共闯 · {labels[state]}】"]
    if stage:
        lines.append(f"第{stage}/3关 · {STAGE_TITLES[stage]}")
    else:
        rules = view["snapshot"]["rules"]
        lines.append(f"入境每人{number_to(rules['entry'])}灵石 · 通关每人{number_to(rules['reward'])}灵石")
        lines.append("待道友齐备，由队长确认入场；集结期间离开不扣费。")
    lines.extend(("", "【同行道友】"))
    for member in view["members"]:
        text = f"{member['display_name']} · {member['role'] or '尚未选职'}"
        if member["user_id"] == view["host_user_id"]:
            text += " · 领队"
        if member["status"] == "withdrawn":
            text += " · 已离队"
        elif member["pending_withdrawal"]:
            text += " · 本关结束后离队"
        elif stage:
            current = member["state"]
            text += f"\n气血 {number_to(current['hp'])}/{number_to(current['max_hp'])} · 真元 {number_to(current['mp'])}/{number_to(current['max_mp'])}"
            if not current["hp"]:
                text += " · 本局倒下"
        else:
            text += " · 已准备" if member["ready"] else " · 待准备"
            if member["level"]:
                text += f" · {member['level']}"
            text += " · 今日已入境" if view["daily_entries"].get(member["user_id"]) else " · 今日可入境"
        lines.append(text)
    links, buttons = [], []
    if state in ("preparing", "ready") and own["status"] != "withdrawn":
        if not own["ready"]:
            links.extend((role, f"仙途共闯 职责 {role}") for role in ROLES)
        buttons.append(("取消准备" if own["ready"] else "整装准备", f"仙途共闯 {'取消准备' if own['ready'] else '准备'} {token(view)}"))
        if view["snapshot"]["team"]["leader"] == uid and state == "ready":
            buttons.append(("共赴仙途", f"仙途共闯 入场 {token(view)}"))
        buttons.append(("暂别道友", "退出共闯"))
    elif state == "voting":
        living = eligible(view["members"])
        votes = {key: value for key, value in view["votes"].items() if key in {m["user_id"] for m in living}}
        lines.extend(("", "【破关之法】", STAGE_FLAVOR[stage]))
        lines.append(f"已议策{len(votes)}/{len(living)}人 · 尚余{max(0,int(view['deadline']-view['now']))}秒")
        roles = [m["role"] for m in living]
        descriptions = {1: ("猛攻：全队攻击+10%，敌方攻击+10%", "稳守：敌方攻击-10%"),
                        2: ("击破：两名破阵时敌方气血-15%，否则+15%", "绕行：同时有护持和辅灵时敌方攻击-15%，否则+10%"),
                        3: ("速决：全队攻击+15%，敌方攻击+15%", "持久：存活队员战前回复10%气血，敌方气血+15%")}
        lines.extend(descriptions[stage])
        if stage == 2:
            lines.append(f"击破条件：{'已满足' if roles.count('破阵') >= 2 else '未满足'}；绕行条件：{'已满足' if '护持' in roles and '辅灵' in roles else '未满足'}。")
        lines.append(f"票数相同时听从领队之选；领队未选则用{STAGES[stage][1][1]}。")
        if own in living and not own["pending_withdrawal"]:
            links.extend((choice + ("·已选" if votes.get(uid) == choice else ""), f"仙途共闯 选择 {choice} {token(view)}") for choice in STAGES[stage][1])
        buttons.extend((("闯关近况", "仙途共闯"), ("翻阅战报", "仙途共闯 战报"), ("退出共闯", "退出共闯")))
    else:
        if state == "cleared" and view["settlement"]:
            value = json.loads(view["settlement"]["result_json"])
            if uid in value["rewards"]:
                lines.extend(("", "三关尽破，诸位道友不负此行。", f"所得赏赐：{number_to(value['rewards'][uid])}灵石，已到账。"))
            else:
                lines.append("你已中途离队，此番通关赏赐不在领取之列。")
        if state in ("battling", "settling"):
            lines.append("交战尚未结束，请稍后查看战报。" if state == "battling" else "三关已破，赏赐正在入账，请稍后查看。")
            lines.append("再次查看不另收灵石，也不会重复发赏。")
        if state == "failed":
            lines.append("三关未尽，此番未获通关赏赐；费用与今日次数不返还，明日再与道友同行。")
        elif state == "aborted":
            lines.append("此行已经结束。若曾入境，费用与今日次数不返还。")
        if view["last_error"]:
            error = json.loads(view["last_error"])
            descriptions = {"TimeoutError": "本关计算超过时间限制", "MemoryError": "本关计算超过内存限制"}
            lines.append(REASONS.get(error["reason"], descriptions.get(error["reason"], "本关处理发生异常，请联系管理员核对。")))
            lines.append(f"本关进度已保留，系统将继续处理；持续未恢复请联系管理员，核对号：{error['reference']}。")
        buttons.extend((("翻阅战报", "仙途共闯 战报"), ("闯关近况", "仙途共闯")))
        if state in ("cleared", "failed", "aborted"):
            buttons.append(("再邀道友", "仙途共闯 发起"))
    return reply(lines, links=links, buttons=buttons[:3])


def withdrawal_message(view):
    if view["status"] in ("preparing", "ready"):
        text = "尚未入境，离开不收灵石。队长离开会取消本次集结；其他道友离开后，也需重新召集队伍。"
    else:
        text = "仙途未尽，是否就此辞别？离队不返费用与今日次数，也不再领取通关赏赐。若正在交战，将在本关结束后离队。"
    return reply(("【辞别同行】", text), buttons=(("确认离队", f"退出共闯 确认 {token(view)}"), ("继续同行", "仙途共闯")))


def report_message(view, page=1):
    report = view["result"]["report"]
    lines = [f"【仙途战报 · 第{view['stage']}关 · {STAGE_TITLES[view['stage']]}】",
             f"破关之法：{view['decision']} · 第{page}页", "此关已破" if view["result"]["winner"] == 0 else "此关未破", ""]
    start = (page - 1) * 8
    lines.extend(report[start:start + 8])
    if not report[start:start + 8]:
        lines.append("没有这一页战报。")
    buttons = [("闯关近况", "仙途共闯")]
    if start + 8 < len(report):
        buttons.append(("下一页", f"仙途共闯 战报 {view['stage']} {page+1}"))
    if page > 1:
        buttons.append(("上一页", f"仙途共闯 战报 {view['stage']} {page-1}"))
    if view["result"].get("report_truncated"):
        lines.append("战报较长，仅保留前100条。")
    return reply(lines, buttons=buttons)
