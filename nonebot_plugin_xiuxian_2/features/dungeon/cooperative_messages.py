import json
import re

from ..daily.messages import DailyMessage, message
from .cooperative_domain import REASONS, ROLES, STAGES, eligible


def reply(lines, *, links=(), buttons=()):
    value = message(lines, links=links, buttons=buttons)
    plain = re.sub(r" 凭证 [a-f0-9]{32} [0-9]+ [0-9]+", "", value.plain)
    return DailyMessage(value.markdown, plain, value.buttons)


def token(view):
    return f"凭证 {view['trial_id']} {view['version']} {view['stage']}"


def help_message():
    return reply(("协作试炼", "与队友共闯破门、灵阵、守关三关，投票选择战术后自动战斗。",
                  "2至4人，大境界最多相差一档。每人选择职责并准备，至少一名破阵。",
                  "每日限入场一次；确认入场才扣费，失败或退出不返费用与次数。费用以准备页为准。",
                  "试炼使用临时满气血与真元，跨关继承剩余状态，不影响角色本身。通关获得固定灵石。",
                  "准备10分钟、每关投票5分钟，逾期按保守战术推进；管理员可调整时限。"),
                 links=(("发起试炼", "协作试炼 发起"), ("破阵·自身攻击增加15%", "协作试炼 职责 破阵"),
                        ("护持·敌方攻击降低8%，最多16%", "协作试炼 职责 护持"), ("辅灵·胜利后回复5%气血，最多10%", "协作试炼 职责 辅灵")),
                 buttons=(("我的试炼", "协作试炼"),))


def failure(reason, subject=""):
    from ...core.player_reasons import reason_text

    text = REASONS.get(reason) or reason_text(reason) or f"试炼记录需要核对（原因：{reason}），请联系管理员。"
    return reply((text, *((f"相关角色：{subject}",) if subject else ())), buttons=(("试炼", "协作试炼"),))


def status_message(view, uid):
    if view["status"] == "entry":
        rules = view["rules"]
        return reply(("协作试炼", "协作试炼暂未开放。" if not view["enabled"] else "结伴闯三关，每天可入场一次。",
                      f"入场每人{rules['entry']}灵石，通关每人{rules['reward']}灵石。"),
                     buttons=(("发起", "协作试炼 发起"), ("帮助", "协作试炼帮助")) if view["enabled"] else (("帮助", "协作试炼帮助"),))
    state, stage = view["status"], view["stage"]
    own = next(m for m in view["members"] if m["user_id"] == uid)
    labels = {"preparing": "准备中", "ready": "全员已准备", "voting": "选择战术", "battling": "战斗处理中",
              "settling": "通关奖励结算中", "cleared": "已通关", "failed": "本次闯关失败", "aborted": "已结束"}
    lines = [f"协作试炼 · {labels[state]}"]
    if stage:
        lines.append(f"第{stage}/3关 · {STAGES[stage][0]}")
    else:
        rules = view["snapshot"]["rules"]
        lines.append(f"入场每人{rules['entry']}灵石，通关每人{rules['reward']}灵石。")
        lines.append("全部队员准备后由队长确认扣费入场；准备阶段取消不扣费。")
    for member in view["members"]:
        text = f"{member['display_name']} · {member['role'] or '未选职责'}"
        if member["status"] == "withdrawn":
            text += " · 已退出"
        elif member["pending_withdrawal"]:
            text += " · 本关结束后退出"
        elif stage:
            current = member["state"]
            text += f" · 气血{current['hp']}/{current['max_hp']} · 真元{current['mp']}/{current['max_mp']}"
            if not current["hp"]:
                text += " · 倒下"
        else:
            text += " · 已准备" if member["ready"] else " · 未准备"
            if member["level"]:
                text += f" · {member['level']}"
            text += " · 今日已入场" if view["daily_entries"].get(member["user_id"]) else " · 今日可入场"
        lines.append(text)
    links, buttons = [], []
    if state in ("preparing", "ready") and own["status"] != "withdrawn":
        if not own["ready"]:
            links.extend((role, f"协作试炼 职责 {role}") for role in ROLES)
        buttons.append(("取消准备" if own["ready"] else "准备", f"协作试炼 {'取消准备' if own['ready'] else '准备'} {token(view)}"))
        if view["snapshot"]["team"]["leader"] == uid and state == "ready":
            buttons.append(("确认入场", f"协作试炼 入场 {token(view)}"))
        buttons.append(("退出", "退出协作"))
    elif state == "voting":
        living = eligible(view["members"])
        votes = {key: value for key, value in view["votes"].items() if key in {m["user_id"] for m in living}}
        lines.append(f"已投票{len(votes)}/{len(living)}人，还剩{max(0,int(view['deadline']-view['now']))}秒。")
        roles = [m["role"] for m in living]
        descriptions = {1: ("猛攻：全队攻击+10%，敌方攻击+10%", "稳守：敌方攻击-10%"),
                        2: ("击破：两名破阵时敌方气血-15%，否则+15%", "绕行：同时有护持和辅灵时敌方攻击-15%，否则+10%"),
                        3: ("速决：全队攻击+15%，敌方攻击+15%", "持久：存活队员战前回复10%气血，敌方气血+15%")}
        lines.extend(descriptions[stage])
        if stage == 2:
            lines.append(f"击破条件：{'已满足' if roles.count('破阵') >= 2 else '未满足'}；绕行条件：{'已满足' if '护持' in roles and '辅灵' in roles else '未满足'}。")
        lines.append(f"平票优先主持的选择，否则采用{STAGES[stage][1][1]}。")
        if own in living and not own["pending_withdrawal"]:
            links.extend((choice + ("·已选" if votes.get(uid) == choice else ""), f"协作试炼 选择 {choice} {token(view)}") for choice in STAGES[stage][1])
        buttons.extend((("刷新", "协作试炼"), ("战报", "协作试炼 战报"), ("退出", "退出协作")))
    else:
        if state == "cleared" and view["settlement"]:
            value = json.loads(view["settlement"]["result_json"])
            if uid in value["rewards"]:
                lines.append(f"本次通关奖励：{value['rewards'][uid]}灵石，已到账。")
            else:
                lines.append("你已退出本局，不获得本次通关奖励。")
        if state in ("battling", "settling"):
            lines.append("结果将保存，消息未送达时可再次查看，不会重复扣费或发奖。")
        if view["last_error"]:
            error = json.loads(view["last_error"])
            descriptions = {"TimeoutError": "本关计算超过时间限制", "MemoryError": "本关计算超过内存限制"}
            lines.append(REASONS.get(error["reason"], descriptions.get(error["reason"], "本关计算尚未完成")))
            lines.append(f"保留原阶段等待恢复，核对号：{error['reference']}。")
        buttons.extend((("战报", "协作试炼 战报"), ("刷新", "协作试炼")))
        if state in ("cleared", "failed", "aborted"):
            buttons.append(("新试炼", "协作试炼 发起"))
    return reply(lines, links=links, buttons=buttons[:3])


def withdrawal_message(view):
    if view["status"] in ("preparing", "ready"):
        text = "退出准备不扣费。队长退出将取消整场准备；其他成员退出后需要重新组织名单。"
    else:
        text = "退出不返还费用和今日次数，也不再领取通关奖励。战斗中退出将在本关结果保存后生效。"
    return reply(("退出协作确认", text), buttons=(("确认退出", f"退出协作 确认 {token(view)}"), ("返回", "协作试炼")))


def report_message(view, page=1):
    report = view["result"]["report"]
    lines = [f"协作战报 · 第{view['stage']}关 · {view['decision']}", "本关胜利" if view["result"]["winner"] == 0 else "本关未通过"]
    start = (page - 1) * 8
    lines.extend(report[start:start + 8])
    if not report[start:start + 8]:
        lines.append("没有这一页战报。")
    buttons = [("试炼", "协作试炼")]
    if start + 8 < len(report):
        buttons.append(("下一页", f"协作试炼 战报 {view['stage']} {page+1}"))
    if page > 1:
        buttons.append(("上一页", f"协作试炼 战报 {view['stage']} {page-1}"))
    if view["result"].get("report_truncated"):
        lines.append("战报较长，仅保留前100条。")
    return reply(lines, buttons=buttons)
