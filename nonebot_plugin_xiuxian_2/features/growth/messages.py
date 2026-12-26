import json

from ...core.messaging import TextReply
from ...core.player_reasons import reason_text
from ...core.number_format import number_to
from .domain import CATALOG


REASONS = {
    "growth_not_initialized": "请先开启修行目标。",
    "growth_disabled": "修行目标暂未开放，已领取记录仍可查看。",
    "growth_prerequisite_missing": "请先领取这项目标的奖励，再继续领取后续奖励。",
    "growth_optional_limit": "自选奖励额度已用完（已领取两项自选奖励，不能再领取其他自选奖励）。",
    "growth_goal_incomplete": "尚未达成这个目标。",
    "growth_graduation_incomplete": "请先领取四项基础和两项自选奖励。",
    "growth_goal_invalid": "目标名称不正确，请查看修行目标选择。",
    "growth_category_invalid": "可查看基础、自选、记录或具体目标。",
    "operation_conflict": "这条请求已用于其他目标，请重新发送指令。",
    "growth_write_rejected": "成长奖励保存失败，请查看领取记录核对后重试。",
    "growth_receipt_invalid": "成长奖励领取记录与结果不一致，请联系管理员核对。",
    "user_missing": "没有找到当前角色的修仙存档。",
    "actor_profile_conflict": "当前角色存在重复存档，请联系管理员处理。",
    "operation_invalid": "无法识别这条请求，请重新发送指令。",
    "growth_configuration_invalid": "成长奖励配置无效，请联系管理员检查奖励金额。",
    "stone_negative_balance": "当前角色灵石余额为负数，请联系管理员核对。",
    "integer_invalid": "灵石数量记录有误，请联系管理员核对。",
}


def message(lines, *, buttons=(), links=(), reason="", subject="") -> TextReply:
    return TextReply(tuple(lines), tuple(links), tuple(buttons), reason, subject)


def failure(reason, subject=""):
    text = REASONS.get(reason) or reason_text(reason) or "成长记录读取失败，请联系管理员核对。"
    if reason == "growth_write_rejected":
        text = {"stone": "灵石保存失败，请查看领取记录核对后重试。",
                "claim": "成长领奖记录保存失败，请查看领取记录核对后重试。",
                "ledger": "成长奖励领取结果保存失败，请查看领取记录核对后重试。"}.get(subject, text)
    if subject in CATALOG:
        text = f"{CATALOG[subject].title}：{text}"
    if reason == "growth_not_initialized":
        return message((text,), buttons=(("开启", "修行目标 开启"),), reason=reason, subject=subject)
    links = ((CATALOG[subject].title, f"修行目标 {CATALOG[subject].title}"),) if reason == "growth_prerequisite_missing" and subject in CATALOG else ()
    return message((text,), links=links, buttons=(("目标", "修行目标"), ("记录", "修行目标 记录")), reason=reason, subject=subject)


def focused_goals(view):
    if view.category is not None:
        return view.goals
    basic = next((row for row in view.goals if CATALOG[row.goal_key].kind == "basic" and row.claim_state != "applied"), None)
    if basic:
        return (basic,)
    if view.optional_used < 2:
        return tuple(row for row in view.goals if CATALOG[row.goal_key].kind == "optional" and row.claim_state != "applied")
    return tuple(row for row in view.goals if row.goal_key == "graduation" and row.claim_state != "applied")


def status_message(view, *, step_reward, graduation_reward):
    if not view.initialized:
        if not view.enabled:
            return message(("新手引导暂未开放，已领取记录仍可查看。",), buttons=(("记录", "修行目标 记录"),))
        return message(("新手引导（修仙目标）", "跟着一步步做，完成一步领一笔灵石奖励，全部完成还有结业大奖。"),
                       buttons=(("开启", "修行目标 开启"),))
    paid = dict(view.claimed_rewards)
    rows = focused_goals(view)
    step_index = min(8, len(paid) + 1)

    if view.category is None:
        if len(rows) == 1:
            g0 = CATALOG[rows[0].goal_key]
            lines = [f"新手引导 · 第{step_index}步", f"当前目标：{g0.title}"]
        elif rows:
            lines = ["新手引导 · 自选阶段", f"基础奖励已领完，还可选择{2 - view.optional_used}项自选奖励。"]
        else:
            return message(("新手引导 · 已结业", "恭喜出师！全部新手奖励已领完，接下来可以自由闯荡修仙界啦。"),
                           buttons=(("今日修行", "今日修行"), ("修仙帮助", "修仙帮助")))
    else:
        lines = ["新手引导 · 目标详情"]
    lines.append("---")

    inline_links = []  # list of (label, command) embedded as inline blue links or appended inline group

    def add_link(label, cmd):
        inline_links.append((label, cmd))

    for row in rows:
        goal = CATALOG[row.goal_key]
        state = "已领取" if row.claim_state == "applied" else "可领取" if row.claim_state == "available" else "待完成"
        if row.blocked_reason == "growth_optional_limit":
            state = "自选奖励已领满"
        elif row.blocked_reason == "growth_disabled":
            state = "暂未开放"
        elif row.blocked_reason == "growth_prerequisite_missing" and row.amount >= goal.target:
            state = "先做基础目标"
        unit = "分钟" if goal.key == "cultivate_30" else ""
        lines.append(f"{goal.title} · {state} · {row.amount}/{goal.target}{unit}")

        reward_val = graduation_reward if goal.kind == "graduation" else step_reward
        if row.claim_state == "available":
            lines.append(["✅ 已经达成！奖励 ", f"{reward_val} 灵石，", (f"点击领取{goal.title}奖励", f"领取成长奖励 {goal.title}")])
        elif goal.key == "graduation":
            lines.append(f"👉 领齐基础与自选奖励后，即可领取 {graduation_reward} 灵石结业大奖。")
            add_link("点击领取结业大奖", goal.entry_command)
        else:
            for s_text in goal.steps:
                lines.append(f"> {s_text}")
            lines.append(["👉 现在去做：点击下方蓝字【", (goal.entry_command, goal.entry_command), "】，或直接发送【", goal.entry_command, "】"])
            lines.append(f"> 完成奖励：{step_reward} 灵石")

        if goal.description and len(rows) > 1 and row.claim_state != "available":
            lines.append(f"> 目标说明：{goal.description}")

        # Related navigation links attached to this goal (rendered inline right below its guidance)
        related = []
        for lbl, cmd in goal.related_commands:
            related.append((lbl, cmd))
        if goal.key != "sign_once" and len(rows) == 1:
            related.append(("查看初次签到", "修行目标 初次签到"))
        if len(rows) > 1:
            related.insert(0, ("详情", f"修行目标 {goal.title}"))
        if related:
            segs = ["更多操作："]
            for i, (lbl, cmd) in enumerate(related):
                if i:
                    segs.append(" | ")
                segs.append((lbl, cmd))
            lines.append(segs)

        if row.blocked_reason and row.blocked_reason != "growth_goal_incomplete":
            subject = CATALOG.get(row.subject)
            lines.append("> " + (subject.title + "：" if subject else "") + REASONS.get(row.blocked_reason, "请先完成前面的基础目标。"))
        if row.history_state in ("history_unknown", "source_unavailable") and row.amount < goal.target and row.claim_state != "available":
            lines.append("> 之前的历史进度未完整记录，从现在开始做就能计入。")
        if goal.key == "cultivate_30" and "实际结算" not in "".join(x for x in lines if isinstance(x, str)):
            lines.append("> 进度按实际结算的修炼/闭关分钟数累计。")

    # Deduplicate inline link commands across whole message and exclude bottom button commands
    used_cmds = set()
    clean_lines = []
    for ln in lines:
        if isinstance(ln, list):
            kept = []
            i = 0
            while i < len(ln):
                seg = ln[i]
                if isinstance(seg, tuple):
                    if seg[1] in used_cmds:
                        # also drop trailing separator if present
                        if kept and kept[-1] in (" | ", "  "):
                            kept.pop()
                        i += 1
                        continue
                    used_cmds.add(seg[1])
                kept.append(seg)
                i += 1
            # strip trailing separator
            while kept and kept[-1] in (" | ", "  "):
                kept.pop()
            if kept:
                clean_lines.append(kept)
        else:
            clean_lines.append(ln)
    lines = clean_lines

    # Bottom keyboard buttons never duplicate inline link commands
    if len(rows) == 1:
        buttons = (("全部目标", "修行目标 基础"), ("领取记录", "修行目标 记录"))
        if view.category is not None:
            buttons = (("当前这一步", "修行目标"), ("领取记录", "修行目标 记录"))
        if view.category is None and rows[0].claim_state != "available" and goal.key != "graduation":
            buttons = (("全部目标", "修行目标 基础"), ("领取记录", "修行目标 记录"))
    else:
        if view.category == "optional" or view.category is None:
            lines.append("> 自选奖励最多领 2 项，挑顺手的做即可；点目标下的蓝字可查看详情或领取奖励。")
        buttons = (("看当前步", "修行目标"), ("领取记录", "修行目标 记录"))

    # Strip any buttons whose command already appears in inline links (keep contract no overlap)
    buttons = tuple((lbl, cmd) for lbl, cmd in buttons if cmd not in used_cmds)

    # Also append standalone extra links (graduation claim etc.) not yet embedded
    extra_inline = [(lbl, cmd) for lbl, cmd in inline_links if cmd not in used_cmds and cmd not in {c for _, c in buttons}]
    if extra_inline:
        segs = []
        for i, (lbl, cmd) in enumerate(extra_inline):
            if i:
                segs.append(" | ")
            segs.append((lbl, cmd))
        lines.append(segs)

    remaining = sum(key not in paid for key, goal in CATALOG.items() if goal.kind == "basic") * step_reward
    remaining += (2 - view.optional_used) * step_reward + (graduation_reward if "graduation" not in paid else 0)
    lines.append(f"> 已到账{sum(int(v) for v in paid.values())}灵石 · 未领取预计{remaining}灵石")
    return message(lines, links=(), buttons=buttons)


def claim_message(result):
    if result.state != "applied":
        return failure(result.reason, result.subject)
    title = CATALOG[result.goal_key].title
    return message((f"{title}奖励已领取：{result.reward_text}灵石。", "这是已保存的领取结果，不会再次发奖。" if result.replayed else "奖励已到账。"),
                   buttons=(("下一目标", "修行目标"), ("记录", "修行目标 记录")))


def history_message(rows):
    lines = ["成长奖励记录"]
    lines.extend(f"{CATALOG[row['goal_key']].title} · {json.loads(row['reward_json'])['stone']}灵石 · {row['claimed_at'][:10]}" for row in rows)
    if not rows:
        lines.append("尚未领取成长奖励。")
    return message(lines, buttons=(("目标", "修行目标"),))
