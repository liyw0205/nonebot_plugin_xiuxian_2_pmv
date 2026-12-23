from ...core.messaging import TextReply
from .season_reward_domain import TITLE_DEFINITIONS, local_time


REASONS = {
    "season_invalid_period": "月份请填写YYYY-MM，且不能晚于本月。",
    "season_invalid_rank_type": "请选择讨伐、试炼或宗门贡献。",
    "season_invalid_page": "页码请填写1至10000的整数。",
    "season_invalid_arguments": "参数不正确：赛季奖励 [月份]；领取赛季奖励 榜名 [月份]；赛季历史 月份 [榜名]；赛季记录 [页码]。",
    "season_request_missing": "无法识别这条领奖请求，请重新发送指令。",
    "season_not_sealed": "该月尚未封榜，暂时不能领取或查看正式结果。",
    "season_claim_expired": "该月领奖期限已结束。",
    "season_score_zero": "你在该榜本月没有积分，不能领奖。",
    "season_days_insufficient": "你在该榜有得分的天数未达到本月要求，不能领奖。",
    "season_title_source_conflict": "该月称号来源与封榜记录不一致，请联系管理员核对。",
    "season_title_grant_rejected": "称号还未发放完成，原领奖安排已保留，请稍后通过赛季记录核对。",
    "season_score_precision_lost_real": "以前的赛季积分记录已无法确认准确数值，请管理员核对原始积分记录。",
    "season_score_invalid_numeric_value": "以前的赛季积分数量记录有误，请管理员核对该榜积分。",
    "operation_conflict": "这条消息已用于另一项赛季领奖，请重新发送指令。",
    "title_unlocked_changed": "你的称号列表已变化，原领奖安排已保留，请重试领取。",
    "title_grant_state_write_rejected": "称号未能保存，原领奖安排已保留，请管理员检查称号记录。",
    "title_grant_state_projection_mismatch": "保存的称号与发放结果不一致，原领奖安排已保留，请管理员核对称号记录。",
    "title_grant_receipt_write_rejected": "称号发放记录未能保存，原领奖安排已保留，请管理员检查发放记录。",
    "title_grant_receipt_projection_mismatch": "称号发放记录与结果不一致，原领奖安排已保留，请管理员核对发放记录。",
}


def failure(reason, subject=""):
    text = REASONS.get(reason, "该项赛季记录无法核对，请联系管理员并提供本次指令。")
    if subject:
        label = f"称号【{title_name(subject)}】" if title_name(subject) else {
            "actor": "", "receipt": "领奖记录", "operation": "本次领奖",
        }.get(subject, subject)
        text = f"{label}：{text}" if label else text
    return TextReply((text,), buttons=(("奖励", "赛季奖励"),), reason=reason, subject=subject)


def title_name(key):
    return TITLE_DEFINITIONS.get(key, {}).get("name", "")


def status_message(view):
    states = {"open": "本月进行中", "closing": "等待得分记录入榜", "freezing": "正在封榜", "sealed": "已封榜", "disabled": "新赛季奖励暂未开放"}
    key = view["period_key"]
    lines = [f"{key}赛季奖励 · {states[view['state']]}",
             f"讨伐、试炼、宗门贡献分别排名，每榜至少要有{view['rules']['min_days']}天获得积分。",
             "只奖励展示称号，不增加修为、灵石或属性。"]
    if view["state"] != "sealed":
        lines.append("当前资格为预估，按封榜时已登记的积分结算。")
    if view["expire_at"]:
        from datetime import datetime, timezone

        deadline = local_time(datetime.fromtimestamp(view["expire_at"], timezone.utc)).strftime("%Y-%m-%d %H:%M")
        lines.append(f"领奖截止：{deadline}（上海时间，不含截止时刻）")
    links = []
    for item in view["entries"]:
        text = f"【{item['rank_type']}】积分{item['score_text']} · 有效参与{item['active_days']}/{view['rules']['min_days']}天"
        if item.get("rank"):
            text += f" · 第{item['rank']}名"
        lines.append(text)
        state = item["claim_state"]
        if state == "completed":
            lines.append("已领取" + title_name(item["reward_key"]))
        elif state == "prepared":
            lines.append("原领奖安排已保留，正在核对称号是否已发放。")
        elif state == "expired":
            lines.append("领奖期限已结束。")
        elif state == "claimable":
            links.append((f"领取{title_name(item['reward_key'])}", f"领取赛季奖励 {item['rank_type']} {key}"))
        elif item["reason"]:
            lines.append(REASONS[item["reason"]])
        elif item["eligible"]:
            lines.append("当前已满足参与资格，等待封榜。")
    if view["failure_reason"]:
        lines.append("本月结算尚未完成，管理员可在任务日志中核对原因。")
    if view["state"] == "sealed":
        links.extend((f"{name}历史", f"赛季历史 {key} {name}") for name in ("讨伐", "试炼", "宗门贡献"))
    return TextReply(lines, links=links, buttons=(("记录", "赛季记录"), ("刷新", f"赛季奖励 {key}")))


def claim_message(result):
    if result["status"] != "completed":
        return failure(result["reason"], result.get("subject", ""))
    return TextReply((f"{result['period_key']} · {result['rank_type']}第{result['rank']}名",
                    f"已领取称号【{title_name(result['title_id'])}】。",
                    "这项领取已经处理，不会重复授予。" if result.get("replayed") else "可在我的称号中查看或装备。"),
                   links=(("我的称号", "我的称号"),), buttons=(("奖励", f"赛季奖励 {result['period_key']}"),))


def history_message(view):
    lines = [f"赛季领取记录 · 第{view['page']}页"]
    for item in view["entries"]:
        lines.append(f"{item['period_key']} · {item['rank_type']}第{item['rank']}名 · {title_name(item['reward_key'])}")
        lines.append("已领取" if item["status"] == "completed" else "领奖安排已保留，正在核对称号是否已发放。")
    if not view["entries"]:
        lines.append("本页没有领取记录。")
    links = []
    if view["page"] > 1:
        links.append(("上一页", f"赛季记录 {view['page'] - 1}"))
    if view["has_more"]:
        links.append(("下一页", f"赛季记录 {view['page'] + 1}"))
    return TextReply(lines, links=links, buttons=(("奖励", "赛季奖励"),))


def snapshot_message(view):
    def line(item):
        qualification = title_name(item["reward_key"]) if item["eligible"] else "未达参与资格"
        return f"第{item['rank']}名 · {item['user_id']} · {item['score_text']}分 · {qualification}"
    lines = [f"{view['period_key']} · {view['rank_type']}封榜结果"] + [line(item) for item in view["entries"]]
    if not view["entries"]:
        lines.append("该榜没有参赛积分。")
    lines.append("我的名次：" + (line(view["self"]) if view["self"] else "本月未入榜"))
    return TextReply(lines, buttons=(("奖励", f"赛季奖励 {view['period_key']}"),))
