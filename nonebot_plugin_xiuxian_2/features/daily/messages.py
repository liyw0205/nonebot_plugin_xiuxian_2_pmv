from __future__ import annotations

from collections import Counter

from ...core.messaging import TextReply
from ...core.player_reasons import reason_text
from .overview_domain import CATEGORIES, STATE_LABELS
from .recovery_domain import RecoveryOperation, amount


SOURCE_NAMES = {source: name for name, source in CATEGORIES.items()}
PROJECT_NAMES = {"work": "悬赏", "sect_task": "宗门", "map_mission": "委托"}
REASONS = {
    "source_schema_missing": "修行数据不完整，请联系管理员修复。",
    "source_duplicate_record": "同一项修行有重复记录，请联系管理员核对。",
    "source_duplicate_definition": "配置中存在重复条目，请联系管理员核对。",
    "source_data_invalid": "已有记录格式异常，暂时无法核对。",
    "source_time_invalid": "开始或结束时间记录异常，暂时无法核对。",
    "source_period_ahead": "任务记录的日期晚于服务器当前日期，请联系管理员核对时间。",
    "source_definition_missing": "对应物品或玩法的设置不完整，请联系管理员补齐。",
    "source_definition_changed": "目标配置与已保存的记录不一致，请联系管理员核对。",
    "source_instance_missing": "找不到本次操作对应的修行记录，请联系管理员核对。",
    "source_disabled": "该玩法暂未开放。",
    "source_unavailable": "暂时无法读取，请稍后重试。",
    "reward_in_progress": "原奖励正在结算，请查看领取记录。",
    "sect_membership_required": "加入宗门后可参与周常。",
    "no_active_travel": "当前没有游历中的宠物。",
    "work_offer_expired": "本次悬赏已过期，可重新查看悬赏令。",
    "work_offer_required": "查看悬赏令后选择任务。",
    "map_mission_required": "今日尚未接取地图委托。",
    "dongfu_required": "建设洞府后可种植灵田。",
    "activity_claim_closed": "活动暂未开放领奖。",
    "stage_not_participant": "该阶段没有可核对的参与记录。",
    "rank_not_reached": "尚未达到领奖名次。",
    "not_participant": "尚未参加这场首领战。",
    "not_eligible": "尚未达到首领奖励名次。",
    "demon_reward_no_event": "当前没有可领取战功的魔修活动。",
    "demon_reward_no_contribution": "参加讨伐后可获得战功。",
    "demon_reward_pending": "等待本波讨伐结束后领取。",
    "daily_recovery_disabled": "昨日修行追回暂未开放。",
    "daily_relief_disabled": "今日修行暂未开放。",
    "daily_history_missing": "昨日没有保存该项目的资格记录，不能追回。",
    "daily_eligibility_unknown": "昨日参与资格无法核对，不能追回。",
    "daily_normal_claim_in_progress": "原任务奖励正在领取，不能同时追回。",
    "daily_task_already_claimed": "该日奖励已领取，不能再次追回。",
    "daily_task_already_completed": "该日任务已完成，请使用原领奖入口。",
    "daily_task_state_unknown": "昨日任务状态无法核对，不能追回。",
    "daily_recovery_preview_missing": "没有可确认的预览，请先查看修行追回。",
    "daily_recovery_preview_expired": "预览已过期，请重新查看修行追回。",
    "daily_recovery_preview_replaced": "已有新的追回预览，请使用最新预览。",
    "daily_recovery_preview_cancelled": "这份预览已取消，请重新选择追回项目。",
    "daily_recovery_date_expired": "已跨过每日重置时间，请重新查看昨日可追回项目。",
    "daily_recovery_config_changed": "追回规则已调整，请重新预览费用和奖励。",
    "daily_recovery_rule_changed": "保存的资格规则与追回项目不一致，请联系管理员核对。",
    "request_missing": "无法识别这条指令，本次操作尚未开始，请重新发送指令。",
    "daily_recovery_in_progress": "已有追回正在处理，请查看领取记录。",
    "daily_claim_in_progress": "已有领取正在处理，请查看领取记录。",
    "daily_source_prepare_failed": "暂时无法读取这项奖励，这项奖励还未开始领取；其他奖励请按各自结果核对。",
    "daily_source_retry_required": "奖励结果需要核对，请查看领取记录，不要重复操作。",
    "daily_source_unavailable": "这项奖励暂时无法领取，请查看领取记录。",
    "insufficient_stone": "灵石不足，未完成本次追回。",
}


def explanation(reason):
    return REASONS.get(reason) or reason_text(reason) or "当前记录无法核对，请查看领取记录并联系管理员。"


DailyMessage = TextReply


def message(lines, *, buttons=(), links=(), reason="", subject="", button_fallbacks=()):
    if buttons and not button_fallbacks:
        button_fallbacks = tuple(
            "确认修行追回" if command.startswith("确认修行追回 ") else command
            for _, command in buttons
        )
    return TextReply(tuple(lines), tuple(links), tuple(buttons), reason, subject, tuple(button_fallbacks))


def overview_message(view):
    title = "今日修行" + (f"·{view.category}" if view.category else "")
    lines = [f"{title}  第{view.page}页", f"共{view.total}项，可领取{view.claimable_count}项"]
    links, last_source = [], None
    for item in view.entries:
        if last_source != item.source_key:
            lines.append(f"【{SOURCE_NAMES[item.source_key]}】")
            last_source = item.source_key
        text = f"{item.title} · {STATE_LABELS[item.state]}"
        if item.progress is not None and item.target is not None:
            text += f" {item.progress}/{item.target}"
        lines.append(text)
        if item.reason:
            lines.append(explanation(item.reason))
        if item.reference and item.state == "unavailable":
            lines.append(f"核对编号：{item.reference}")
        if item.detail_command and (SOURCE_NAMES[item.source_key] + "详情", item.detail_command) not in links:
            links.append((SOURCE_NAMES[item.source_key] + "详情", item.detail_command))
    if not view.entries:
        lines.append("本分类没有这一页。" if view.page > 1 else "当前没有可显示的修行事项。")
    prefix = "今日修行" + (f" {view.category}" if view.category else "")
    if view.page > 1:
        links.append(("上一页", f"{prefix} {view.page - 1}"))
    if view.has_more:
        links.append(("下一页", f"{prefix} {view.page + 1}"))
    if not view.entries and view.page > 1:
        links.append(("第一页", prefix))
    first_failure = next((item for item in view.entries if item.reason), None)
    return message(
        lines, links=links, buttons=(("领取", "修行领取"), ("昨日追回", "修行追回"), ("帮助", "修行帮助")),
        reason=first_failure.reason if first_failure else "",
        subject=first_failure.subject if first_failure else "",
    )


def claim_message(batch):
    counts = Counter(step["status"] for step in batch.steps)
    lines = ["修行领取", f"领取成功{counts['applied']}项，已领取{counts['already_claimed']}项，"
             f"未领取{counts['rejected'] + len(batch.prepare_failures)}项，待核对{sum(counts[state] for state in ('prepared','retryable','pending'))}项"]
    if not batch.steps and not batch.prepare_failures:
        lines.append("当前没有可领取的奖励。")
    for failure in batch.prepare_failures:
        lines.append(f"{SOURCE_NAMES[failure.source_key]}：{explanation(failure.reason)}")
        if failure.reference:
            lines.append(f"核对编号：{failure.reference}")
    for step in batch.steps:
        if step["status"] in {"rejected", "retryable"}:
            lines.append(f"{SOURCE_NAMES[step['source_key']]}：{explanation(step['reason'])}")
    failure = next(iter(batch.prepare_failures), None)
    if failure is None:
        failure = next((step for step in batch.steps if step["status"] in {"rejected", "retryable"}), None)
    if failure is None:
        reason, subject = "", ""
    elif hasattr(failure, "source_key"):
        reason, subject = failure.reason, failure.subject
    else:
        reason, subject = failure["reason"], failure["subject"]
    return message(lines[:12], buttons=(("记录", "修行领取记录"), ("今日", "今日修行")),
                   reason=reason, subject=subject)


def recovery_message(value):
    if isinstance(value, RecoveryOperation):
        lines = ["昨日修行追回", f"追回日期：{value.plan['period']}"]
        if value.state == "completed":
            lines.extend(("本次追回已完成。", f"费用{value.plan['cost_text']}灵石，奖励{value.plan['reward_text']}灵石。"))
        elif value.state == "financial_applied":
            lines.append("费用已扣除，奖励已到账，正在确认任务领取记录，请勿重复操作。")
        elif value.state == "rejected":
            lines.append(explanation(value.reason))
            if value.reason == "insufficient_stone":
                lines.append(f"费用：{value.plan['cost_text']}灵石。")
            if value.release_pending:
                lines.append("正在解除本次占用的领奖资格，请稍后查看记录。")
        else:
            lines.append("本次追回正在处理，请通过领取记录核对结果。")
        return message(lines, buttons=(("记录", "修行领取记录"), ("今日", "今日修行")),
                       reason=value.reason, subject=value.subject)
    lines = ["昨日修行追回", f"追回日期：{value.period}"]
    if value.state == "cancelled":
        return message(lines + ["本次预览已取消。"], buttons=(("重选", "修行追回"),))
    if value.plan:
        for item in value.plan["projects"]:
            lines.append(f"{PROJECT_NAMES[item['project_key']]}：费用{item['cost_text']}灵石，奖励{item['reward_text']}灵石。")
        lines.append(f"总费用{value.plan['cost_text']}灵石，总奖励{value.plan['reward_text']}灵石。")
        lines.append(f"净收益{amount(value.plan['reward_text']) - amount(value.plan['cost_text'])}灵石。")
        lines.append("预览最多保留5分钟，确认后按本次费用和奖励结算。")
    else:
        lines.append("昨日没有符合条件的未完成项目。")
    for failure in value.failures:
        lines.append(f"{PROJECT_NAMES[failure.project_key]}：{explanation(failure.reason)}")
    buttons = (("确认", f"确认修行追回 {value.token}"), ("取消", "取消修行追回"), ("重选", "修行追回")) if value.plan else (("今日", "今日修行"),)
    first_failure = value.failures[0] if value.failures else None
    return message(lines, buttons=buttons,
                   reason=first_failure.reason if first_failure else "",
                   subject=first_failure.subject if first_failure else "")
