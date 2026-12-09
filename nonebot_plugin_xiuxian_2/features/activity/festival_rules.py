"""Rules for ticket draws and shared, non-combat community goals."""

from copy import deepcopy
import re

from .activity_utils import _clean_text
from .activity_views import ACTIVITY_EVENT_LABELS
from .helpers import as_bool


FESTIVAL_TYPES = {"festival_lottery": "节日抽奖", "community_goal": "全服共建"}


def _integer(value, name, default, *, minimum=0, maximum=1_000_000_000):
    text = str(default if value is None else value).strip()
    if not re.fullmatch(r"[0-9]{1,10}", text):
        raise ValueError(f"{name}须为整数")
    number = int(text)
    if not minimum <= number <= maximum:
        raise ValueError(f"{name}须在 {minimum} 至 {maximum} 之间")
    return number


def normalize_festival_activity(source, index, key):
    row = deepcopy(source)
    kind = str(row["type"])
    label = FESTIVAL_TYPES[kind]
    rules, seen = [], set()
    for rule in row.get("event_rules") or []:
        if not isinstance(rule, dict):
            raise ValueError(f"{label}事件配置格式错误")
        event = rule.get("event")
        if isinstance(event, dict):
            event = event.get("value")
        if event not in ACTIVITY_EVENT_LABELS or event in seen:
            raise ValueError(f"{label}事件无效或重复：{event}")
        seen.add(event)
        rules.append({"event": event,
                      "amount": _integer(rule.get("amount"), f"{label}每次所得", 1, minimum=1),
                      "daily_limit": _integer(rule.get("daily_limit"), f"{label}每日所得上限", 10, minimum=1, maximum=1_000_000)})
    if not rules:
        raise ValueError(f"{label}至少配置一个参与事件")
    field = "prizes" if kind == "festival_lottery" else "milestones"
    rewards, seen = [], set()
    for reward in row.get(field) or []:
        if not isinstance(reward, dict):
            raise ValueError(f"{label}奖励配置格式错误")
        reward_key = _clean_text(reward.get("key"))
        name, text = _clean_text(reward.get("name")), _clean_text(reward.get("reward"))
        if not reward_key or reward_key in seen or not name or not text:
            raise ValueError(f"{label}奖励需填写唯一编号、名称和奖励")
        seen.add(reward_key)
        value_key = "weight" if kind == "festival_lottery" else "target"
        rewards.append({"key": reward_key, "name": name, "reward": text,
                        value_key: _integer(reward.get(value_key), f"{label}{'权重' if value_key == 'weight' else '目标'}", 1, minimum=1)})
    if not rewards or len(rewards) > 50:
        raise ValueError(f"{label}须配置 1 至 50 档奖励")
    row.update(key=key, template_key=_clean_text(row.get("template_key"), key),
               enabled=as_bool(row.get("enabled")), name=_clean_text(row.get("name"), f"{label}{index}"),
               description=_clean_text(row.get("description")),
               start_time=_clean_text(row.get("start_time"), "0"), end_time=_clean_text(row.get("end_time"), "无限"),
               event_rules=rules)
    row[field] = rewards
    if kind == "festival_lottery":
        row["ticket_name"] = _clean_text(row.get("ticket_name"), "抽奖券")
        row["draw_cost"] = _integer(row.get("draw_cost"), "单次抽奖券消耗", 1, minimum=1)
        row["daily_draw_limit"] = _integer(row.get("daily_draw_limit"), "每日抽奖上限", 10, minimum=1, maximum=1000)
    else:
        row["contribution_name"] = _clean_text(row.get("contribution_name"), "贡献")
        row["min_contribution"] = _integer(row.get("min_contribution"), "个人领奖所需贡献", 1, minimum=1)
        row["milestones"].sort(key=lambda item: item["target"])
    return row
