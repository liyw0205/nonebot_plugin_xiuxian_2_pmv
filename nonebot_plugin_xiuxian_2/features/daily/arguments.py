from __future__ import annotations

import re

from .overview_domain import CATEGORIES


CLAIM_PARAMETERS = {"任务": "tasks", "宗门": "sect_weekly", "宠物": "pet_travel", "活动": "activity", "魔修": "demon_reward"}
RECOVERY_PARAMETERS = {"悬赏": "work", "宗门": "sect_task", "委托": "map_mission", "全部": "all"}


class DailyArgumentError(ValueError):
    def __init__(self, reason, message):
        super().__init__(message)
        self.reason = reason


def parse_page(value: str) -> int:
    if re.fullmatch(r"[0-9]{1,5}", value) is None or not 1 <= int(value) <= 10000:
        raise DailyArgumentError("invalid_page", "页码请填写1至10000之间的整数。")
    return int(value)


def overview_arguments(text: str) -> tuple[str | None, int]:
    parts = text.strip().split()
    if not parts:
        return None, 1
    if len(parts) > 2:
        raise DailyArgumentError("unexpected_argument", "今日修行只接受分类和页码，例如：今日修行 活动 2。")
    if parts[0] in CATEGORIES:
        return parts[0], parse_page(parts[1]) if len(parts) == 2 else 1
    if len(parts) == 2:
        raise DailyArgumentError("unknown_category", "分类可选：任务、宗门、宠物、活动、世界事件、悬赏、地图、洞府。")
    if re.match(r"[0-9+\-.０-９]", parts[0]):
        return None, parse_page(parts[0])
    raise DailyArgumentError("unknown_category", "分类可选：任务、宗门、宠物、活动、世界事件、悬赏、地图、洞府。")


def one_choice(text, choices, *, default, message):
    parts = text.strip().split()
    if not parts:
        return default
    if len(parts) != 1 or parts[0] not in choices:
        raise DailyArgumentError("unexpected_argument", message)
    return choices[parts[0]]


def claim_arguments(text):
    return one_choice(text, CLAIM_PARAMETERS, default="all", message="修行领取仅支持：任务、宗门、宠物、活动、魔修；不填写则领取全部。")


def recovery_arguments(text):
    return one_choice(text, RECOVERY_PARAMETERS, default="all", message="修行追回仅支持：悬赏、宗门、委托、全部。")


def confirmation_arguments(text):
    parts = text.strip().split()
    if not parts:
        return None
    if len(parts) != 1 or re.fullmatch(r"[0-9a-f]{32}", parts[0]) is None:
        raise DailyArgumentError("unexpected_argument", "请先查看修行追回，再点击确认，或直接发送确认修行追回。")
    return parts[0]


def history_arguments(text):
    parts = text.strip().split()
    if not parts:
        return 1
    if len(parts) != 1:
        raise DailyArgumentError("unexpected_argument", "修行领取记录只接受一个页码。")
    return parse_page(parts[0])


def cancellation_arguments(text):
    if text.strip():
        raise DailyArgumentError("unexpected_argument", "取消修行追回不需要附加参数。")
