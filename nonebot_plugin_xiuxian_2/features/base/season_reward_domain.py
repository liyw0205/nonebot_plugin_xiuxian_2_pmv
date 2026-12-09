from __future__ import annotations

import re
from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo

from ...core.errors import DomainError
from ..daily.configuration import exact_integer


SHANGHAI = ZoneInfo("Asia/Shanghai")
RANK_TYPES = ("讨伐", "试炼", "宗门贡献")
TITLES = {
    "讨伐": ("伏魔魁首", "伏魔十杰", "伏魔行者"),
    "试炼": ("试炼魁首", "试炼十杰", "试炼行者"),
    "宗门贡献": ("同门魁首", "同门十杰", "同门行者"),
}
TITLE_DEFINITIONS = {
    f"season_{index}_{tier}": {"name": name, "desc": "公共月榜纪念称号，仅供展示。",
                              "condition": "由赛季奖励领取", "url": "", "item_type": "称号"}
    for index, rank_type in enumerate(RANK_TYPES)
    for tier, name in enumerate(TITLES[rank_type])
}


def reject(reason, subject=""):
    raise DomainError(reason, reason, {"reason": reason, "subject": str(subject)})


def local_time(value=None):
    if value is None:
        value = datetime.now(timezone.utc)
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if isinstance(value, date) and not isinstance(value, datetime):
        value = datetime.combine(value, datetime.min.time())
    if value.tzinfo is None:
        value = value.replace(tzinfo=SHANGHAI)
    return value.astimezone(SHANGHAI)


def month(value=None):
    return local_time(value).strftime("%Y-%m")


def period(value, now=None):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{4}-(0[1-9]|1[0-2])", value):
        reject("season_invalid_period")
    if int(value[:4]) < 1 or value > month(now):
        reject("season_invalid_period")
    return value


def month_end(key):
    year, number = map(int, key.split("-"))
    if number == 12:
        year, number = year + 1, 1
    else:
        number += 1
    return datetime(year, number, 1, tzinfo=SHANGHAI).timestamp()


def rank_type(value):
    if value not in RANK_TYPES:
        reject("season_invalid_rank_type", value)
    return value


def reward(rank_type, position):
    tier = 0 if position == 1 else 1 if position <= 10 else 2
    return f"season_{RANK_TYPES.index(rank_type)}_{tier}"


def monthly_only(value):
    if value != "monthly":
        raise ValueError("season rewards support monthly only")
    return value


def active_days(value):
    result = exact_integer(value)
    if not 1 <= result <= 5:
        raise ValueError("season active days must be from 1 to 5")
    return result


def grace_minutes(value):
    result = exact_integer(value)
    if result > 1440:
        raise ValueError("season grace must be from 0 to 1440 minutes")
    return result


def claim_days(value):
    result = exact_integer(value)
    if not 1 <= result <= 90:
        raise ValueError("season claim days must be from 1 to 90")
    return result


def rules(min_days=5, grace=15, lifetime=30):
    return {"version": "monthly_titles_v1", "min_days": active_days(min_days),
            "grace_seconds": grace_minutes(grace) * 60, "claim_seconds": claim_days(lifetime) * 86400}


# Naive source timestamps are Shanghai wall time; offset timestamps are converted.
SOURCE_MONTH_SQL = ("CASE WHEN json_valid(payload_json) THEN CASE "
                    "WHEN json_extract(payload_json,'$.occurred_at') IS NULL THEN NULL "
                    "WHEN substr(json_extract(payload_json,'$.occurred_at'),-1)='Z' "
                    "OR substr(json_extract(payload_json,'$.occurred_at'),-6,1) IN ('+','-') "
                    "THEN strftime('%Y-%m',json_extract(payload_json,'$.occurred_at'),'+8 hours') "
                    "ELSE strftime('%Y-%m',json_extract(payload_json,'$.occurred_at')) END END")
