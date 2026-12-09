from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime

from ...core.errors import DomainError


VERSION = "growth_v1"


def reject(reason, subject, **details):
    raise DomainError(reason, reason, {"reason": reason, "subject": subject, **details})


@dataclass(frozen=True)
class Goal:
    key: str
    title: str
    kind: str
    target: int
    description: str
    entry_command: str


GOALS = (
    Goal("sign_once", "初次签到", "basic", 1, "成功修仙签到一次。", "修仙签到"),
    Goal("cultivate_30", "静心修行", "basic", 30, "累计实际修炼或闭关三十分钟。", "修炼"),
    Goal("closing_once", "初次出关", "basic", 1, "普通或虚神界出关成功一次。", "闭关帮助"),
    Goal("work_once", "悬赏历练", "basic", 1, "结算一次悬赏。", "悬赏令"),
    Goal("boss_once", "讨伐妖兽", "optional", 1, "成功参加一次世界BOSS讨伐，无需击杀。", "查询世界BOSS"),
    Goal("map_once", "山河委托", "optional", 1, "成功完成一次地图委托。", "地图委托"),
    Goal("sect_once", "宗门修行", "optional", 1, "成功完成一次宗门任务。", "宗门帮助"),
    Goal("dungeon_once", "秘境试炼", "optional", 1, "成功通关一次副本。", "副本帮助"),
    Goal("graduation", "结业", "graduation", 6, "领取四项基础与任意两项自选奖励。", "领取成长奖励 结业"),
)
CATALOG = {goal.key: goal for goal in GOALS}
BASIC = tuple(goal.key for goal in GOALS if goal.kind == "basic")
OPTIONAL = tuple(goal.key for goal in GOALS if goal.kind == "optional")
MINUTE_SOURCES = ("cultivation_minute", "out_closing_minute", "xu_out_closing_minute")
EVENT_GOALS = dict(zip(("sign_in", "work_complete", "boss_attack", "map_mission_complete", "sect_task_complete", "dungeon_clear"),
                      ("sign_once", "work_once", "boss_once", "map_once", "sect_once", "dungeon_once")))
SOURCE_KEYS = (*EVENT_GOALS, *MINUTE_SOURCES)


def goal_key(value):
    if not isinstance(value, str) or not value or len(value) > 40:
        reject("growth_goal_invalid", "goal")
    found = next((goal.key for goal in GOALS if value in (goal.key, goal.title)), None)
    if found is None:
        reject("growth_goal_invalid", "goal")
    return found


@dataclass(frozen=True)
class GrowthEvent:
    source_key: str
    source_operation_id: str
    event_id: str
    user_id: str
    occurred_at: str
    amount: int = 1
    closing_success: bool = False
    sequence: int | None = None

    def __post_init__(self):
        if self.source_key not in SOURCE_KEYS or any(not isinstance(value, str) or not value.strip() for value in
                                                    (self.source_operation_id, self.event_id, self.user_id, self.occurred_at)):
            reject("growth_source_invalid", "source")
        if type(self.amount) is not int or self.amount < 0 or type(self.closing_success) is not bool:
            reject("growth_source_invalid", "amount")
        moment = datetime.fromisoformat(self.occurred_at)
        if moment.tzinfo is None:
            reject("growth_source_invalid", "occurred_at")
        if self.sequence is not None and (type(self.sequence) is not int or self.sequence < 1):
            reject("growth_source_invalid", "sequence")

    def contributions(self):
        values = {}
        if self.source_key in MINUTE_SOURCES and self.amount:
            values["cultivate_30"] = min(30, self.amount)
        elif self.source_key in EVENT_GOALS and self.amount:
            values[EVENT_GOALS[self.source_key]] = 1
        if self.closing_success and self.source_key in ("out_closing_minute", "xu_out_closing_minute"):
            values["closing_once"] = 1
        return values


@dataclass(frozen=True)
class GoalStatus:
    goal_key: str
    amount: int
    history_state: str
    claim_state: str
    blocked_reason: str = ""
    subject: str = ""


@dataclass(frozen=True)
class GrowthStatus:
    initialized: bool
    goals: tuple[GoalStatus, ...]
    optional_used: int
    graduation_state: str
    definition_version: str = VERSION
    claimed_rewards: tuple[tuple[str, str], ...] = ()


@dataclass(frozen=True)
class GrowthClaimResult:
    operation_id: str
    goal_key: str
    state: str
    reward_text: str = "0"
    before_text: str = ""
    after_text: str = ""
    reason: str = ""
    subject: str = ""
    replayed: bool = False

    def replay(self):
        return replace(self, replayed=True)
