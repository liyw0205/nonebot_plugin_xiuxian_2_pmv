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
    steps: tuple[str, ...] = ()
    related_commands: tuple[tuple[str, str], ...] = ()


GOALS = (
    Goal("sign_once", "初次签到", "basic", 1, "成功修仙签到一次。", "修仙签到",
         ("先完成今日修仙签到，再回来领取这项目标的成长奖励。", "已有可核实的签到记录时，无需重复签到。")),
    Goal("cultivate_30", "静心修行", "basic", 30, "累计实际修炼或闭关三十分钟。", "修炼",
         ("修炼结束后累计实际结算分钟；也可闭关一段时间，再出关结算。", "仅进入闭关不增加进度；同一次出关也能完成初次出关目标。"),
         (("闭关", "闭关"), ("出关", "出关"))),
    Goal("closing_once", "初次出关", "basic", 1, "普通或虚神界出关成功一次。", "闭关",
         ("先进入闭关，之后使用出关结算；已经闭关的道友可直接出关。", "出关结算成功才计入目标，单纯修炼不算出关。"),
         (("出关", "出关"), ("状态", "我的状态"))),
    Goal("work_once", "悬赏历练", "basic", 1, "结算一次悬赏。", "悬赏令",
         ("查看悬赏令，选择一项任务接取。", "完成任务所需时间后使用悬赏令结算，再回来领取成长奖励。"),
         (("当前悬赏", "悬赏令查看"), ("结算", "悬赏令结算"))),
    Goal("boss_once", "讨伐妖兽", "optional", 1, "成功参加一次世界BOSS讨伐，无需击杀。", "查询世界BOSS",
         ("先查看当前世界BOSS，按查询结果选择可以讨伐的目标。", "成功参与一次即可，不要求自己击杀；没有开放的BOSS时可选其他目标。"),
         (("讨伐帮助", "世界BOSS帮助"),)),
    Goal("map_once", "山河委托", "optional", 1, "成功完成一次地图委托。", "地图委托",
         ("查看地图委托并接取一项，按委托要求进行探索或采集。", "达成后使用委托完成结算；仅接取不算完成。"),
         (("地图帮助", "地图帮助"), ("完成委托", "委托完成"))),
    Goal("sect_once", "宗门修行", "optional", 1, "成功完成一次宗门任务。", "宗门帮助",
         ("已有宗门的道友可接取宗门任务，完成要求后使用宗门任务完成。", "没有宗门也不必为引导加入，可选择其他自选目标。"),
         (("接取任务", "宗门任务接取"), ("完成任务", "宗门任务完成"))),
    Goal("dungeon_once", "秘境试炼", "optional", 1, "成功通关一次副本。", "副本帮助",
         ("先查看副本信息，按副本要求进入并完成探索。", "完整通关才计入目标，单次探索或中途退出不算通关。"),
         (("副本信息", "副本信息"), ("副本状态", "我的副本状态"))),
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
    category: str | None = None
    enabled: bool = True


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
