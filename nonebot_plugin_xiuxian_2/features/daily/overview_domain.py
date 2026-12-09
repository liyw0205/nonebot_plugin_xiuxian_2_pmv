from __future__ import annotations

from dataclasses import dataclass


OVERVIEW_SOURCES = ("tasks", "sect_weekly", "pet_travel", "activity", "demon_reward", "work", "map", "dongfu")
ENTRY_STATES = ("claimable", "running", "available", "claimed", "locked", "unavailable")
CATEGORIES = dict(zip(("任务", "宗门", "宠物", "活动", "世界事件", "悬赏", "地图", "洞府"), OVERVIEW_SOURCES))
DETAIL_COMMANDS = dict(zip(OVERVIEW_SOURCES, ("我的任务", "宗门周常", "宠物游历", "活动中心", "讨伐魔修", "悬赏令", "地图", "我的洞府")))
STATE_LABELS = dict(zip(ENTRY_STATES, ("可领取", "进行中", "可参加", "已领取", "未解锁", "暂不可用")))


@dataclass(frozen=True)
class DailyEntry:
    source_key: str
    instance_key: str
    title: str
    state: str
    progress: int | None = None
    target: int | None = None
    due_at: float | None = None
    reset_at: float | None = None
    reason: str = ""
    subject: str = ""
    detail_command: str = ""
    reference: str = ""

    def __post_init__(self):
        if self.source_key not in OVERVIEW_SOURCES or self.state not in ENTRY_STATES:
            raise ValueError("invalid daily overview source or state")
        if not self.instance_key or not self.title:
            raise ValueError("daily overview entries need an identity and title")
        for value in (self.progress, self.target):
            if value is not None and (type(value) is not int or value < 0):
                raise ValueError("daily overview progress must be a nonnegative exact integer")

    @property
    def claimable(self):
        return self.state == "claimable"


@dataclass(frozen=True)
class DailyOverview:
    actor: object
    category: str | None
    page: int
    entries: tuple[DailyEntry, ...]
    total: int
    claimable_count: int
    source_counts: tuple[tuple[str, int], ...]

    @property
    def has_more(self):
        return self.page * 8 < self.total
