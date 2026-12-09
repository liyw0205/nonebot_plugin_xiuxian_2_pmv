from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class SectWeeklyGoalDefinition:
    key: str
    name: str
    desc: str
    target: int
    event_keys: tuple[str, ...]
    rewards: dict[str, Any]


SECT_WEEKLY_GOALS: tuple[SectWeeklyGoalDefinition, ...] = (
    SectWeeklyGoalDefinition(
        key="sect_diligence",
        name="同门勤务",
        desc="本周全宗完成宗门任务 15 次",
        target=15,
        event_keys=("sect_task_complete",),
        rewards={"sect_materials": 20_000_000, "sect_contribution": 500_000},
    ),
    SectWeeklyGoalDefinition(
        key="sect_supply",
        name="广纳资粮",
        desc="本周累计宗门捐献 500 万灵石",
        target=5_000_000,
        event_keys=("sect_donate",),
        rewards={"sect_materials": 30_000_000, "sect_contribution": 800_000},
    ),
    SectWeeklyGoalDefinition(
        key="sect_battle",
        name="合力伏魔",
        desc="本周参与世界 BOSS 或世界事件 20 次",
        target=20,
        event_keys=("boss_attack", "world_event_attack"),
        rewards={"sect_scale": 1_000_000, "sect_contribution": 300_000},
    ),
    SectWeeklyGoalDefinition(
        key="sect_elixir",
        name="丹火不熄",
        desc="本周炼丹或洞府收获累计 20 次",
        target=20,
        event_keys=("mix_elixir_complete", "dongfu_harvest"),
        rewards={"items": [{"id": 20015, "amount": 2}], "sect_contribution": 300_000},
    ),
    SectWeeklyGoalDefinition(
        key="sect_dungeon",
        name="组队试炼",
        desc="本周副本通关 10 次",
        target=10,
        event_keys=("dungeon_clear",),
        rewards={"items": [{"id": 18172, "amount": 1}], "sect_contribution": 500_000},
    ),
)

SECT_WEEKLY_GOALS_BY_KEY = {goal.key: goal for goal in SECT_WEEKLY_GOALS}
SECT_WEEKLY_EVENT_MAP: dict[str, tuple[SectWeeklyGoalDefinition, ...]] = {}
for _goal in SECT_WEEKLY_GOALS:
    for _event_key in _goal.event_keys:
        SECT_WEEKLY_EVENT_MAP.setdefault(_event_key, tuple())
        SECT_WEEKLY_EVENT_MAP[_event_key] = (*SECT_WEEKLY_EVENT_MAP[_event_key], _goal)
