from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class TaskDefinition:
    key: str
    cycle: str
    name: str
    desc: str
    target: int
    events: tuple[str, ...]
    rewards: dict[str, Any]


TASKS: tuple[TaskDefinition, ...] = (
    TaskDefinition(
        key="daily_sign",
        cycle="daily",
        name="今日问道",
        desc="完成修仙签到 1 次",
        target=1,
        events=("sign_in",),
        rewards={"items": [{"id": 20005, "amount": 1}]},
    ),
    TaskDefinition(
        key="daily_out_closing",
        cycle="daily",
        name="闭关归元",
        desc="完成出关或虚神界出关 1 次",
        target=1,
        events=("out_closing", "xu_out_closing"),
        rewards={"items": [{"id": 18076, "amount": 1}]},
    ),
    TaskDefinition(
        key="daily_work",
        cycle="daily",
        name="悬赏历练",
        desc="结算悬赏令 1 次",
        target=1,
        events=("work",),
        rewards={"items": [{"id": 20015, "amount": 1}]},
    ),
    TaskDefinition(
        key="daily_boss",
        cycle="daily",
        name="斩妖除魔",
        desc="讨伐世界BOSS 1 次",
        target=1,
        events=("boss",),
        rewards={"items": [{"id": 20023, "amount": 2}]},
    ),
    TaskDefinition(
        key="daily_sect_task_complete",
        cycle="daily",
        name="同门小务",
        desc="完成宗门任务 1 次",
        target=1,
        events=("sect_task_complete",),
        rewards={"items": [{"id": 20015, "amount": 1}]},
    ),
    TaskDefinition(
        key="daily_pet_travel_claim",
        cycle="daily",
        name="灵宠归来",
        desc="领取宠物游历 1 次",
        target=1,
        events=("pet_travel_claim",),
        rewards={"items": [{"id": 20005, "amount": 1}]},
    ),
    TaskDefinition(
        key="daily_dongfu_harvest",
        cycle="daily",
        name="洞府经营",
        desc="完成洞府收获 1 次",
        target=1,
        events=("dongfu_harvest",),
        rewards={"items": [{"id": 18076, "amount": 1}]},
    ),
    TaskDefinition(
        key="daily_map_mission_complete",
        cycle="daily",
        name="寻踪问路",
        desc="完成地图委托 1 次",
        target=1,
        events=("map_mission_complete",),
        rewards={"items": [{"id": 20023, "amount": 2}]},
    ),
    TaskDefinition(
        key="weekly_sign",
        cycle="weekly",
        name="七日勤修",
        desc="本周完成修仙签到 6 次",
        target=6,
        events=("sign_in",),
        rewards={"items": [{"id": 18057, "amount": 1}]},
    ),
    TaskDefinition(
        key="weekly_out_closing",
        cycle="weekly",
        name="道心不辍",
        desc="本周累计修炼、出关或虚神界出关 5040 分钟",
        target=5040,
        events=("cultivation_time", "out_closing", "xu_out_closing"),
        rewards={"items": [{"id": 18173, "amount": 1}]},
    ),
    TaskDefinition(
        key="weekly_work",
        cycle="weekly",
        name="悬赏达人",
        desc="本周结算悬赏令 15 次",
        target=15,
        events=("work",),
        rewards={"items": [{"id": 18172, "amount": 1}]},
    ),
    TaskDefinition(
        key="weekly_boss",
        cycle="weekly",
        name="伏魔周行",
        desc="本周讨伐世界BOSS 40 次",
        target=40,
        events=("boss",),
        rewards={"items": [{"id": 18173, "amount": 1}]},
    ),
    TaskDefinition(
        key="weekly_sect_task_complete",
        cycle="weekly",
        name="宗门勤务",
        desc="本周完成宗门任务 10 次",
        target=10,
        events=("sect_task_complete",),
        rewards={"items": [{"id": 18057, "amount": 1}]},
    ),
    TaskDefinition(
        key="weekly_map_mission_complete",
        cycle="weekly",
        name="山河踏遍",
        desc="本周完成地图委托 10 次",
        target=10,
        events=("map_mission_complete",),
        rewards={"items": [{"id": 18172, "amount": 1}]},
    ),
    TaskDefinition(
        key="weekly_elixir_or_dongfu",
        cycle="weekly",
        name="炼丹不辍",
        desc="本周炼丹或洞府收获累计 10 次",
        target=10,
        events=("dongfu_harvest", "mix_elixir_complete"),
        rewards={"items": [{"id": 18173, "amount": 1}]},
    ),
    TaskDefinition(
        key="weekly_dungeon_clear",
        cycle="weekly",
        name="组队试炼",
        desc="本周完成副本 5 次",
        target=5,
        events=("dungeon_clear",),
        rewards={"items": [{"id": 18173, "amount": 1}]},
    ),
)


TASKS_BY_CYCLE: dict[str, tuple[TaskDefinition, ...]] = {
    "daily": tuple(task for task in TASKS if task.cycle == "daily"),
    "weekly": tuple(task for task in TASKS if task.cycle == "weekly"),
}
