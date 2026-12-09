"""Boss reward configuration shared by display, manual claims and daily claims."""

from .activity_utils import _as_float, _as_int, _clean_text


def boss_reward_rows(raw: dict) -> tuple[list[dict], list[dict]]:
    rank_rewards = []
    for row in raw.get("rank_rewards") or []:
        if not isinstance(row, dict):
            continue
        rank_rewards.append({
            "rank_min": max(1, _as_int(row.get("rank_min"), 1)),
            "rank_max": max(1, _as_int(row.get("rank_max"), 1)),
            "reward": _clean_text(row.get("reward")),
            "name": _clean_text(row.get("name"), "排行奖励"),
        })
    milestones = []
    for row in raw.get("server_milestones") or []:
        if not isinstance(row, dict):
            continue
        hp_percent = _as_float(row.get("hp_percent"), 0)
        if hp_percent < 0:
            continue
        milestones.append({
            "key": _clean_text(row.get("key"), f"p{int(hp_percent)}"),
            "hp_percent": min(100.0, max(0.0, hp_percent)),
            "name": _clean_text(row.get("name"), "全服进度奖励"),
            "reward": _clean_text(row.get("reward")),
        })
    milestones.sort(key=lambda row: row["hp_percent"], reverse=True)
    return rank_rewards, milestones
