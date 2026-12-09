"""Small holiday presets and a lossless merge into the current campaign."""

from copy import deepcopy
from datetime import datetime, timedelta

from ...features.activity.helpers import default_stage_features


HOLIDAYS = {
    "dragon_boat": {"name": "端午活动", "days": 3, "lottery": "香囊祈福", "community": "同舟竞渡", "collect": "duanwu_collect_words"},
    "mid_autumn": {"name": "中秋活动", "days": 3, "lottery": "月下祈福", "community": "共筑月宫", "boss": "mid_autumn_moon_boss"},
    "national_day": {"name": "国庆活动", "days": 7, "lottery": "盛典抽奖", "community": "山河庆典", "collect": "guoqing_collect_words"},
    "new_year": {"name": "元旦活动", "days": 3, "lottery": "新岁纳福", "community": "点亮新岁", "points": "festival_points_shop"},
}


def festival_gameplay_templates():
    return {
        "festival_lottery": {
            "name": "节日抽奖", "description": "完成玩法获得抽奖券，抽取奖池中的一份奖励。",
            "category": "lottery", "type_tag": "festival_lottery", "period": "limited", "audience": "solo",
            "config": {"key": "festival_lottery", "template_key": "festival_lottery", "type": "festival_lottery",
                       "name": "节日抽奖", "enabled": True, "start_time": "0", "end_time": "无限",
                       "ticket_name": "祈福券", "draw_cost": 1, "daily_draw_limit": 10,
                       "event_rules": [{"event": "sign_in", "amount": 2, "daily_limit": 2},
                                       {"event": "work", "amount": 1, "daily_limit": 4},
                                       {"event": "dungeon_clear", "amount": 2, "daily_limit": 4}],
                       "prizes": [{"key": "small", "name": "平安礼", "weight": 60, "reward": "灵石x20000"},
                                  {"key": "medium", "name": "福运礼", "weight": 30, "reward": "灵石x50000"},
                                  {"key": "large", "name": "鸿运礼", "weight": 10, "reward": "灵石x100000"}]},
        },
        "community_goal": {
            "name": "全服共建", "description": "全服共同积累贡献，参与者领取已达成的阶段奖励。",
            "category": "community", "type_tag": "community_goal", "period": "limited", "audience": "server",
            "config": {"key": "community_goal", "template_key": "community_goal", "type": "community_goal",
                       "name": "全服共建", "enabled": True, "start_time": "0", "end_time": "无限",
                       "contribution_name": "贡献", "min_contribution": 1,
                       "event_rules": [{"event": "sign_in", "amount": 1, "daily_limit": 1},
                                       {"event": "sect_task_complete", "amount": 2, "daily_limit": 10},
                                       {"event": "dungeon_clear", "amount": 3, "daily_limit": 12}],
                       "milestones": [{"key": "first", "name": "初聚同心", "target": 50, "reward": "灵石x30000"},
                                      {"key": "second", "name": "众志成城", "target": 200, "reward": "灵石x80000"},
                                      {"key": "third", "name": "庆典圆满", "target": 500, "reward": "灵石x150000"}]},
        },
    }


def holiday_catalog(at_time=None):
    now = at_time or datetime.now()
    return {key: {**row, "key": key,
                  "start_time": now.replace(hour=0, minute=0, second=0).strftime("%Y-%m-%d %H:%M:%S"),
                  "end_time": (now + timedelta(days=row["days"] - 1)).replace(hour=23, minute=59, second=59).strftime("%Y-%m-%d %H:%M:%S"),
                  "contents": ["签到", "战令", row["lottery"], row["community"],
                               "集字" if "collect" in row else "首领" if "boss" in row else "积分商店"]}
            for key, row in HOLIDAYS.items()}


def build_holiday_config(current, key, name, start, end, sign_template, pass_template, gameplay_templates):
    if key not in HOLIDAYS:
        raise ValueError("未找到节日方案")
    spec = HOLIDAYS[key]
    config = deepcopy(current)
    base = deepcopy(sign_template)
    for field in ("daily_rewards", "milestone_rewards", "daily_tasks", "weekly_tasks", "extra_rules", "sign_command"):
        config[field] = base[field]
    duration = (datetime.fromisoformat(end).date() - datetime.fromisoformat(start).date()).days + 1
    config["daily_rewards"] = [row for row in config["daily_rewards"] if row["day"] <= duration]
    config["milestone_rewards"] = [row for row in config["milestone_rewards"] if row["days"] <= duration]
    campaign_key = f"holiday_{key}_{start[:10].replace('-', '')}"
    config.update(enabled=True, name=f"{name}签到", festival_name=name, description="参与节日庆典，领取签到与玩法奖励。",
                  template_type="festival_sign", template_key=campaign_key, start_time=start, end_time=end,
                  start_special=False, end_special=False)
    extensions = config.setdefault("extensions", {})
    extensions.update(sign_activity_enabled=True, sign_activity_removed=False, repeat_last_daily_reward=True,
                      activity_pass_removed=False)
    extensions["activity_pass"] = deepcopy(pass_template)
    extensions["activity_pass"].update(enabled=True, name=f"{name}战令")
    extensions["activity_pass"]["max_level"] = min(pass_template["max_level"], max(1, duration * 2))
    extensions["activity_pass"]["level_rewards"] = [row for row in extensions["activity_pass"]["level_rewards"] if row["level"] <= extensions["activity_pass"]["max_level"]]
    extensions["stages"] = [{"key": "open", "name": "庆典进行中", "stage_type": "open", "start_time": start,
                              "end_time": end, "features": default_stage_features("open"), "multiplier": 1.0}]
    rows = config.setdefault("gameplay_activities", [])
    existing = {row.get("key") for row in rows}
    new_types = festival_gameplay_templates()
    sources = [new_types["festival_lottery"]["config"], new_types["community_goal"]["config"]]
    extra = spec.get("collect", spec.get("boss", spec.get("points")))
    sources.append(gameplay_templates[extra]["config"])
    for index, source in enumerate(sources):
        row = deepcopy(source)
        row_key = f"{campaign_key}_{row['type']}"
        if row_key in existing:
            raise ValueError("该日期已配置此节日方案，请在活动列表中修改，避免重复创建")
        row.update(key=row_key, start_time=start, end_time=end, enabled=True)
        row["name"] = spec["lottery"] if index == 0 else spec["community"] if index == 1 else row["name"]
        existing.add(row_key)
        rows.append(row)
    return config
