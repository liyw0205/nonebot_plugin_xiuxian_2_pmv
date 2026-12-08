"""Activity presets built from supported participation and settlement rules."""

from copy import deepcopy
from datetime import datetime, timedelta


PERIOD_LABELS = {
    "permanent": "常驻活动", "limited": "限时活动", "weekly": "每周活动",
    "monthly": "每月活动", "seasonal": "季节活动",
}
AUDIENCE_LABELS = {"solo": "单人活动", "multiplayer": "多人活动", "server": "全服活动"}


def _preset(key, name, description, period, audience, config, highlights, *, days=7, season=None):
    return {
        "name": name, "description": description, "period": period, "audience": audience,
        "highlights": list(highlights), "duration_days": days, "season_start_month": season,
        "config": {**config, "name": name, "description": description},
    }


def _points(key, name, period, audience, currency, rules, goods, description, *, season=None, days=7):
    return _preset(key, name, description, period, audience, {
        "key": key, "template_key": key, "type": "event_points", "enabled": True,
        "start_time": "0", "end_time": "无限", "point_name": currency,
        "event_rules": [{"event": event, "points": points, "daily_limit": cap} for event, points, cap in rules],
        "shop": [{"item_key": item, "name": title, "cost": cost, "reward": reward,
                  "limit": limit, "stock_limit": stock} for item, title, cost, reward, limit, stock in goods],
    }, [f"{len(rules)}类积分来源", "全服共享限量库存" if any(row[5] for row in goods) else "个人独立积分与兑换",
        "常驻补给不限兑换次数" if period == "permanent" else "本期兑换次数独立累计"], season=season, days=days)


def _collect(key, name, period, audience, events, words, description, *, rate, daily, pity,
             rare="", synthesis=0, rolls=1, season=None, days=7):
    chars = dict.fromkeys(char for phrase, _, _ in words for char in phrase)
    config = {
        "key": key, "template_key": key, "type": "collect_words", "enabled": True,
        "start_time": "0", "end_time": "无限", "drop_events": list(events), "drop_rate": rate,
        "daily_drop_limit": daily, "rolls_per_record": rolls, "pity_threshold": pity,
        "letters": [{"char": char, "weight": 1 if char in rare else 4} for char in chars],
        "phrases": [{"phrase": phrase, "name": phrase, "reward": reward, "limit": limit}
                    for phrase, reward, limit in words],
    }
    if synthesis:
        config["synthesis"] = {"enabled": True, "cost": synthesis}
    return _preset(key, name, description, period, audience, config,
                   [f"{len(words)}档集字兑换", f"每日最多{daily}张字牌",
                    f"同字{synthesis}换1" if synthesis else "字牌仅由玩法掉落"], season=season, days=days)


def _boss(key, name, period, mode, hp, combat, events, items, ranks, milestones, description,
          *, season=None, days=7):
    return _preset(key, name, description, period, "server", {
        "key": key, "template_key": key, "type": "activity_boss", "enabled": True,
        "start_time": "0", "end_time": "无限", "boss_name": name, "mode": mode, "max_hp": hp,
        "atk_ratio": combat[0], "hit_hp_cap_ratio": combat[1], "daily_fight_limit": combat[2],
        "drop_events": list(events),
        "items": [{"id": item, "name": title, "damage_min": low, "damage_max": high, "cost": cost}
                  for item, title, low, high, cost in items],
        "rank_rewards": [{"rank_min": low, "rank_max": high, "name": f"第{low}至{high}名", "reward": reward}
                         for low, high, reward in ranks],
        "server_milestones": [{"key": f"hp{percent}", "hp_percent": percent,
                               "name": "击败首领" if percent == 0 else f"剩余血量{percent}%", "reward": reward}
                              for percent, reward in milestones],
    }, ["全服共享首领血量", {"cooperative": "攻击力协作讨伐", "item_raid": "消耗活动道具讨伐",
                           "both": "攻击力与道具双通道"}[mode],
        f"{len(ranks)}档伤害排名奖励 · {len(milestones)}档进度奖励"], season=season, days=days)


def _sign(key, name, period, amounts, milestones, daily, weekly, tasks, description, *, season=None):
    def task_rows(rows):
        result = []
        for source, target, reward in rows:
            row = deepcopy(tasks[source])
            row.update(target=target, reward=reward, description=f"完成{row['name']}，累计目标{target}次")
            result.append(row)
        return result

    return _preset(key, name, description, period, "solo", {
        "template_type": "festival_sign", "template_key": key, "enabled": True,
        "festival_name": name, "start_time": "0", "end_time": "无限", "sign_command": "活动签到",
        "daily_rewards": [{"day": day, "name": f"第{day}日补给", "reward": f"灵石x{amount}"}
                          for day, amount in enumerate(amounts, 1)],
        "milestone_rewards": [{"days": day, "name": f"累计{day}日", "reward": reward}
                              for day, reward in milestones],
        "daily_tasks": task_rows(daily), "weekly_tasks": task_rows(weekly), "extra_rules": [],
        "extensions": {"repeat_last_daily_reward": period in {"permanent", "seasonal", "monthly"}},
    }, [f"{len(amounts)}档签到补给", f"{len(daily)}项每日目标 · {len(weekly)}项周常目标",
        "个人累计签到与任务进度"], season=season, days=len(amounts))


def _pass(key, name, period, audience, levels, exp, rules, rewards, catchup, defaults, description):
    config = deepcopy(defaults)
    config.update(enabled=True, max_level=levels, level_exp=exp, exp_name="历程经验",
                  catchup_enabled=catchup[0], catchup_start_day=catchup[1],
                  catchup_level_gap=catchup[2], catchup_multiplier=catchup[3])
    config["event_rules"] = [{"event": event, "exp": amount, "daily_limit": cap} for event, amount, cap in rules]
    config["level_rewards"] = [{"level": level, "name": f"第{level}阶补给", "reward": reward}
                               for level, reward in rewards]
    result = _preset(key, name, description, period, audience, config,
                     [f"{levels}级成长路线 · 每级{exp}经验", f"{len(rules)}类经验来源",
                      "开启落后经验追赶" if catchup[0] else "无经验追赶加成"])
    result.update(category="pass", type_tag="activity_pass")
    return result


def build_diverse_templates(tasks, pass_defaults):
    signs = {
        "permanent_daily_sign": _sign(
            "permanent_daily_sign", "常驻日课", "permanent", [25000],
            [(7, "灵石x100000"), (30, "灵石x300000")],
            [("daily_sign", 1, "灵石x10000"), ("daily_out_closing", 1, "灵石x20000")],
            [("weekly_work", 8, "灵石x80000")], tasks,
            "每日固定小额补给，完成签到、出关与每周悬赏；不限结束时间。"),
        "weekly_journey_sign": _sign(
            "weekly_journey_sign", "七日山河巡游", "weekly", [20000, 30000, 40000, 40000, 50000, 60000, 80000],
            [(3, "灵石x60000"), (7, "灵石x150000,渡厄丹x1")],
            [("daily_map_mission_complete", 2, "灵石x30000"), ("daily_pet_travel_claim", 1, "灵石x20000")],
            [("weekly_map_mission_complete", 8, "灵石x120000")], tasks,
            "本周地图委托与灵宠游历为主，三日和七日领取累计奖励。"),
        "monthly_growth_sign": _sign(
            "monthly_growth_sign", "月度修行历程", "monthly", [20000 + (day // 5) * 5000 for day in range(28)],
            [(5, "灵石x50000"), (10, "灵石x80000"), (20, "灵石x150000"), (28, "灵石x300000,渡厄丹x1")],
            [("daily_out_closing", 1, "灵石x20000"), ("daily_dongfu_harvest", 1, "灵石x25000")],
            [("weekly_sign", 5, "灵石x80000"), ("weekly_elixir_or_dongfu", 6, "灵石x100000")], tasks,
            "按月积累修行与洞府经营进度，每五日提升签到补给，设四档累计奖励。"),
        "weekend_sign": _sign(
            "weekend_sign", "周末行旅", "weekly", [30000, 50000, 90000], [(3, "灵石x120000")],
            [("daily_map_mission_complete", 3, "灵石x40000"), ("daily_work", 2, "灵石x30000")], [], tasks,
            "周五至周日短途挑战，仅地图委托和悬赏目标，不附带跨周任务。"),
        "summer_sign": _sign(
            "summer_sign", "夏日云游日课", "seasonal", [30000, 30000, 40000, 40000, 50000, 50000, 70000],
            [(4, "灵石x80000"), (14, "灵石x200000")],
            [("daily_pet_travel_claim", 2, "灵石x25000"), ("daily_map_mission_complete", 2, "灵石x35000")],
            [("weekly_map_mission_complete", 12, "灵石x180000")], tasks,
            "夏季以云游和地图委托为主，七档补给后沿用最后一档，十四日领取云游奖励。", season=6),
        "winter_sign": _sign(
            "winter_sign", "冬日静修日课", "seasonal", [25000, 35000, 35000, 45000, 45000, 55000, 65000],
            [(5, "灵石x100000"), (21, "灵石x250000,渡厄丹x1")],
            [("daily_out_closing", 1, "灵石x30000"), ("daily_dongfu_harvest", 2, "灵石x25000")],
            [("weekly_elixir_or_dongfu", 8, "灵石x150000")], tasks,
            "冬季以出关、洞府和炼丹为主，五日与二十一日设累计奖励。", season=12),
    }
    signs["weekend_sign"]["window"] = "weekend"
    points = [
        _points("permanent_bounty_points", "常驻悬赏行会", "permanent", "solo", "行会积分",
                [("work", 8, 40), ("map_mission_complete", 5, 20)],
                [("small", "行旅补给", 40, "灵石x30000", 0, 0), ("large", "行会丹礼", 400, "渡厄丹x1", 0, 0)],
                "悬赏和委托攒积分，低额补给不限兑换次数，不设全服库存。"),
        _points("permanent_craft_points", "常驻丹坊订单", "permanent", "solo", "丹坊积分",
                [("mix_elixir_complete", 6, 30), ("dongfu_harvest", 4, 16)],
                [("daily", "丹坊补贴", 30, "灵石x20000", 0, 0), ("reserve", "丹坊积蓄", 240, "灵石x180000", 0, 0)],
                "炼丹与洞府收获兑换固定灵石补贴，日获取上限较低。"),
        _points("flash_supply_points", "三日寻宝补给", "limited", "solo", "寻宝积分",
                [("map_mission_complete", 20, 60), ("work", 10, 30)],
                [("small", "探路补给", 30, "灵石x60000", 2, 0), ("rare", "寻宝丹匣", 120, "渡厄丹x1", 1, 0)],
                "三日内完成委托和悬赏，优先兑换少量补给或积攒稀有丹匣。", days=3),
        _points("weekly_dungeon_points", "每周同游副本", "weekly", "multiplayer", "同游积分",
                [("dungeon_clear", 30, 60)],
                [("clear", "通关补给", 60, "灵石x100000", 3, 0), ("team", "同游礼盒", 180, "灵石x200000,渡厄丹x1", 1, 0)],
                "仅副本通关计入积分，每人每天最多计两次，个人领取本周奖励。"),
        _points("weekly_sect_points", "每周同门勤务", "weekly", "multiplayer", "勤务积分",
                [("sect_task_complete", 12, 48)],
                [("task", "勤务补给", 48, "灵石x60000", 4, 0), ("honor", "同门谢礼", 192, "灵石x200000", 1, 0)],
                "仅宗门任务计入勤务，按个人完成记录兑换，不共用宗门积分。"),
        _points("monthly_explorer_points", "月度山河通行", "monthly", "solo", "山河积分",
                [("map_mission_complete", 10, 30), ("pet_travel_claim", 8, 16)],
                [("travel", "行旅补给", 80, "灵石x80000", 6, 0), ("finish", "山河长礼", 400, "灵石x300000,渡厄丹x1", 2, 0)],
                "地图委托与灵宠游历按月积累，短期补给和长期目标分别限购。"),
        _points("monthly_server_market", "月度全服珍宝市", "monthly", "server", "珍宝积分",
                [("boss", 10, 50), ("dungeon_clear", 20, 40), ("sect_task_complete", 8, 24)],
                [("common", "普通补给", 60, "灵石x90000", 5, 0), ("rare", "全服珍宝", 300, "渡厄丹x2", 1, 40)],
                "积分余额各自独立，普通补给不限总库存，珍宝全服仅四十份。"),
        _points("spring_garden_points", "春季洞府耕耘", "seasonal", "solo", "耕耘积分",
                [("dongfu_harvest", 15, 45), ("pet_travel_claim", 6, 12)],
                [("seed", "春耕补贴", 60, "灵石x70000", 12, 0), ("growth", "丰茂礼盒", 360, "灵石x300000,渡厄丹x1", 3, 0)],
                "洞府收获为主要来源，灵宠游历少量补充，适合整季低压力经营。", season=3),
        _points("summer_dungeon_points", "夏季秘境巡猎", "seasonal", "multiplayer", "巡猎积分",
                [("dungeon_clear", 24, 48)],
                [("hunt", "巡猎补给", 96, "灵石x150000", 10, 0), ("master", "秘境丹礼", 480, "渡厄丹x2", 2, 0)],
                "专注副本通关，双次日上限，长期积累兑换巡猎补给与丹礼。", season=6),
        _points("autumn_furnace_points", "秋季丹炉会", "seasonal", "solo", "丹成积分",
                [("mix_elixir_complete", 9, 45)],
                [("furnace", "丹成补贴", 90, "灵石x100000", 12, 0), ("master", "丹炉大礼", 540, "灵石x400000,渡厄丹x2", 2, 0)],
                "只记录炼丹完成，日上限五次，选择高频补贴或长线丹炉奖励。", season=9),
    ]
    collects = [
        _collect("permanent_journey_collect", "常驻山河图录", "permanent", "solo",
                 ["map_mission_complete", "pet_travel_claim"],
                 [("山河", "灵石x30000", 0), ("踏遍山河", "灵石x150000", 0), ("寻仙问道", "渡厄丹x1", 0)],
                 "委托与游历掉落图录字牌，短词补给与长词丹礼可反复兑换，允许三换一。",
                 rate=.4, daily=6, pity=5, rare="仙道", synthesis=3),
        _collect("flash_lantern_collect", "三日灯会", "limited", "solo", ["sign_in", "work"],
                 [("灯火", "灵石x50000", 2), ("灯火长明", "灵石x150000", 1)],
                 "签到和悬赏高概率掉字，短词低门槛，长词仅兑一次，不提供换字。",
                 rate=.85, daily=5, pity=0, days=3),
        _collect("weekly_team_collect", "每周同游印记", "weekly", "multiplayer", ["dungeon_clear"],
                 [("同游", "灵石x60000", 2), ("同心同行", "灵石x180000,渡厄丹x1", 1)],
                 "副本通关每次两次掉落判定，稀有心字可四换一，个人兑换本周奖励。",
                 rate=.65, daily=8, pity=3, rare="心", synthesis=4, rolls=2),
        _collect("monthly_formula_collect", "月度丹方图录", "monthly", "solo", ["mix_elixir_complete"],
                 [("丹成", "灵石x80000", 4), ("丹成九转", "渡厄丹x2", 1)],
                 "炼丹掉落四类字牌，九字权重较低，可积攒五张重复字补齐丹方。",
                 rate=.45, daily=6, pity=6, rare="九", synthesis=5),
        _collect("spring_seed_collect", "春季萌芽图鉴", "seasonal", "solo", ["dongfu_harvest"],
                 [("春生", "灵石x70000", 8), ("春生万物", "灵石x250000,渡厄丹x1", 2)],
                 "洞府收获掉字，万物字牌较稀少，六次未掉落触发保底，允许三换一。",
                 rate=.35, daily=4, pity=6, rare="万物", synthesis=3, season=3),
        _collect("autumn_harvest_collect", "秋季丰收图录", "seasonal", "solo",
                 ["dongfu_harvest", "mix_elixir_complete"],
                 [("秋实", "灵石x80000", 8), ("春华秋实", "灵石x300000,渡厄丹x1", 3)],
                 "收获与炼丹双来源，常见秋实兑换补给，较稀有春华兑换高档奖励。",
                 rate=.5, daily=7, pity=4, rare="春华", synthesis=4, season=9),
        _collect("winter_star_collect", "冬季星灯图录", "seasonal", "solo", ["out_closing", "sign_in"],
                 [("星灯", "灵石x60000", 10), ("星灯映雪", "灵石x240000,渡厄丹x1", 2)],
                 "出关与签到掉落星灯字牌，低日上限、两次保底，适合轻量静修。",
                 rate=.3, daily=3, pity=2, synthesis=2, season=12),
        _collect("summer_collect", "夏季同游集字", "seasonal", "multiplayer", ["dungeon_clear"],
                 [("清风", "灵石x50000", 8), ("清风入怀", "灵石x200000,渡厄丹x1", 2)],
                 "副本双次掉字，入怀字牌稀少；短词补给和长词礼盒分档，支持四换一。",
                 rate=.55, daily=8, pity=4, rare="入怀", synthesis=4, rolls=2, season=6),
        _collect("winter_collect", "冬季踏雪集字", "seasonal", "solo", ["pet_travel_claim", "map_mission_complete"],
                 [("踏雪", "灵石x70000", 6), ("踏雪寻仙", "灵石x220000,渡厄丹x1", 2)],
                 "游历和委托掉字，仙字较稀少，三次保底，支持三换一补齐长词。",
                 rate=.4, daily=5, pity=3, rare="仙", synthesis=3, season=12),
    ]
    passes = [
        _pass("weekly_team_pass", "每周同游战令", "weekly", "multiplayer", 7, 60,
              [("dungeon_clear", 30, 60), ("sect_task_complete", 10, 30)],
              [(1, "灵石x30000"), (3, "灵石x80000"), (5, "灵石x120000"), (7, "渡厄丹x1")],
              (False, 1, 1, 1), pass_defaults, "七级短战令，副本与宗门任务积累经验，无落后追赶加成。"),
        _pass("monthly_growth_pass", "月度静修战令", "monthly", "solo", 30, 80,
              [("sign_in", 20, 20), ("out_closing", 25, 25), ("dongfu_harvest", 15, 30)],
              [(level, f"灵石x{30000 + level * 5000}" + (",渡厄丹x1" if level % 10 == 0 else "")) for level in range(1, 31)],
              (True, 15, 5, 1.5), pass_defaults, "三十级逐级奖励，签到、出关与洞府积累经验，月中起为落后者提供追赶。"),
        _pass("seasonal_pilgrim_pass", "四季行旅战令", "seasonal", "solo", 24, 180,
              [("map_mission_complete", 20, 40), ("pet_travel_claim", 12, 24), ("work", 10, 30)],
              [(level, f"灵石x{50000 + level * 10000}" + (",渡厄丹x1" if level % 6 == 0 else "")) for level in range(1, 25)],
              (True, 30, 4, 2), pass_defaults, "整季地图、游历与悬赏长线积累，六级一档丹礼，三十日后开启双倍追赶。"),
    ]
    bosses = [
        _boss("weekly_world_siege", "每周镇关魔将", "weekly", "cooperative", 5_000_000_000, (.12, .03, 2), [], [],
              [(1, 3, "灵石x500000,渡厄丹x1"), (4, 20, "灵石x200000")],
              [(75, "灵石x50000"), (25, "灵石x150000"), (0, "灵石x300000")],
              "每日两次攻击力讨伐，单次最多削减百分之三血量，全服共同解锁进度礼。"),
        _boss("flash_supply_raid", "三日流寇围城", "limited", "item_raid", 8_000_000, (.1, .01, 3),
              ["sign_in", "work", "dongfu_harvest"],
              [("arrow", "破阵箭", 20000, 40000, 1), ("charge", "连弩齐射", 60000, 100000, 2)],
              [(1, 5, "灵石x400000"), (6, 30, "灵石x150000")],
              [(50, "灵石x80000"), (0, "灵石x200000,渡厄丹x1")],
              "三日道具攻城，签到、悬赏、收获提供弹药；单发与双份消耗齐射二选一。", days=3),
        _boss("monthly_demon_front", "月度深渊防线", "monthly", "both", 30_000_000_000, (.08, .015, 3),
              ["dungeon_clear", "sect_task_complete"],
              [("seal", "镇渊符", 100000, 200000, 1), ("chain", "封渊锁", 400000, 600000, 3)],
              [(1, 1, "灵石x1500000,渡厄丹x2"), (2, 10, "灵石x600000"), (11, 50, "灵石x250000")],
              [(80, "灵石x100000"), (50, "灵石x150000"), (20, "灵石x200000"), (0, "渡厄丹x1")],
              "攻击力与封渊道具双通道，副本和宗门任务补充道具，四阶段共享进度。"),
        _boss("summer_flame_boss", "夏季赤焰妖王", "seasonal", "cooperative", 80_000_000_000, (.15, .01, 4), [], [],
              [(1, 5, "灵石x1000000,渡厄丹x2"), (6, 40, "灵石x350000")],
              [(90, "灵石x50000"), (60, "灵石x150000"), (30, "灵石x250000"), (0, "灵石x500000")],
              "整季攻击力协作，每日四次但单次最多百分之一血量，奖励偏多阶段参与。", season=6),
        _boss("winter_snow_raid", "冬季雪魇封印", "seasonal", "item_raid", 20_000_000, (.1, .01, 2),
              ["out_closing", "mix_elixir_complete", "pet_travel_claim"],
              [("ember", "暖阳符", 30000, 50000, 1), ("sun", "烈阳阵", 120000, 180000, 3)],
              [(1, 10, "灵石x600000,渡厄丹x1"), (11, 50, "灵石x180000")],
              [(70, "灵石x70000"), (35, "灵石x150000"), (0, "灵石x300000,渡厄丹x1")],
              "静修、炼丹与游历掉落封印道具，单符或三符布阵，全服共享封印进度。", season=12),
    ]
    gameplays = {row["config"]["template_key"]: row for row in points + collects + bosses}
    for key, row in zip(("weekly_team_pass", "monthly_growth_pass", "seasonal_pilgrim_pass"), passes):
        gameplays[key] = row
    bundles = {}
    for key, name, period, audience, sources, description, season in (
        ("weekly_team_combo", "每周同游组合", "weekly", "multiplayer",
         ["weekly_dungeon_points", "weekly_team_collect"], "副本同时积累个人同游积分和字牌，商店补给与集字礼盒并行。", None),
        ("monthly_frontier_combo", "月度全服防线", "monthly", "server",
         ["monthly_demon_front", "monthly_server_market", "monthly_explorer_points"],
         "共享深渊首领、全服限量珍宝与个人山河积分三条路线，各自独立结算。", None),
        ("spring_garden_combo", "春季耕耘组合", "seasonal", "solo",
         ["spring_garden_points", "spring_seed_collect"], "洞府收获同时积累耕耘积分与萌芽字牌，固定补给搭配概率集字。", 3),
        ("autumn_craft_combo", "秋季丹成丰收", "seasonal", "solo",
         ["autumn_furnace_points", "autumn_harvest_collect"], "炼丹积分提供稳定补贴，收获和炼丹集字提供长线奖励。", 9),
    ):
        bundles[key] = {"name": name, "description": description, "period": period, "audience": audience,
                        "season_start_month": season, "highlights": [f"{len(sources)}条独立玩法", "相同参与记录分别计入各玩法"],
                        "category": "bundle", "type_tag": "bundle", "template_keys": sources}
    return signs, gameplays, bundles


def template_metadata(value, *, at_time=None):
    period = value.get("period", "limited")
    audience = value.get("audience", "server" if (value.get("config") or {}).get("type") == "activity_boss" else "solo")
    now = at_time or datetime.now()
    today = now.replace(hour=0, minute=0, second=0, microsecond=0)
    start, end = None, None
    if period == "weekly":
        start = today - timedelta(days=today.weekday())
        end = start + timedelta(days=7) - timedelta(seconds=1)
        if value.get("window") == "weekend":
            start += timedelta(days=4)
    elif period == "monthly":
        start = today.replace(day=1)
        next_month = (start.replace(day=28) + timedelta(days=4)).replace(day=1)
        end = next_month - timedelta(seconds=1)
    elif period == "seasonal":
        month = value.get("season_start_month") or ((today.month % 12) // 3 * 3 or 12)
        year = today.year - (1 if month == 12 and today.month < 3 else 0)
        start = today.replace(year=year, month=month, day=1)
        next_month = month + 3
        end = start.replace(year=year + (next_month > 12), month=(next_month - 1) % 12 + 1) - timedelta(seconds=1)
        if end < now:
            start = start.replace(year=year + 1)
            end = start.replace(year=start.year + (next_month > 12), month=(next_month - 1) % 12 + 1) - timedelta(seconds=1)
    elif period == "limited":
        start = today
        end = start + timedelta(days=value.get("duration_days", 7)) - timedelta(seconds=1)
    schedule = {
        "start_time": start.strftime("%Y-%m-%d %H:%M:%S") if start else "0",
        "end_time": end.strftime("%Y-%m-%d %H:%M:%S") if end else "无限",
    }
    return {"period": period, "period_label": PERIOD_LABELS[period], "audience": audience,
            "audience_label": AUDIENCE_LABELS[audience], "highlights": list(value.get("highlights") or []),
            "schedule": schedule}


def materialize_template(value, *, at_time=None):
    metadata = template_metadata(value, at_time=at_time)
    config = deepcopy(value["config"])
    if config.get("type") in {"event_points", "collect_words", "activity_boss", "festival_lottery", "community_goal"}:
        config.update(metadata["schedule"])
        if metadata["period"] != "permanent":
            stamp = metadata["schedule"]["start_time"][:10].replace("-", "")
            config["key"] = f"{config['key']}_{stamp}"
    if config.get("type") == "activity_boss":
        config["max_hp"] = str(config.get("max_hp", 0))
    return {**metadata, "config": config}
