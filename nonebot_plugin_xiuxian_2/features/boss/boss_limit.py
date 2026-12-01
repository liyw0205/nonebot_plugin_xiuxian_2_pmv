try:
    import ujson as json
except ImportError:
    import json
from pathlib import Path
from datetime import datetime
import os
from ...infrastructure.database.game_storage import PlayerDataManager
_player_data_manager_instance = None
player_data_manager = None


def _player_data_manager():
    global _player_data_manager_instance, player_data_manager
    if _player_data_manager_instance is None:
        _player_data_manager_instance = PlayerDataManager()
        player_data_manager = _player_data_manager_instance
    return _player_data_manager_instance

# 世界 BOSS 每日额度（讨伐校验 / 结算 / 积分信息共用，禁止在调用点写死）
DAILY_BATTLE_COUNT = 30
DAILY_INTEGRAL_LIMIT = 12_000
DAILY_STONE_LIMIT = 300_000_000


def daily_quota_line(battle_count, *, limit: int = DAILY_BATTLE_COUNT) -> str:
    """讨伐回执的剩余次数行；纯函数，供战斗回执与测试共用。"""
    try:
        used = max(0, min(int(battle_count), int(limit)))
    except (TypeError, ValueError):
        used = 0
    remaining = max(0, int(limit) - used)
    tail = "已用尽" if remaining == 0 else f"剩余 {remaining} 次"
    return f"今日讨伐：{used}/{int(limit)}（{tail}）"


class BossLimit:
    def __init__(self):
        self.default_data = {
            "integral": 0,   # 世界BOSS积分
            "boss_integral": 0,   # 每日BOSS积分记录
            "boss_stone": 0,      # 每日BOSS灵石记录
            "weekly_purchases": {}, # 每周商品购买记录
            "boss_battle_count": 0 # 每日讨伐次数记录
        }

    def _load_data(self, user_id, *, raise_errors=False):
        """加载数据"""
        data = (_player_data_manager().get_fields(user_id, "boss", raise_errors=True)
                if raise_errors else _player_data_manager().get_fields(user_id, "boss"))
        if data is None:
            self._save_data(user_id, self.default_data)
            return self.default_data
        return data

    def _save_data(self, user_id, data):
        """保存数据"""
        _player_data_manager().update_or_write_data(user_id, "boss", "boss_integral", data["boss_integral"])
        _player_data_manager().update_or_write_data(user_id, "boss", "boss_stone", data["boss_stone"])
        _player_data_manager().update_or_write_data(user_id, "boss", "boss_battle_count", data["boss_battle_count"])
        _player_data_manager().update_or_write_data(user_id, "boss", "weekly_purchases", data["weekly_purchases"])

    def get_integral(self, user_id):
        """获取用户今日已获得BOSS积分"""
        data = self._load_data(user_id)
        return data.get("boss_integral", 0)

    def get_stone(self, user_id):
        """获取用户今日已获得BOSS灵石"""
        data = self._load_data(user_id)
        return data.get("boss_stone", 0)

    def get_battle_count(self, user_id, *, raise_errors=False):
        """获取用户今日讨伐次数"""
        data = self._load_data(user_id, raise_errors=True) if raise_errors else self._load_data(user_id)
        return data.get("boss_battle_count", 0)

    def update_integral(self, user_id, amount):
        """更新用户今日BOSS积分"""
        data = self._load_data(user_id)
        data["boss_integral"] = data.get("boss_integral", 0) + amount
        self._save_data(user_id, data)

    def update_stone(self, user_id, amount):
        """更新用户今日BOSS灵石"""
        data = self._load_data(user_id)
        data["boss_stone"] = data.get("boss_stone", 0) + amount
        self._save_data(user_id, data)

    def update_battle_count(self, user_id):
        """更新用户今日讨伐次数"""
        data = self._load_data(user_id)
        current_count = data.get("boss_battle_count", 0)
        data["boss_battle_count"] = current_count + 1
        self._save_data(user_id, data)

    def get_weekly_purchases(self, user_id, item_id):
        """获取用户本周已购买某商品的数量"""
        data = self._load_data(user_id)
        user_id = str(user_id)
        item_id = str(item_id)
        
        user_data = data["weekly_purchases"]
        if "_last_reset" in user_data:
            last_reset = datetime.strptime(user_data.get("_last_reset"), "%Y-%m-%d")
            current_week = datetime.now().isocalendar()[1]
            last_week = last_reset.isocalendar()[1]
            current_year = datetime.now().year
            last_year = last_reset.year
                
            if current_week != last_week or current_year != last_year:
                data["weekly_purchases"] = {"_last_reset": datetime.now().strftime("%Y-%m-%d")}
                self._save_data(user_id, data)
                return 0
            else:
                return user_data.get(item_id, 0)
        else:
            data["weekly_purchases"] = {"_last_reset": datetime.now().strftime("%Y-%m-%d")}
            self._save_data(user_id, data)
            return 0

    def update_weekly_purchase(self, user_id, item_id, quantity):
        """更新用户本周购买某商品的数量"""
        data = self._load_data(user_id)
        user_id = str(user_id)
        item_id = str(item_id)
        
        if "_last_reset" not in data["weekly_purchases"]:
            data["weekly_purchases"] = {"_last_reset": datetime.now().strftime("%Y-%m-%d")}
        else:
            user_data = data["weekly_purchases"]
            current = user_data.get(item_id, 0)
            user_data[item_id] = current + quantity
            data["weekly_purchases"] = user_data
        self._save_data(user_id, data)

boss_limit = BossLimit()
