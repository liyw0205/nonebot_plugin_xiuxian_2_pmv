import random
import asyncio
import time
from ....infrastructure.database.game_storage import XiuxianDateManage, UserBuffDate
from ....infrastructure.config.game_catalog import jsondata
from ...combat_settlement.engine import Boss_fight
from ....core.number_format import number_to
from ....adapters.nonebot.player_checks import check_user
from ....adapters.nonebot.player_checks import check_user_type
from ....adapters.nonebot.message_helpers import send_msg_handler
from loguru import logger
from ...info.statistics_service import update_statistics_value
from ....infrastructure.config.main import convert_rank, base_rank
from ....infrastructure.config.item_catalog import Items
from ....infrastructure.database.number_binding import percent_exp_reward
from ..tower_data import tower_data
from ..tower_limit import tower_limit
from ..transaction_service import TowerSettlementResult
from ..application import TowerApplication
from ..repository import TowerPurchaseSqlRepository
from ....infrastructure.ids import UUIDGenerator
from ....paths import get_paths
from ....infrastructure.config.main import XiuConfig

_sql_message_instance = None
_items_instance = None


def _items():
    """Load the shared item catalog only when a tower reward is generated."""
    global _items_instance
    if _items_instance is None:
        _items_instance = Items()
    return _items_instance
tower_application = TowerApplication(
    get_paths().game_db,
    get_paths().player_db,
    repository=TowerPurchaseSqlRepository(get_paths().game_db, get_paths().player_db),
)
tower_ids = UUIDGenerator()


def _sql_message():
    global _sql_message_instance
    if _sql_message_instance is None:
        _sql_message_instance = XiuxianDateManage()
    return _sql_message_instance


def _tower_settlement_result(data):
    if data is None:
        return None
    if isinstance(data, dict):
        return TowerSettlementResult(**data)
    return data

# BOSS配置数据
TOWER_BOSS_CONFIG = {
    "Boss名字": [
        "九寒", "精卫", "少姜", "陵光", "莫女", "术方", "卫起", 
        "血枫", "以向", "砂鲛鲛鲛鲛", "鲲鹏", "天龙", "莉莉丝", 
        "霍德尔", "历飞雨", "神风王", "衣以候", "金凰儿", 
        "元磁道人", "外道贩卖鬼", "散发着威压的尸体"
    ],
    "Boss倍率": {
        "气血": 50,  # 气血是修为的50倍
        "真元": 10,    # 真元是修为的10倍
        "攻击": 10   # 攻击是修为的10倍
    }
}

jinjie_list = [
    "感气境",
    "练气境",
    "筑基境",
    "结丹境",
    "金丹境",
    "元神境",
    "化神境",
    "炼神境",
    "返虚境",
    "大乘境",
    "虚道境",
    "斩我境",
    "遁一境",
    "至尊境",
    "微光境",
    "星芒境",
    "月华境",
    "耀日境",
    "祭道境"
]

class TowerBattle:
    def __init__(self):
        self.config = tower_data.config
    
    def generate_tower_boss(self, floor):
        """根据层数生成通天塔BOSS"""
        if floor <= 0:
            floor = 1
        
        base_floor = (floor - 1) % 10 + 1
        jj_index = (floor - 1) // 10
        jj_list = jinjie_list
        exp_rate = random.randint(8, 12)

        if jj_index >= len(jj_list) - 1:
            exceed_floor = floor - (len(jj_list) - 1) * 10
            jj = "祭道境"
            base_exp = int(jsondata.level_data()["祭道境中期"]["power"])
            hundred_layers = exceed_floor // 100
            base_scale = 1.0 + (hundred_layers * 0.5)
            floor_scale = 1.0 + (base_scale * 0.1 * exceed_floor)
            base_exp = int(base_exp * floor_scale)
            hundred_layers = exceed_floor // 10
            base_scale = 1.0 + (hundred_layers * 0.1)
            exp = int(base_exp * floor_scale * base_scale)
        else:
            jj = jj_list[min(jj_index, len(jj_list) - 1)]
            if base_floor <= 3:
                stage = "初期"
            elif base_floor <= 6:
                stage = "中期"
            else:
                stage = "圆满"
            level = f"{jj}{stage}"
            exp = int(jsondata.level_data()[level]["power"])
            scale = 1.0

        boss_info = {
            "name": f"{random.choice(TOWER_BOSS_CONFIG['Boss名字'])}",
            "jj": jj,
            "气血": int(exp * TOWER_BOSS_CONFIG["Boss倍率"]["气血"]),
            "总血量": int(exp * TOWER_BOSS_CONFIG["Boss倍率"]["气血"]),
            "真元": int(exp * TOWER_BOSS_CONFIG["Boss倍率"]["真元"]),
            "攻击": int(exp * TOWER_BOSS_CONFIG["Boss倍率"]["攻击"]),
            "floor": floor,
            "stone": 1000000
        }
        
        return boss_info
    
    async def _single_challenge(self, bot, event, user_info, boss_info):
        """单层挑战"""
        user_id = user_info["user_id"]
        event_id = getattr(event, "message_id", None)
        operation_id = f"tower-challenge:{event_id}:{user_id}" if event_id else f"tower-challenge:{tower_ids.new_id()}:{user_id}"
        stamina_cost = int(self.config["体力消耗"]["单层爬塔"])
        # 先回放：成功后楼层/体力变化，且不可重开战。
        prior_data = tower_application.settlement_result(operation_id=operation_id)
        prior = _tower_settlement_result(prior_data)
        if prior is not None and prior.succeeded:
            if prior.challenge_succeeded:
                msg = (
                    f"恭喜道友击败{boss_info['name']}，成功通关通天塔第{prior.floor or boss_info['floor']}层！\n"
                    f"共获得积分：{prior.score}点，灵石：{number_to(prior.stone)}枚\n"
                    "该挑战请求已经处理，无需重复提交。"
                )
                return True, msg
            msg = (
                f"道友不敌{boss_info['name']}，止步通天塔第{(prior.floor or boss_info['floor']) - 1}层！\n"
                "该挑战请求已经处理，无需重复提交。"
            )
            return False, msg
        # expected_* 必须用原始 DB 状态，避免 buff 放大后的 real_info 导致 concurrency 误冲突。
        raw_user = _sql_message().get_user_info_with_id(user_id) or user_info
        expected_player = {key: int(raw_user[key]) for key in ("hp", "mp", "user_stamina")}
        if expected_player["user_stamina"] < stamina_cost:
            return False, "你没有足够的体力，请等待体力恢复后再试！"
        user_buff_data = UserBuffDate(user_info['user_id'])
        sub_buff_data = user_buff_data.get_user_sub_buff_data()
        sub_buff_integral_buff = sub_buff_data.get('integral', 0) if sub_buff_data is not None else 0
        sub_buff_stone_buff = sub_buff_data.get('stone', 0) if sub_buff_data is not None else 0
        tower_info = tower_limit.get_user_tower_info(user_id)
        result, victor, bossinfo_new, status_list = await Boss_fight(user_id, boss_info, type_in=0, bot_id=bot.self_id, return_status=True)
        final_hp, final_mp = self._player_status(status_list, user_id)
        if victor == "群友赢了":
            reward_rng = random.Random(operation_id)
            # 挑战成功
            total_score = 0
            total_stone = 0
            total_exp = 0
            reward_items = []
            reward_msg = ""
            
            # 基础奖励
            base_score = self.config["积分奖励"]["每层基础"]
            base_stone = self.config["灵石奖励"]["每层基础"]
            if boss_info["floor"] <= tower_info["max_floor"]:
                base_score = int(base_score * 0.7)
                base_stone = int(base_stone * 0.7)
            total_score += base_score
            total_stone += base_stone
            
            # 每10层首通奖励
            if boss_info["floor"] % 10 == 0 and boss_info["floor"] > tower_info["max_floor"]:
                extra_score = self.config["积分奖励"]["每10层额外"]
                extra_stone = self.config["灵石奖励"]["每10层额外"]
                total_score += extra_score
                total_stone += extra_stone
                
                item, item_msg = self._select_random_item(user_info["level"], reward_rng)
                exp_reward = percent_exp_reward(
                    user_info["exp"],
                    self.config["修为奖励"]["每10层"],
                    user_info["level"],
                    divide_by_three=True,
                    anchor="gap",
                )
                total_exp += exp_reward
                if item:
                    reward_items.append(item)
                
                reward_msg = f"\n通关第{boss_info['floor']}层特别奖励：{item_msg}，修为：{number_to(exp_reward)}点"

            # 每100层可重复奖励(双倍十层奖励)
            if boss_info["floor"] % 100 == 0:
                extra_score = self.config["积分奖励"]["每10层额外"] * 2
                extra_stone = self.config["灵石奖励"]["每10层额外"] * 2
                total_score += extra_score
                total_stone += extra_stone
                
                item, item_msg = self._select_random_item(user_info["level"], reward_rng)
                exp_reward = percent_exp_reward(
                    user_info["exp"],
                    self.config["修为奖励"]["每10层"] * 2,
                    user_info["level"],
                    divide_by_three=True,
                    anchor="gap",
                )
                total_exp += exp_reward
                if item:
                    reward_items.append(item)
                
                reward_msg += f"\n百层奖励：{item_msg}，修为：{number_to(exp_reward)}点"

            # 更新积分
            total_score = int(total_score * (1 + sub_buff_integral_buff))
            total_stone = int(total_stone * (1 + sub_buff_stone_buff))
            settlement_outcome = tower_application.settle(
                operation_id=operation_id,
                user_id=user_id,
                expected_tower=tower_info,
                floor=boss_info["floor"],
                score=total_score,
                stone=total_stone,
                exp=total_exp,
                items=reward_items,
                max_goods_num=XiuConfig().max_goods_num,
                expected_player=expected_player, final_hp=final_hp, final_mp=final_mp,
                stamina_cost=stamina_cost, challenge_succeeded=True,
            )
            settlement_data = settlement_outcome.data or {}
            settlement_status = str(settlement_data.get("status", "failed"))
            settlement_score = int(settlement_data.get("score", 0) or 0)
            settlement_stone = int(settlement_data.get("stone", 0) or 0)
            if settlement_status == "duplicate":
                msg = (
                    f"恭喜道友击败{boss_info['name']}，成功通关通天塔第{boss_info['floor']}层！\n"
                    f"共获得积分：{settlement_score}点，灵石：{number_to(settlement_stone)}枚\n"
                    "该挑战请求已经处理，无需重复提交。"
                )
                return True, msg
            if not settlement_outcome.ok:
                return False, f"通天塔奖励结算失败（{settlement_status}）。"
            await _safe_send_tower_report(bot, event, result)
            update_statistics_value(user_id, "通天塔通关层数")
            update_statistics_value(user_id, "通天塔最高层", value=max(tower_info["max_floor"], boss_info["floor"]))
            
            msg = (
                f"恭喜道友击败{boss_info['name']}，成功通关通天塔第{boss_info['floor']}层！\n"
                f"共获得积分：{total_score}点，灵石：{number_to(total_stone)}枚"
                f"{reward_msg}"
            )
            
            return True, msg
        else:
            settlement_outcome = tower_application.settle(
                operation_id=operation_id,
                user_id=user_id,
                expected_tower=tower_info,
                floor=boss_info["floor"],
                score=0,
                stone=0,
                exp=0,
                items=[],
                max_goods_num=XiuConfig().max_goods_num,
                expected_player=expected_player, final_hp=final_hp, final_mp=final_mp,
                stamina_cost=stamina_cost, challenge_succeeded=False,
            )
            settlement_data = settlement_outcome.data or {}
            settlement_status = str(settlement_data.get("status", "failed"))
            if settlement_status == "duplicate":
                return False, (
                    f"道友不敌{boss_info['name']}，止步通天塔第{boss_info['floor'] - 1}层！\n"
                    "该挑战请求已经处理，无需重复提交。"
                )
            if not settlement_outcome.ok:
                return False, f"通天塔挑战结算失败（{settlement_status}）。"
            await _safe_send_tower_report(bot, event, result)
            msg = f"道友不敌{boss_info['name']}，止步通天塔第{boss_info['floor'] - 1}层！"
            return False, msg

    @staticmethod
    def _player_status(status_list, user_id):
        for team in status_list:
            for attr in team.values():
                if str(attr.get("user_id")) != str(user_id):
                    continue
                hp_divisor = float(attr.get("hp_multiplier", 1)) or 1
                mp_divisor = float(attr.get("mp_multiplier", 1)) or 1
                return max(1, int(attr.get("hp", 1) / hp_divisor)), max(1, int(attr.get("mp", 1) / mp_divisor))
        raise ValueError("tower battle did not return player status")
    
    async def _continuous_challenge(self, bot, event, user_info, start_floor, target_floors=10):
        """连续挑战指定层数"""
        user_id = user_info["user_id"]
        user_buff_data = UserBuffDate(user_info['user_id'])
        sub_buff_data = user_buff_data.get_user_sub_buff_data()
        sub_buff_integral_buff = sub_buff_data.get('integral', 0) if sub_buff_data is not None else 0
        sub_buff_stone_buff = sub_buff_data.get('stone', 0) if sub_buff_data is not None else 0
        tower_info = tower_limit.get_user_tower_info(user_id)
        initial_max_floor = tower_info["max_floor"]  # 保存初始的最大层数
        event_id = getattr(event, "message_id", None)
        operation_id = f"tower-continuous:{event_id}:{user_id}:{target_floors}" if event_id else f"tower-continuous:{tower_ids.new_id()}:{user_id}:{target_floors}"
        prior_data = tower_application.settlement_result(operation_id=operation_id)
        prior = _tower_settlement_result(prior_data)
        if prior is not None and prior.succeeded:
            msg = (
                f"连续挑战完成，成功通关第{prior.floor or start_floor}层！共获得积分：{prior.score}点，"
                f"灵石：{number_to(prior.stone)}枚\n该挑战请求已经处理，无需重复提交。"
            )
            return True, msg
        reward_rng = random.Random(operation_id)

        # 最多连续挑战 100 层（target_floors 已含起点，避免多打第 101 层）
        target_floors = max(1, min(int(target_floors), 100))
        end_floor = min(start_floor + target_floors - 1, start_floor + 99)

        from ...combat_settlement.engine import get_players_attributes
        import copy
        from ....adapters.nonebot.player_checks import get_user_profile
        raw_user = get_user_profile(user_id) or user_info
        expected_player = {key: int(raw_user[key]) for key in ("hp", "mp", "user_stamina")}
        base_player_data = get_players_attributes(user_id)
        base_attr = base_player_data["属性"]
        exp_base = float(base_attr.get("exp", 1)) if float(base_attr.get("exp", 1)) > 0 else 1.0
        hp_scale = float(base_attr.get("max_hp", 1)) / (exp_base / 2.0)
        mp_scale = float(base_attr.get("max_mp", 1)) / exp_base

        success_floors = []
        failed_floor = None
        reward_msg = ""
        total_score = 0
        total_stone = 0
        total_exp = 0
        reward_items = []
        last_result = None  # 存储最后一次战斗结果
        final_hp, final_mp = int(raw_user["hp"]), int(raw_user["mp"])

        for floor in range(start_floor, end_floor + 1):
            boss_info = self.generate_tower_boss(floor)
            floor_player_data = copy.deepcopy(base_player_data)
            floor_attr = floor_player_data["属性"]
            floor_attr["current_hp"] = max(1, min(int(floor_attr.get("max_hp", final_hp)), int(final_hp * hp_scale)))
            floor_attr["current_mp"] = max(1, min(int(floor_attr.get("max_mp", final_mp)), int(final_mp * mp_scale)))
            result, victor, bossinfo_new, status_list = await Boss_fight(
                user_id,
                boss_info,
                type_in=0,
                bot_id=bot.self_id,
                return_status=True,
                player_data=floor_player_data,
            )
            last_result = result  # 始终保存最后一次战斗结果
            final_hp, final_mp = self._player_status(status_list, user_id)
            
            if victor == "群友赢了":
                success_floors.append(floor)
                # 给予基础奖励
                score = self.config["积分奖励"]["每层基础"]
                stone = self.config["灵石奖励"]["每层基础"]
                if floor <= tower_info["max_floor"]:
                    score = int(score * 0.7)
                    stone = int(stone * 0.7)
                total_score += score
                total_stone += stone
            
                # 每10层额外奖励 - 使用初始的最大层数来判断首通
                if floor % 10 == 0 and floor > initial_max_floor:
                    extra_score = self.config["积分奖励"]["每10层额外"]
                    extra_stone = self.config["灵石奖励"]["每10层额外"]
                    total_score += extra_score
                    total_stone += extra_stone
                    
                    item, item_msg = self._select_random_item(user_info["level"], reward_rng)
                    exp_reward = percent_exp_reward(
                    user_info["exp"],
                    self.config["修为奖励"]["每10层"],
                    user_info["level"],
                    divide_by_three=True,
                    anchor="gap",
                )
                    total_exp += exp_reward
                    if item:
                        reward_items.append(item)
                    reward_msg += f"\n通关第{floor}层特别奖励：{item_msg}，修为：{number_to(exp_reward)}点"

                # 每100层可重复奖励(双倍十层奖励)
                if floor % 100 == 0:
                    extra_score = self.config["积分奖励"]["每10层额外"] * 2
                    extra_stone = self.config["灵石奖励"]["每10层额外"] * 2
                    total_score += extra_score
                    total_stone += extra_stone
                    
                    item, item_msg = self._select_random_item(user_info["level"], reward_rng)
                    exp_reward = percent_exp_reward(
                    user_info["exp"],
                    self.config["修为奖励"]["每10层"] * 2,
                    user_info["level"],
                    divide_by_three=True,
                    anchor="gap",
                )
                    total_exp += exp_reward
                    if item:
                        reward_items.append(item)
                    reward_msg += f"\n百层特别奖励：{item_msg}，修为：{number_to(exp_reward)}点"
            else:
                failed_floor = floor
                break
        
        # 一次性原子结算全部连爬奖励与最终剩余血蓝（体力已由 Cooldown 扣除，此处 stamina_cost=0）
        max_success = max(success_floors) if success_floors else max(int(start_floor) - 1, 1)
        won_any = bool(success_floors)
        if won_any:
            total_score = int(total_score * (1 + sub_buff_integral_buff))
            total_stone = int(total_stone * (1 + sub_buff_stone_buff))
        settlement_outcome = tower_application.settle(
            operation_id=operation_id,
            user_id=user_id,
            expected_tower=tower_info,
            floor=max_success,
            score=total_score if won_any else 0,
            stone=total_stone if won_any else 0,
            exp=total_exp if won_any else 0,
            items=reward_items if won_any else [],
            max_goods_num=XiuConfig().max_goods_num,
            expected_player=expected_player,
            final_hp=final_hp,
            final_mp=final_mp,
            stamina_cost=0,
            challenge_succeeded=won_any,
        )
        settlement_data = settlement_outcome.data or {}
        settlement_status = str(settlement_data.get("status", "failed"))
        settlement_score = int(settlement_data.get("score", 0) or 0)
        settlement_stone = int(settlement_data.get("stone", 0) or 0)
        if settlement_status == "duplicate":
            msg = (
                f"连续挑战完成，成功通关第{max_success}层！共获得积分：{settlement_score}点，"
                f"灵石：{number_to(settlement_stone)}枚\n该挑战请求已经处理，无需重复提交。"
            )
            return True, msg
        if not settlement_outcome.ok:
            return False, f"通天塔奖励结算失败（{settlement_status}）。"
        if last_result:
            await _safe_send_tower_report(bot, event, last_result)
        if won_any:
            update_statistics_value(user_id, "通天塔通关层数", increment=len(success_floors))
            update_statistics_value(user_id, "通天塔最高层", value=max(tower_info["max_floor"], max_success))
        
        if failed_floor:
            msg = f"连续挑战失败，止步第{failed_floor - 1}层！共获得积分：{total_score}点，灵石：{number_to(total_stone)}枚{reward_msg}"
            return False, msg
        else:
            msg = f"连续挑战完成，成功通关第{end_floor}层！共获得积分：{total_score}点，灵石：{number_to(total_stone)}枚{reward_msg}"
            return True, msg

    def _select_random_item(self, user_level, rng):
        """生成本次通天塔奖励物品，不在此处写入背包。"""
        # 随机选择物品类型
        item_types = ["功法", "神通", "药材", "法器", "防具", "身法", "瞳术"]
        item_type = rng.choice(item_types)

        if item_type in ["法器", "防具", "辅修功法", "身法", "瞳术"]:
            zx_rank = base_rank(user_level, 16)
        else:
            zx_rank = base_rank(user_level, 5)
        # 获取随机物品
        item_id_list = _items().get_random_id_list_by_rank_and_item_type(zx_rank, item_type)
        if not item_id_list:
            return None, "无"
        
        item_id = rng.choice(item_id_list)
        item_info = _items().get_data_by_item_id(item_id)
        
        return {"id": item_id, "name": item_info["name"], "type": item_info["type"], "amount": 1}, f"{item_info['level']}:{item_info['name']}"

tower_battle = TowerBattle()


async def _safe_send_tower_report(bot, event, result) -> None:
    """战报发送失败只记日志，绝不回滚或阻断已完成的结算。"""
    if not result:
        return
    try:
        await send_msg_handler(bot, event, result)
    except Exception as exc:
        logger.warning(f"通天塔战报发送失败（不影响已结算结果）: {exc}")
