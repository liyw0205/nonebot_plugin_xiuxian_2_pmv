import random
import asyncio
import re
import json
import time
from types import SimpleNamespace
from ....adapters.nonebot.matchers import on_command
from ....compatibility.framework import EventPlainText, CommandArg
from ....adapters.nonebot.event_bridge import (
    Bot,
    GROUP,
    Message,
    GroupMessageEvent,
    PrivateMessageEvent,
    MessageSegment
)
from ....adapters.nonebot.cooldown import assign_bot, Cooldown
from ....infrastructure.database.game_storage import (
    XiuxianDateManage, get_player_info,
    UserBuffDate, XIUXIAN_IMPART_BUFF
)
from ....adapters.nonebot.command_guard import guard_command, result_failure
from ....adapters.nonebot.player_checks import check_user
from ....adapters.nonebot.message_helpers import send_msg_handler
from ....infrastructure.messaging.text_image import get_msg_pic
from ....adapters.nonebot.message_helpers import handle_send
from ....infrastructure.observability.player_logs import log_message
from ....adapters.nonebot.message_helpers import send_help_message
from ....infrastructure.config.item_catalog import Items
from ..mixelixirutil import get_mix_elixir_msg, tiaohe, check_mix, make_dict, get_elixir_recipe_msg
from .. import harvest_rules
from ..harvest_view import MixelixirHarvestFieldApplication
from ....infrastructure.config.main import convert_rank, XiuConfig, added_ranks
from ....core.quantity import parse_quantity
from datetime import datetime
from ..mix_elixir_config import MIXELIXIRCONFIG
from ....paths import get_paths
from ....infrastructure.clock import SystemClock
from ....infrastructure.random_source import SystemRandom
from ....infrastructure.ids import UUIDGenerator
from ..application import MixelixirApplication
from ..domain import refine_output_counts

from ..transaction_service import MixelixirHarvestLevelUpgradeService
from ..transaction_service import MixelixirRecipeService
from ..transaction_service import MixelixirRefineCostService
from ..transaction_service import MixelixirRefineRewardService


_sql_message_instance = None


def _sql_message():
    global _sql_message_instance
    if _sql_message_instance is None:
        _sql_message_instance = XiuxianDateManage()
    return _sql_message_instance


def _mixelixir_result(outcome):
    data = dict(outcome.data or {})
    data["status"] = str(data.get("status", outcome.status))
    data["succeeded"] = outcome.ok
    data["replayed"] = outcome.replayed
    data["code"] = outcome.code or ""
    data["message"] = outcome.message or ""
    return SimpleNamespace(**data)


mixelixir_application = MixelixirApplication(
    get_paths().game_db,
    get_paths().player_db,
)
harvest_field_application = MixelixirHarvestFieldApplication(
    get_paths().game_db,
    get_paths().player_db,
)
_mixelixir_harvest_level_upgrade_service_instance = None
_mixelixir_recipe_service_instance = None
_mixelixir_refine_cost_service_instance = None
_mixelixir_refine_reward_service_instance = None

xiuxian_impart = XIUXIAN_IMPART_BUFF()
items = Items()
runtime_clock = SystemClock()
runtime_random = SystemRandom()
runtime_ids = UUIDGenerator()
added_rank = added_ranks()
cache_help = {}


def _mixelixir_harvest_level_upgrade_service():
    global _mixelixir_harvest_level_upgrade_service_instance
    if _mixelixir_harvest_level_upgrade_service_instance is None:
        _mixelixir_harvest_level_upgrade_service_instance = MixelixirHarvestLevelUpgradeService(
            get_paths().game_db, get_paths().player_db
        )
    return _mixelixir_harvest_level_upgrade_service_instance


def _mixelixir_recipe_service():
    global _mixelixir_recipe_service_instance
    if _mixelixir_recipe_service_instance is None:
        _mixelixir_recipe_service_instance = MixelixirRecipeService(get_paths().game_db)
    return _mixelixir_recipe_service_instance


def _mixelixir_refine_cost_service():
    global _mixelixir_refine_cost_service_instance
    if _mixelixir_refine_cost_service_instance is None:
        _mixelixir_refine_cost_service_instance = MixelixirRefineCostService(get_paths().game_db)
    return _mixelixir_refine_cost_service_instance


def _mixelixir_refine_reward_service():
    global _mixelixir_refine_reward_service_instance
    if _mixelixir_refine_reward_service_instance is None:
        _mixelixir_refine_reward_service_instance = MixelixirRefineRewardService(
            get_paths().game_db, get_paths().player_db
        )
    return _mixelixir_refine_reward_service_instance


mix_elixir = on_command("炼丹", priority=17, block=True)
mix_make = on_command("配方", priority=5, block=True)
elixir_help = on_command("炼丹帮助", priority=7, block=True)
mix_elixir_help = on_command("炼丹配方帮助", priority=7, block=True)
yaocai_get = on_command("灵田收取", aliases={"灵田结算"}, priority=8, block=True)
my_mix_elixir_info = on_command("我的炼丹信息", aliases={"炼丹信息"}, priority=6, block=True)
mix_elixir_sqdj_up = on_command("升级收取等级", priority=6, block=True)
mix_elixir_dykh_up = on_command("升级丹药控火", priority=6, block=True)

__elixir_help__ = """
**炼丹帮助**
---
**指令**
- 炼丹
> 检测背包药材，自动匹配配方（一次最多25种，可选参考）
- 配方
> 自定义配方炼丹：配方主药名数量药引名数量辅药名数量丹炉名
- 炼丹配方帮助
> 查看炼丹配方规则
- 灵田收取 / 灵田结算
> 收取洞天福地灵田药材
- 我的炼丹信息
> 查看炼丹信息
- 升级收取等级
> 提高灵田一次收取数量
- 升级丹药控火
> 提高炼丹产出数量
"""

__mix_elixir_help__ = """
**炼丹配方帮助**
---
> 炼丹需要主药、药引、辅药。
> 主药和药引控制寒热调和，失和则炼不出丹药。
> 草药类型决定产出丹药类型。
> 可直接发送自定义「配方：主药…药引…辅药…丹炉…」，无需先点炼丹生成。
"""


@mix_elixir_sqdj_up.handle(parameterless=[Cooldown(cd_time=0)])
async def mix_elixir_sqdj_up_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """收取等级升级（消耗炼丹经验）"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await mix_elixir_sqdj_up.finish()
    user_id = user_info['user_id']
    if int(user_info['blessed_spot_flag']) == 0:
        msg = f"道友还没有洞天福地呢，请发送洞天福地购买吧~"
        await handle_send(bot, event, msg, md_type="炼丹", k1="购买", v1="洞天福地购买", k2="查看", v2="洞天福地查看", k3="帮助", v3="洞天福地帮助")
        await mix_elixir_sqdj_up.finish()
    SQDJCONFIG = MIXELIXIRCONFIG['收取等级']
    mix_elixir_info = get_player_info(user_id, "mix_elixir_info")
    now_level = mix_elixir_info['收取等级']
    now_exp = int(mix_elixir_info['炼丹经验'] or 0)
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"mixelixir-harvest-level:{event_id}:{user_id}" if event_id else f"mixelixir-harvest-level:{user_id}:{runtime_ids.new_id()}"
    if now_level >= len(SQDJCONFIG):
        msg = f"道友的收取等级已达到最高等级，无法升级了"
        await handle_send(bot, event, msg, md_type="炼丹", k1="升级", v1="升级丹药控火", k2="信息", v2="我的炼丹信息", k3="帮助", v3="炼丹帮助")
        await mix_elixir_sqdj_up.finish()
    next_level_cost = SQDJCONFIG[str(now_level + 1)]['level_up_cost']
    if now_exp < next_level_cost:
        msg = f"下一个收取等级需要炼丹经验{next_level_cost}点，道友当前炼丹经验不足（现有{now_exp}点）。"
        await handle_send(bot, event, msg, md_type="炼丹", k1="升级", v1="升级丹药控火", k2="信息", v2="我的炼丹信息", k3="帮助", v3="炼丹帮助")
        await mix_elixir_sqdj_up.finish()
    outcome = mixelixir_application.harvest_level_upgrade(
        operation_id=operation_id,
        user_id=str(user_id),
        current_level=now_level,
        experience=now_exp,
        expected_stone=user_info['stone'],
        next_level=now_level + 1,
        cost=next_level_cost,
    )
    upgrade = SimpleNamespace(**dict(outcome.data or {})); upgrade.status = outcome.status; upgrade.succeeded = outcome.ok

    if upgrade.status == "duplicate":
        msg = f"道友消耗炼丹经验{upgrade.cost}点，收取等级目前为：{upgrade.level}级，可以使灵田收获的药材增加{upgrade.level}个！\n该升级请求已经处理，无需重复提交。"
        await handle_send(bot, event, msg, md_type="炼丹", k1="升级", v1="升级丹药控火", k2="信息", v2="我的炼丹信息", k3="帮助", v3="炼丹帮助")
        await mix_elixir_sqdj_up.finish()
    if upgrade.status == "experience_insufficient":
        msg = f"下一个收取等级需要炼丹经验{next_level_cost}点，道友当前炼丹经验不足。"
        await handle_send(bot, event, msg, md_type="炼丹", k1="升级", v1="升级收取等级", k2="信息", v2="我的炼丹信息", k3="帮助", v3="炼丹帮助")
        await mix_elixir_sqdj_up.finish()
    if not upgrade.succeeded:
        msg = "**炼丹**\n---\n⚠️ 收取等级升级未完成：炼丹经验已更新，请重新查看炼丹信息。"
        await handle_send(bot, event, msg, md_type="炼丹", k1="升级", v1="升级收取等级", k2="信息", v2="我的炼丹信息", k3="帮助", v3="炼丹帮助")
        await mix_elixir_sqdj_up.finish()
    msg = (
        f"**炼丹**\n---\n✅ 收取等级升级成功\n"
            f"> 消耗经验：{upgrade.cost}\n"
            f"> 当前等级：{upgrade.level}\n"
            f"> 灵田额外药材：+{upgrade.level}\n"
            f"> 剩余炼丹经验：{upgrade.experience}"
    )
    await handle_send(bot, event, msg, md_type="炼丹", k1="升级", v1="升级丹药控火", k2="信息", v2="我的炼丹信息", k3="帮助", v3="炼丹帮助")
    await mix_elixir_sqdj_up.finish()


@mix_elixir_dykh_up.handle(parameterless=[Cooldown(cd_time=0)])
async def mix_elixir_dykh_up_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """丹药控火升级（消耗炼丹经验）"""


    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await mix_elixir_dykh_up.finish()
    user_id = user_info['user_id']
    DYKHCONFIG = MIXELIXIRCONFIG['丹药控火']
    mix_elixir_info = get_player_info(user_id, "mix_elixir_info")
    now_level = mix_elixir_info['丹药控火']
    now_exp = int(mix_elixir_info['炼丹经验'] or 0)
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"mixelixir-fire-control:{event_id}:{user_id}" if event_id else f"mixelixir-fire-control:{user_id}:{runtime_ids.new_id()}"

    if now_level >= len(DYKHCONFIG):
        msg = f"道友的丹药控火等级已达到最高等级，无法升级了"
        await handle_send(bot, event, msg, md_type="炼丹", k1="升级", v1="升级丹药控火", k2="信息", v2="我的炼丹信息", k3="帮助", v3="炼丹帮助")
        await mix_elixir_dykh_up.finish()
    next_level_cost = DYKHCONFIG[str(now_level + 1)]['level_up_cost']
    if now_exp < next_level_cost:
        msg = f"下一个丹药控火等级需要炼丹经验{next_level_cost}点，道友当前炼丹经验不足（现有{now_exp}点）。"
        await handle_send(bot, event, msg, md_type="炼丹", k1="升级", v1="升级丹药控火", k2="信息", v2="我的炼丹信息", k3="帮助", v3="炼丹帮助")
        await mix_elixir_dykh_up.finish()
    outcome = mixelixir_application.fire_control_upgrade(operation_id=operation_id, user_id=user_id, current_level=now_level, experience=now_exp, expected_stone=user_info['stone'], next_level=now_level + 1, cost=next_level_cost)
    upgrade = SimpleNamespace(**dict(outcome.data or {})); upgrade.status = outcome.status; upgrade.succeeded = outcome.ok
    if upgrade.status == "duplicate":
        msg = f"道友消耗炼丹经验{upgrade.cost}点，丹药控火等级目前为：{upgrade.level}级，可以使炼丹收获的丹药增加{upgrade.level}个！\n该升级请求已经处理，无需重复提交。"
        await handle_send(bot, event, msg, md_type="炼丹", k1="升级", v1="升级丹药控火", k2="信息", v2="我的炼丹信息", k3="帮助", v3="炼丹帮助")
        await mix_elixir_dykh_up.finish()
    if upgrade.status == "experience_insufficient":
        msg = f"下一个丹药控火等级需要炼丹经验{next_level_cost}点，道友当前炼丹经验不足。"
        await handle_send(bot, event, msg, md_type="炼丹", k1="升级", v1="升级丹药控火", k2="信息", v2="我的炼丹信息", k3="帮助", v3="炼丹帮助")
        await mix_elixir_dykh_up.finish()
    if not upgrade.succeeded:
        msg = "控火升级未完成：控火进度已更新，请重新升级。"
        await handle_send(bot, event, msg, md_type="炼丹", k1="升级", v1="升级丹药控火", k2="信息", v2="我的炼丹信息", k3="帮助", v3="炼丹帮助")
        await mix_elixir_dykh_up.finish()
    msg = f"道友消耗炼丹经验{upgrade.cost}点，丹药控火等级目前为：{upgrade.level}级，可以使炼丹收获的丹药增加{upgrade.level}个！\n剩余炼丹经验：{upgrade.experience}点"
    await handle_send(bot, event, msg, md_type="炼丹", k1="升级", v1="升级丹药控火", k2="信息", v2="我的炼丹信息", k3="帮助", v3="炼丹帮助")
    await mix_elixir_dykh_up.finish()


@yaocai_get.handle(parameterless=[Cooldown(stamina_cost=1)])
async def yaocai_get_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """灵田收取"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await yaocai_get.finish()

    user_id = user_info['user_id']
    if int(user_info['blessed_spot_flag']) == 0:
        msg = f"道友还没有洞天福地呢，请发送洞天福地购买吧~"
        await handle_send(bot, event, msg, md_type="炼丹", k1="购买", v1="洞天福地购买", k2="查看", v2="洞天福地查看", k3="帮助", v3="洞天福地帮助")
        await yaocai_get.finish()
    # 成熟窗口与「收取时间」解析统一走 feature 域规则：缺行/坏时间按「首次收取」处理，
    # 交给跨库仓储的快照校验决定是否真正发放，不再在命令里 strptime 崩掉。
    field = harvest_field_application.snapshot(str(user_id))
    if not field.ok:
        msg = field.notice or "灵田状态读取失败，请稍后再试。"
        await handle_send(bot, event, msg, md_type="炼丹", k1="收取", v1="灵田收取", k2="查看", v2="洞天福地查看", k3="帮助", v3="洞天福地帮助")
        await yaocai_get.finish()
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"mixelixir-harvest:{event_id}:{user_id}" if event_id else f"mixelixir-harvest:{user_id}:{runtime_ids.new_id()}"
    last_time = field.last_time
    if field.state == harvest_rules.WAITING:
        msg = f"道友的灵田还不能收取，下次收取时间为：{harvest_rules.remaining_text(field.remaining_hours)}之后"
        await handle_send(bot, event, msg, md_type="炼丹", k1="收取", v1="灵田收取", k2="查看", v2="洞天福地查看", k3="帮助", v3="洞天福地帮助")
        await yaocai_get.finish()
    nowtime = runtime_clock.now().strftime('%Y-%m-%d %H:%M:%S')  # str
    yaocai_id_list = items.get_random_id_list_by_rank_and_item_type(
        max(convert_rank(user_info['level'])[0] - added_rank, 16), ['药材'])
    # 加入传承
    impart_data = xiuxian_impart.get_user_impart_info_with_id(user_id)
    impart_reap_per = impart_data['impart_reap_per'] if impart_data is not None else 0
    # 功法灵田收取加成
    main_reap = UserBuffDate(user_id).get_user_main_buff_data()

    if main_reap != None:  # 功法灵田收取加成
        reap_buff = main_reap['reap_buff']
    else:
        reap_buff = 0
    num = harvest_rules.harvest_count(
        field.field_count, field.harvest_level, impart_reap_per, reap_buff
    )
    rewards = harvest_rules.roll_rewards(
        yaocai_id_list,
        num,
        name_of=lambda goods_id: items.get_data_by_item_id(goods_id)['name'],
        rng=runtime_random,
    )
    # Legacy facade call: mixelixir_harvest_service.harvest(...)
    harvest = mixelixir_application.harvest(
        operation_id=operation_id,
        user_id=user_id,
        expected_last_time=last_time,
        harvested_at=nowtime,
        rewards=rewards,
        max_goods_num=XiuConfig().max_goods_num,
    )
    harvest_data = harvest.data or {}
    harvest_status = str(harvest_data.get("status", harvest.status))
    harvest_rewards = harvest_data.get("rewards", [])
    if harvest_status == "duplicate" or harvest.replayed:
        msg = "".join(
            f"道友成功收获药材：{reward.get('name', '')} {reward.get('quantity', 0)} 个！\n"
            for reward in harvest_rewards
        ) + "该收取请求已经处理，无需重复提交。"
        l_msg = [msg]
        await send_msg_handler(bot, event, '灵田收取', bot.self_id, l_msg)
        await yaocai_get.finish()
    if harvest_status in {"state_changed", "user_missing"}:
        msg = "药材未发放：灵田状态已更新，请重新收取。"
        await handle_send(bot, event, msg, md_type="炼丹", k1="收取", v1="灵田收取", k2="查看", v2="洞天福地查看", k3="帮助", v3="洞天福地帮助")
        await yaocai_get.finish()
    if harvest_status == "schema_missing":
        msg = "药材未发放：灵田数据尚未就绪，请稍后重新收取。"
        await handle_send(bot, event, msg, md_type="炼丹", k1="收取", v1="灵田收取", k2="查看", v2="洞天福地查看", k3="帮助", v3="洞天福地帮助")
        await yaocai_get.finish()
    msg = "".join(
        f"道友成功收获药材：{reward.get('name', '')} {reward.get('quantity', 0)} 个！\n"
        for reward in harvest_rewards
    )
    l_msg = [msg]
    await send_msg_handler(bot, event, '灵田收取', bot.self_id, l_msg)
    await yaocai_get.finish()


@my_mix_elixir_info.handle(parameterless=[Cooldown(cd_time=0)])
async def my_mix_elixir_info_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """我的炼丹信息"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await my_mix_elixir_info.finish()
    user_id = user_info['user_id']
    mix_elixir_info = get_player_info(user_id, 'mix_elixir_info')
    title = "【道友的炼丹信息】"
    l_msg = []
    msg = f"药材收取等级：{mix_elixir_info['收取等级']}\n"
    msg += f"丹药控火等级：{mix_elixir_info['丹药控火']}\n"
    msg += f"丹药耐药性等级：{mix_elixir_info['丹药耐药性']}\n"
    msg += f"炼丹经验：{mix_elixir_info['炼丹经验']}\n"
    l_msg.append(msg)
    if mix_elixir_info['炼丹记录'] != {}:
        l_msg.append(f"☆------道友的炼丹记录------☆")
        i = 1
        for k, v in mix_elixir_info['炼丹记录'].items():
            msg = f"编号：{i},{v['name']}，炼成次数：{v['num']}次"
            l_msg.append(msg)
            i += 1
    await send_msg_handler(bot, event, '炼丹信息', bot.self_id, l_msg, title=title)
    await my_mix_elixir_info.finish()


@elixir_help.handle(parameterless=[Cooldown(cd_time=0)])
async def elixir_help_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """炼丹帮助"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    msg = __elixir_help__
    await send_help_message(bot, event, msg, k1="炼丹", v1="炼丹", k2="配方", v2="配方", k3="配方帮助", v3="炼丹配方帮助")
    await elixir_help.finish()


@mix_elixir_help.handle(parameterless=[Cooldown(cd_time=0)])
async def mix_elixir_help_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """炼丹配方帮助"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    msg = __mix_elixir_help__
    await send_help_message(bot, event, msg, k1="炼丹", v1="炼丹", k2="配方", v2="配方", k3="炼丹帮助", v3="炼丹帮助")
    await mix_elixir_help.finish()


def remove_herbs_by_levels(herb_dict, levels_to_remove):
    """根据数字品级删除对应药材"""
    level_map = {i: f"{['零', '一', '二', '三', '四', '五', '六', '七', '八', '九'][i]}品药材" for i in
                 range(1, 10)}
    remove_levels = {level_map[l] for l in levels_to_remove if 1 <= l <= 9}
    return {k: v for k, v in herb_dict.items() if v.get("level") not in remove_levels}



def _recipe_inventory_snapshot(user_back, goods_type):
    return [
        {"id": int(item["goods_id"]), "name": str(item["goods_name"]), "quantity": int(item["goods_num"])}
        for item in user_back
        if item.get("goods_type") == goods_type and int(item.get("goods_num", 0) or 0) > 0
    ]


def _recipe_message_body(recipe, furnace_name, reward):
    msg = f"名字：{reward['name']}\n"
    msg += f"效果：{reward['desc']}\n"
    msg += f"配方：{recipe['配方简写']}丹炉{furnace_name}"
    msg += "\n【药材清单】\n"
    for role in ("主药", "药引", "辅药"):
        if role != "辅药" or recipe[role + "_num"] != 0:
            msg += f"{role}：{recipe[role]},{recipe[role + '_level']}，数量：{recipe[role + '_num']}\n"
    return msg


def _saved_recipe(recipe, furnace_id, furnace_name, title="炼丹配方"):
    material_specs = (
        ("主药", "主药_num"),
        ("药引", "药引_num"),
        ("辅药", "辅药_num"),
    )
    materials = []
    key_parts = []
    for name_key, quantity_key in material_specs:
        name = str(recipe.get(name_key, ""))
        quantity = int(recipe.get(quantity_key, 0) or 0)
        key_parts.append(f"{name_key}{name}{quantity}")
        if quantity:
            item_id, _ = items.get_data_by_item_name(name)
            if not item_id:
                raise ValueError(f"recipe material not found: {name}")
            materials.append({"id": int(item_id), "name": name, "quantity": quantity})
    reward = items.get_data_by_item_id(recipe["id"])
    return {
        "recipe_key": "".join(key_parts) + f"丹炉{furnace_name}",
        "materials": materials,
        "furnace": {"id": int(furnace_id), "name": str(furnace_name)},
        "reward_id": int(recipe["id"]),
        "reward_name": str(reward["name"]),
        "reply": {"title": title, "body": _recipe_message_body(recipe, furnace_name, reward)},
    }


def _saved_recipe_messages(recipes):
    messages = []
    title = "炼丹配方"
    for index, recipe in enumerate(recipes, 1):
        reply = recipe.get("reply")
        if reply is None:
            # Historical successful receipts predate the frozen reply snapshot.
            reward = items.get_data_by_item_id(recipe["reward_id"])
            body = f"名字：{recipe['reward_name']}\n效果：{reward['desc']}\n"
            body += f"配方：{recipe['recipe_key']}\n【药材清单】\n"
            for role, material in zip(("主药", "药引", "辅药"), recipe["materials"]):
                herb = items.get_data_by_item_id(material["id"])
                body += f"{role}：{material['name']},{herb['level']}，数量：{material['quantity']}\n"
        else:
            body = reply["body"]
            title = reply["title"]
        messages.append(f"配方{index}：\n" + body)
    return title, messages


@mix_elixir.handle(parameterless=[Cooldown(cd_time=10)])
@guard_command("丹方生成", known_rejections=("operation_conflict",))
async def mix_elixir_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """炼丹,用来生成配方"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await mix_elixir.finish()
    user_id = user_info['user_id']
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"mixelixir-recipe:{event_id}:{user_id}" if event_id else f"mixelixir-recipe:{user_id}:{runtime_ids.new_id()}"
    previous = _mixelixir_recipe_service().get_result(operation_id)
    if previous is not None:
        title, messages = _saved_recipe_messages(previous.recipes)
        await send_msg_handler(bot, event, '配方', bot.self_id, messages, title=title)
        await mix_elixir.finish()
    user_back = _sql_message().get_back_msg(user_id, compact=True)
    if not user_back:
        msg = "道友的背包空空如也，无法炼丹"
        await handle_send(bot, event, msg)
        await mix_elixir.finish()

    yaocai_dict = {}
    user_furnaces = {}
    for back in user_back:
        if back['goods_type'] == "药材":
            yaocai_dict[back['goods_id']] = items.get_data_by_item_id(back['goods_id'])
            yaocai_dict[back['goods_id']]['num'] = back['goods_num']
        elif back['goods_type'] == "炼丹炉":
            user_furnaces[back['goods_id']] = back['goods_name']

    if yaocai_dict == {}:
        msg = "道友的背包内没有药材，无法炼丹！"
        await handle_send(bot, event, msg)
        await mix_elixir.finish()

    if not user_furnaces:
        msg = "道友背包内没有炼丹炉，无法炼丹！"
        await handle_send(bot, event, msg)
        await mix_elixir.finish()

    msg = "正在生成丹方，请稍候..."
    await handle_send(bot, event, msg)

    input_str = args.extract_plain_text().strip()  # 获取用户输入的物品名
    if input_str:
        msg = "请输入丹药名称！\n例如：炼丹 灭神古丸"
        # ====== 解析 丹药名 + 可变数量 的品级数字 ======
        parts = input_str.split()
        dan_name = parts[0]  # 丹药名
        try:
            remove_level_nums = set(map(int, parts[1:]))  # 如 {7,8}
        except ValueError:
            msg = "请输入正确的药材品级数字！\n例如：炼丹 灭神古丸 7 8"
            await handle_send(bot, event, msg, md_type="炼丹", k1="炼丹", v1="炼丹", k2="信息", v2="我的炼丹信息", k3="帮助", v3="炼丹帮助")
            await mix_elixir.finish()
        target_elixir_id, target_elixir = Items().get_data_by_item_name(dan_name)
        if not target_elixir_id or target_elixir is None:
            msg = "请输入有效丹药名称！"
            await handle_send(bot, event, msg, md_type="炼丹", k1="炼丹", v1="炼丹", k2="信息", v2="我的炼丹信息", k3="帮助", v3="炼丹帮助")
            await mix_elixir.finish()
        if "elixir_config" not in target_elixir:
            msg = f"{dan_name}不支持炼丹！"
            await handle_send(bot, event, msg, md_type="炼丹", k1="炼丹", v1="炼丹", k2="信息", v2="我的炼丹信息", k3="帮助", v3="炼丹帮助")
            await mix_elixir.finish()
        yaocai_dict = remove_herbs_by_levels(yaocai_dict, remove_level_nums)  # 删除指定品质药材
        mix_elixir_msgs = await get_elixir_recipe_msg(target_elixir_id, target_elixir, yaocai_dict, top_n=10)
    else:
        dan_name = None
        yaocai_dict = await make_dict(yaocai_dict)
        mix_elixir_msgs = await get_mix_elixir_msg(yaocai_dict)  # 现在返回一个配方列表

    if not mix_elixir_msgs:  # 如果没有找到任何配方
        msg = "道友当前药材尚凑不出可炼丹方！"
        await handle_send(bot, event, msg, md_type="炼丹", k1="炼丹", v1="炼丹", k2="信息", v2="我的炼丹信息", k3="帮助", v3="炼丹帮助")
        await mix_elixir.finish()
    else:
        furnace_id, ldl_name = sorted(user_furnaces.items(), key=lambda x: x[0], reverse=False)[0]
        title = f"【{dan_name}】配方" if dan_name else "炼丹配方"
        saved_recipes = [
            _saved_recipe(recipe, furnace_id, ldl_name, title) for recipe in mix_elixir_msgs
        ]
        saved = _mixelixir_recipe_service().save(
            operation_id,
            user_id,
            int(user_info.get("mixelixir_num", 0) or 0),
            _recipe_inventory_snapshot(user_back, "药材"),
            _recipe_inventory_snapshot(user_back, "炼丹炉"),
            saved_recipes,
        )
        if not saved.succeeded:
            await handle_send(bot, event, result_failure("丹方生成", saved))
            await mix_elixir.finish()
        title, msg_list = _saved_recipe_messages(saved.recipes)

        # 将所有配方的消息合并发送
        await send_msg_handler(bot, event, '配方', bot.self_id, msg_list, title=title)
        await mix_elixir.finish()


# 配方
@mix_make.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("炼丹", known_rejections=("operation_conflict",))
async def mix_make_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, mode: str = EventPlainText()):
    """配方,用来炼制丹药"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await mix_make.finish()
    user_id = user_info['user_id']
    pattern = r"主药([\u4e00-\u9fa5]+)(\d+)药引([\u4e00-\u9fa5]+)(\d+)辅药([\u4e00-\u9fa5]+)(\d+)丹炉([\u4e00-\u9fa5]+)+"
    matched = re.search(pattern, mode)
    if matched is None:
        msg = f"请输入正确的配方！"
        await handle_send(bot, event, msg, md_type="炼丹", k1="炼丹", v1="配方", k2="药材", v2="药材背包", k3="帮助", v3="炼丹帮助")
        await mix_make.finish()
    else:
        zhuyao_name, main_raw, yaoyin_name, guide_raw, fuyao_name, side_raw, ldl_name = matched.groups()
        maximum = XiuConfig().max_goods_num
        zhuyao_num = parse_quantity(main_raw, maximum)
        yaoyin_num = parse_quantity(guide_raw, maximum)
        fuyao_num = parse_quantity(side_raw, maximum)
        if None in (zhuyao_num, yaoyin_num, fuyao_num):
            await handle_send(bot, event, f"主药、药引、辅药的数量必须分别为1至{maximum}的整数。", md_type="炼丹")
            return
        recipe_key = (
            f"主药{zhuyao_name}{zhuyao_num}"
            f"药引{yaoyin_name}{yaoyin_num}"
            f"辅药{fuyao_name}{fuyao_num}"
            f"丹炉{ldl_name}"
        )
        event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
        operation_id = f"mixelixir-cost:{event_id}:{user_id}" if event_id else f"mixelixir-cost:{user_id}:{runtime_ids.new_id()}"

        async def claim_and_finish(task_id: str, *, recovery: bool = False, exp_gain: int = 0):
            claim_operation = (
                f"mixelixir-reward-recover:{event_id}:{user_id}:{task_id}"
                if recovery and event_id
                else f"mixelixir-reward:{event_id}:{user_id}"
                if event_id
                else f"mixelixir-reward-recover:{user_id}:{task_id}:{runtime_ids.new_id()}"
                if recovery
                else f"mixelixir-reward:{user_id}:{runtime_ids.new_id()}"
            )
            claimed_outcome = mixelixir_application.refine_reward(
                operation_id=claim_operation,
                user_id=user_id,
                task_id=task_id,
                max_goods_num=XiuConfig().max_goods_num,
            )
            claimed = _mixelixir_result(claimed_outcome)
            if claimed.succeeded:
                if claimed.replayed or claimed.status == "duplicate":
                    msg = f"恭喜道友成功炼成丹药：{claimed.reward_name}{claimed.reward_quantity}枚\n该炼丹请求已经处理，无需重复提交。"
                elif recovery:
                    msg = (
                        f"**炼丹结果**\n---\n✅ 补领成功\n"
                        f"> 丹药：{claimed.reward_name} ×{claimed.reward_quantity}\n"
                        "已补领此前扣材未发的丹药。"
                    )
                else:
                    msg = f"恭喜道友成功炼成丹药：{claimed.reward_name}{claimed.reward_quantity}枚"
                    if exp_gain:
                        msg += f"\n获得炼丹经验{exp_gain}点"
            elif claimed.status == "inventory_full":
                msg = "丹药背包已满，材料消耗记录已保留。请清理背包后，重新提交同一配方领取。"
            elif claimed.status == "write_rejected":
                msg = result_failure("炼丹", claimed)
            else:
                msg = claimed.message or "丹药尚未入账：炼丹领取未完成，材料消耗记录已保留，请稍后重试原消息。"
            await handle_send(bot, event, msg, md_type="炼丹", k1="炼丹", v1="配方", k2="信息", v2="我的炼丹信息", k3="丹药", v3="丹药背包")
            await mix_make.finish()

        replay, ready_task_id = mixelixir_application.refine_recovery_state(
            operation_id=operation_id if event_id else None,
            user_id=user_id, recipe_key=recipe_key,
        )
        if replay is not None:
            started = _mixelixir_result(replay)
            if started.succeeded:
                await claim_and_finish(str(started.task_id))
            msg = started.message or "炼丹请求已经处理，本次没有重复扣材。"
            await handle_send(bot, event, msg, md_type="炼丹", k1="炼丹", v1="配方", k2="信息", v2="我的炼丹信息", k3="药材", v3="药材背包")
            await mix_make.finish()

        if ready_task_id:
            await claim_and_finish(ready_task_id, recovery=True)

        if int(user_info.get('mixelixir_num', 0) or 0) >= 100:
            msg = "道友今日炼丹已达上限，请明日再来！"
            await handle_send(bot, event, msg, md_type="炼丹", k1="丹药", v1="丹药背包", k2="药材", v2="药材背包", k3="帮助", v3="炼丹帮助")
            await mix_make.finish()

        user_back = _sql_message().get_back_msg(user_id, goods_types=("药材", "炼丹炉")) or []
        check, zhuyao_goods_id = await check_yaocai_name_in_back(
            user_id, zhuyao_name, zhuyao_num, back_rows=user_back
        )
        if not check:
            msg = f"请检查主药：{zhuyao_name} 是否在背包中，或者数量是否足够！"
            await handle_send(bot, event, msg, md_type="炼丹", k1="炼丹", v1="配方", k2="信息", v2="我的炼丹信息", k3="丹药", v3="丹药背包")
            await mix_make.finish()
        check, yaoyin_goods_id = await check_yaocai_name_in_back(
            user_id, yaoyin_name, yaoyin_num, back_rows=user_back
        )
        if not check:
            msg = f"请检查药引：{yaoyin_name} 是否在背包中，或者数量是否足够！"
            await handle_send(bot, event, msg, md_type="炼丹", k1="炼丹", v1="配方", k2="信息", v2="我的炼丹信息", k3="丹药", v3="丹药背包")
            await mix_make.finish()
        check, fuyao_goods_id = await check_yaocai_name_in_back(
            user_id, fuyao_name, fuyao_num, back_rows=user_back
        )
        if not check:
            msg = f"请检查辅药：{fuyao_name} 是否在背包中，或者数量是否足够！"
            await handle_send(bot, event, msg, md_type="炼丹", k1="炼丹", v1="配方", k2="信息", v2="我的炼丹信息", k3="丹药", v3="丹药背包")
            await mix_make.finish()
        if zhuyao_name == fuyao_name:
            check, fuyao_goods_id = await check_yaocai_name_in_back(
                user_id, fuyao_name, fuyao_num + zhuyao_num, back_rows=user_back
            )
            if not check:
                msg = f"请检查主药：{zhuyao_name} 是否在背包中，或者数量是否足够！"
                await handle_send(bot, event, msg, md_type="炼丹", k1="炼丹", v1="配方", k2="信息", v2="我的炼丹信息", k3="丹药", v3="丹药背包")
                await mix_make.finish()
        if yaoyin_name == fuyao_name:
            check, fuyao_goods_id = await check_yaocai_name_in_back(
                user_id, fuyao_name, fuyao_num + yaoyin_num, back_rows=user_back
            )
            if not check:
                msg = f"请检查药引：{yaoyin_name} 是否在背包中，或者数量是否足够！"
                await handle_send(bot, event, msg, md_type="炼丹", k1="炼丹", v1="配方", k2="信息", v2="我的炼丹信息", k3="丹药", v3="丹药背包")
                await mix_make.finish()

        check, ldl_info = await check_ldl_name_in_back(user_id, ldl_name, back_rows=user_back)
        if not check:
            msg = f"请检查炼丹炉：{ldl_name} 是否在背包中！"
            await handle_send(bot, event, msg, md_type="炼丹", k1="炼丹", v1="配方", k2="信息", v2="我的炼丹信息", k3="丹药", v3="丹药背包")
            await mix_make.finish()
        # 检测通过
        zhuyao_info = Items().get_data_by_item_id(zhuyao_goods_id)
        yaoyin_info = Items().get_data_by_item_id(yaoyin_goods_id)
        if await tiaohe(zhuyao_info, zhuyao_num, yaoyin_info, yaoyin_num):  # 调和失败
            msg = f"冷热调和失败！小心炸炉哦~"
            await handle_send(bot, event, msg, md_type="炼丹", k1="炼丹", v1="配方", k2="信息", v2="我的炼丹信息", k3="丹药", v3="丹药背包")
            await mix_make.finish()
        else:
            # 自定义配方：以当前提交文本为准，不强制先「炼丹」生成/保存
            # 合并同名药材数量（主/辅同名等）
            material_counts: dict[int, int] = {}
            for goods_id, qty in (
                (int(zhuyao_goods_id), int(zhuyao_num)),
                (int(yaoyin_goods_id), int(yaoyin_num)),
                (int(fuyao_goods_id), int(fuyao_num)),
            ):
                if qty > 0:
                    material_counts[goods_id] = material_counts.get(goods_id, 0) + qty
            furnace_id = int(ldl_info.get("id") or 0)
            if furnace_id <= 0:
                # 部分物品表字段可能是 goods_id
                furnace_id = int(ldl_info.get("goods_id") or 0)
            if furnace_id <= 0:
                # 从背包反查丹炉 id
                for back in user_back:
                    if back.get("goods_type") == "炼丹炉" and str(back.get("goods_name")) == ldl_name:
                        furnace_id = int(back["goods_id"])
                        break
            if furnace_id <= 0:
                await handle_send(bot, event, f"请检查炼丹炉：{ldl_name} 是否在背包中！", md_type="炼丹", k1="炼丹", v1="配方", k2="信息", v2="我的炼丹信息", k3="丹药", v3="丹药背包")
                await mix_make.finish()

            elixir_config = {
                str(zhuyao_info['主药']['type']): zhuyao_info['主药']['power'] * zhuyao_num
            }
            fuyao_info = Items().get_data_by_item_id(fuyao_goods_id)
            elixir_config[str(fuyao_info['辅药']['type'])] = fuyao_info['辅药']['power'] * fuyao_num
            is_mix, id = await check_mix(elixir_config)
            if is_mix:
                mix_elixir_info = get_player_info(user_id, 'mix_elixir_info')
                goods_info = Items().get_data_by_item_id(id)
                # 加入传承
                impart_data = xiuxian_impart.get_user_impart_info_with_id(user_id)
                impart_mix_per = impart_data['impart_mix_per'] if impart_data is not None else 0
                # 功法炼丹数加成
                main_dan_data = UserBuffDate(user_id).get_user_main_buff_data()

                if main_dan_data != None:  # 功法炼丹数量加成
                    main_dan = main_dan_data['dan_buff']
                else:
                    main_dan = 0
                # 功法炼丹经验加成
                if main_dan_data != None:  # 功法炼丹经验加成
                    main_exp = main_dan_data['dan_exp']
                else:
                    main_exp = 0

                num = 1 + ldl_info['buff'] + mix_elixir_info['丹药控火'] + impart_mix_per + main_dan  # 炼丹数量提升
                expected_mix_state = {
                    "丹药控火": mix_elixir_info["丹药控火"],
                    "炼丹记录": mix_elixir_info["炼丹记录"],
                    "炼丹经验": mix_elixir_info["炼丹经验"],
                }
                updated_mix_state = json.loads(json.dumps(expected_mix_state, ensure_ascii=False))
                records = updated_mix_state["炼丹记录"]
                if not isinstance(records, dict):
                    records = {}
                    updated_mix_state["炼丹记录"] = records
                record_key = str(id)
                current = records.get(record_key, {"name": goods_info["name"], "num": 0})
                now_num = int(current.get("num", 0) or 0)
                reward_quantity, exp_count = refine_output_counts(
                    num, now_num, goods_info["mix_all"]
                )
                exp_gain = (int(goods_info["mix_exp"]) + int(main_exp)) * exp_count
                records[record_key] = {
                    "name": goods_info["name"],
                    "num": now_num + reward_quantity,
                }
                updated_mix_state["炼丹经验"] = int(updated_mix_state["炼丹经验"] or 0) + exp_gain

                outcome = mixelixir_application.refine_cost(
                    operation_id=operation_id,
                    user_id=user_id,
                    recipe_set_id="custom",
                    daily_count=int(user_info.get("mixelixir_num", 0) or 0),
                    expected_snapshot=expected_mix_state,
                    updated_mix_state=updated_mix_state,
                    max_goods_num=XiuConfig().max_goods_num,
                    recipe_key=recipe_key,
                    materials=material_counts,
                    furnace_id=furnace_id,
                    reward_id=int(id),
                    reward_name=str(goods_info["name"]),
                    reward_quantity=reward_quantity,
                )
                started = _mixelixir_result(outcome)
                started.task_id = str(getattr(started, "task_id", ""))
                if started.status == "duplicate" or started.replayed:
                    await claim_and_finish(started.task_id)
                if not started.succeeded:
                    # The unified settlement facade is the compatibility path
                    # for callers that do not need the two-phase task UI:
                    # mixelixir_settlement_service.settle(
                    # statuses: "item_insufficient", "state_changed", "user_missing", "duplicate"
                    # )
                    # 扣材失败时再尝试补领任意 ready（兼容旧任务）
                    ready_task_id = mixelixir_application.latest_ready_refine_task(
                        user_id=user_id, recipe_key=recipe_key
                    ) or mixelixir_application.latest_ready_refine_task(user_id=user_id)
                    if ready_task_id:
                        await claim_and_finish(ready_task_id, recovery=True)
                    else:
                        if started.status == "item_insufficient":
                            msg = "药材数量不足，本次未消耗药材。"
                        elif started.status == "limit_reached":
                            msg = "道友今日炼丹已达上限，请明日再来！"
                        elif started.status == "write_rejected":
                            msg = result_failure("炼丹", started)
                        else:
                            msg = started.message or "炼丹未完成：炼丹状态已更新，本次未扣材，请检查背包后重试。"
                    await handle_send(bot, event, msg, md_type="炼丹", k1="炼丹", v1="配方", k2="信息", v2="我的炼丹信息", k3="药材", v3="药材背包")
                    await mix_make.finish()

                await claim_and_finish(started.task_id, exp_gain=exp_gain)
            else:
                msg = f"没有炼成丹药哦~就不扣你药材啦"
                await handle_send(bot, event, msg, md_type="炼丹", k1="炼丹", v1="配方", k2="信息", v2="我的炼丹信息", k3="丹药", v3="丹药背包")
                await mix_make.finish()


async def check_yaocai_name_in_back(user_id, yaocai_name, yaocai_num, *, back_rows=None):
    flag = False
    goods_id = 0
    user_back = back_rows if back_rows is not None else (
        _sql_message().get_back_msg(user_id, goods_types=("药材",)) or []
    )
    for back in user_back:
        if back['goods_type'] == '药材':
            if Items().get_data_by_item_id(back['goods_id'])['name'] == yaocai_name:
                if int(back['goods_num']) >= int(yaocai_num) and int(yaocai_num) >= 1:
                    flag = True
                    goods_id = back['goods_id']
                    break
            else:
                continue
        else:
            continue
    return flag, goods_id


async def check_ldl_name_in_back(user_id, ldl_name, *, back_rows=None):
    flag = False
    goods_info = {}
    user_back = back_rows if back_rows is not None else (
        _sql_message().get_back_msg(user_id, goods_types=("炼丹炉",)) or []
    )
    for back in user_back:
        if back['goods_type'] == '炼丹炉':
            if back['goods_name'] == ldl_name:
                flag = True
                goods_info = Items().get_data_by_item_id(back['goods_id'])
                break
            else:
                continue
        else:
            continue
    return flag, goods_info
