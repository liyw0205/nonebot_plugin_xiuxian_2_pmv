import random
import json
import os
import time
from types import SimpleNamespace
from pathlib import Path
from datetime import datetime
from ....adapters.nonebot.matchers import on_command
from ....adapters.nonebot.framework import CommandArg
from ....adapters.nonebot.framework import logger
from ....adapters.nonebot.command_guard import result_failure
from ....adapters.nonebot.event_bridge import (
    Bot,
    Message,
    GroupMessageEvent,
    PrivateMessageEvent
)
from ....adapters.nonebot.framework import SUPERUSER
from ....adapters.nonebot.cooldown import assign_bot, Cooldown
from ....adapters.nonebot.player_checks import check_user
from ....adapters.nonebot.player_checks import check_user_type
from ....infrastructure.messaging.text_image import get_msg_pic
from ....infrastructure.observability.player_logs import log_message
from ....adapters.nonebot.message_helpers import handle_send
from ....adapters.nonebot.markdown import build_md_command_link
from ....core.number_format import number_to
from ....adapters.nonebot.message_helpers import send_msg_handler
from ...info.statistics_service import update_statistics_value
from ....infrastructure.config.item_catalog import Items
from ....infrastructure.database.number_binding import percent_exp_reward
from ....infrastructure.config.main import convert_rank, base_rank, XiuConfig
from ....paths import get_paths
from ..application import IllusionApplication
from ....infrastructure.ids import UUIDGenerator

from .IllusionData import *
# Loading the item catalog is expensive; defer it until an item reward is
# actually selected instead of paying the cost during plugin import.
_items: Items | None = None
illusion_application = IllusionApplication(get_paths().game_db)
runtime_ids = UUIDGenerator()


def _run_illusion_action(action, operation_id, user_id, call=None, **payload):
    outcome = illusion_application.execute(
        operation_id=operation_id,
        user_id=str(user_id),
        payload={"action": action, **payload},
    )
    data = dict(outcome.data or {})
    data.setdefault("status", "duplicate" if outcome.replayed else outcome.status)
    data["succeeded"] = outcome.ok
    return SimpleNamespace(**data)

# 定义命令
illusion_start = on_command("幻境寻心", priority=5, block=True)
illusion_choice = on_command("心境试炼", priority=5, block=True)
illusion_reset = on_command("重置幻境", permission=SUPERUSER, priority=5, block=True)
illusion_clear = on_command("清空幻境", permission=SUPERUSER, priority=5, block=True)

async def reset_illusion_data():
    operation_id = f"illusion-scheduler-clear:{runtime_ids.new_id()}"
    illusion_application.clear(operation_id=operation_id, user_id="scheduler", reset_stats=False)
    logger.opt(colors=True).info("<green>幻境寻心玩家数据已重置</green>")

@illusion_start.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """幻境寻心 - 生成幻境或查看结果"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await illusion_start.finish()

    user_id = user_info["user_id"]
    period_key = illusion_application.period_key()
    illusion_info = illusion_application.get_state(
        user_id,
        question_count=len(DEFAULT_QUESTIONS),
        period=period_key,
        legacy_loader=lambda: IllusionData.get_or_create_user_illusion_info(user_id),
    )
    # 检查问题索引是否有效
    if illusion_info["question_index"] is None or illusion_info["question_index"] >= len(DEFAULT_QUESTIONS):
        msg = "幻境寻心功能暂时无法使用，请联系管理员检查问题配置"
        await handle_send(bot, event, msg)
        await illusion_start.finish()
    
    # 检查是否已经参与过今日的幻境
    if illusion_info["today_choice"] is not None:
        question = DEFAULT_QUESTIONS[illusion_info["question_index"]]["question"]
        choice = illusion_info["today_choice"]
        msg = (
            f"【幻境寻心】\n"
            f"今日问题：{question}\n"
            f"你的选择：{choice}\n"
            f"提示：每日 8 点重置，请明日再来。"
        )
        await handle_send(bot, event, msg, md_type="幻境寻心", k1="寻心", v1="幻境寻心", k2="存档", v2="我的修仙信息", k3="帮助", v3="修仙帮助")
        await illusion_start.finish()
    
    # 获取当前问题数据
    question_data = DEFAULT_QUESTIONS[illusion_info["question_index"]]
    question = question_data["question"]
    options = question_data["options"]
    
    # 显示问题和选项
    msg = "【幻境寻心】\n"
    msg += f"今日问题：{question}\n"
    msg += "请选择："
    for i, option in enumerate(options, 1):
        msg += f"\n{i}. {option}"
    msg += "\n操作：心境试炼 数字"
    
    await handle_send(bot, event, msg, md_type="幻境寻心", k1="试炼壹", v1="心境试炼 1", k2="试炼贰", v2="心境试炼 2", k3="试炼叁", v3="心境试炼 3")
    await illusion_start.finish()

def _item_reward_message(choice_count, item_type, name):
    if isinstance(name, str) and name.strip() and not name.startswith("未知") and name not in {"灵石", "修为", "无"}:
        name = build_md_command_link(name, f"查看效果 {name}")
    return f"你的选择是平均派的选择(第{choice_count}位道友)，获得：{item_type}:{name}"


@illusion_choice.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """心境试炼 - 选择幻境"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await illusion_choice.finish()
    
    user_id = user_info["user_id"]
    # 解析选择编号（请求身份的一部分）
    choice_input = args.extract_plain_text().strip()
    try:
        choice_num = int(choice_input)
    except ValueError:
        msg = "请输入有效的数字！"
        await handle_send(bot, event, msg)
        await illusion_choice.finish()

    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"illusion-choice:{event_id}:{user_id}" if event_id else f"illusion-choice:{runtime_ids.new_id()}:{user_id}"
    # 先回放：成功后 today_choice 已写，前置“今日已参与”会挡住同事件重放；随机奖励不可重掷。
    prior = illusion_application.get_result(operation_id)
    if prior is not None and prior.succeeded:
        q_index = prior.question_index
        question_data = DEFAULT_QUESTIONS[q_index] if 0 <= q_index < len(DEFAULT_QUESTIONS) else {"question": "幻境寻心", "explanations": []}
        selected_option = prior.selected_option
        selected_explanation = ""
        if selected_option and question_data.get("options"):
            try:
                idx = question_data["options"].index(selected_option)
                selected_explanation = (question_data.get("explanations") or [""] * (idx + 1))[idx]
            except Exception:
                selected_explanation = "暂无详细解释"
        if prior.exp > 0:
            reward_msg = f"你的选择是少数派的选择(第{prior.choice_count}位道友)，获得修为：{number_to(prior.exp)}点"
        elif prior.stone > 0:
            reward_msg = f"你的选择是多数派的选择(第{prior.choice_count}位道友)，获得灵石：{number_to(prior.stone)}枚"
        elif prior.item_id:
            reward_msg = _item_reward_message(prior.choice_count, prior.item_type, prior.item_name)
        else:
            reward_msg = f"你的选择是平均派的选择(第{prior.choice_count}位道友)，本次未获得物品"
        msg = (
            f"【幻境寻心】\n"
            f"今日问题：{question_data.get('question', '')}\n"
            f"你的选择：{selected_option}\n"
            f"\n【解析】\n{selected_explanation or '暂无详细解释'}\n"
            f"\n【奖励】\n{reward_msg}\n"
            f"\n该选择请求已经处理，无需重复提交。"
        )
        await handle_send(bot, event, msg)
        await illusion_choice.finish()

    period_key = illusion_application.period_key()
    illusion_info = illusion_application.get_state(
        user_id,
        question_count=len(DEFAULT_QUESTIONS),
        period=period_key,
        legacy_loader=lambda: IllusionData.get_or_create_user_illusion_info(user_id),
    )
    
    # 检查问题索引是否有效
    if illusion_info["question_index"] is None or illusion_info["question_index"] >= len(DEFAULT_QUESTIONS):
        msg = "幻境寻心功能暂时无法使用，请联系管理员检查问题配置"
        await handle_send(bot, event, msg)
        await illusion_choice.finish()
    
    # 获取当前问题数据
    question_data = DEFAULT_QUESTIONS[illusion_info["question_index"]]
    options = question_data["options"]
    explanations = question_data.get("explanations", [])
    
    # 检查输入是否有效
    if choice_num < 1 or choice_num > len(options):
        msg = f"请输入有效的选择数字(1-{len(options)})！"
        await handle_send(bot, event, msg, md_type="幻境寻心", k1="试炼壹", v1="心境试炼 1", k2="试炼贰", v2="心境试炼 2", k3="试炼叁", v3="心境试炼 3")
        await illusion_choice.finish()
    
    # 检查是否已经参与过今日的幻境
    if illusion_info["today_choice"] is not None:
        msg = "今日已经参与过幻境寻心，请明日再来！"
        await handle_send(bot, event, msg)
        await illusion_choice.finish()
    
    selected_option = options[choice_num - 1]  # 获取不带数字的选项文本
    selected_explanation = explanations[choice_num - 1] if choice_num - 1 < len(explanations) else "暂无详细解释"

    counts = illusion_application.get_question_stats(
        period=period_key,
        question_index=illusion_info["question_index"],
        option_count=len(options),
        legacy_loader=lambda: IllusionData.get_stats()["question_stats"],
    )
    total_choices = sum(counts)
    
    # 计算当前选择的排名
    sorted_counts = sorted([(i+1, count) for i, count in enumerate(counts)], key=lambda x: -x[1])
    rank_dict = {x[0]: i+1 for i, x in enumerate(sorted_counts)}
    user_rank = rank_dict[choice_num]
    choice_count = counts[choice_num - 1] + 1
    
    # 计算当前选择的占比
    percentage = choice_count / total_choices * 100 if total_choices > 0 else 100
    
    base_weight = 25

    # 根据选择占比确定权重调整
    if percentage < 30:  # 少数派
        exp_weight = base_weight
        stone_weight = base_weight
        item_weight = base_weight + 25
    elif 30 <= percentage <= 70:  # 平均派
        exp_weight = base_weight
        stone_weight = base_weight
        item_weight = base_weight
    else:  # 多数派
        exp_weight = base_weight
        stone_weight = base_weight + 25
        item_weight = base_weight

    # 权重列表和对应的奖励类型
    weights = [exp_weight, stone_weight, item_weight]
    reward_types = ['exp', 'stone', 'item']

    # 根据权重随机选择奖励类型
    selected_reward_type = random.choices(reward_types, weights=weights, k=1)[0]

    stone_reward = 0
    exp_reward = 0
    item_reward = None
    if selected_reward_type == 'exp':  # 修为奖励
        exp_reward = percent_exp_reward(
            user_info["exp"], 0.01, user_info["level"],
            divide_by_three=True, anchor="gap",
        )
    elif selected_reward_type == 'stone':  # 灵石奖励
        stone_reward = int(random.randint(1000000, 10000000) * (1 + min(choice_count * 0.1, 2.0)))
    elif selected_reward_type == 'item':  # 物品奖励
        item_reward = _select_random_item(user_info["level"])

    period_key = illusion_application.period_key()
    choice_result = _run_illusion_action(
        "choose",
        operation_id,
        user_id,
        period=period_key,
        question_index=illusion_info["question_index"],
        choice_index=choice_num - 1,
        selected_option=selected_option,
        stone=stone_reward,
        exp=exp_reward,
        item=item_reward,
        max_goods_num=XiuConfig().max_goods_num,
    )
    if choice_result.status == "duplicate":
        if choice_result.exp > 0:
            reward_msg = f"你的选择是少数派的选择(第{choice_result.choice_count}位道友)，获得修为：{number_to(choice_result.exp)}点"
        elif choice_result.stone > 0:
            reward_msg = f"你的选择是多数派的选择(第{choice_result.choice_count}位道友)，获得灵石：{number_to(choice_result.stone)}枚"
        elif choice_result.item_id:
            reward_msg = _item_reward_message(choice_result.choice_count, choice_result.item_type, choice_result.item_name)
        else:
            reward_msg = f"你的选择是平均派的选择(第{choice_result.choice_count}位道友)，本次未获得物品"
        msg = (
            f"【幻境寻心】\n"
            f"今日问题：{question_data['question']}\n"
            f"你的选择：{choice_result.selected_option or selected_option}\n"
            f"\n【解析】\n{selected_explanation}\n"
            f"\n【奖励】\n{reward_msg}\n"
            f"\n该选择请求已经处理，无需重复提交。"
        )
        await handle_send(bot, event, msg)
        await illusion_choice.finish()
    if choice_result.status == "already_chosen":
        await handle_send(bot, event, "今日已经参与过幻境寻心，请明日再来！")
        await illusion_choice.finish()
    if choice_result.status == "inventory_full":
        await handle_send(bot, event, "背包物品已达上限，本次选择尚未提交。")
        await illusion_choice.finish()
    if choice_result.status == "user_missing":
        await handle_send(bot, event, "幻境寻心失败：未找到角色数据。")
        await illusion_choice.finish()
    if choice_result.status == "state_changed":
        await handle_send(bot, event, result_failure("幻境寻心", choice_result))
        await illusion_choice.finish()

    choice_count = choice_result.choice_count
    if choice_result.exp > 0:
        reward_msg = f"你的选择是少数派的选择(第{choice_count}位道友)，获得修为：{number_to(choice_result.exp)}点"
    elif choice_result.stone > 0:
        reward_msg = f"你的选择是多数派的选择(第{choice_count}位道友)，获得灵石：{number_to(choice_result.stone)}枚"
    elif item_reward:
        reward_msg = _item_reward_message(choice_count, item_reward['level'], item_reward['name'])
    else:
        reward_msg = f"你的选择是平均派的选择(第{choice_count}位道友)，本次未获得物品"

    msg = (
        f"【幻境寻心】\n"
        f"今日问题：{question_data['question']}\n"
        f"你的选择：{selected_option}\n"
        f"\n【解析】\n{selected_explanation}\n"
        f"\n【奖励】\n{reward_msg}\n"
        f"\n提示：每日 8 点重置，请明日再来。"
    )
    update_statistics_value(user_id, "寻心次数")
    await handle_send(bot, event, msg)
    await illusion_choice.finish()

@illusion_reset.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """重置幻境数据(管理员) - 重置玩家数据和问题统计数据"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    
    actor = str(getattr(event, "user_id", "system"))
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or runtime_ids.new_id())
    outcome = _run_illusion_action("reset", f"illusion-reset:{event_id}:{actor}", actor)
    msg = "所有用户的幻境寻心数据和问题统计数据已重置！" if outcome.succeeded else "幻境数据重置失败，请稍后重试。"
    await handle_send(bot, event, msg)
    await illusion_reset.finish()

@illusion_clear.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """清空幻境数据(管理员) - 仅清空玩家数据"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    
    actor = str(getattr(event, "user_id", "system"))
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or runtime_ids.new_id())
    outcome = _run_illusion_action("clear", f"illusion-clear:{event_id}:{actor}", actor)
    msg = "所有用户的幻境寻心数据已清空！" if outcome.succeeded else "幻境玩家数据清空失败，请稍后重试。"
    await handle_send(bot, event, msg)
    await illusion_clear.finish()

def _select_random_item(user_level):
    """Select a random item without mutating inventory."""
    global _items
    if _items is None:
        _items = Items()
    # 随机选择物品类型
    item_types = ["功法", "神通", "药材", "法器", "防具", "身法", "瞳术"]
    item_type = random.choice(item_types)
    if item_type in ["法器", "防具", "辅修功法", "身法", "瞳术"]:
        zx_rank = base_rank(user_level, 16)
    else:
        zx_rank = base_rank(user_level, 5)

    # 获取随机物品
    item_id_list = _items.get_random_id_list_by_rank_and_item_type(zx_rank, item_type)

    # 自定义物品ID列表
    zdyid_list = ["20001", "20005", "20006", "20007", "20010", "20017"]

    # 合并系统生成物品ID与自定义物品ID
    combined_id_list = []
    if item_id_list:
        combined_id_list.extend(item_id_list)
    if zdyid_list:
        combined_id_list.extend(zdyid_list)

    if not combined_id_list:
        return None

    item_id = random.choice(combined_id_list)
    item_info = _items.get_data_by_item_id(item_id)

    if item_info is None:
        return None

    return {
        "id": int(item_id),
        "name": item_info["name"],
        "type": item_info["type"],
        "amount": 1,
        "level": item_info.get("level", "特殊道具"),
    }
