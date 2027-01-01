from ....adapters.nonebot.cooldown import assign_bot, Cooldown
from types import SimpleNamespace
from ....adapters.nonebot.framework import CommandArg
from ....adapters.nonebot.matchers import on_command
from ....adapters.nonebot.command_guard import guard_command, result_failure
from ....infrastructure.config.main import XiuConfig
from ....core.quantity import parse_quantity
from ....infrastructure.database.game_storage import XiuxianDateManage
from ....adapters.nonebot.event_bridge import (
    Bot,
    GROUP,
    Message,
    GroupMessageEvent,
    PrivateMessageEvent,
    MessageSegment
)
from ....infrastructure.config.item_catalog import Items
from ....infrastructure.config.main import convert_rank
from ...back.presentation.back_util import get_item_msg
from ....adapters.nonebot.player_checks import check_user
from ....infrastructure.messaging.text_image import get_msg_pic
from ....core.number_format import number_to
from ....adapters.nonebot.message_helpers import handle_send
from ....adapters.nonebot.message_helpers import send_help_message
from ...back.presentation.back_util import check_equipment_use_msg
from ....paths import get_paths
from ..application import FusionApplication
from ....infrastructure.ids import UUIDGenerator
from ....infrastructure.random_source import SystemRandom
import random
import time

_items_instance = None
_sql_message_instance = None
fusion_application = FusionApplication(get_paths().game_db)
runtime_ids = UUIDGenerator()
runtime_random = SystemRandom()


def _sql_message():
    global _sql_message_instance
    if _sql_message_instance is None:
        _sql_message_instance = XiuxianDateManage()
    return _sql_message_instance


def _items():
    """Load the shared item catalog only when a fusion command needs it."""
    global _items_instance
    if _items_instance is None:
        _items_instance = Items()
    return _items_instance

# 合成必定成功ID列表
FIXED_SUCCESS_IDS = [7084]

fusion_item = on_command('合成', priority=16, block=True)
force_fusion = on_command('强行合成', priority=15, block=True)
fusion_help = on_command("合成帮助", priority=15, block=True)
available_fusion = on_command('查看可合成物品', aliases={"查看合成"}, priority=24, block=True)

fusion_help_text = """
**合成帮助**
---
- 合成 物品名 [数量]
> 合成一个或批量合成指定物品
- 查看可合成物品 [物品名可选]
> 查看当前可合成物品及相关信息
""".strip()

@fusion_help.handle(parameterless=[Cooldown(cd_time=0)])
async def fusion_help_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await fusion_help.finish()
        
    msg = fusion_help_text

    await send_help_message(bot, event, msg, k1="查看", v1="查看可合成物品", k2="合成", v2="合成", k3="背包", v3="我的背包")
    await fusion_help.finish()

@fusion_item.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("合成")
async def fusion_item_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await fusion_item.finish()

    user_id = user_info['user_id']
    args_str = args.extract_plain_text().strip()
    item_name, quantity = parse_fusion_args(args_str)
    if quantity is None:
        await handle_send(bot, event, f"合成数量必须是正整数，每次最多{XiuConfig().max_goods_num}次！", md_type="合成")
        await fusion_item.finish()
    
    equipment_id, equipment = _items().get_data_by_item_name(item_name)
    if equipment is None:
        msg = f"未找到可合成的物品：{item_name}"
        await handle_send(bot, event, msg, md_type="合成", k1="查看", v1="查看可合成物品", k2="合成", v2="合成", k3="背包", v3="我的背包")
        await fusion_item.finish()
    
    # 检查是否是必定成功ID，如果是则跳过福缘石检测
    if int(equipment_id) not in FIXED_SUCCESS_IDS or str(equipment['type']) != "特殊道具":
        # 检查是否有福缘石
        back_msg = _sql_message().get_back_msg(user_id) or []
        has_protection = False
        for back in back_msg:
            if back['goods_id'] == 20006 and back['goods_num'] > 0:
                has_protection = True
                break
        
        if not has_protection:
            msg = "道友没有福缘石，合成失败可能会损失材料！\n使用【强行合成】命令确认操作。"
            await handle_send(bot, event, msg, md_type="合成", k1="查看", v1="查看可合成物品", k2="合成", v2="合成", k3="背包", v3="我的背包")
            await fusion_item.finish()
    
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"fusion:{event_id}:{user_id}" if event_id else f"fusion:{user_id}:{runtime_ids.new_id()}"
    success, msg = await general_fusion(user_id, equipment_id, equipment, operation_id, quantity)
    await handle_send(bot, event, msg, md_type="合成", k1="查看", v1="查看可合成物品", k2="合成", v2="合成", k3="背包", v3="我的背包")
    await fusion_item.finish()

@force_fusion.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("合成")
async def force_fusion_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await force_fusion.finish()

    user_id = user_info['user_id']
    args_str = args.extract_plain_text().strip()
    item_name, quantity = parse_fusion_args(args_str)
    if quantity is None:
        await handle_send(bot, event, f"合成数量必须是正整数，每次最多{XiuConfig().max_goods_num}次！", md_type="合成")
        await force_fusion.finish()
    
    equipment_id, equipment = _items().get_data_by_item_name(item_name)
    if equipment is None:
        msg = f"未找到可合成的物品：{item_name}"
        await handle_send(bot, event, msg, md_type="合成", k1="查看", v1="查看可合成物品", k2="合成", v2="合成", k3="背包", v3="我的背包")
        await force_fusion.finish()
    
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"force-fusion:{event_id}:{user_id}" if event_id else f"force-fusion:{user_id}:{runtime_ids.new_id()}"
    success, msg = await general_fusion(user_id, equipment_id, equipment, operation_id, quantity)
    await handle_send(bot, event, msg, md_type="合成", k1="查看", v1="查看可合成物品", k2="合成", v2="合成", k3="背包", v3="我的背包")
    await force_fusion.finish()

def parse_fusion_args(args_str):
    parts = str(args_str).rsplit(maxsplit=1)
    if len(parts) == 2:
        # 数字尾缀是数量，不因位数过长而误当成物品名。
        raw = parts[1]
        if raw.lstrip("+-")[:1].isdigit():
            return parts[0].strip(), parse_quantity(raw, XiuConfig().max_goods_num)
    return str(args_str).strip(), 1


async def general_fusion(user_id, equipment_id, equipment, operation_id, quantity=1):
    """
    合成函数
    :param user_id: 用户ID
    :param equipment_id: 装备ID
    :param equipment: 装备信息
    :return: (成功与否, 消息)
    """
    quantity = int(quantity)
    maximum = XiuConfig().max_goods_num
    if not 1 <= quantity <= maximum:
        return False, f"合成数量必须是正整数，每次最多{maximum}次！"
    # 先回放：成功后 limit/库存变化会挡住同事件幂等。
    if quantity == 1:
        prior = fusion_application.apply_result(operation_id)
        if prior is not None and prior.succeeded:
            if prior.successful:
                item_type = equipment.get('type', '物品')
                return True, f"道友成功合成了{item_type}: {equipment['name']}！！\n该合成请求已经处理，无需重复提交。"
            if prior.protected:
                return False, "合成失败！幸好使用了福缘石，材料没有损失。\n该合成请求已经处理，无需重复提交。"
            return False, "合成失败！材料已消耗。\n该合成请求已经处理，无需重复提交。"
    else:
        prior_batch = fusion_application.repository.batch_result(operation_id)
        if prior_batch is not None and prior_batch.succeeded:
            consumed_failures = prior_batch.failed_count - prior_batch.protected_count
            return prior_batch.successful_count > 0, (
                f"批量合成完成：共 {quantity} 次，成功 {prior_batch.successful_count} 次，"
                f"失败 {prior_batch.failed_count} 次；福缘石保护 {prior_batch.protected_count} 次，"
                f"损失材料 {consumed_failures} 次。\n该合成请求已经处理，无需重复提交。"
            )

    user_info = _sql_message().get_user_info_with_id(user_id)
    back_msg = _sql_message().get_back_msg(user_id) or []
    goods_rows = {}
    for back in back_msg:
        goods_rows.setdefault(back['goods_id'], []).append(back)
    
    fusion_info = equipment.get('fusion', None)
    if not fusion_info:
        return False, f"{equipment['name']} 不是一件可以合成的物品！"
    
    # 检查限制
    limit = fusion_info.get('limit', None)
    if limit is not None:
        current_amount = 0
        target_rows = goods_rows.get(int(equipment_id), ())
        if target_rows:
            current_amount = target_rows[0]['goods_num']
        if current_amount >= limit or current_amount + quantity > limit:
            return False, f"道友的背包中已有足够数量的 {equipment['name']}，无法再次合成！"
    
    # 检查境界
    required_rank = fusion_info.get('need_rank', '江湖好手')
    if convert_rank(user_info['level'])[0] > convert_rank(required_rank)[0]:
        return False, f"道友的境界不足，合成 {equipment['name']} 需要达到 {required_rank}！"
    
    # 检查修为
    if user_info['exp'] < int(fusion_info.get('need_exp', 0)):
        return False, f"道友的修为不足，合成 {equipment['name']} 需要修为 {int(fusion_info.get('need_exp', 0))}！"
    
    # 检查灵石（0 成本配方不校验，避免负灵石玩家被误拦）
    total_stone = int(fusion_info.get('need_stone', 0)) * quantity
    if total_stone > 0 and user_info['stone'] < total_stone:
        return False, f"道友的灵石不足，合成 {quantity} 个 {equipment['name']} 最多需要 {number_to(total_stone)} 枚灵石呢！"
    
    # 检查材料（合成可用绑定；装备已穿戴的1件不可用）
    needed_items = fusion_info.get('need_item', {})
    missing_items = []
    for item_id, amount_per_attempt in needed_items.items():
        amount_needed = int(amount_per_attempt) * quantity
        total_amount = 0
        for back in goods_rows.get(int(item_id), ()):
            if back['goods_type'] == "装备":
                is_equipped = check_equipment_use_msg(user_id, back['goods_id'], back_item=back)
                available_num = back['goods_num'] - (1 if is_equipped else 0)
            else:
                available_num = back['goods_num']
            total_amount += max(0, available_num)
        
        if total_amount < amount_needed:
            missing_items.append((item_id, amount_needed - total_amount))
    
    if missing_items:
        missing_names = []
        for item_id, amount_needed in missing_items:
            material_info = _items().get_data_by_item_id(int(item_id))
            if material_info:
                actual_missing = amount_needed
                material_rows = goods_rows.get(int(item_id), ())
                if material_rows:
                    back = material_rows[0]
                    if back['goods_type'] == "装备":
                        is_equipped = check_equipment_use_msg(user_id, back['goods_id'], back_item=back)
                        available_num = back['goods_num'] - (1 if is_equipped else 0)
                    else:
                        available_num = back['goods_num']
                    actual_missing = max(0, amount_needed - available_num)
                
                if actual_missing > 0:
                    missing_names.append(f"{actual_missing} 个 {material_info['name']}")
        
        if missing_names:
            return False, "道友还缺少：\n" + "\n".join(missing_names)
    
    guaranteed = int(equipment_id) in FIXED_SUCCESS_IDS or str(equipment['type']) == "特殊道具"
    outcomes = tuple(guaranteed or runtime_random.randint(1, 100) <= 30 for _ in range(quantity))
    reserved_items = {}
    for item_id in needed_items:
        material_rows = goods_rows.get(int(item_id), ())
        item_info = material_rows[0] if material_rows else None
        if item_info and item_info['goods_type'] == "装备" and check_equipment_use_msg(
            user_id, int(item_id), back_item=item_info
        ):
            reserved_items[int(item_id)] = 1
    if quantity == 1:
        outcome = fusion_application.apply(
            operation_id=operation_id, user_id=user_id,
            need_stone=int(fusion_info.get('need_stone', 0)), needed_items=needed_items,
            equipment_id=equipment_id, equipment_name=equipment['name'], equipment_type=equipment['type'],
            successful=outcomes[0], protection_item_id=None if guaranteed else 20006,
            reserved_items=reserved_items, max_goods_num=XiuConfig().max_goods_num,
        )
        result = SimpleNamespace(**dict(outcome.data or {}))
        result.status = "duplicate" if outcome.ok and outcome.replayed else (outcome.data or {}).get("status", outcome.code or outcome.status)
        result.succeeded = outcome.ok
        if result.status == "duplicate":
            if result.successful:
                item_type = equipment.get('type', '物品')
                return True, f"道友成功合成了{item_type}: {equipment['name']}！！\n该合成请求已经处理，无需重复提交。"
            if result.protected:
                return False, "合成失败！幸好使用了福缘石，材料没有损失。\n该合成请求已经处理，无需重复提交。"
            return False, "合成失败！材料已消耗。\n该合成请求已经处理，无需重复提交。"
        if not result.succeeded:
            status_messages = {
                "stone_insufficient": "灵石不足，本次合成未结算。",
                "item_insufficient": "材料不足，本次合成未结算。",
                "user_missing": "未找到修仙数据，本次合成未结算。",
                "inventory_full": "成品将超过背包上限，本次合成未结算。",
            }
            return False, result_failure("合成", result, messages=status_messages)
        if result.successful:
            item_type = equipment.get('type', '物品')
            return True, f"道友成功合成了{item_type}: {equipment['name']}！！"
        if result.protected:
            return False, "合成失败！幸好使用了福缘石，材料没有损失。"
        return False, "合成失败！材料已消耗。"

    batch_outcome = fusion_application.apply_batch(
        operation_id=operation_id, user_id=user_id,
        need_stone=int(fusion_info.get('need_stone', 0)), needed_items=needed_items,
        equipment_id=equipment_id, equipment_name=equipment['name'], equipment_type=equipment['type'],
        outcomes=outcomes, protection_item_id=None if guaranteed else 20006,
        reserved_items=reserved_items, max_goods_num=XiuConfig().max_goods_num, target_limit=limit,
    )
    batch_data = dict(batch_outcome.data or {})
    result = SimpleNamespace(**batch_data)
    result.status = "duplicate" if batch_outcome.ok and batch_outcome.replayed else (batch_outcome.data or {}).get("status", batch_outcome.code or batch_outcome.status)
    result.succeeded = batch_outcome.ok
    if result.status == "duplicate":
        consumed_failures = result.failed_count - result.protected_count
        return result.successful_count > 0, (
            f"批量合成完成：共 {quantity} 次，成功 {result.successful_count} 次，"
            f"失败 {result.failed_count} 次；福缘石保护 {result.protected_count} 次，"
            f"损失材料 {consumed_failures} 次。\n该合成请求已经处理，无需重复提交。"
        )
    if not result.succeeded:
        status_messages = {
            "stone_insufficient": "灵石不足，批量合成未结算。",
            "item_insufficient": "材料不足，批量合成未结算。",
            "inventory_full": "成品数量将超过背包上限，批量合成未结算。",
            "user_missing": "未找到修仙数据，批量合成未结算。",
        }
        return False, result_failure("批量合成", result, messages=status_messages)
    consumed_failures = result.failed_count - result.protected_count
    return result.successful_count > 0, (
        f"批量合成完成：共 {quantity} 次，成功 {result.successful_count} 次，"
        f"失败 {result.failed_count} 次；福缘石保护 {result.protected_count} 次，"
        f"损失材料 {consumed_failures} 次。"
    )

@available_fusion.handle(parameterless=[Cooldown(cd_time=0)])
async def available_fusion_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    args_str = args.extract_plain_text().strip()
    
    # 获取所有可合成物品
    all_fusion_items = []
    for item_id, item_info in _items().items.items():
        if 'fusion' in item_info:
            all_fusion_items.append({
                'id': item_id,
                'name': item_info['name'],
                'type': item_info.get('type', '未知'),
                'item_type': item_info.get('item_type', '未知'),
                'info': item_info
            })
    
    if not all_fusion_items:
        msg = "目前没有可合成的物品。"
        await handle_send(bot, event, msg, md_type="合成", k1="查看", v1="查看可合成物品", k2="合成", v2="合成", k3="背包", v3="我的背包")
        await available_fusion.finish()
    
    # 检查参数是否为数字（分页请求）
    is_page_request = args_str.isdigit()
    page_num = int(args_str) if is_page_request else 1
    
    # 无参数或参数为数字：显示分页列表
    if not args_str or is_page_request:
        # 按类型分组，优先使用item_type，不存在时使用type
        items_by_type = {}
        for item in all_fusion_items:
            # 优先使用item_type，不存在时使用type
            category = item['item_type'] if item['item_type'] != '未知' else item['type']
            if category not in items_by_type:
                items_by_type[category] = []
            items_by_type[category].append(item)
        
        # 按类型名称排序
        sorted_categories = sorted(items_by_type.keys())
        total_pages = (len(sorted_categories) + 1) // 2  # 每页2个类型
        
        # 检查请求的页数是否有效
        if page_num < 1 or page_num > total_pages:
            msg = f"页码无效，请输入1-{total_pages}之间的数字"
            await handle_send(bot, event, msg, md_type="合成", k1="查看", v1="查看可合成物品", k2="合成", v2="合成", k3="背包", v3="我的背包")
            await available_fusion.finish()
        
        # 获取当前页的类型
        start_idx = (page_num - 1) * 2
        end_idx = start_idx + 2
        current_categories = sorted_categories[start_idx:end_idx]
        
        # 构建消息
        msg_parts = [f"【可合成物品】第{page_num}/{total_pages}页"]
        
        for category in current_categories:
            msg_parts.append(f"\n【{category}】")
            for item in items_by_type[category]:
                msg_parts.append(f"• {item['name']}")
        
        msg_parts.append("\n【查看可合成物品 页数】")
        msg_parts.append("【查看可合成物品 物品名/类型】")
        
        await handle_send(bot, event, "\n".join(msg_parts), md_type="合成", k1="查看", v1="查看可合成物品", k2="合成", v2="合成", k3="背包", v3="我的背包")
        await available_fusion.finish()
    
    # 有参数且不是数字：匹配物品名、类型和物品类型
    matched_items = []
    for item in all_fusion_items:
        # 检查是否匹配物品名、类型或物品类型
        if (args_str.lower() in item['name'].lower() or 
            args_str.lower() == item['type'].lower() or 
            args_str.lower() == item['item_type'].lower()):
            matched_items.append(item)
    
    if not matched_items:
        msg = f"未找到匹配【{args_str}】的可合成物品"
        await handle_send(bot, event, msg, md_type="合成", k1="查看", v1="查看可合成物品", k2="合成", v2="合成", k3="背包", v3="我的背包")
        await available_fusion.finish()
    
    # 如果匹配的是类型，显示该类型下的所有物品
    if any(args_str.lower() == item['type'].lower() or 
           args_str.lower() == item['item_type'].lower() 
           for item in matched_items):
        # 构建类型筛选结果消息
        type_name = args_str
        msg_parts = [f"【{type_name}】"]
        
        for item in matched_items:
            fusion_info = item['info']['fusion']            
            msg_parts.append(f"\n• {item['name']}")
        
        msg_parts.append("\n【查看可合成物品 物品名】")
        
        await handle_send(bot, event, "\n".join(msg_parts), md_type="合成", k1="查看", v1="查看可合成物品", k2="合成", v2="合成", k3="背包", v3="我的背包")
        await available_fusion.finish()
    
    # 如果匹配多个物品名，显示列表
    if len(matched_items) > 1:
        msg_parts = [f"【找到多个匹配】{args_str}"]
        for item in matched_items:
            msg_parts.append(f"• {item['name']}")
        msg_parts.append("\n请使用更精确的名称查看详细信息")
        
        await handle_send(bot, event, "\n".join(msg_parts), md_type="合成", k1="查看", v1="查看可合成物品", k2="合成", v2="合成", k3="背包", v3="我的背包")
        await available_fusion.finish()
    
    # 显示单个物品的详细信息
    item = matched_items[0]
    item_id = item['id']
    fusion_info = item['info']['fusion']
    
    # 构建详细信息
    msg_parts = [f"【{item['name']} 合成信息】"]
    msg_parts.append(f"物品ID: {item_id}")
    msg_parts.append(f"类型: {item['type']}")
    if item.get('item_type') and item['item_type'] != '未知':
        msg_parts.append(f"物品类型: {item['item_type']}")
    
    # 合成要求
    msg_parts.append("\n【合成要求】")
    need_rank = fusion_info.get('need_rank', '无要求')
    need_exp = number_to(int(fusion_info.get('need_exp', 0)))
    need_stone = number_to(int(fusion_info.get('need_stone', 0)))
    
    msg_parts.append(f"境界: {need_rank}")
    if int(fusion_info.get('need_exp', 0)) > 0:
        msg_parts.append(f"修为: {need_exp}")
    if int(fusion_info.get('need_stone', 0)) > 0:
        msg_parts.append(f"灵石: {need_stone}")
    
    # 材料要求
    need_items = fusion_info.get('need_item', {})
    if need_items:
        msg_parts.append("\n【所需材料】")
        for material_id, amount in need_items.items():
            material_info = _items().get_data_by_item_id(int(material_id))
            if material_info:
                msg_parts.append(f"• {material_info['name']} x{amount}")
    
    # 数量限制
    limit = fusion_info.get('limit')
    if limit:
        msg_parts.append(f"\n【数量限制】")
        msg_parts.append(f"最多可合成: {limit}个")
    
    # 成功率信息
    if int(item_id) in FIXED_SUCCESS_IDS or str(item['type']) == "特殊道具":
        msg_parts.append("\n【成功率】")
        msg_parts.append("必定成功")
    else:
        msg_parts.append("\n【成功率】")
        msg_parts.append("30%成功率")
        msg_parts.append("(失败会消耗材料，使用福缘石可避免损失)")
    
    await handle_send(bot, event, "\n".join(msg_parts), md_type="合成", k1="查看", v1="查看可合成物品", k2="合成", v2="合成", k3="背包", v3="我的背包")
    await available_fusion.finish()
