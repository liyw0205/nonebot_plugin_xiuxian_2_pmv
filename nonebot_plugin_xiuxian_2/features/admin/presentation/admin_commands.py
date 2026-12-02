try:
    import ujson as json
except ImportError:
    import json
import re
import os
import random
import asyncio
from types import SimpleNamespace
from pathlib import Path
from typing import Any, Dict, List
from ....paths import get_paths
from ...admin_asset.application import AdminAssetApplication
from ...admin_asset.root_repository import AdminRootChangeSqlRepository
from ..application import AdminApplication
from ..config_application import AdminConfigApplication
from ..impersonation_application import AdminImpersonationApplication
from ..id_swap_repository import AdminIdSwapSqlRepository
from ..id_update_repository import AdminIdUpdateSqlRepository
from ..qqid_application import AdminQqidApplication
from ..qqid_candidate_repository import AdminQqidCandidateRepository
from ..qqid_batch_repository import AdminQqidBatchRepository
from ...base.application import BaseApplication
from ...work.admin_refresh_reset_application import WorkAdminRefreshResetApplication
from nonebot.typing import T_State
from nonebot.permission import SUPERUSER
from nonebot.exception import MatcherException, ProcessException
from nonebot.log import logger
from ....adapters.nonebot.command_guard import result_failure, report_exception, guard_command
from ....bootstrap.legacy import register_legacy_startup
from nonebot.params import CommandArg
from nonebot import require, get_bot
from ....adapters.nonebot.matchers import on_command

from ....adapters.nonebot.event_bridge import (
    Bot,
    GROUP,
    Message,
    GroupMessageEvent,
    PrivateMessageEvent,
    MessageSegment,
    get_user_id,
    get_at_user_id,
    get_at_user_ids,
    has_at_user,
)
from ....infrastructure.messaging.delivery import delivery_service

from ....adapters.nonebot.broadcast import (
    start_broadcast,
    format_broadcast_status,
    cancel_broadcast,
    clear_broadcast,
)

from ....adapters.nonebot.cooldown import assign_bot, Cooldown
from ....infrastructure.config.game_catalog import jsondata
from ...base.presentation.base_commands import clear_all_xiangyuan
from ...rift.presentation.rift_commands import create_rift
from ....infrastructure.database.game_storage import (
    XiuxianDateManage,
    invalidate_all_user_id_cache_if_initialized,
)
from ....infrastructure.database.id_migration import configure_qqid_application
from ....infrastructure.http.external_api import get_real_id
from ....infrastructure.config.main import XiuConfig, JsonConfig, convert_rank
from ....adapters.nonebot.player_checks import check_user
from ....adapters.nonebot.player_checks import get_user_profile_by_name
from ....core.number_format import number_to
from ....infrastructure.messaging.text_image import get_msg_pic
from ....adapters.nonebot.message_helpers import handle_send
from ....adapters.nonebot.message_helpers import send_msg_handler
from ....adapters.nonebot.markdown import generate_command
from ....adapters.nonebot.message_helpers import send_help_message
from ....adapters.nonebot.message_helpers import parse_page_arg
from ....adapters.nonebot.message_helpers import paginate_text_blocks
from ....adapters.nonebot.message_helpers import build_pagination_buttons
from ....infrastructure.database.player_data_access import invalidate_player_data_cache
from ....infrastructure.scheduler.background_jobs import spawn_admin_job, run_chunked_until_done
from ....infrastructure.config.item_catalog import Items
from ...back.presentation.back_commands import ACCESSORY_BAG_LIMIT, create_accessory_instance
from .admin_helpers import (
    _admin_economy_context, _extract_keyboard_command,
    MarkdownTemplateInputError,
    _parse_keyboard_test_rows,
    fix_mqqapi_inlinecmd_links, parse_markdown_template_args,
    parse_broadcast_duration_and_content,
    parse_clear_broadcast_kind,
)
from ..transaction_service import AdminExpAdjustmentService
from ..transaction_service import AdminItemDestroyService
from ..transaction_service import AdminPlayerStatusResetService
from ..transaction_service import AdminPlayerStatusBatchResetService
from . import command_controls as _command_controls  # noqa: F401
from . import empty_fallback as _empty_fallback  # noqa: F401
from . import event_debug as _event_debug  # noqa: F401
from . import group_welcome as _group_welcome  # noqa: F401

items = Items()
_sql_message_instance = None
_admin_exp_adjustment_service_instance = None
admin_asset_application = AdminAssetApplication(get_paths().game_db)
admin_config_application = AdminConfigApplication()
admin_impersonation_application = AdminImpersonationApplication()
work_admin_refresh_reset_application = WorkAdminRefreshResetApplication(get_paths().game_db)
admin_application = AdminApplication(
    get_paths().game_db,
    id_swap_repository=AdminIdSwapSqlRepository(
        {
            "game_db": get_paths().game_db,
            "impart_db": get_paths().impart_db,
            "trade_db": get_paths().trade_db,
            "player_db": get_paths().player_db,
        },
        get_paths().players,
        invalidate_user_id_cache=invalidate_all_user_id_cache_if_initialized,
        invalidate_player_data_cache=invalidate_player_data_cache,
    ),
    id_update_repository=AdminIdUpdateSqlRepository(
        {
            "game_db": get_paths().game_db,
            "impart_db": get_paths().impart_db,
            "trade_db": get_paths().trade_db,
            "player_db": get_paths().player_db,
        },
        get_paths().players,
        invalidate_user_id_cache=invalidate_all_user_id_cache_if_initialized,
        invalidate_player_data_cache=invalidate_player_data_cache,
    ),
)
admin_qqid_application = AdminQqidApplication(
    AdminQqidCandidateRepository({
        "game_db": get_paths().game_db,
        "impart_db": get_paths().impart_db,
        "trade_db": get_paths().trade_db,
        "player_db": get_paths().player_db,
    }),
    AdminQqidBatchRepository(get_paths().game_db),
    admin_application,
    resolve_id=get_real_id,
    logger=logger,
)
configure_qqid_application(admin_qqid_application)
admin_base_application = BaseApplication(get_paths().game_db, get_paths().player_db)
_admin_item_destroy_service_instance = None
_admin_player_status_reset_service_instance = None
_admin_player_status_batch_reset_service_instance = None


def _sql_message():
    global _sql_message_instance
    if _sql_message_instance is None:
        _sql_message_instance = XiuxianDateManage()
    return _sql_message_instance


@register_legacy_startup
def _reconcile_admin_id_mutations_on_startup():
    swap_report = admin_application.reconcile_user_id_swaps()
    update_report = admin_application.reconcile_user_id_updates()
    if swap_report["pending"] or update_report["pending"]:
        logger.warning(
            "管理员 ID变更待恢复：swap(recovered={}, pending={}, failed={}), "
            "update(recovered={}, pending={}, failed={})".format(
                swap_report["recovered"], swap_report["pending"], swap_report["failed"],
                update_report["recovered"], update_report["pending"], update_report["failed"],
            )
        )


def _admin_player_status_reset_service():
    global _admin_player_status_reset_service_instance
    if _admin_player_status_reset_service_instance is None:
        _admin_player_status_reset_service_instance = AdminPlayerStatusResetService(
            get_paths().game_db
        )
    return _admin_player_status_reset_service_instance


def _admin_player_status_batch_reset_service():
    global _admin_player_status_batch_reset_service_instance
    if _admin_player_status_batch_reset_service_instance is None:
        _admin_player_status_batch_reset_service_instance = AdminPlayerStatusBatchResetService(
            get_paths().game_db,
            _admin_player_status_reset_service(),
        )
    return _admin_player_status_batch_reset_service_instance


def _admin_exp_adjustment_service():
    global _admin_exp_adjustment_service_instance
    if _admin_exp_adjustment_service_instance is None:
        _admin_exp_adjustment_service_instance = AdminExpAdjustmentService(get_paths().game_db)
    return _admin_exp_adjustment_service_instance


def _admin_item_destroy_service():
    global _admin_item_destroy_service_instance
    if _admin_item_destroy_service_instance is None:
        _admin_item_destroy_service_instance = AdminItemDestroyService(get_paths().game_db)
    return _admin_item_destroy_service_instance


def _admin_operation_id(event, action: str, user_id: str) -> str:
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    return f"admin-{action}:{event_id or __import__('time').time_ns()}:{user_id}"


async def _broadcast_admin_announcement(bot, event, message: str) -> None:
    enabled_groups = JsonConfig().get_enabled_groups()
    current_group = str(getattr(event, "group_id", ""))
    for group_id in enabled_groups:
        if str(group_id) == current_group:
            continue
        try:
            if XiuConfig().img:
                picture = await get_msg_pic(message)
                await delivery_service.send_to_group(bot, group_id, MessageSegment.image(picture))
            else:
                await delivery_service.send_to_group(bot, group_id, message)
        except Exception as exc:
            logger.debug(f"全服灵石广播到群 {group_id} 失败：{exc}")


def _destroy_admin_item(event, user_id, goods_id, item_info, quantity, expected_quantity, target_name):
    operation_id = _admin_operation_id(event, "item-destroy", user_id)
    outcome = admin_asset_application.destroy_item(
        operation_id=operation_id, operator_id=str(get_user_id(event) or "unknown"),
        user_id=str(user_id), item_id=goods_id, item_name=item_info["name"],
        item_type=item_info.get("type", ""), quantity=quantity,
        expected_quantity=expected_quantity, target_name=target_name,
    )
    return SimpleNamespace(**{**dict(outcome.data or {}), "status": outcome.status, "succeeded": outcome.ok})


def _adjust_admin_exp(event, user_id, expected_exp, delta, target_name):
    operation_id = _admin_operation_id(event, "exp-adjust", str(user_id))
    outcome = admin_asset_application.adjust_exp(
        operation_id=operation_id, operator_id=str(get_user_id(event) or "unknown"),
        user_id=str(user_id), expected_exp=expected_exp, requested_delta=delta,
        target_name=target_name,
    )
    return SimpleNamespace(**{**dict(outcome.data or {}), "status": outcome.status, "succeeded": outcome.ok})


def _adjust_admin_level(event, user_id, expected_state, level, power, spend, root_rate):
    operation_id = _admin_operation_id(event, "level-change", str(user_id))
    outcome = admin_asset_application.change_level(
        operation_id=operation_id, operator_id=str(get_user_id(event) or "unknown"),
        user_id=str(user_id), expected_snapshot=expected_state, new_level=level,
        new_exp=power, level_spend=spend, root_rate=root_rate,
    )
    return SimpleNamespace(**{**dict(outcome.data or {}), "status": outcome.status, "succeeded": outcome.ok})


def _adjust_admin_root(event, user_id, expected_state, root_id, spend, root_rate):
    operation_id = _admin_operation_id(event, "root-change", str(user_id))
    outcome = admin_asset_application.change_root(
        operation_id=operation_id, operator_id=str(get_user_id(event) or "unknown"),
        user_id=str(user_id), expected_snapshot=expected_state, root_id=root_id,
        level_spend=spend, new_root_rate=root_rate,
    )
    return SimpleNamespace(**{**dict(outcome.data or {}), "status": outcome.status, "succeeded": outcome.ok})


def _grant_admin_accessory(
    event,
    user_id: str,
    item_id: int,
    item_name: str,
    quality: int,
    quantity: int,
    target_name: str,
):
    outcome = admin_asset_application.adjust_accessory(
        operation_id=_admin_operation_id(event, "accessory-grant", user_id), operator_id=str(get_user_id(event) or "unknown"),
        user_id=user_id, action="grant", item_id=item_id, item_name=item_name, quantity=quantity,
        target_name=target_name, player_database=get_paths().player_db, quality=quality,
        max_accessories=ACCESSORY_BAG_LIMIT,
        create_accessory=lambda: create_accessory_instance(item_id, quality),
    )
    return SimpleNamespace(**dict(outcome.data or {}))


def _grant_admin_item(event, user_id, item_id, item_name, item_type, quantity, expected_quantity, max_goods_num, target_name):
    outcome = admin_asset_application.grant_item(
        operation_id=_admin_operation_id(event, "item-grant", str(user_id)),
        operator_id=str(get_user_id(event) or "unknown"),
        user_id=str(user_id),
        item_id=int(item_id),
        item_name=str(item_name),
        item_type=str(item_type),
        quantity=int(quantity),
        expected_quantity=int(expected_quantity),
        max_goods_num=int(max_goods_num),
        target_name=str(target_name),
    )
    data = outcome.data or {}
    return SimpleNamespace(
        status=str(data.get("status") or outcome.status),
        previous_quantity=int(data.get("previous_quantity") or 0),
        final_quantity=int(data.get("final_quantity") or 0),
        granted_quantity=int(data.get("granted_quantity") or 0),
    )


def _destroy_admin_accessory(
    event,
    user_id: str,
    item_id: int,
    item_name: str,
    quantity: int,
    target_name: str,
):
    outcome = admin_asset_application.adjust_accessory(
        operation_id=_admin_operation_id(event, "accessory-destroy", user_id), operator_id=str(get_user_id(event) or "unknown"),
        user_id=user_id, action="destroy", item_id=item_id, item_name=item_name, quantity=quantity,
        target_name=target_name, player_database=get_paths().player_db,
    )
    return SimpleNamespace(**dict(outcome.data or {}))


gm_command = on_command("神秘力量", permission=SUPERUSER, priority=10, block=True)
adjust_exp_command = on_command("修为调整", permission=SUPERUSER, priority=10, block=True)
gmm_command = on_command("轮回力量", permission=SUPERUSER, priority=10, block=True)
ccll_command = on_command("传承力量", permission=SUPERUSER, priority=10, block=True)
zaohua_xiuxian = on_command('造化力量', permission=SUPERUSER, priority=15, block=True)
cz = on_command('创造力量', permission=SUPERUSER, priority=15, block=True)
hmll = on_command("毁灭力量", permission=SUPERUSER, priority=6, block=True)
restate = on_command("重置状态", permission=SUPERUSER, priority=12, block=True)
set_xiuxian = on_command("启用修仙功能", aliases={'禁用修仙功能'}, permission=SUPERUSER, priority=5, block=True)
set_private_chat = on_command("启用私聊功能", aliases={'禁用私聊功能'}, permission=SUPERUSER, priority=5, block=True)
set_auto_root = on_command("开启自动灵根", aliases={'关闭自动灵根'}, permission=SUPERUSER, priority=5, block=True)
set_auto_sect_name = on_command("启用自动宗名", aliases={'禁用自动宗名'}, permission=SUPERUSER, priority=5, block=True)
super_help = on_command("修仙手册", aliases={"修仙管理"}, permission=SUPERUSER, priority=15, block=True)
xiuxian_updata_level = on_command('修仙适配', permission=SUPERUSER, priority=15, block=True)
clear_xiangyuan = on_command("清空仙缘", permission=SUPERUSER, priority=5, block=True)
xiuxian_novice = on_command('重置新手礼包', permission=SUPERUSER, priority=15,block=True)
create_new_rift = on_command("生成秘境", permission=SUPERUSER, priority=6, block=True)
do_work_cz = on_command("重置悬赏令", permission=SUPERUSER, priority=6, block=True)
training_reset = on_command("重置历练", permission=SUPERUSER, priority=6, block=True)
boss_reset = on_command("重置世界BOSS", permission=SUPERUSER, priority=6, block=True)
tower_reset = on_command("重置通天塔", permission=SUPERUSER, priority=5, block=True)
items_refresh = on_command("重载items", permission=SUPERUSER, priority=5, block=True)
blackhouse = on_command("小黑屋", permission=SUPERUSER, priority=10, block=True)
unblackhouse = on_command("解除小黑屋", aliases={"放出小黑屋", "解禁"}, permission=SUPERUSER, priority=10, block=True)
view_blackhouse = on_command("查看小黑屋", aliases={"小黑屋列表"}, permission=SUPERUSER, priority=10, block=True)
impersonate_user_command = on_command("用户伪装", permission=SUPERUSER, priority=5, block=True)
dm_command = on_command("dm", permission=SUPERUSER, priority=5, block=True)
keyboard_test_cmd = on_command("按钮测试", permission=SUPERUSER, priority=5, block=True)
at_test_cmd = on_command("艾特测试", permission=SUPERUSER, priority=5, block=True)
admin_rename_cmd = on_command("易名", permission=SUPERUSER, priority=5, block=True)
migrate_qqid_cmd = on_command("转换QQID", permission=SUPERUSER, priority=5, block=True)
update_id_cmd = on_command("ID更新", permission=SUPERUSER, priority=5, block=True)
swap_id_cmd = on_command("ID交换", permission=SUPERUSER, priority=5, block=True)
group_broadcast_cmd = on_command("群聊广播", permission=SUPERUSER, priority=5, block=True)
private_broadcast_cmd = on_command("私聊广播", permission=SUPERUSER, priority=5, block=True)
global_broadcast_cmd = on_command("全局广播", permission=SUPERUSER, priority=5, block=True)
view_broadcast_cmd = on_command(
    "查看广播",
    aliases={"广播列表"},
    permission=SUPERUSER,
    priority=5,
    block=True
)

cancel_broadcast_cmd = on_command(
    "取消广播",
    permission=SUPERUSER,
    priority=5,
    block=True
)

clear_broadcast_cmd = on_command(
    "清空广播",
    aliases={"清除广播"},
    permission=SUPERUSER,
    priority=5,
    block=True
)

broadcast_help_cmd = on_command(
    "广播帮助",
    aliases={"广播说明", "广播指令"},
    permission=SUPERUSER,
    priority=5,
    block=True
)


@at_test_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def at_test_cmd_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """测试通用艾特解析"""
    bot, _ = await assign_bot(bot=bot, event=event)
    at_ids = get_at_user_ids(args)
    if not at_ids:
        await handle_send(bot, event, "无艾特\n艾特ID列表：[]")
        return

    lines = ["有艾特", "艾特ID列表："]
    lines.extend(f"{index}. {user_id}" for index, user_id in enumerate(at_ids, 1))
    if len(at_ids) > 25:
        lines.append(f"按钮仅生成前25个，共识别{len(at_ids)}个")

    button_ids = at_ids[:25]
    rows = [
        [(str(index), user_id) for index, user_id in enumerate(button_ids[start:start + 5], start + 1)]
        for start in range(0, len(button_ids), 5)
    ]

    msg = "\n".join(lines)
    try:
        await delivery_service.reply(bot, event, MessageSegment.markdown_keyboard(bot, msg, rows))
    except Exception as e:
        logger.error(f"艾特测试按钮发送失败 ({type(e).__name__})")
        await handle_send(bot, event, msg)


@admin_rename_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def admin_rename_cmd_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """管理员修改用户道号：易名 旧道号 新道号 / 易名 @用户 新道号"""
    bot, _ = await assign_bot(bot=bot, event=event)
    arg_list = args.extract_plain_text().strip().split()
    at_user_id = get_at_user_id(args)

    if at_user_id:
        if not arg_list:
            await handle_send(bot, event, "用法：易名 @用户 新道号")
            return
        target_user = _sql_message().get_user_info_with_id(at_user_id)
        new_name = arg_list[-1]
    else:
        if len(arg_list) < 2:
            await handle_send(bot, event, "用法：易名 旧道号 新道号\n或：易名 @用户 新道号")
            return
        old_name, new_name = arg_list[0], arg_list[1]
        target_user = _sql_message().get_user_info_with_name(old_name)

    new_name = new_name.strip()
    if not target_user:
        await handle_send(bot, event, "未找到目标用户（请确认旧道号或艾特用户已踏入修仙界）")
        return

    old_name = str(target_user.get("user_name", ""))
    target_user_id = str(target_user.get("user_id", ""))

    if not new_name:
        await handle_send(bot, event, "新道号不能为空")
        return

    if len(new_name) > 7:
        await handle_send(bot, event, "道号长度不能超过7个字符！")
        return

    same_name_user = _sql_message().get_user_info_with_name(new_name)
    if same_name_user and str(same_name_user.get("user_id", "")) != target_user_id:
        await handle_send(bot, event, "该道号已被使用，请选择其他道号！")
        return

    if old_name == new_name:
        await handle_send(bot, event, f"{old_name} 的道号未变化")
        return

    outcome = admin_base_application.rename(
        operation_id=_admin_operation_id(event, "user-rename", target_user_id),
        user_id=target_user_id,
        rename_kind="user",
        new_name=new_name,
    )
    result = dict(outcome.data or {})
    status = str(result.get("status") or outcome.code or outcome.status)
    if status == "name_conflict":
        message = "该道号已被使用，请选择其他道号！"
    elif status == "unchanged":
        message = f"{old_name} 的道号未变化"
    elif status == "schema_missing":
        message = "改名服务尚未就绪，请检查启动迁移。"
    elif status == "user_missing":
        message = "目标角色资料不存在，请确认目标角色已创建。"
    elif outcome.ok:
        message = "道友的道号更新成啦~"
    else:
        message = outcome.message or "道号修改未完成，请稍后重试。"
    if status == "unchanged":
        response = message
    elif outcome.ok:
        response = f"已将 {old_name} 的道号修改为 {new_name}\n{message}"
    else:
        response = f"道号修改未完成：{message}"
    await handle_send(bot, event, response)


# GM加灵石
@gm_command.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("神秘力量", known_rejections=("operation_conflict",))
async def gm_command_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """神秘力量 [数量] [目标]"""
    bot, _ = await assign_bot(bot=bot, event=event)
    
    plain_args = args.extract_plain_text().strip().split()
    at_qq = get_at_user_id(args)
    if len(plain_args) > (1 if at_qq else 2):
        await handle_send(bot, event, "用法：神秘力量 数量 [all/道号/@目标]，请勿添加多余参数")
        return
    if not plain_args:
        await handle_send(bot, event, "用法：神秘力量 数量 [all/道号]\n示例：神秘力量 10000\n神秘力量 -5000 all")
        return

    # 数量必填，且是第一个参数
    try:
        amount_str = plain_args[0]
        amount = int(amount_str)
    except ValueError:
        await handle_send(bot, event, "数量必须是整数（支持负数）")
        return

    # 目标解析（从第二个参数开始）
    target = None
    if len(plain_args) >= 2:
        target = plain_args[1]

    # 优先找艾特
    at_qq = get_at_user_id(args)

    if at_qq:
        user_id = at_qq
        user = _sql_message().get_user_info_with_id(user_id)
        if not user:
            await handle_send(bot, event, "该艾特用户尚未踏入修仙界")
            return
        target_name = user['user_name']
    elif target == "all":
        user_id = None      # 代表全服
        target_name = "全服"
    elif target:
        user = _sql_message().get_user_info_with_name(target)
        if not user:
            await handle_send(bot, event, f"未找到道号为 {target} 的修士")
            return
        user_id = user['user_id']
        target_name = user['user_name']
    else:
        # 默认给自己
        _, user, _ = check_user(event)
        if not user:
            await handle_send(bot, event, "您尚未踏入修仙界，无法给自己发放")
            return
        user_id = user['user_id']
        target_name = user['user_name']

    # 执行发放/扣除
    if user_id is None:  # 全服
        action = "增加" if amount > 0 else "扣除"
        msg = f"全服通告：{action}{number_to(abs(amount))}枚灵石，请注意查收！"
        if amount == 0:
            await handle_send(bot, event, msg)
            await _broadcast_admin_announcement(bot, event, msg)
            return

        operator_id = str(get_user_id(event) or "unknown")
        operation_id = admin_asset_application.find_running_stone_batch(
            operator_id=operator_id, requested_delta=amount
        ) or _admin_operation_id(event, "stone-adjust-all", "all")

        async def _work():
            result = await asyncio.to_thread(
                run_chunked_until_done,
                lambda: admin_asset_application.adjust_stone_batch(
                    operation_id=operation_id,
                    operator_id=operator_id,
                    requested_delta=amount,
                ),
            )
            if result.status in {"applied", "duplicate"}:
                await _broadcast_admin_announcement(bot, event, msg)
            return result

        def _done(result):
            messages = {
                "in_progress": "同一管理员的相同全服灵石调整已有批次正在执行，请稍后再试。",
                "operation_conflict": "本次全服灵石调整与已记录计划冲突",
                "not_ready": "全服灵石调整服务尚未就绪，请检查启动迁移。",
                "invalid_schema": "玩家灵石数据结构异常，未执行全服调整。",
                "insufficient_space": "可用磁盘空间不足，未启动全服灵石调整。",
                "progress_corrupt": "全服灵石调整进度记录异常，操作已停止。",
            }
            return messages.get(result.status, msg)

        await spawn_admin_job(
            bot,
            event,
            job_key=f"stone-all:{operation_id}",
            start_msg="全服灵石调整已在后台开始，完成后将发送通告。",
            work=_work,
            done_msg=_done,
            fail_prefix="全服灵石调整失败",
        )
    else:  # 单人
        if amount == 0:
            await handle_send(bot, event, "单人灵石调整数量不能为 0")
            return
        outcome = admin_asset_application.adjust_stone(
            operation_id=_admin_operation_id(event, "stone-adjust", str(user_id)),
            operator_id=str(get_user_id(event) or "unknown"),
            user_id=user_id,
            expected_stone=int(user["stone"] or 0),
            requested_delta=amount,
            target_name=target_name,
        )
        result = outcome.data or {}
        # The compatibility service remains available for rollback: admin_stone_adjustment_service.adjust(...)
        result_status = str(result.get("status") or outcome.status)
        if result_status == "state_changed":
            msg = "调整未结算：玩家灵石刚被其他操作改动，请重新执行。"
        elif result_status == "operation_conflict":
            msg = "本次管理员操作与已记录事件冲突"
        elif result_status == "user_missing":
            msg = "该玩家已不存在"
        else:
            applied_delta = int(result.get("applied_delta") or 0)
            action = "赠送" if applied_delta > 0 else "扣除"
            msg = f"成功{action}{number_to(abs(applied_delta))}枚灵石给 {target_name} 道友！"
        await handle_send(bot, event, msg)

# GM加思恋结晶
@ccll_command.handle(parameterless=[Cooldown(cd_time=0)])
async def ccll_command_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """传承力量 [数量] [目标]"""
    bot, _ = await assign_bot(bot=bot, event=event)
    
    plain_args = args.extract_plain_text().strip().split()
    if not plain_args:
        await handle_send(bot, event, "用法：传承力量 数量 [all/道号]\n示例：传承力量 888 all")
        return

    try:
        amount = int(plain_args[0])
    except ValueError:
        await handle_send(bot, event, "数量必须是整数（支持负数）")
        return

    target = plain_args[1] if len(plain_args) >= 2 else None

    at_qq = get_at_user_id(args)

    if at_qq:
        user_id = at_qq
        user = _sql_message().get_user_info_with_id(user_id)
        if not user:
            await handle_send(bot, event, "该用户尚未踏入修仙界")
            return
        target_name = user['user_name']
    elif target == "all":
        user_id = None
        target_name = "全服"
    elif target:
        user = _sql_message().get_user_info_with_name(target)
        if not user:
            await handle_send(bot, event, f"未找到道号 {target}")
            return
        user_id = user['user_id']
        target_name = user['user_name']
    else:
        _, user, _ = check_user(event)
        if not user:
            await handle_send(bot, event, "您尚未加入修仙界")
            return
        user_id = user['user_id']
        target_name = user['user_name']

    if user_id is None:  # 全服
        if amount == 0:
            await handle_send(bot, event, "全服思恋结晶调整数量不能为 0")
            return
        operator_id = str(get_user_id(event) or "unknown")
        operation_id = admin_asset_application.find_running_impart_stone_batch(
            operator_id=operator_id,
            requested_delta=amount,
            impart_database=get_paths().impart_db,
        ) or _admin_operation_id(event, "impart-stone-adjust-all", "all")
        action = "增加" if amount > 0 else "扣除"

        def _work():
            return run_chunked_until_done(
                lambda: admin_asset_application.adjust_impart_stone_batch(
                    operation_id=operation_id,
                    operator_id=operator_id,
                    requested_delta=amount,
                    impart_database=get_paths().impart_db,
                )
            )

        def _done(result):
            if result.status == "no_targets":
                return "当前没有可调整的用户"
            if result.status == "insufficient_space":
                return "磁盘空间不足，未创建全服传承石调整任务"
            if result.status == "not_ready":
                return "管理员传承石服务尚未就绪，请检查传承数据库和启动迁移。"
            if result.status in {"invalid_schema", "progress_corrupt"}:
                return "全服传承石调整未执行：用户名单或任务进度数据无效，请检查数据库。"
            if result.status == "legacy_payload_too_large":
                return "历史全服传承石任务名单超出安全恢复大小限制，原进度已保留，请联系维护人员处理。"
            if result.status == "operation_conflict":
                return "本次全服思恋结晶调整与已记录计划冲突"
            if result.status == "in_progress":
                return "已有全服思恋结晶调整批次正在执行，请等待完成。"
            if not result.succeeded:
                return f"全服思恋结晶调整未完成：{result.status}"
            return (
                f"全服思恋结晶{action}完成！已处理 "
                f"{result.completed}/{result.total} 名玩家，"
                f"实际影响 {result.affected_users} 名，"
                f"累计{action} {number_to(abs(result.applied_delta))} 枚，"
                f"跳过 {result.skipped_users} 名"
            )

        await spawn_admin_job(
            bot,
            event,
            job_key=f"impart-stone-all:{operator_id}:{amount}",
            start_msg=f"🔄 全服思恋结晶{action}已在后台检查名单并开始，完成后另行通知。",
            work=_work,
            done_msg=_done,
            fail_prefix="全服思恋结晶调整失败",
        )
        return
    else:
        if amount == 0:
            await handle_send(bot, event, "单人思恋结晶调整数量不能为 0")
            return
        snapshot = admin_asset_application.snapshot_impart_stone(
            user_id, impart_database=get_paths().impart_db
        )
        if snapshot.status == "schema_missing":
            await handle_send(bot, event, "管理员传承石服务尚未就绪，请检查传承数据库和启动迁移。")
            return
        if snapshot.status == "precision_unavailable":
            await handle_send(
                bot, event, result_failure("管理员传承石调整", snapshot)
            )
            return
        if snapshot.status == "invalid_state":
            await handle_send(bot, event, "该玩家的传承数据异常，请先修复数据。")
            return
        outcome = admin_asset_application.adjust_impart_stone(
            operation_id=_admin_operation_id(event, "impart-stone-adjust", str(user_id)),
            operator_id=str(get_user_id(event) or "unknown"), user_id=user_id,
            expected_stone=snapshot.stone, requested_delta=amount, target_name=target_name,
            impart_database=get_paths().impart_db,
        )
        result = SimpleNamespace(**dict(outcome.data or {})); result.status = outcome.status; result.succeeded = outcome.ok

        if result.status == "operation_conflict":
            msg = "本次管理员传承操作与已记录事件冲突"
        elif result.status == "user_missing":
            msg = "该玩家已不存在"
        elif result.status == "schema_missing":
            msg = "管理员传承石服务尚未就绪，请检查传承数据库和启动迁移。"
        elif result.succeeded:
            action = "赠送" if result.applied_delta > 0 else "扣除"
            msg = (
                f"成功{action}{number_to(abs(result.applied_delta))}枚思恋结晶"
                f"给 {target_name}！当前余额 {number_to(result.final_stone)}"
            )
        else:
            msg = result_failure("管理员传承石调整", result)

    await handle_send(bot, event, msg)

@adjust_exp_command.handle(parameterless=[Cooldown(cd_time=0)])
async def adjust_exp_command_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """修为调整 - 增加或减少玩家修为"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    give_qq = get_at_user_id(args)
    arg_list = args.extract_plain_text().split()
    
    if len(arg_list) != (1 if give_qq else 2):
        msg = f"请输入正确指令！例如：修为调整 道号 修为"
        await handle_send(bot, event, msg)
        await adjust_exp_command.finish()
        
    if give_qq:
        exp_num = str(arg_list[0])  # 修为数量
        nick_name = None
    else:
        exp_num = arg_list[1]  # 修为数量
        nick_name = arg_list[0]  # 道号

    # 解析修为数量（支持正负数）
    try:
        give_exp_num = int(exp_num)
    except ValueError:
        msg = f"请输入有效的修为数量！"
        await handle_send(bot, event, msg)
        await adjust_exp_command.finish()
    if give_exp_num == 0:
        await handle_send(bot, event, "修为调整数量不能为 0")
        await adjust_exp_command.finish()

    if nick_name:
        give_message = _sql_message().get_user_info_with_name(nick_name)
        if give_message:
            give_qq = give_message['user_id']
        else:
            give_qq = None
    
    if give_qq:
        give_user = _sql_message().get_user_info_with_id(give_qq)
        if give_user:
            result = _adjust_admin_exp(event, give_qq, int(give_user["exp"] or 0), give_exp_num, give_user["user_name"])
            if result.status == "state_changed":
                msg = "调整未结算：玩家修为刚被其他操作改动，请重新执行。"
            elif result.status == "operation_conflict":
                msg = "本次管理员操作与已记录事件冲突"
            elif result.status == "schema_missing":
                msg = "管理员修为服务尚未就绪，请检查启动迁移。"
            elif result.status == "user_missing":
                msg = "对方未踏入修仙界，不可操作！"
            elif result.applied_delta > 0:
                msg = f"共增加{number_to(result.applied_delta)}修为给{give_user['user_name']}道友！"
            else:
                msg = f"共减少{number_to(abs(result.applied_delta))}修为给{give_user['user_name']}道友！"
            
            await handle_send(bot, event, msg)
            await adjust_exp_command.finish()
        else:
            msg = f"对方未踏入修仙界，不可操作！"
            await handle_send(bot, event, msg)
            await adjust_exp_command.finish()    
    else:
        msg = f"对方未踏入修仙界，不可操作！"
        await handle_send(bot, event, msg)
        await adjust_exp_command.finish()
    await adjust_exp_command.finish()

@zaohua_xiuxian.handle(parameterless=[Cooldown(cd_time=0)])
async def zaohua_xiuxian_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """
    造化力量 境界名 [道号]
    造化力量 境界名    ← 默认给自己
    """
    bot, _ = await assign_bot(bot=bot, event=event)
    plain_text = args.extract_plain_text().strip()
    if not plain_text:
        await handle_send(bot, event, "用法：造化力量 境界名 [道号]\n示例：造化力量 化神境圆满\n造化力量 祭道境 @某人")
        return

    parts = plain_text.split()
    level_name = parts[0]

    # 目标解析
    target_user = None
    target_qq = None

    # 优先找艾特
    target_qq = get_at_user_id(args)

    if target_qq:
        target_user = _sql_message().get_user_info_with_id(target_qq)
    elif len(parts) >= 2:
        # 最后一个参数视为道号
        dao_name = parts[-1]
        target_user = _sql_message().get_user_info_with_name(dao_name)
        if target_user:
            target_qq = target_user['user_id']
    else:
        # 默认给自己
        _, user, _ = check_user(event)
        if user:
            target_user = user
            target_qq = user['user_id']

    if not target_user or not target_qq:
        await handle_send(bot, event, "未找到目标用户（或对方未踏入修仙界）")
        return

    # 境界处理
    level = level_name
    if len(level_name) == 3:
        level = level_name + '圆满'
    # elif len(level_name) == 5:  # 已经是完整境界名
    #     pass

    rank_info = convert_rank(level)
    if rank_info[0] is None:
        await handle_send(bot, event, f"境界「{level_name}」不存在或格式错误")
        return

    level_config = jsondata.level_data()[level]
    result = _adjust_admin_level(
        event, target_qq,
        (target_user["level"], target_user["exp"], target_user["hp"], target_user["mp"], target_user["atk"], target_user["power"], target_user["root_type"], target_user["root_level"]),
        level, int(level_config["power"]), float(level_config["spend"]), float(_sql_message().get_root_rate(target_user["root_type"], target_qq)),
    )
    if result.status == "state_changed":
        msg = "调整未完成：玩家属性已更新，请重新执行。"
    elif result.status == "operation_conflict":
        msg = "本次管理员境界操作与已记录事件冲突"
    elif result.status == "user_missing":
        msg = "目标玩家已不存在"
    elif result.status == "schema_missing":
        msg = "管理员境界服务尚未就绪，请检查启动迁移。"
    else:
        msg = f"已将 {target_user['user_name']} 的境界变更为 【{result.level}】！"
    await handle_send(bot, event, msg)

@gmm_command.handle(parameterless=[Cooldown(cd_time=0)])
async def gmm_command_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """
    轮回力量 灵根编号 [道号]
    轮回力量 8          ← 默认给自己改成永恒
    轮回力量 3 @某人
    灵根编号说明：
    1混沌 2融合 3超 4龙 5天 6千世 7万世 8永恒 9命运
    """
    bot, _ = await assign_bot(bot=bot, event=event)
    plain_text = args.extract_plain_text().strip()
    if not plain_text:
        await handle_send(bot, event,
            "用法：轮回力量 灵根编号 [道号]\n"
            "示例：轮回力量 8\n"
            "轮回力量 3 @玩家\n"
            "编号：1混沌 2融合 3超 4龙 5天 6千世 7万世 8永恒 9命运")
        return

    parts = plain_text.split()
    try:
        root_id = int(parts[0])
        if root_id < 1 or root_id > 9:
            raise ValueError
    except (TypeError, ValueError):
        await handle_send(bot, event, "第一个参数必须是1~9的整数（灵根编号）")
        return

    # 目标解析
    target_user = None
    target_qq = None

    # 优先艾特
    target_qq = get_at_user_id(args)

    if target_qq:
        target_user = _sql_message().get_user_info_with_id(target_qq)
    elif len(parts) >= 2:
        dao_name = parts[-1]
        target_user = _sql_message().get_user_info_with_name(dao_name)
        if target_user:
            target_qq = target_user['user_id']
    else:
        # 默认给自己
        _, user, _ = check_user(event)
        if user:
            target_user = user
            target_qq = user['user_id']

    if not target_user or not target_qq:
        await handle_send(bot, event, "未找到目标用户（或对方未踏入修仙界）")
        return

    _, new_root_type = AdminRootChangeSqlRepository.root_values(root_id, target_user["user_name"])
    root_config = jsondata.root_data()
    if new_root_type == "命运道果":
        new_root_rate = float(root_config["永恒道果"]["type_speeds"])
        step_rate = float(root_config[new_root_type]["type_speeds"])
        remaining = int(target_user["root_level"] or 0)
        while remaining > 0:
            levels = min(remaining, 5)
            new_root_rate += levels * step_rate
            remaining -= levels
            step_rate = round(max(0.5, step_rate - 0.3), 2)
            if step_rate <= 0.5:
                new_root_rate += remaining * 0.5
                break
    else:
        new_root_rate = float(root_config[new_root_type]["type_speeds"])
    result = _adjust_admin_root(
        event, target_qq,
        (target_user["root"], target_user["root_type"], target_user["root_level"], target_user["level"], target_user["exp"], target_user["power"], target_user["user_name"]),
        root_id, float(jsondata.level_data()[target_user["level"]]["spend"]), new_root_rate,
    )
    if result.status == "state_changed":
        msg = "调整未完成：玩家属性已更新，请重新执行。"
    elif result.status == "operation_conflict":
        msg = "本次管理员灵根操作与已记录事件冲突"
    elif result.status == "user_missing":
        msg = "目标玩家已不存在"
    elif result.status == "schema_missing":
        msg = "管理员灵根服务尚未就绪，请检查启动迁移。"
    else:
        msg = f"已将 {target_user['user_name']} 的灵根变更为 【{result.root_type}】！"
    await handle_send(bot, event, msg)

@cz.handle(parameterless=[Cooldown(cd_time=0)])
async def cz_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """创造力量 - 给玩家或全服发放物品"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    arg_list = args.extract_plain_text().split()

    if len(arg_list) < 2:
        msg = (
            "请输入正确指令！例如：\n"
            "创造力量 物品名 数量\n"
            "创造力量 物品名 数量 玩家名\n"
            "创造力量 物品名 数量 all\n"
            "（饰品可选品阶）创造力量 物品名 数量 [玩家名/all] [1-5]"
        )
        await handle_send(bot, event, msg)
        await cz.finish()

    goods_name = arg_list[0]

    try:
        quantity = int(arg_list[1])
        if quantity <= 0:
            await handle_send(bot, event, "数量必须大于0！")
            await cz.finish()
    except ValueError:
        await handle_send(bot, event, "数量必须是整数！")
        await cz.finish()

    # 查找物品
    goods_id, item_info = items.get_data_by_item_name(goods_name)
    if not goods_id or not item_info:
        await handle_send(bot, event, f"物品 {goods_name} 不存在！")
        await cz.finish()

    goods_id = int(goods_id)
    is_accessory = item_info.get("item_type") == "饰品"

    # 解析目标与饰品品阶
    # 规则：
    # - 第3参数：target（玩家名/all，可省略）
    # - 第4参数：quality（仅饰品有效，可省略）
    target = None
    quality = 1

    if len(arg_list) >= 3:
        target = arg_list[2]

    if is_accessory and len(arg_list) >= 4:
        try:
            quality = int(arg_list[3])
            quality = max(1, min(5, quality))
        except ValueError:
            await handle_send(bot, event, "饰品品阶必须是1~5的整数！")
            await cz.finish()

    # 非饰品保持老逻辑需要的 goods_type
    goods_type = item_info.get("type", "")

    # ===== 全服发放 =====
    if target and str(target).lower() == "all":
        operator_id = str(get_user_id(event) or "unknown")
        if is_accessory:
            operation_id = admin_asset_application.find_running_accessory_batch(
                player_database=get_paths().player_db,
                action="grant",
                operator_id=operator_id,
                item_id=goods_id,
                item_name=item_info["name"],
                quality=quality,
                quantity=quantity,
                max_accessories=ACCESSORY_BAG_LIMIT,
            ) or _admin_operation_id(event, "accessory-grant-all", str(goods_id))
            target_count = admin_asset_application.accessory_batch_target_count(operation_id, player_database=get_paths().player_db)
            if not target_count:
                await handle_send(bot, event, "当前没有可发放的用户。")
                await cz.finish()

            def _work():
                return run_chunked_until_done(
                    lambda: admin_asset_application.grant_accessory_batch(
                        operation_id,
                        operator_id,
                        None,
                        goods_id,
                        item_info["name"],
                        quality,
                        quantity,
                        ACCESSORY_BAG_LIMIT,
                        lambda _user_id: create_accessory_instance(goods_id, quality),
                        player_database=get_paths().player_db,
                    )
                )

            def _done(result):
                if result.status == "operation_conflict":
                    return "本次全服饰品发放与已记录计划冲突"
                if result.status == "in_progress":
                    return "相同的全服饰品发放批次正在执行，请稍后再试。"
                if result.status == "insufficient_space":
                    return "可用磁盘空间不足，未启动全服饰品发放。"
                if result.status == "not_ready":
                    return "全服饰品发放服务尚未就绪，请检查启动迁移和玩家饰品数据。"
                if result.status == "no_targets":
                    return "当前没有可发放的用户。"
                return (
                    f"全服饰品发放完成！已处理 {result.completed}/{result.total} 名玩家，"
                    f"实际向 {result.affected_users} 名玩家发放 "
                    f"{item_info['name']} {result.affected_quantity} 件（{quality}阶），"
                    f"跳过 {result.skipped_users} 名"
                )

            await spawn_admin_job(
                bot,
                event,
                job_key=f"accessory-grant-all:{goods_id}:{quality}:{quantity}",
                start_msg=(
                    f"🔄 全服饰品【{item_info['name']}】发放已在后台开始"
                    f"（当前名单 {target_count} 人），完成后另行通知。"
                ),
                work=_work,
                done_msg=_done,
                fail_prefix="全服饰品发放失败",
            )
        else:
            max_goods_num = int(XiuConfig().max_goods_num)
            operation_id = admin_asset_application.find_running_item_batch(
                action="grant",
                operator_id=operator_id,
                item_id=goods_id,
                item_name=item_info["name"],
                item_type=goods_type,
                quantity=quantity,
                max_goods_num=max_goods_num,
            ) or _admin_operation_id(event, "item-add-all", str(goods_id))

            def _work():
                return run_chunked_until_done(
                    lambda: admin_asset_application.adjust_item_batch(
                        action="grant",
                        operation_id=operation_id,
                        operator_id=operator_id,
                        item_id=goods_id,
                        item_name=item_info["name"],
                        item_type=goods_type,
                        quantity=quantity,
                        max_goods_num=max_goods_num,
                    )
                )

            def _done(result):
                if result.status == "operation_conflict":
                    return "本次全服物品发放与已记录事件冲突"
                if result.status == "in_progress":
                    return "相同的全服物品发放批次正在执行，请稍后再试。"
                if result.status == "insufficient_space":
                    return "可用磁盘空间不足，未启动全服物品发放。"
                if result.status == "not_ready":
                    return "全服物品发放服务尚未就绪，请检查启动迁移和物品数据。"
                if result.status == "no_targets":
                    return "当前没有可发放的用户。"
                if result.status == "invalid_schema":
                    return "玩家名单数据异常，未启动全服物品发放。"
                if result.status == "legacy_payload_too_large":
                    return "旧全服发放任务数据过大，已保留原进度，需人工检查。"
                if result.status == "progress_corrupt":
                    return "全服物品发放进度数据异常，已停止执行。"
                return (
                    f"全服发放完成！已处理 {result.completed}/{result.total} 名玩家，"
                    f"实际向 {result.granted_users} 名玩家发放 {item_info['name']} x{quantity}，"
                    f"累计入包 {result.added} 件"
                )

            await spawn_admin_job(
                bot,
                event,
                job_key=f"item-grant-all:{goods_id}:{quantity}",
                start_msg=(
                    f"🔄 全服物品【{item_info['name']}】发放已在后台开始，完成后另行通知。"
                ),
                work=_work,
                done_msg=_done,
                fail_prefix="全服物品发放失败",
            )

        await cz.finish()

    # ===== 指定玩家发放 =====
    if target:
        user_info = _sql_message().get_user_info_with_name(target)
        if not user_info:
            await handle_send(bot, event, f"玩家 {target} 不存在！")
            await cz.finish()

        user_id = str(user_info["user_id"])

        if is_accessory:
            result = _grant_admin_accessory(
                event,
                user_id,
                goods_id,
                item_info["name"],
                quality,
                quantity,
                target,
            )
            if result.status == "inventory_full":
                msg = f"{target} 的饰品背包容量不足！"
            elif result.status == "state_changed":
                msg = result_failure("调整玩家饰品", result)
            elif result.status == "operation_conflict":
                msg = "本次管理员饰品操作与已记录事件冲突"
            elif result.status == "schema_missing":
                msg = "管理员饰品服务尚未就绪，请检查启动迁移。"
            elif result.status == "user_missing":
                msg = f"玩家 {target} 已不存在！"
            elif result.status == "invalid_plan":
                msg = "饰品生成结果无效，请重新执行指令"
            elif result.status == "invalid_state":
                msg = f"{target} 的饰品数据异常，请先执行背包检测"
            else:
                msg = (
                    f"成功向 {target} 发放【{item_info['name']}】饰品 "
                    f"x{result.affected_quantity}（{quality}阶）"
                )
        else:
            expected_quantity = int(_sql_message().goods_num(user_id, goods_id) or 0)
            # Compatibility fallback remains available: admin_item_grant_service.grant(...)
            result = _grant_admin_item(
                event, user_id, goods_id, item_info["name"], goods_type, quantity,
                expected_quantity, int(XiuConfig().max_goods_num), target,
            )
            if result.status == "inventory_full":
                msg = f"{target} 的 {item_info['name']} 已达到背包容量上限！"
            elif result.status == "state_changed":
                msg = "调整未完成：玩家背包数量已更新，请重新执行。"
            elif result.status == "operation_conflict":
                msg = "本次管理员操作与已记录事件冲突"
            elif result.status == "schema_missing":
                msg = "管理员物品服务尚未就绪，请检查启动迁移。"
            elif result.status == "user_missing":
                msg = f"玩家 {target} 已不存在！"
            else:
                msg = f"成功向 {target} 发放 {item_info['name']} x{result.granted_quantity}"

        await handle_send(bot, event, msg)
        await cz.finish()

    # ===== 默认给自己 =====
    is_user, self_user_info, _ = check_user(event)
    if not is_user:
        await handle_send(bot, event, "您尚未加入修仙界！")
        await cz.finish()

    self_user_id = str(self_user_info["user_id"])

    if is_accessory:
        result = _grant_admin_accessory(
            event,
            self_user_id,
            goods_id,
            item_info["name"],
            quality,
            quantity,
            "self",
        )
        if result.status == "inventory_full":
            msg = "您的饰品背包容量不足！"
        elif result.status == "state_changed":
            msg = result_failure("调整饰品", result)
        elif result.status == "operation_conflict":
            msg = "本次管理员饰品操作与已记录事件冲突"
        elif result.status == "schema_missing":
            msg = "管理员饰品服务尚未就绪，请检查启动迁移。"
        elif result.status == "user_missing":
            msg = "您的修仙数据已不存在！"
        elif result.status == "invalid_plan":
            msg = "饰品生成结果无效，请重新执行指令"
        elif result.status == "invalid_state":
            msg = "您的饰品数据异常，请先执行背包检测"
        else:
            msg = (
                f"成功向您发放【{item_info['name']}】饰品 "
                f"x{result.affected_quantity}（{quality}阶）"
            )
    else:
        expected_quantity = int(_sql_message().goods_num(self_user_id, goods_id) or 0)
        # Compatibility fallback remains available: admin_item_grant_service.grant(...)
        result = _grant_admin_item(
            event, self_user_id, goods_id, item_info["name"], goods_type, quantity,
            expected_quantity, int(XiuConfig().max_goods_num), "self",
        )
        if result.status == "inventory_full":
            msg = f"您的 {item_info['name']} 已达到背包容量上限！"
        elif result.status == "state_changed":
            msg = "操作未完成：背包数量已更新，请重新执行。"
        elif result.status == "operation_conflict":
            msg = "本次管理员操作与已记录事件冲突"
        elif result.status == "schema_missing":
            msg = "管理员物品服务尚未就绪，请检查启动迁移。"
        elif result.status == "user_missing":
            msg = "您的修仙数据已不存在！"
        else:
            msg = f"成功向您发放 {item_info['name']} x{result.granted_quantity}"

    await handle_send(bot, event, msg)
    await cz.finish()


@hmll.handle(parameterless=[Cooldown(cd_time=0)])
async def hmll_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """毁灭力量 - 扣除玩家或全服物品"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    arg_list = args.extract_plain_text().split()

    if len(arg_list) < 2:
        msg = (
            "请输入正确指令！例如：\n"
            "毁灭力量 物品名 数量\n"
            "毁灭力量 物品名 数量 玩家名\n"
            "毁灭力量 物品名 数量 all"
        )
        await handle_send(bot, event, msg)
        await hmll.finish()

    goods_name = arg_list[0]

    try:
        quantity = int(arg_list[1])
        if quantity <= 0:
            await handle_send(bot, event, "数量必须大于0！")
            await hmll.finish()
    except ValueError:
        await handle_send(bot, event, "数量必须是整数！")
        await hmll.finish()

    target = arg_list[2] if len(arg_list) > 2 else None

    # 查找物品
    goods_id, item_info = items.get_data_by_item_name(goods_name)
    if not goods_id or not item_info:
        await handle_send(bot, event, f"物品 {goods_name} 不存在！")
        await hmll.finish()

    goods_id = int(goods_id)
    is_accessory = item_info.get("item_type") == "饰品"

    # ===== 全服扣除 =====
    if target and str(target).lower() == "all":
        operator_id = str(get_user_id(event) or "unknown")
        if is_accessory:
            operation_id = admin_asset_application.find_running_accessory_batch(
                player_database=get_paths().player_db,
                action="destroy",
                operator_id=operator_id,
                item_id=goods_id,
                item_name=item_info["name"],
                quality=0,
                quantity=quantity,
                max_accessories=0,
            ) or _admin_operation_id(event, "accessory-destroy-all", str(goods_id))
            target_count = admin_asset_application.accessory_batch_target_count(operation_id, player_database=get_paths().player_db)
            if not target_count:
                await handle_send(bot, event, "当前没有可扣除的用户。")
                await hmll.finish()

            def _work():
                return run_chunked_until_done(
                    lambda: admin_asset_application.destroy_accessory_batch(
                        operation_id,
                        operator_id,
                        None,
                        goods_id,
                        item_info["name"],
                        quantity,
                        player_database=get_paths().player_db,
                    )
                )

            def _done(result):
                if result.status == "operation_conflict":
                    return "本次全服饰品扣除与已记录计划冲突"
                if result.status == "in_progress":
                    return "相同的全服饰品扣除批次正在执行，请稍后再试。"
                if result.status == "insufficient_space":
                    return "可用磁盘空间不足，未启动全服饰品扣除。"
                if result.status == "not_ready":
                    return "全服饰品扣除服务尚未就绪，请检查启动迁移和玩家饰品数据。"
                if result.status == "no_targets":
                    return "当前没有可扣除的用户。"
                return (
                    f"全服饰品扣除完成！已处理 {result.completed}/{result.total} 名玩家，"
                    f"共影响 {result.affected_users} 名玩家，累计扣除"
                    f"【{item_info['name']}】{result.affected_quantity} 件，"
                    f"跳过 {result.skipped_users} 名（仅背包，已装备未扣除）"
                )

            await spawn_admin_job(
                bot,
                event,
                job_key=f"accessory-destroy-all:{goods_id}:{quantity}",
                start_msg=(
                    f"🔄 全服饰品【{item_info['name']}】扣除已在后台开始"
                    f"（当前名单 {target_count} 人），完成后另行通知。"
                ),
                work=_work,
                done_msg=_done,
                fail_prefix="全服饰品扣除失败",
            )
            await hmll.finish()
        else:
            operation_id = admin_asset_application.find_running_item_batch(
                action="destroy",
                operator_id=operator_id,
                item_id=goods_id,
                item_name=item_info["name"],
                item_type=item_info.get("type", ""),
                quantity=quantity,
            ) or _admin_operation_id(event, "item-cost-all", str(goods_id))

            def _work():
                return run_chunked_until_done(
                    lambda: admin_asset_application.adjust_item_batch(
                        action="destroy",
                        operation_id=operation_id,
                        operator_id=operator_id,
                        item_id=goods_id,
                        item_name=item_info["name"],
                        item_type=item_info.get("type", ""),
                        quantity=quantity,
                    )
                )

            def _done(result):
                if result.status == "operation_conflict":
                    return "本次全服物品扣除与已记录事件冲突"
                if result.status == "in_progress":
                    return "相同的全服物品扣除批次正在执行，请稍后再试。"
                if result.status == "insufficient_space":
                    return "可用磁盘空间不足，未启动全服物品扣除。"
                if result.status == "not_ready":
                    return "全服物品扣除服务尚未就绪，请检查启动迁移和物品数据。"
                if result.status == "no_targets":
                    return "当前没有可扣除的用户。"
                if result.status == "invalid_schema":
                    return "玩家名单数据异常，未启动全服物品扣除。"
                if result.status == "legacy_payload_too_large":
                    return "旧全服发放任务数据过大，已保留原进度，需人工检查。"
                if result.status == "progress_corrupt":
                    return "全服物品扣除进度数据异常，已停止执行。"
                return (
                    f"全服扣除完成！已处理 {result.completed}/{result.total} 名玩家，"
                    f"共影响 {result.affected_users} 名玩家，累计扣除"
                    f"【{item_info['name']}】{result.removed} 件，跳过 {result.skipped_users} 名"
                )

            await spawn_admin_job(
                bot,
                event,
                job_key=f"item-destroy-all:{goods_id}:{quantity}",
                start_msg=f"🔄 全服物品【{item_info['name']}】扣除已在后台开始，完成后另行通知。",
                work=_work,
                done_msg=_done,
                fail_prefix="全服物品扣除失败",
            )
            await hmll.finish()

    # ===== 指定玩家扣除 =====
    if target:
        user_info = _sql_message().get_user_info_with_name(target)
        if not user_info:
            await handle_send(bot, event, f"玩家 {target} 不存在！")
            await hmll.finish()

        user_id = str(user_info["user_id"])

        if is_accessory:
            result = _destroy_admin_accessory(
                event,
                user_id,
                goods_id,
                item_info["name"],
                quantity,
                target,
            )
            if result.status == "state_changed":
                msg = result_failure("调整玩家饰品", result)
            elif result.status == "operation_conflict":
                msg = "本次管理员饰品操作与已记录事件冲突"
            elif result.status == "schema_missing":
                msg = "管理员饰品服务尚未就绪，请检查启动迁移。"
            elif result.status == "user_missing":
                msg = f"玩家 {target} 已不存在！"
            elif result.status == "item_missing":
                msg = f"玩家 {target} 的背包中没有 {item_info['name']}！"
            elif result.status == "invalid_state":
                msg = f"{target} 的饰品数据异常，请先执行背包检测"
            else:
                msg = (
                    f"成功从 {target} 扣除【{item_info['name']}】饰品 "
                    f"x{result.affected_quantity}"
                )
                if result.affected_quantity < quantity:
                    msg += "（数量不足，已按背包可扣最大值执行）"
            await handle_send(bot, event, msg)
            await hmll.finish()
        else:
            have = _sql_message().goods_num(user_id, goods_id)
            if have <= 0:
                await handle_send(bot, event, f"玩家 {target} 没有 {item_info['name']}！")
                await hmll.finish()

            result = _destroy_admin_item(event, user_id, goods_id, item_info, quantity, int(have), target)
            if result.status == "state_changed":
                msg = "调整未完成：玩家背包数量已更新，请重新执行。"
            elif result.status == "operation_conflict":
                msg = "本次管理员操作与已记录事件冲突"
            elif result.status == "schema_missing":
                msg = "管理员物品服务尚未就绪，请检查启动迁移。"
            elif result.status == "user_missing":
                msg = f"玩家 {target} 已不存在！"
            elif result.status == "item_missing":
                msg = f"玩家 {target} 没有 {item_info['name']}！"
            else:
                msg = f"成功从 {target} 扣除 {item_info['name']} x{result.removed_quantity}"
            if result.succeeded and result.removed_quantity < quantity:
                msg += "（数量不足，已按实际可扣执行）"
            await handle_send(bot, event, msg)
            await hmll.finish()

    # ===== 默认扣自己 =====
    is_user, self_user_info, _ = check_user(event)
    if not is_user:
        await handle_send(bot, event, "您尚未加入修仙界！")
        await hmll.finish()

    self_user_id = str(self_user_info["user_id"])

    if is_accessory:
        result = _destroy_admin_accessory(
            event,
            self_user_id,
            goods_id,
            item_info["name"],
            quantity,
            "self",
        )
        if result.status == "state_changed":
            msg = result_failure("调整饰品", result)
        elif result.status == "operation_conflict":
            msg = "本次管理员饰品操作与已记录事件冲突"
        elif result.status == "schema_missing":
            msg = "管理员饰品服务尚未就绪，请检查启动迁移。"
        elif result.status == "user_missing":
            msg = "您的修仙数据已不存在！"
        elif result.status == "item_missing":
            msg = f"您的背包中没有 {item_info['name']}！"
        elif result.status == "invalid_state":
            msg = "您的饰品数据异常，请先执行背包检测"
        else:
            msg = (
                f"成功从您背包扣除【{item_info['name']}】饰品 "
                f"x{result.affected_quantity}"
            )
            if result.affected_quantity < quantity:
                msg += "（数量不足，已按实际可扣执行）"
        await handle_send(bot, event, msg)
        await hmll.finish()
    else:
        have = _sql_message().goods_num(self_user_id, goods_id)
        if have <= 0:
            await handle_send(bot, event, f"您没有 {item_info['name']}！")
            await hmll.finish()

        result = _destroy_admin_item(event, self_user_id, goods_id, item_info, quantity, int(have), "self")
        if result.status == "state_changed":
            msg = "操作未完成：背包数量已更新，请重新执行。"
        elif result.status == "operation_conflict":
            msg = "本次管理员操作与已记录事件冲突"
        elif result.status == "schema_missing":
            msg = "管理员物品服务尚未就绪，请检查启动迁移。"
        elif result.status == "user_missing":
            msg = "您的修仙数据已不存在！"
        elif result.status == "item_missing":
            msg = f"您没有 {item_info['name']}！"
        else:
            msg = f"成功从您这里扣除 {item_info['name']} x{result.removed_quantity}"
        if result.succeeded and result.removed_quantity < quantity:
            msg += "（数量不足，已按实际可扣执行）"
        await handle_send(bot, event, msg)
        await hmll.finish()


@restate.handle(parameterless=[Cooldown(cd_time=0)])
async def restate_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """重置用户状态"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    give_qq = get_at_user_id(args)
    plain_text = (args.extract_plain_text() if args is not None else "") or ""
    plain_args = plain_text.split()
    # 无纯文本判空：QQ 官方 AT 事件可能带 mention 段，bool(args) 为真却无道号
    if not plain_args and not give_qq:
        operator_id = str(get_user_id(event) or "unknown")
        max_stamina = XiuConfig().max_stamina
        running_operation = admin_application.find_player_status_batch(
            operator_id, max_stamina
        )
        operation_id = running_operation or _admin_operation_id(
            event, "player-status-reset-all", "all"
        )

        def _work():
            return run_chunked_until_done(
                lambda: admin_application.reset_player_status_batch(
                    operation_id,
                    operator_id,
                    max_stamina,
                )
            )

        def _done(result):
            if result.status == "operation_conflict":
                return "本次全服状态重置与已记录计划冲突"
            if result.status == "schema_missing":
                return "全服状态重置服务尚未就绪，请检查启动迁移。"
            if result.status == "insufficient_storage":
                return "磁盘空间不足，已停止全服状态重置；释放空间后可重新执行。"
            if result.total == 0:
                return "当前没有可重置的用户"
            if result.status not in {"applied", "duplicate"}:
                return f"全服重置状态未完成：{result.status}"
            return (
                f"所有用户信息重置完成！已处理 {result.completed}/{result.total} 名玩家，"
                f"成功重置 {result.reset_users} 名，跳过 {result.skipped_users} 名"
            )

        await spawn_admin_job(
            bot,
            event,
            job_key=f"player-status-reset-all:{operator_id}",
            start_msg="全服重置状态已在后台开始，完成后另行通知；期间其他指令可正常使用。",
            work=_work,
            done_msg=_done,
            fail_prefix="全服重置状态失败",
        )
        await restate.finish()
    nick_name = plain_args[0] if plain_args else ""
    if nick_name and not give_qq:
        give_message = get_user_profile_by_name(nick_name)
        if give_message:
            give_qq = give_message['user_id']
        else:
            give_qq = None
    if give_qq:
        try:
            expected_state = admin_application.player_status_snapshot(give_qq)
        except Exception as e:
            logger.opt(exception=e).error(f"重置状态快照失败 user={give_qq}")
            msg = (
                "状态重置服务尚未就绪，请检查启动迁移。"
                if str(e) == "schema_missing"
                else report_exception("读取角色状态", e)
            )
            await handle_send(bot, event, msg)
            await restate.finish()
        if expected_state is None:
            await handle_send(bot, event, "目标玩家已不存在")
            await restate.finish()
        try:
            result = admin_application.reset_player_status(
                _admin_operation_id(event, "player-status-reset", str(give_qq)),
                str(get_user_id(event) or "unknown"), give_qq, expected_state,
                XiuConfig().max_stamina, target_name=nick_name or str(give_qq), force=True,
            )
        except Exception as e:
            logger.opt(exception=e).error(f"重置状态失败 user={give_qq}")
            await handle_send(bot, event, report_exception("重置角色状态", e))
            await restate.finish()
        if result.status == "state_changed":
            msg = result_failure("重置角色状态", result)
        elif result.status == "schema_missing":
            msg = "状态重置服务尚未就绪，请检查启动迁移。"
        elif result.status == "operation_conflict":
            msg = "本次管理员状态重置与已记录事件冲突"
        elif result.status == "user_missing":
            msg = "目标玩家已不存在"
        elif result.succeeded:
            msg = f"{give_qq}用户信息重置成功！"
        else:
            msg = f"重置状态失败：{result.status}"
        await handle_send(bot, event, msg)
        await restate.finish()
    else:
        msg = f"对方未踏入修仙界！"
        await handle_send(bot, event, msg)
        await restate.finish()

@set_xiuxian.handle(parameterless=[Cooldown(cd_time=0)])
async def open_xiuxian_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """群修仙开关配置（默认开启；禁用列表记录关闭的群）"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    group_msg = str(event.message)
    group_id = str(getattr(event, "group_id", "") or getattr(event, "group_openid", "") or "")
    if not group_id:
        await handle_send(bot, event, "请在群内使用：启用修仙功能/禁用修仙功能")
        await set_xiuxian.finish()

    if "启用" in group_msg:
        if not admin_config_application.set_group_enabled(group_id, True):
            msg = "当前群聊修仙模组已启用，请勿重复操作！"
        else:
            msg = "当前群聊修仙基础模组已启用，快发送 我要修仙 加入修仙世界吧！"
        await handle_send(bot, event, msg, md_type="修仙", k1="我要修仙", v1="我要修仙", k2="修仙帮助", v2="修仙帮助")
        await set_xiuxian.finish()

    if "禁用" in group_msg:
        if not admin_config_application.set_group_enabled(group_id, False):
            msg = "当前群聊修仙模组已禁用，请勿重复操作！"
        else:
            msg = "当前群聊修仙基础模组已禁用！\n（娱乐功能不受影响；发送【修仙帮助】可查看开启命令）"
        await handle_send(bot, event, msg, md_type="修仙", k1="开启修仙", v1="启用修仙功能", k2="娱乐帮助", v2="娱乐帮助")
        await set_xiuxian.finish()

    msg = "指令错误，请输入：启用修仙功能/禁用修仙功能"
    await handle_send(bot, event, msg)
    await set_xiuxian.finish()

@set_private_chat.handle(parameterless=[Cooldown(cd_time=0)])
async def set_private_chat_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """私聊功能开关配置"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    msg = str(event.message)
    if "启用" in msg:
        if not admin_config_application.set_switch("private", True):
            msg = "私聊修仙功能已启用，请勿重复操作！"
        else:
            msg = "私聊修仙功能已启用，所有用户现在可以在私聊中使用修仙命令！"
    elif "禁用" in msg:
        if not admin_config_application.set_switch("private", False):
            msg = "私聊修仙功能已禁用，请勿重复操作！"
        else:
            msg = "私聊修仙功能已禁用，所有用户的私聊修仙功能已关闭！"
    else:
        msg = "指令错误，请输入：启用私聊功能/禁用私聊功能"

    await handle_send(bot, event, msg)
    await set_private_chat.finish()

@set_auto_root.handle(parameterless=[Cooldown(cd_time=0)])
async def set_auto_root_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """自动选择灵根功能开关配置"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    msg_text = str(event.message)
    if "开启" in msg_text:
        if not admin_config_application.set_switch("root_selection", True):
            msg = "自动选择灵根功能已启用，请勿重复操作！"
        else:
            msg = "自动选择灵根功能已启用！新用户将自动选择最佳灵根。"
    elif "关闭" in msg_text:
        if not admin_config_application.set_switch("root_selection", False):
            msg = "自动选择灵根功能已关闭，请勿重复操作！"
        else:
            msg = "自动选择灵根功能已关闭！"
    else:
        msg = "指令错误，请输入：开启自动灵根/关闭自动灵根"

    await handle_send(bot, event, msg)
    await set_auto_root.finish()

@set_auto_sect_name.handle(parameterless=[Cooldown(cd_time=0)])
async def set_auto_sect_name_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """自动宗名功能开关配置"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    msg_text = str(event.message)
    if "启用" in msg_text:
        if not admin_config_application.set_switch("sect_name", True):
            msg = "自动宗名功能已启用，请勿重复操作！"
        else:
            msg = "自动宗名功能已启用！创建宗门时将自动随机命名。"
    elif "禁用" in msg_text:
        if not admin_config_application.set_switch("sect_name", False):
            msg = "自动宗名功能已关闭，请勿重复操作！"
        else:
            msg = "自动宗名功能已关闭！创建宗门将恢复手动选择名称。"
    else:
        msg = "指令错误，请输入：启用自动宗名/禁用自动宗名"

    await handle_send(bot, event, msg)
    await set_auto_sect_name.finish()

@xiuxian_updata_level.handle(parameterless=[Cooldown(cd_time=0)])
async def xiuxian_updata_level_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """将修仙2的境界适配到修仙2魔改"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    level_dict = {
        "搬血境": "感气境",
        "洞天境": "练气境",
        "化灵境": "筑基境",
        "铭纹境": "结丹境",
        "列阵境": "金丹境",
        "尊者境": "元神境",
        "神火境": "化神境",
        "真一境": "炼神境",
        "圣祭境": "返虚境",
        "天神境": "大乘境",
        "真仙境": "微光境",
        "仙王境": "星芒境",
        "准帝境": "月华境",
        "仙帝境": "耀日境"
    }
    
    operation_id = _admin_operation_id(event, "realm-adaptation-all", "all")
    operator_id = str(get_user_id(event) or "unknown")
    try:
        result = admin_asset_application.adapt_legacy_realms(
            operation_id=operation_id,
            operator_id=operator_id,
            level_mapping=level_dict,
        )
    except Exception as exc:
        logger.exception(f"全服境界适配事务失败：{exc}")
        msg = "境界适配事务失败，未更新玩家数据，请检查服务日志。"
    else:
        if result.status == "schema_missing":
            msg = "境界适配服务尚未就绪，请检查启动迁移。"
        elif result.status == "operation_conflict":
            msg = "本次境界适配请求与已记录操作冲突。"
        else:
            if result.status == "duplicate":
                msg = "该境界适配请求此前已完成。\n"
            else:
                msg = "境界适配完成！\n"
            msg += (
                f"成功适配：{result.adapted_count} 个用户\n"
                f"适配失败：{result.failed_count} 个用户\n"
                f"无需适配：{result.success_count} 个用户"
            )
        if result.status in {"applied", "duplicate"}:
            msg += "\n\n适配规则：\n"
            for old, new in level_dict.items():
                msg += f"{old} → {new}\n"

    await handle_send(bot, event, msg)
    await xiuxian_updata_level.finish()

@clear_xiangyuan.handle(parameterless=[Cooldown(cd_time=0)])
async def clear_xiangyuan_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    msg = await clear_all_xiangyuan()
    await handle_send(bot, event, msg)
    await clear_xiangyuan.finish()

@xiuxian_novice.handle(parameterless=[Cooldown(cd_time=0)])
async def xiuxian_novice_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """重置新手礼包"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    operation_id = _admin_operation_id(event, "novice-reset", "all")
    operator_id = str(get_user_id(event) or "unknown")
    result = admin_asset_application.reset_novice_gifts(
        operation_id=operation_id,
        operator_id=operator_id,
    )
    if result.status == "schema_missing":
        msg = "新手礼包重置服务尚未就绪，请检查启动迁移。"
    elif result.status == "operation_conflict":
        msg = "本次新手礼包重置请求与已记录操作冲突。"
    elif result.status == "duplicate":
        msg = f"该新手礼包重置请求此前已完成，共重置 {result.reset_count} 名玩家。"
    elif result.succeeded:
        msg = f"新手礼包重置成功，共重置 {result.reset_count} 名玩家。"
    else:
        msg = "新手礼包重置未完成，请检查服务日志。"
    await handle_send(bot, event, msg)
    await xiuxian_novice.finish()

@create_new_rift.handle(parameterless=[Cooldown(cd_time=0)])
async def create_new_rift_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """生成秘境"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    await create_rift(bot, event)

@do_work_cz.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("重置悬赏令", known_rejections=("work_admin_reset_players_write_rejected",))
async def do_work_cz_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """重置所有用户的悬赏令"""
    from ...work.presentation.work_commands import count
    operation_id = _admin_operation_id(event, "work-refresh-reset", "all")
    operator_id = str(get_user_id(event) or "unknown")
    result = await asyncio.to_thread(
        work_admin_refresh_reset_application.reset_all,
        operation_id,
        operator_id,
        count,
    )
    if result.status == "schema_missing":
        msg = "悬赏令刷新次数重置服务尚未就绪，请检查启动迁移。"
    elif result.status == "operation_conflict":
        msg = "本次悬赏令刷新次数重置与已记录操作冲突。"
    elif result.status == "duplicate":
        msg = "该悬赏令刷新次数重置请求此前已完成。"
    elif result.succeeded:
        msg = "用户悬赏令刷新次数重置成功"
    else:
        msg = "用户悬赏令刷新次数重置未完成，请检查服务日志。"
    await handle_send(bot, event, msg)
    await do_work_cz.finish()

@training_reset.handle(parameterless=[Cooldown(cd_time=0)])
async def training_reset_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """重置所有用户的历练"""
    from ...training.presentation.training_commands import training_reset_limits

    operation_id = _admin_operation_id(event, "training-reset", "all")
    operator_id = str(get_user_id(event) or "unknown")

    def _work():
        return run_chunked_until_done(
            lambda: training_reset_limits(operation_id, operator_id)
        )

    def _done(result):
        if result.status == "operation_conflict":
            return "本次历练重置与已记录事件冲突"
        if not result.succeeded:
            return f"用户历练状态重置未完成：{result.status}"
        return (
            f"用户历练状态重置完成：已处理 {result.completed}/{result.total} 名玩家，"
            f"重置 {result.changed} 名，跳过 {result.skipped} 名"
        )

    await spawn_admin_job(
        bot,
        event,
        job_key=f"training-reset-all:{operator_id}",
        start_msg="🔄 全服历练重置已在后台开始，完成后另行通知。",
        work=_work,
        done_msg=_done,
        fail_prefix="全服历练重置失败",
    )
    await training_reset.finish()

@tower_reset.handle(parameterless=[Cooldown(cd_time=0)])
async def tower_reset_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """重置所有用户的通天塔层数"""
    from ...tower.presentation.tower_commands import reset_tower_floors
    from datetime import date

    iso = date.today().isocalendar()
    period_key = f"{iso.year}-W{iso.week:02d}"
    message_id = str(getattr(event, "message_id", "") or "").strip()
    operator_id = str(getattr(event, "user_id", "") or "0")
    operation_id = f"tower-reset:admin:{operator_id}:{message_id}" if message_id else None
    result = await reset_tower_floors(
        operation_id,
        source="admin",
        period_key=period_key,
    )
    if not result.succeeded:
        await handle_send(bot, event, result_failure("重置通天塔层数", result))
        await tower_reset.finish()
    msg = f"用户通天塔层数重置成功：重置 {result.changed}/{result.total} 人"
    await handle_send(bot, event, msg)
    await tower_reset.finish()

@boss_reset.handle(parameterless=[Cooldown(cd_time=0)])
async def boss_reset_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """重置所有用户的世界BOSS额度"""
    from ...boss.presentation.boss_commands import set_boss_limits_reset
    from ...boss.world_boss_repository import WorldBossDailyResetError
    if args.extract_plain_text().strip():
        await handle_send(bot, event, "重置世界BOSS无需参数，请直接发送指令。")
        await boss_reset.finish()
        return
    try:
        result = await set_boss_limits_reset()
    except (MatcherException, ProcessException):
        raise
    except WorldBossDailyResetError as exc:
        msg = _boss_reset_failure(exc.code, exc.details['subject'])
    except Exception as exc:
        msg = report_exception("世界BOSS额度重置", exc, event=event)
    else:
        if result.status == "duplicate":
            msg = f"今日世界BOSS额度已重置，共 {result.total} 名玩家"
        elif result.succeeded:
            msg = (
                f"用户世界BOSS额度重置完成：已处理 {result.completed}/{result.total} 名玩家，"
                f"重置 {result.changed} 名，跳过 {result.skipped} 名"
            )
        else:
            msg = _boss_reset_failure(getattr(result, 'reason', '') or result.status,
                                      getattr(result, 'subject', '') or result.business_date)
    await handle_send(bot, event, msg)
    await boss_reset.finish()


def _boss_reset_failure(reason, subject):
    messages = {
        'schema_missing': '世界BOSS额度重置服务尚未就绪，请检查启动迁移。',
        'world_boss_reset_operation_write_rejected': '重置任务写入被拒绝，本次登记已回滚。',
        'world_boss_reset_freeze_write_rejected': '重置名单写入被拒绝，本次登记已回滚。',
        'world_boss_reset_limit_write_rejected': '玩家额度写入被拒绝，当前分块已回滚，已完成分块保留。',
        'world_boss_reset_target_write_rejected': '玩家处理回执写入被拒绝，当前分块已回滚，已完成分块保留。',
        'world_boss_reset_progress_write_rejected': '重置进度写入被拒绝，当前分块已回滚，已完成分块保留。',
        'world_boss_reset_progress_invalid': '已有重置进度不一致，请联系管理员核对。',
    }
    for field, label in (
        ('boss_integral', '今日世界积分'), ('boss_stone', '今日BOSS灵石'), ('boss_battle_count', '今日讨伐次数'),
        ('previous_integral', '重置前积分回执'), ('previous_stone', '重置前灵石回执'),
        ('previous_battle_count', '重置前次数回执'),
    ):
        messages[field + '_invalid_numeric_value'] = f'{label}不是有效整数，当前分块未重置，请核对原始数据。'
        messages[field + '_precision_lost_real'] = f'{label}的历史REAL已丢失整数精度，当前分块未重置，请核对可信记录。'
    msg = result_failure('世界BOSS额度重置', {'status': reason, 'reason': reason}, messages=messages)
    return f"{msg}（原因：{reason}；主体：{subject}）"


@items_refresh.handle(parameterless=[Cooldown(cd_time=0)])
async def items_refresh_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """重载items"""
    try:
        await asyncio.to_thread(items.refresh)
    except Exception as exc:
        logger.warning("items reload failed: {}", type(exc).__name__)
        msg = "重载items失败，仍保留原有物品缓存，请检查数据文件及服务日志。"
    else:
        msg = "重载items完成"
    await handle_send(bot, event, msg)
    await items_refresh.finish()

def _resolve_blackhouse_target(args: Message) -> tuple[str | None, str | None]:
    plain_text = args.extract_plain_text().strip()
    target_user_id = None
    target_name = None

    at_qq = get_at_user_id(args)
    if at_qq:
        target_user_id = str(at_qq)
        user = _sql_message().get_user_info_with_id(target_user_id)
        if user:
            target_name = user.get("user_name") or target_user_id
        else:
            target_name = target_user_id
    elif plain_text:
        tokens = plain_text.split()
        dao_name = tokens[-1]
        user = _sql_message().get_user_info_with_name(dao_name)
        if user:
            target_user_id = str(user["user_id"])
            target_name = user.get("user_name") or target_user_id
        elif re.fullmatch(r"[A-Za-z0-9_\-]{4,64}", dao_name):
            # 允许直接封禁未注册 openid/QQ，作为全局娱乐封禁
            target_user_id = dao_name
            target_name = dao_name
    return target_user_id, target_name


def _blackhouse_storage_error(exc: Exception) -> str:
    logger.warning("admin blackhouse storage failed: {}", type(exc).__name__)
    if isinstance(exc, RuntimeError) and str(exc) == "schema_missing":
        return "小黑屋服务尚未就绪，请检查启动迁移。"
    return "小黑屋操作失败：存储服务异常，请检查服务日志。"


@blackhouse.handle(parameterless=[Cooldown(cd_time=0)])
async def blackhouse_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    bot, _ = await assign_bot(bot=bot, event=event)
    try:
        target_user_id, target_name = _resolve_blackhouse_target(args)
    except Exception as exc:
        await handle_send(bot, event, _blackhouse_storage_error(exc))
        return

    if not target_user_id:
        await handle_send(bot, event, "未找到目标用户！请正确艾特、输入道号，或直接输入用户ID。")
        return

    try:
        expected_banned = admin_application.blackhouse_snapshot(str(target_user_id))
        result = admin_application.set_blackhouse_status(
            _admin_operation_id(event, "blackhouse-ban", str(target_user_id)),
            str(get_user_id(event) or "unknown"), str(target_user_id), expected_banned, True,
            name=str(target_name or target_user_id),
        )
    except Exception as exc:
        await handle_send(bot, event, _blackhouse_storage_error(exc))
        return
    status = result.status
    if status == "duplicate":
        msg = "该请求已处理，请查看小黑屋名单确认当前状态。"
    elif status == "schema_missing":
        msg = "小黑屋服务尚未就绪，请检查启动迁移。"
    elif not result.succeeded or status not in {"changed", "unchanged"}:
        msg = f"小黑屋操作失败：{status}，请重新查询名单后重试。"
    elif status == "unchanged":
        msg = f"{target_name} 已在小黑屋中。"
    else:
        msg = f"{target_name} 已被关入小黑屋（全局封禁，含娱乐指令）！"
    await handle_send(bot, event, msg)


@unblackhouse.handle(parameterless=[Cooldown(cd_time=0)])
async def unblackhouse_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    bot, _ = await assign_bot(bot=bot, event=event)
    try:
        target_user_id, target_name = _resolve_blackhouse_target(args)
    except Exception as exc:
        await handle_send(bot, event, _blackhouse_storage_error(exc))
        return

    if not target_user_id:
        await handle_send(bot, event, "未找到目标用户！请正确艾特、输入道号，或直接输入用户ID。")
        return

    try:
        expected_banned = admin_application.blackhouse_snapshot(str(target_user_id))
        result = admin_application.set_blackhouse_status(
            _admin_operation_id(event, "blackhouse-unban", str(target_user_id)),
            str(get_user_id(event) or "unknown"), str(target_user_id), expected_banned, False,
            name=str(target_name or target_user_id),
        )
    except Exception as exc:
        await handle_send(bot, event, _blackhouse_storage_error(exc))
        return
    status = result.status
    if status == "duplicate":
        msg = "该请求已处理，请查看小黑屋名单确认当前状态。"
    elif status == "schema_missing":
        msg = "小黑屋服务尚未就绪，请检查启动迁移。"
    elif not result.succeeded or status not in {"changed", "unchanged"}:
        msg = f"小黑屋操作失败：{status}，请重新查询名单后重试。"
    elif status == "unchanged":
        msg = f"{target_name} 当前未被封禁。"
    else:
        msg = f"{target_name} 已从小黑屋释放，恢复自由！"
    await handle_send(bot, event, msg)


@view_blackhouse.handle(parameterless=[Cooldown(cd_time=0)])
async def view_blackhouse_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, _ = await assign_bot(bot=bot, event=event)

    try:
        banned_users = admin_application.list_blackhoused_users()
    except Exception as exc:
        await handle_send(bot, event, _blackhouse_storage_error(exc))
        return
    if not banned_users:
        await handle_send(bot, event, "当前小黑屋空空如也～")
        return

    msg = "【小黑屋在押人员】\n"
    for row in banned_users:
        name = row.get("name") or row.get("user_id")
        uid = row.get("user_id")
        msg += f"- {name}（{uid}）\n"
    await handle_send(bot, event, msg.rstrip())


@super_help.handle(parameterless=[Cooldown(cd_time=0)])
async def super_help_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """修仙管理帮助"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    
    help_msg = """
**修仙管理手册**

> 管理员专用指令

**资源管理**
→ 神秘力量 [数量] all
> 全服发放或扣除灵石
→ 神秘力量 [数量] [道号]
> 给指定用户发放或扣除灵石
→ 传承力量 [数量] all
> 全服发放或扣除思恋结晶
→ 传承力量 [数量] [道号]
> 给指定用户发放或扣除思恋结晶
→ 创造力量 [物品] [数量]
> 给自己发物品
→ 创造力量 [物品] [数量] all
> 全服发物品
→ 创造力量 [物品] [数量] [道号]
> 给指定用户发物品
→ 毁灭力量 [物品] [数量]
> 给自己扣物品
→ 毁灭力量 [物品] [数量] all
> 全服扣物品
→ 毁灭力量 [物品] [数量] [道号]
> 给指定用户扣物品
→ 赠送称号 [称号] all
> 全服赠送称号
→ 赠送称号 [称号] [道号]
> 给指定用户赠送称号
注
> 数量可以为负数。

**境界管理**
→ 造化力量 [境界] [道号]
> 修改用户境界
→ 轮回力量 [1-9] [道号] - 修改用户灵根
   (1混沌 2融合 3超 4龙 5天 6千世 7万世 8永恒 9命运)
→ 修为调整 [修为数]
> 全服发修为
→ 修为调整 [道号] [修为数]
> 给指定用户发修为
注
> 修为数可以为负数。

**世界BOSS管理**
→ 世界BOSS生成 [数量]
> 生成随机境界BOSS
→ 世界BOSS指定生成 [境界] [名称]
> 生成指定BOSS
→ 世界BOSS全部生成
> 一键生成所有境界BOSS
→ 世界BOSS天罚 [编号] / 天罚世界BOSS [编号]
> 删除指定BOSS
→ 世界BOSS全部天罚 / 天罚全部世界BOSS
> 清空所有BOSS
→ 重置世界BOSS
> 重置玩家世界BOSS额度

**补偿系统管理**
→ 新增补偿 [ID] [物品] [原因] [有效期] [生效期]
> 创建新补偿
   示例
   > 新增补偿 0 灵石x100000,渡厄丹x5 维护补偿 30天 0
→ 删除补偿 [ID]
> 删除指定补偿
→ 补偿列表
> 查看所有补偿
→ 清空补偿
> 清空所有补偿数据

**礼包系统管理**
→ 新增礼包 [ID] [物品] [原因] [有效期] [生效期]
> 创建新礼包
   示例
   > 新增礼包 0 灵石x100000,渡厄丹x1 新人礼包 无限 0
→ 删除礼包 [ID]
> 删除指定礼包
→ 礼包列表
> 查看所有礼包
→ 清空礼包
> 清空所有礼包数据

**兑换码系统管理**
→ 新增兑换码 [兑换码] [物品] [使用上限] [有效期] [生效期]
> 创建新兑换码
   示例
   > 新增兑换码 XMAS2024 灵石x1000000,渡厄丹x1 100 30天 0
→ 删除兑换码 [兑换码]
> 删除指定兑换码
→ 兑换码列表
> 查看所有兑换码
→ 清空兑换码
> 清空所有兑换码数据

**邀请系统管理**
→ 邀请奖励设置 [门槛] [物品]
> 设置邀请奖励
   示例
   > 邀请奖励设置 5 渡厄丹x5,灵石x10000000
→ 邀请奖励列表
> 查看所有邀请奖励设置

**系统管理**
→ 重置状态
> 重置所有用户状态
→ 重置状态 [道号]
> 重置指定用户状态
→ 修仙适配
> 适配修仙2的境界到修仙2魔改版
→ 背包检测
> 检测背包数量、物品名和已装备物品异常并修复
→ 重载items
> 重新加载物品数据
→ 启用修仙功能 / 禁用修仙功能
> 群修仙功能开关（默认开；关闭后仅修仙帮助提示开启命令，娱乐不受限）
→ 开启进群欢迎 / 关闭进群欢迎
> 本群进群欢迎（全局默认开，欢迎消息可带关闭按钮）
→ 指令禁用 [具体指令名或别名,...]
> 逗号分隔多个指令；仅禁用该主指令及其别名/参数，管理员指令不可禁
→ 指令解禁 [具体指令名或别名,...]
> 解禁具体指令；功能分类批量操作请使用 Web 指令管理
→ 指令列表 [页码]
> 按玩法分页查看（每页30条）；指令列表 禁用 [页码] 仅看禁用；可加关键词筛选
→ 启用私聊功能 / 禁用私聊功能
> 私聊修仙功能开关
→ 开启自动灵根 / 关闭自动灵根
> 自动选择灵根开关
→ 启用自动宗名 / 禁用自动宗名
> 自动随机宗门名开关

**用户管控**
→ 小黑屋 [目标]
> 全局封禁（含娱乐；可艾特/道号/用户ID，无需先注册修仙）
→ 解除小黑屋 [目标]
> 解除全局封禁
→ 查看小黑屋 / 小黑屋列表
> 查看全局封禁名单
→ 用户伪装 [目标]
> 伪装成指定用户
→ 用户伪装 取消
> 取消当前伪装

**交易管理**
→ 系统仙肆上架 [物品名称] [价格] [数量]
> 不带数量为无限
→ 系统仙肆下架 [物品仙肆ID]
> 下架系统仙肆物品
→ 清空仙肆
> 清空所有仙肆上架并退回
→ 清空鬼市
> 清空所有道友的摆摊和求购
→ 开启拍卖
> 开启拍卖
→ 结束拍卖
> 结束拍卖
→ 封闭拍卖
> 禁止自动开启拍卖
→ 解封拍卖
> 取消禁止

**功能管理**
→ 清空仙缘
> 清除所有未领取仙缘
→ 生成秘境
> 生成新秘境
→ 开启魔修入侵
> 手动开启本期魔修入侵
→ 关闭魔修入侵
> 手动结束当前魔修入侵
→ 开启天降灵脉
> 手动开启天降灵脉
→ 关闭天降灵脉
> 手动关闭当前天降灵脉
→ 重置悬赏令
> 重置所有玩家悬赏令次数
→ 重置通天塔
> 重置玩家通天塔层数
→ 重置历练
> 重置当前历练状态
→ 重置副本 / 手动重置
> 重置副本状态
→ 重置前尘 / 重置前尘 all
> 重置所有前尘状态
→ 重置幻境
> 重置当前幻境数据
→ 清空幻境
> 仅清空幻境玩家数据
→ 重置新手礼包
> 重置新手礼包领取状态

**数据维护**
→ 转换QQID
> 将数据库中的QQ ID迁移为真实ID
→ ID更新 [旧ID] [新ID]
> 手动迁移数据库中的单个用户ID
→ ID交换 [ID1] [ID2]
> 交换数据库中的两个用户ID

**调试工具**
→ 消息信息
> 查看当前/引用消息事件信息
→ 取链接
> 引用一条消息，提取图片/附件链接
→ 取raw
> 仅返回消息信息同款原始 Event JSON
→ 取reply
> 返回 raw 中的 reply 段（需引用）
→ dm [Markdown内容]
> 直接发送原生Markdown
→ md模板 [模板参数]
> 测试自定义Markdown模板
→ 按钮测试 [按钮]
> 测试原生Markdown + 自定义键盘
→ 点歌配置 查看
> 查看点歌配置
→ 点歌配置 设置 song_limit 10
> 设置单次点歌数量
→ 点歌配置 设置 default_platform netease
> 设置默认点歌平台
→ 点歌配置 设置 page_size 5
> 设置点歌列表分页数量

**广播管理**
→ 群聊广播 [时间] [内容]
> 向群聊广播，每群一次
→ 私聊广播 [时间] [内容]
> 向私聊广播，每人一次
→ 全局广播 [时间] [内容]
> 群聊+私聊全局广播
   示例
   > 群聊广播 1天 服务器将在今晚23:00维护
   时间格式
   > 1天 / 1小时 / 1分钟 / 1天1小时10分钟；不填时默认1天
→ 查看广播 / 广播列表
> 查看当前广播任务
→ 取消广播 [广播ID]
> 取消指定广播
→ 清空广播 [群聊/私聊/全局/全部]
> 清空指定类型广播任务

**状态与更新**
→ 插件帮助
> 查看插件状态帮助
→ bot信息
> 获取机器人和修仙数据
→ 系统信息
> 获取系统信息
→ ping测试
> 测试网络延迟
→ 更新日志
> 获取版本日志
→ 版本查询
> 获取最近发布的版本
→ 版本更新 [版本]
> 指定版本或更新最新版本
→ 检测更新
> 检测是否需要更新

---
> [] 表示必填参数，() 表示可选参数。
> GitHub 项目：liyw0205/nonebot_plugin_xiuxian_2_pmv
    """.strip()

    page = parse_page_arg(args.extract_plain_text())
    help_msg, page, total_pages = paginate_text_blocks(help_msg, page, per_page=4)
    help_msg = f"{help_msg}\n\n发送“修仙手册 页码”可跳转页面。"
    button_kwargs = build_pagination_buttons(
        "修仙手册",
        page,
        total_pages,
        extras=[
            ("广播", "广播帮助"),
            ("补偿", "补偿管理"),
            ("插件", "插件帮助"),
            ("查看", "查看广播"),
        ],
    )
    await send_help_message(
        bot, event, help_msg,
        **button_kwargs
    )
    await super_help.finish()

mb_template_test = on_command("md模板", permission=SUPERUSER, priority=5, block=True)
@mb_template_test.handle(parameterless=[Cooldown(cd_time=0)])
async def mb_template_test_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """
    使用自定义Markdown模板发送消息，并支持按钮
    """
    raw_args = args.extract_plain_text()
    if not raw_args:
        await delivery_service.reply(bot, event, "请提供模板参数，格式如下：mid=模板ID bid=按钮ID k=a,v=\"xx\" k=b k=c,v=x k=d,v=[\"xx\",\"xx\"] button_id=按钮ID")
        return

    config = XiuConfig()
    try:
        template_id, button_id, params = parse_markdown_template_args(
            raw_args,
            markdown_id=config.markdown_id,
            markdown_id2=config.markdown_id2,
            button_id=config.button_id,
            button_id2=config.button_id2,
        )
    except MarkdownTemplateInputError as exc:
        if exc.reason == "missing_args":
            await delivery_service.reply(bot, event, "请提供模板参数，格式如下：mid=模板ID bid=按钮ID k=a,v=\"xx\" k=b k=c,v=x k=d,v=[\"xx\",\"xx\"] button_id=按钮ID")
        elif exc.reason == "missing_template_id":
            await delivery_service.reply(bot, event, "请提供模板ID (mid=模板ID)")
        else:
            await delivery_service.reply(bot, event, "Markdown模板参数超出限制，已拒绝处理。")
        return

    try:
        msg = MessageSegment.markdown_template(bot, template_id, params, button_id)
        await delivery_service.reply(bot, event, msg)
    except Exception as e:
        err = str(e)
        logger.warning(f"dm发送markdown模板失败 ({type(e).__name__})")

        reason = "Markdown模板发送失败，请检查内容格式或平台是否支持。"

        m_msg = re.search(r"message=([^,>]+)", err)
        m_code = re.search(r"code=(\d+)", err)

        if m_msg:
            reason = m_msg.group(1).strip()
            if m_code:
                reason = f"\n{reason}\n错误码：{m_code.group(1)}"
        await delivery_service.reply(bot, event, f"Markdown模板发送失败：{reason}")

@keyboard_test_cmd.handle(parameterless=[Cooldown(cd_time=0.5)])
async def keyboard_test_cmd_(
    bot: Bot,
    event: GroupMessageEvent | PrivateMessageEvent,
    args: Message = CommandArg(),
):
    bot, _ = await assign_bot(bot=bot, event=event)

    raw = args.extract_plain_text() if hasattr(args, "extract_plain_text") else str(args)
    rows = _parse_keyboard_test_rows(raw)

    try:
        msg = MessageSegment.markdown_keyboard(bot, " ", rows)
        await delivery_service.reply(bot, event, msg)
    except Exception as e:
        err = str(e)
        logger.error(f"按钮测试发送失败 ({type(e).__name__})")

        reason = "按钮测试发送失败，请确认当前为 QQ 官方适配器且平台支持自定义键盘。"
        m_msg = re.search(r"message=([^,>]+)", err)
        m_code = re.search(r"code=(\d+)", err)
        if m_msg:
            reason = m_msg.group(1).strip()
            if m_code:
                reason = f"\n{reason}\n错误码：{m_code.group(1)}"

        await handle_send(bot, event, reason)


@dm_command.handle(parameterless=[Cooldown(cd_time=0.5)])
async def dm_command_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    bot, _ = await assign_bot(bot=bot, event=event)

    text = str(args).strip()

    if not text:
        await handle_send(bot, event, "用法：dm Markdown内容\n示例：dm # 你好")
        return

    # 只修 mqqapi inlinecmd，别再全局 replace(':/', '://')
    text = fix_mqqapi_inlinecmd_links(text)

    try:
        msg = MessageSegment.markdown(bot, text)
        await delivery_service.reply(bot, event, msg)

    except Exception as e:
        err = str(e)
        logger.warning(f"dm发送markdown失败 ({type(e).__name__})")

        reason = "Markdown发送失败，请检查内容格式或平台是否支持。"

        m_msg = re.search(r"message=([^,>]+)", err)
        m_code = re.search(r"code=(\d+)", err)

        if m_msg:
            reason = m_msg.group(1).strip()
            if m_code:
                reason = f"\n{reason}\n错误码：{m_code.group(1)}"

        await handle_send(bot, event, f"Markdown发送失败：{reason}")
        
@impersonate_user_command.handle(parameterless=[Cooldown(cd_time=0.1)])
async def impersonate_user_command_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """
    用户伪装功能：管理员可以伪装成其他用户来执行命令。
    用法：
    用户伪装 [目标ID/@用户/道号] - 伪装成指定用户
    用户伪装 取消    - 取消当前伪装
    用户伪装 off     - 取消当前伪装
    """
    bot, _ = await assign_bot(bot=bot, event=event)
    admin_user_id = str(event.get_user_id())
    arg_text = args.extract_plain_text().strip()

    try:
        if arg_text.lower() in {"取消", "off"}:
            previous = admin_impersonation_application.cancel(admin_user_id)
            msg = "已取消用户伪装。您现在是您自己了。" if previous else "您当前没有伪装任何用户。"
        elif not arg_text and not has_at_user(args):
            current_target_id = admin_impersonation_application.get_target(admin_user_id)
            if current_target_id:
                target_user_info = _sql_message().get_user_info_with_id(current_target_id)
                target_name = target_user_info['user_name'] if target_user_info else f"ID: {current_target_id}"
                msg = f"您当前正在伪装用户：{target_name}。\n发送「用户伪装 取消」停止伪装。"
            else:
                msg = "用法：用户伪装 [目标ID/@用户/道号] 或 用户伪装 取消"
        else:
            reader = _sql_message()
            target_user_id, target_user_info = admin_impersonation_application.resolve_target(
                arg_text,
                mentioned_id=get_at_user_id(args),
                by_id=reader.get_user_info_with_id,
                by_name=reader.get_user_info_with_name,
            )
            if not target_user_id:
                msg = "未找到可伪装目标，请输入目标ID/@用户/道号"
            else:
                if target_user_info:
                    msg = (
                        f"您已成功伪装成用户：{target_user_info['user_name']} (ID {target_user_id})。\n"
                        "后续所有修仙命令都将以此用户身份执行，直至您取消伪装。"
                    )
                else:
                    msg = (
                        f"您已成功伪装为 ID：{target_user_id}。\n"
                        "该ID当前不在数据库，仅提醒，不影响伪装执行。\n"
                        "后续所有修仙命令都将以此身份执行，直至您取消伪装。"
                    )
                admin_impersonation_application.set_target(admin_user_id, target_user_id)
    except Exception as exc:
        logger.warning("impersonation command failed: {}", type(exc).__name__)
        msg = "用户伪装操作失败，请检查服务日志。"
    await handle_send(bot, event, msg)


@migrate_qqid_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def migrate_qqid_cmd_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """将数据库中的QQ user_id迁移为真实ID"""
    bot, _ = await assign_bot(bot=bot, event=event)
    if not str(XiuConfig().gsk_link or "").strip():
        await handle_send(bot, event, "当前gsk地址为空，请先修改配置gsk_link")
        await migrate_qqid_cmd.finish()
        return
    await handle_send(bot, event, "开始QQID转换，将优先恢复未完成批次，请稍候...")
    try:
        result = await asyncio.to_thread(
            admin_qqid_application.run,
            _admin_operation_id(event, "qqid-conversion", "all"),
            str(event.get_user_id()),
        )
        _, msg = AdminQqidApplication.format_result(result)
    except Exception as exc:
        logger.warning("QQID conversion command failed: {}", type(exc).__name__)
        msg = "QQID转换未确认，请检查服务日志；再次发送转换QQID可恢复已开始的批次。"
    await handle_send(bot, event, msg)
    await migrate_qqid_cmd.finish()


@update_id_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def update_id_cmd_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """
    手动ID更新
    用法：ID更新 ID1 ID2
    规则：
    - ID1不存在不更新
    - ID2存在则提示并拒绝
    """
    bot, _ = await assign_bot(bot=bot, event=event)
    arg_list = args.extract_plain_text().strip().split()

    if len(arg_list) != 2:
        await handle_send(bot, event, "用法：ID更新 ID1 ID2\n示例：ID更新 123456 987654")
        return

    old_id, new_id = arg_list[0], arg_list[1]

    await handle_send(bot, event, f"开始执行手动ID更新：{old_id} -> {new_id}\n正在校验并更新 SQLite，请稍候...")

    outcome = await asyncio.to_thread(
        admin_application.update_user_id,
        _admin_operation_id(event, "id-update", "single"),
        old_id,
        new_id,
    )
    await handle_send(bot, event, outcome.message)
    await update_id_cmd.finish()

@swap_id_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def swap_id_cmd_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """
    ID交换
    用法：ID交换 ID1 ID2
    规则：ID1和ID2都必须存在
    """
    bot, _ = await assign_bot(bot=bot, event=event)
    arg_list = args.extract_plain_text().strip().split()

    if len(arg_list) != 2:
        await handle_send(bot, event, "用法：ID交换 ID1 ID2\n示例：ID交换 123456 654321")
        return

    id1, id2 = arg_list[0], arg_list[1]
    await handle_send(bot, event, f"开始执行ID交换：{id1} - {id2}\n正在校验并更新 SQLite，请稍候...")

    outcome = await asyncio.to_thread(
        admin_application.swap_user_ids,
        _admin_operation_id(event, "id-swap", "pair"),
        id1,
        id2,
    )
    await handle_send(bot, event, outcome.message)
    await swap_id_cmd.finish()

@group_broadcast_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def group_broadcast_cmd_(
    bot: Bot,
    event: GroupMessageEvent | PrivateMessageEvent,
    args: Message = CommandArg(),
):
    bot, _ = await assign_bot(bot=bot, event=event)

    raw = str(args).strip()
    try:
        duration_minutes, content = parse_broadcast_duration_and_content(raw)
    except (ValueError, OverflowError):
        await handle_send(bot, event, "广播时间无效或超出范围，请使用合理的天/小时/分钟数。")
        return

    if not content:
        await handle_send(
            bot,
            event,
            "用法：群聊广播 [时间] 广播内容\n"
            "\n示例：\n"
            "群聊广播 广播测试\n"
            "群聊广播 1天 广播测试\n"
            "群聊广播 1小时 广播测试\n"
            "群聊广播 1分钟 广播测试\n"
            "群聊广播 1天1小时10分钟 广播测试"
        )
        return

    try:
        msg = await start_broadcast(
            bot,
            "group",
            fix_mqqapi_inlinecmd_links(content),
            duration_minutes=duration_minutes,
        )
    except Exception as exc:
        logger.warning("group broadcast creation failed: {}", type(exc).__name__)
        msg = "广播创建失败，请检查参数、适配器配置及服务日志。"
    await handle_send(bot, event, msg)


@private_broadcast_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def private_broadcast_cmd_(
    bot: Bot,
    event: GroupMessageEvent | PrivateMessageEvent,
    args: Message = CommandArg(),
):
    bot, _ = await assign_bot(bot=bot, event=event)

    raw = str(args).strip()
    try:
        duration_minutes, content = parse_broadcast_duration_and_content(raw)
    except (ValueError, OverflowError):
        await handle_send(bot, event, "广播时间无效或超出范围，请使用合理的天/小时/分钟数。")
        return

    if not content:
        await handle_send(
            bot,
            event,
            "用法：私聊广播 [时间] 广播内容\n"
            "\n示例：\n"
            "私聊广播 广播测试\n"
            "私聊广播 1天 广播测试\n"
            "私聊广播 1小时 广播测试\n"
            "私聊广播 1分钟 广播测试\n"
            "私聊广播 1天1小时10分钟 广播测试"
        )
        return

    try:
        msg = await start_broadcast(
            bot,
            "private",
            fix_mqqapi_inlinecmd_links(content),
            duration_minutes=duration_minutes,
        )
    except Exception as exc:
        logger.warning("private broadcast creation failed: {}", type(exc).__name__)
        msg = "广播创建失败，请检查参数、适配器配置及服务日志。"
    await handle_send(bot, event, msg)


@global_broadcast_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def global_broadcast_cmd_(
    bot: Bot,
    event: GroupMessageEvent | PrivateMessageEvent,
    args: Message = CommandArg(),
):
    bot, _ = await assign_bot(bot=bot, event=event)

    raw = str(args).strip()
    try:
        duration_minutes, content = parse_broadcast_duration_and_content(raw)
    except (ValueError, OverflowError):
        await handle_send(bot, event, "广播时间无效或超出范围，请使用合理的天/小时/分钟数。")
        return

    if not content:
        await handle_send(
            bot,
            event,
            "用法：全局广播 [时间] 广播内容\n"
            "\n示例：\n"
            "全局广播 广播测试\n"
            "全局广播 1天 广播测试\n"
            "全局广播 1小时 广播测试\n"
            "全局广播 1分钟 广播测试\n"
            "全局广播 1天1小时10分钟 广播测试"
        )
        return

    try:
        msg = await start_broadcast(
            bot,
            "global",
            fix_mqqapi_inlinecmd_links(content),
            duration_minutes=duration_minutes,
        )
    except Exception as exc:
        logger.warning("global broadcast creation failed: {}", type(exc).__name__)
        msg = "广播创建失败，请检查参数、适配器配置及服务日志。"
    await handle_send(bot, event, msg)


@view_broadcast_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def view_broadcast_cmd_(
    bot: Bot,
    event: GroupMessageEvent | PrivateMessageEvent,
):
    bot, _ = await assign_bot(bot=bot, event=event)
    try:
        msg = format_broadcast_status()
    except Exception as exc:
        logger.warning("broadcast status failed: {}", type(exc).__name__)
        msg = "读取广播失败，请检查服务日志。"
    await handle_send(bot, event, msg)


@cancel_broadcast_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def cancel_broadcast_cmd_(
    bot: Bot,
    event: GroupMessageEvent | PrivateMessageEvent,
    args: Message = CommandArg(),
):
    bot, _ = await assign_bot(bot=bot, event=event)

    bid = args.extract_plain_text().strip()
    try:
        msg = cancel_broadcast(bid)
    except Exception as exc:
        logger.warning("broadcast cancel failed: {}", type(exc).__name__)
        msg = "取消广播失败，请检查服务日志。"
    await handle_send(bot, event, msg)


@clear_broadcast_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def clear_broadcast_cmd_(
    bot: Bot,
    event: GroupMessageEvent | PrivateMessageEvent,
    args: Message = CommandArg(),
):
    bot, _ = await assign_bot(bot=bot, event=event)

    raw = args.extract_plain_text().strip()
    kind = parse_clear_broadcast_kind(raw)

    try:
        msg = clear_broadcast(kind)
    except Exception as exc:
        logger.warning("broadcast clear failed: {}", type(exc).__name__)
        msg = "清空广播失败，请检查服务日志。"
    await handle_send(bot, event, msg)


@broadcast_help_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def broadcast_help_cmd_(
    bot: Bot,
    event: GroupMessageEvent | PrivateMessageEvent,
):
    bot, _ = await assign_bot(bot=bot, event=event)

    msg = """
**广播系统帮助**

**创建广播**

**群聊广播**
指令：
群聊广播 [时间] 广播内容

说明：
只向群聊/频道群聊发送广播。
每个群只发送一次。
到期后不再继续补发。

示例：
群聊广播 服务器将在今晚 23:00 维护，请提前下线。
群聊广播 1天 服务器将在今晚 23:00 维护，请提前下线。
群聊广播 1小时 临时通知：活动即将开启。
群聊广播 1分钟 测试广播。
群聊广播 1天1小时10分钟 长时间广播测试。


**私聊广播**
指令：
私聊广播 [时间] 广播内容

说明：
只向私聊/频道私信用户发送广播。
每个用户只发送一次。
到期后不再继续补发。

示例：
私聊广播 今日活动已开启，记得上线领取奖励。
私聊广播 1小时 今日活动已开启，记得上线领取奖励。


**全局广播**
指令：
全局广播 [时间] 广播内容

说明：
同时面向群聊和私聊广播。
每个群/每个用户只发送一次。
到期后不再继续补发。

示例：
全局广播 # 系统通知
今日更新已完成，祝各位道友修仙愉快。

全局广播 1天 # 系统通知
今日更新已完成，祝各位道友修仙愉快。


**广播时间格式**

时间格式：
x天/x小时/x分钟

可以顺序组合：
1天
1小时
1分钟
1天10分钟
1天1小时10分钟

没有时间参数时：
默认 1 天，也就是 1440 分钟。

注意：
时间参数只会解析广播内容最开头的连续时间格式。
例如：
群聊广播 1天 广播测试内容
会解析为有效期 1 天，内容为“广播测试内容”。

如果开头不是时间格式：
群聊广播 广播测试 1天
则不会解析时间，默认有效期 1 天，整段都是广播内容。


**查看广播**

指令：
查看广播

或：
广播列表

说明：
查看当前内存中的广播任务，包括：
- 广播ID
- 状态
- 广播类型
- 适配器
- 是否 Markdown
- 有效时长
- 过期时间
- 剩余时间
- 已发群数量
- 已发用户数量
- 错误数量
- 内容预览


**取消广播**

指令：
取消广播 广播ID

示例：
取消广播 BC12AB34CD

说明：
取消指定广播后，不再自动补发。
已发送过的群/用户不会撤回。


**清空广播**

指令：
清空广播 [类型]

支持类型：
- 群聊
- 私聊
- 全局
- 全部
- all

示例：
清空广播 群聊
清空广播 私聊
清空广播 全局
清空广播 全部
清空广播 all
清空广播

说明：
不填写类型时，默认清空全部广播任务。


**发送机制说明**

【QQ适配器】
QQ官方适配器无法完全主动发送广播。
创建广播时：
- 只会向最近1分钟内有消息的群/用户发送。
- 后续如果某个未发送过的群/用户再次发消息，会自动补发。
- 每个群/每个用户只发一次。
- 广播过期后不再补发。

【OneBot V11适配器】
OB11支持主动发送。
创建广播时：
- 会读取历史消息中出现过的群ID/用户ID并发送。
- 后续如果出现新群/新用户，会自动补发。
- 每个群/每个用户只发一次。
- 广播过期后不再补发。


**Markdown说明**

如果配置中 markdown_status = True：
- QQ适配器：使用原生Markdown发送。
- OB11适配器：使用合并转发方式发送Markdown内容。

如果 markdown_status = False：
- 使用普通文本消息发送。


**注意事项**

1. 广播任务只保存在内存中。
   机器人重启后，广播任务会自动丢失。

2. 同一个广播任务中：
   每个群只发一次，每个用户只发一次。

3. QQ适配器补发依赖用户/群的新消息。
   如果某个群或用户一直没有发消息，就不会触发补发。

4. 被屏蔽的群聊或私聊不会补发广播。

5. 如果需要停止后续补发，请使用：
   取消广播 广播ID

6. 如果需要直接清空广播任务，请使用：
   清空广播
""".strip()

    await send_help_message(
        bot, event, msg,
        k1="查看", v1="查看广播",
        k2="取消", v2="取消广播",
        k3="清空", v3="清空广播"
    )
