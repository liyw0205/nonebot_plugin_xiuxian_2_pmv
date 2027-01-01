from ....adapters.nonebot.matchers import on_command
from types import SimpleNamespace
from ....adapters.nonebot.framework import CommandArg
from ....adapters.nonebot.event_bridge import (
    Bot,
    GROUP,
    Message,
    GroupMessageEvent,
    PrivateMessageEvent,
    MessageSegment
)
import random
import time

from typing import Dict, List
from ....paths import get_paths
from ..application import ImpartPkApplication
from ....adapters.nonebot.command_guard import guard_command, result_failure
from ..closing_status import (
    closing_settlement_lines,
    closing_status_lines,
)
from ....infrastructure.ids import UUIDGenerator
from ....infrastructure.random_source import SystemRandom
from ....infrastructure.clock import SystemClock
import time
from ....paths import get_paths
from ....adapters.nonebot.cooldown import assign_bot, Cooldown
from ....infrastructure.database.number_binding import as_int_like
from ....infrastructure.config.game_catalog import jsondata
from ....adapters.nonebot.framework import logger
from datetime import datetime
from ....adapters.nonebot.player_checks import check_user
from ....infrastructure.messaging.text_image import get_msg_pic
from ....adapters.nonebot.message_helpers import send_msg_handler
from ....adapters.nonebot.message_helpers import handle_send
from ....adapters.nonebot.player_checks import check_user_type
from ....core.number_format import number_to
from ...info.statistics_service import update_statistics_value
from ....infrastructure.observability.player_logs import log_message
from ....adapters.nonebot.player_checks import update_last_check_info_time
from ...map.spirit_vein import apply_spirit_vein_exp_bonus as _apply_spirit_vein_exp_bonus
from .. import impart_pk_uitls
from ..impart_pk_uitls import impart_pk_check
from .xu_world import xu_world
from .impart_pk import impart_pk
from ..transaction_service import ImpartTrainingSettlementService
from ..transaction_service import ImpartExploreSettlementService
from ..transaction_service import ImpartBattleBatchService
from ..transaction_service import ImpartClosingSettlementService
from ..transaction_service import ImpartClosingEnterService
from ..transaction_service import ImpartProjectJoinService
from ....infrastructure.config.main import XiuConfig
from ...impart.impart_card_bonus import effective_xu_impart_exp_up, xu_impart_lv_bonus
from ...tasks.task_data import record_task_progress
from ....infrastructure.database.game_storage import XiuxianDateManage, OtherSet, UserBuffDate, XIUXIAN_IMPART_BUFF
from ....adapters.nonebot.events import NICKNAME
xiuxian_impart = XIUXIAN_IMPART_BUFF()
_sql_message_instance = None


def _sql_message():
    global _sql_message_instance
    if _sql_message_instance is None:
        _sql_message_instance = XiuxianDateManage()
    return _sql_message_instance


def _resolve_impart_closing_user_id(event, user_info) -> str:
    """Prefer the character actually in 虚神界闭关 (type=4).

    check_user maps to avatar active_id. If the player switched avatars while the
    main body (or another identity) remains type=4, settle that closing target
    instead of reporting idle on the active avatar.
    """
    active_id = str(user_info["user_id"])
    candidates = [active_id]
    try:
        original_id = str(event.get_user_id())
    except Exception:
        original_id = active_id
    if original_id and original_id not in candidates:
        candidates.append(original_id)
    for uid in candidates:
        cd = _sql_message().get_user_cd(uid)
        if cd is not None and int(cd.get("type") or 0) == 4:
            return uid
    return active_id


_impart_training_settlement_service_instance = None
_impart_explore_settlement_service_instance = None
_impart_closing_settlement_service_instance = None
_impart_battle_batch_service_instance = None
_impart_closing_enter_service_instance = None
_impart_project_join_service_instance = None
impart_pk_application = ImpartPkApplication(get_paths().game_db, get_paths().impart_db, get_paths().player_db)
runtime_ids = UUIDGenerator()
runtime_random = SystemRandom()
runtime_clock = SystemClock()


def _impart_training_settlement_service():
    global _impart_training_settlement_service_instance
    if _impart_training_settlement_service_instance is None:
        _impart_training_settlement_service_instance = ImpartTrainingSettlementService(
            get_paths().game_db, get_paths().impart_db, get_paths().player_db
        )
    return _impart_training_settlement_service_instance


def _impart_explore_settlement_service():
    global _impart_explore_settlement_service_instance
    if _impart_explore_settlement_service_instance is None:
        _impart_explore_settlement_service_instance = ImpartExploreSettlementService(
            get_paths().game_db, get_paths().impart_db, get_paths().player_db
        )
    return _impart_explore_settlement_service_instance


def _impart_closing_settlement_service():
    global _impart_closing_settlement_service_instance
    if _impart_closing_settlement_service_instance is None:
        _impart_closing_settlement_service_instance = ImpartClosingSettlementService(
            get_paths().game_db, get_paths().impart_db, get_paths().player_db
        )
    return _impart_closing_settlement_service_instance


def _impart_battle_batch_service():
    global _impart_battle_batch_service_instance
    if _impart_battle_batch_service_instance is None:
        _impart_battle_batch_service_instance = ImpartBattleBatchService(
            get_paths().impart_db, get_paths().player_db
        )
    return _impart_battle_batch_service_instance


def _impart_closing_enter_service():
    global _impart_closing_enter_service_instance
    if _impart_closing_enter_service_instance is None:
        _impart_closing_enter_service_instance = ImpartClosingEnterService(
            get_paths().game_db, get_paths().player_db
        )
    return _impart_closing_enter_service_instance


def _impart_project_join_service():
    global _impart_project_join_service_instance
    if _impart_project_join_service_instance is None:
        _impart_project_join_service_instance = ImpartProjectJoinService(
            get_paths().player_db
        )
    return _impart_project_join_service_instance


def _run_impart_pk_action(action, operation_id, user_id, call, **payload):
    outcome = impart_pk_application.execute_legacy_call(
        operation_id=operation_id,
        user_id=str(user_id),
        action=action,
        payload=payload,
        call=call,
    )
    data = dict(outcome.data or {})
    data.setdefault("status", outcome.status)
    data["succeeded"] = outcome.ok
    return SimpleNamespace(**data)
xu_world.bind_service(_impart_project_join_service)

impart_pk_project = on_command("投影虚神界", priority=6, block=True)
impart_pk_go = on_command("探索虚神界", aliases={"虚神界探索"}, priority=6, block=True)
impart_pk_info = on_command("虚神界信息", priority=6, block=True)
impart_pk_now = on_command("虚神界对决", priority=15, block=True)
impart_pk_list = on_command("虚神界列表", priority=7, block=True)
impart_pk_exp = on_command("虚神界修炼", priority=8, block=True)
impart_pk_out_closing = on_command("虚神界出关", priority=8, block=True)
impart_pk_in_closing = on_command("虚神界闭关", priority=8, block=True)
impart_top = on_command("虚神界排行榜", priority=8, block=True)

XU_SOUL_LOAD_LIMIT = 100
XU_SOUL_LOAD_PER_USE = 5
XU_SOUL_LOAD_TIME_STEP = 150
XU_SOUL_LOAD_PER_TIME_STEP = 5
XU_SOUL_LOAD_CAP_EXP = 1


async def impart_re():
    impart_pk.re_data()
    _impart_training_settlement_service().reset_daily()
    xu_world.re_data()
    logger.opt(colors=True).info(f"<green>已重置虚神界次数</green>")

async def impart_lv(change_type, change_amount):
    """调整虚神界等级"""
    logger.opt(colors=True).info(f"<green>开始执行虚神界等级批量调整...</green>")
    
    xiuxian_impart.update_all_users_impart_lv(change_amount, change_type)
    
    logger.opt(colors=True).info(f"<green>虚神界等级调整完成</green>")

def clamp_xu_soul_load(value):
    """神魂承载按百分比保存，旧数据可能是分钟值，这里统一钳到 0-100。"""
    return min(XU_SOUL_LOAD_LIMIT, max(0, int(value or 0)))


def calc_xu_soul_load_gain(request_time, used_time=0):
    """计算单次虚神界修炼增加的神魂承载百分比。"""
    request_time = max(0, int(request_time))
    used_time = max(0, int(used_time or 0))
    before_steps = used_time // XU_SOUL_LOAD_TIME_STEP
    after_steps = (used_time + request_time) // XU_SOUL_LOAD_TIME_STEP
    time_steps = max(0, after_steps - before_steps)
    time_load = time_steps * XU_SOUL_LOAD_PER_TIME_STEP
    total_load = XU_SOUL_LOAD_PER_USE + time_load
    details = [f"本次修炼+{XU_SOUL_LOAD_PER_USE}%"]
    if time_load > 0:
        details.append(f"累计时长{time_steps}段+{time_load}%")
    return total_load, details

def _impart_operation_id(event, action, user_id):
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    return f"impart-{action}:{event_id}:{user_id}" if event_id else f"impart-{action}:{user_id}:{runtime_ids.new_id()}"

def _daily_impart_state(user_id):
    return _impart_training_settlement_service().get_daily_state(user_id, impart_pk.find_user_data(user_id))

@impart_pk_project.handle(parameterless=[Cooldown(stamina_cost = 1)])
@guard_command("投影虚神界")
async def impart_pk_project_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """投影虚神界"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    user_type = 4  # 状态0为无事件
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await impart_pk_project.finish()
    user_id = user_info['user_id']
    impart_data_draw = await impart_pk_check(user_id)
    if impart_data_draw is None:
        msg = "传承角色资料初始化未完成，请联系管理员检查初始化记录。"
        await handle_send(bot, event, msg, md_type="虚神界", k1="投影", v1="投影虚神界", k2="信息", v2="虚神界信息", k3="帮助", v3="虚神界帮助")
        await impart_pk_project.finish()
    # 加入虚神界
    legacy_state = impart_pk.find_user_data(user_id)
    operation_id = _impart_operation_id(event, "project", user_id)
    result = impart_pk_application.project_join(
        operation_id=operation_id,
        user_id=user_id,
        legacy_pk_num=legacy_state["pk_num"],
        legacy_members=xu_world.data.keys(),
    )
    if result.status in {"applied", "duplicate"}:
        msg = "加入虚神界成功！"
        if result.status == "duplicate":
            msg += "\n该投影请求已经处理，无需重复提交。"
        if result.status == "applied":
            log_message(user_id, f"[虚神界] 投影虚神界成功")
    elif result.status == "already_joined":
        msg = "你已经在虚神界中了！"
    elif result.status == "pk_exhausted":
        msg = "道友今日次数已用尽，无法再加入虚神界！"
    elif result.status == "capacity_full":
        msg = "虚神界人数已满，道友现在无法加入！"
    elif result.status == "schema_missing":
        msg = result_failure("投影虚神界", result)
    else:
        msg = result_failure("投影虚神界", result)
    await handle_send(bot, event, msg, md_type="虚神界", k1="投影", v1="投影虚神界", k2="信息", v2="虚神界信息", k3="帮助", v3="虚神界帮助")
    await impart_pk_project.finish()

@impart_top.handle(parameterless=[Cooldown(cd_time=0)])
async def impart_top_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """排行榜"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    
    impart_level = {
        0:"凡尘迷雾", 1:"灵气初现", 2:"感气之渊",
        3:"练气云海", 4:"筑基灵台", 5:"金丹道场",
        6:"元神幻境", 7:"化神星域", 8:"炼神火宅",
        9:"返虚古路", 10:"大乘天阶", 11:"虚道玄门",
        12:"斩我剑冢", 13:"遁一星河", 14:"至尊王座",
        15:"微光圣境", 16:"星芒神域", 17:"月华仙宫",
        18:"耀日天穹", 19:"祭道荒原", 20:"自在净土",
        21:"破虚之隙", 22:"无界瀚海", 23:"混元道源",
        24:"造化玉池", 25:"永恒神庭", 26:"至高天阙",
        27:"大道尽头", 28:"法则本源", 29:"混沌核心",
        30:"虚神本源"
    }
    
    v_impart_top = xiuxian_impart.get_impart_rank_display()
    msg = f"\n✨虚神界等级排行榜TOP50✨\n"
    num = 0
    for i in v_impart_top:
        num += 1
        user_name = i.get("user_name", "未知修士")
        impart_name = impart_level.get(i['impart_lv'], "未知秘境")
        msg += f"第{num}位  {user_name}\n现位于：{impart_name}（LV {i['impart_lv']}）\n"
        if num == 50:
            break
    await handle_send(bot, event, msg)
    await impart_top.finish()
        
@impart_pk_list.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("虚神界列表")
async def impart_pk_list_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """虚神界列表"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await impart_pk_list.finish()
    user_id = user_info['user_id']
    impart_data_draw = await impart_pk_check(user_id)
    if impart_data_draw is None:
        msg = "传承角色资料初始化未完成，请联系管理员检查初始化记录。"
        await handle_send(bot, event, msg, md_type="虚神界", k1="列表", v1="虚神界列表", k2="信息", v2="虚神界信息", k3="帮助", v3="虚神界帮助")
        await impart_pk_list.finish()
    xu_list = xu_world.all_xu_world_user()
    if len(xu_list) == 0:
        msg = f"虚神界里还没有投影呢，快来输入【投影虚神界】加入分身吧！"
        await handle_send(bot, event, msg, md_type="虚神界", k1="投影", v1="投影虚神界", k2="信息", v2="虚神界信息", k3="帮助", v3="虚神界帮助")
        await impart_pk_list.finish()
    list_msg = []
    win_num = "win_num"
    pk_num = "pk_num"
    user_names = _sql_message().get_user_names_by_ids(xu_list)
    user_data_by_id = {str(user_id): impart_pk.find_user_data(user_id) for user_id in xu_list}
    for x in range(len(xu_list)):
        user_data = user_data_by_id.get(str(xu_list[x]))
        if user_data:
            name = user_names[str(xu_list[x])]
            msg = ""
            msg += f"编号：{user_data['number']}\n"
            msg += f"道友：{name}\n"
            msg += f"胜场：{user_data[win_num]}\n"
            msg += f"剩余决斗次数：{user_data[pk_num]}"
            list_msg.append(
                {"type": "node", "data": {"name": f"编号 {x}", "uin": bot.self_id,
                                          "content": msg}})
    await send_msg_handler(bot, event, list_msg)
    await impart_pk_list.finish()

@impart_pk_now.handle(parameterless=[Cooldown(stamina_cost=3)])
@guard_command("虚神界对决", known_rejections=("impart_crystal_precision_unavailable", "impart_rows_inconsistent"))
async def impart_pk_now_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """虚神界对决"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await impart_pk_now.finish()
    
    user_id = user_info['user_id']
    update_last_check_info_time(user_id)
    impart_data_draw = await impart_pk_check(user_id)
    if impart_data_draw is None:
        msg = "传承角色资料初始化未完成，请联系管理员检查初始化记录。"
        await handle_send(bot, event, msg, md_type="虚神界", k1="对决", v1="虚神界对决", k2="信息", v2="虚神界信息", k3="帮助", v3="虚神界帮助")
        await impart_pk_now.finish()

    args_text = args.extract_plain_text().strip()
    user_data = _daily_impart_state(user_info['user_id'])
    user_data = dict(user_data)
    user_data["pk_num"] = _impart_battle_batch_service().get_pk_num(
        user_id, user_data["pk_num"]
    )
    expected_player_1_pk_num = user_data["pk_num"]

    if user_data["pk_num"] <= 0:
        msg = f"道友今日次数耗尽，明天再来吧！"
        await handle_send(bot, event, msg, md_type="虚神界", k1="对决", v1="虚神界对决", k2="信息", v2="虚神界信息", k3="帮助", v3="虚神界帮助")
        await impart_pk_now.finish()

    # 解析参数
    target_num = None
    max_loss_count = 1  # 默认最多失败1次
    
    if args_text:
        parts = args_text.split()
        for part in parts:
            if part.endswith('次'):
                count_str = part.replace('次', '')
                if count_str.isdigit():
                    max_loss_count = int(count_str)
            elif part.isdigit():
                # 纯数字，可能是目标编号
                target_num = part
    
    # 验证失败次数
    if max_loss_count <= 0:
        msg = f"失败次数必须大于0！"
        await handle_send(bot, event, msg)
        await impart_pk_now.finish()
    
    if max_loss_count > user_data["pk_num"]:
        msg = f"道友今日剩余次数只有{user_data['pk_num']}次，无法承受{max_loss_count}次失败！"
        await handle_send(bot, event, msg, md_type="虚神界", k1="对决", v1="虚神界对决", k2="信息", v2="虚神界信息", k3="帮助", v3="虚神界帮助")
        await impart_pk_now.finish()

    player_1_stones = 0
    player_2_stones = 0
    current_loss_count = 0
    total_battles = 0
    total_wins = 0
    total_losses = 0
    combined_msg = ""
    list_msg = []

    # 无目标编号的情况（与机器人对决）
    if not target_num:
        event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
        operation_id = f"impart-battle:{event_id}:{user_id}" if event_id else f"impart-battle:{user_id}:{runtime_ids.new_id()}"
        while current_loss_count < max_loss_count and user_data["pk_num"] > 0:
            total_battles += 1
            msg, win = await impart_pk_uitls.impart_pk_now_msg_to_bot(user_info['user_name'], NICKNAME)
            battle_msg = f"【第{total_battles}场对决】\n{msg}"
            
            if win == 1:  # 玩家胜利
                battle_msg += f"战报：道友{user_info['user_name']}获胜，获得思恋结晶20颗\n"
                player_1_stones += 20
                total_wins += 1
            elif win == 2:  # 玩家失败
                battle_msg += f"战报：道友{user_info['user_name']}败了，消耗1次次数，获得思恋结晶10颗\n"
                player_1_stones += 10
                current_loss_count += 1
                total_losses += 1
                user_data["pk_num"] -= 1
            else:
                battle_msg += f"对决异常，不计结果\n"

            combined_msg += battle_msg + "\n"
            
            # 检查次数是否用尽
            if user_data["pk_num"] <= 0:
                combined_msg += "道友次数已用尽！\n"
                if xu_world.check_xu_world_user_id(user_id):
                    combined_msg += "已帮助道友退出虚神界！\n"
                break

        settlement = impart_pk_application.battle_settle(
            operation_id=operation_id,
            user_id=user_id,
            expected_challenger_pk_num=expected_player_1_pk_num,
            challenger_wins=total_wins,
            challenger_losses=total_losses,
            challenger_stones=player_1_stones,
        )
        if settlement.status == "duplicate":
            msg = f"**对决结束**（显示原结果）\n---\n剩余对决次数\n> {settlement.challenger_pk_num}\n该对决请求已经处理，无需重复提交。"
            await handle_send(bot, event, msg, md_type="虚神界", k1="对决", v1="虚神界对决", k2="信息", v2="虚神界信息", k3="祈愿", v3="传承祈愿")
            await impart_pk_now.finish()
        if not settlement.succeeded:
            if settlement.status == "state_changed":
                msg = result_failure("虚神界对决", settlement)
            elif settlement.status == "operation_conflict":
                msg = "对决失败：请求冲突。"
            elif settlement.status == "user_missing":
                msg = "对决失败：未找到角色数据。"
            elif settlement.status == "schema_missing":
                msg = result_failure("虚神界对决", settlement)
            else:
                msg = result_failure("虚神界对决", settlement)
            await handle_send(bot, event, msg, md_type="虚神界", k1="对决", v1="虚神界对决", k2="信息", v2="虚神界信息", k3="祈愿", v3="传承祈愿")
            await impart_pk_now.finish()

        msg = f"【对决结束】\n"
        msg += f"共进行{total_battles}场对决，获胜{total_wins}场，失败{total_losses}场\n"
        msg += f"总计获得思恋结晶{player_1_stones}颗\n"
        
        list_msg.append({
            "type": "node", 
            "data": {
                "name": f"虚神界对决（失败{current_loss_count}/{max_loss_count}次）", 
                "uin": bot.self_id,
                "content": combined_msg
            }
        })
        await send_msg_handler(bot, event, list_msg)
        log_message(
            user_id,
            f"[虚神界对决] 挑战{NICKNAME}，共{total_battles}场，胜{total_wins}场，败{total_losses}场，获得思恋结晶{player_1_stones}颗"
        )
        await handle_send(bot, event, msg, md_type="虚神界", k1="对决", v1="虚神界对决", k2="信息", v2="虚神界信息", k3="祈愿", v3="传承祈愿")
        await impart_pk_now.finish()

    # 有目标编号的情况（与其他玩家对决）
    try:
        num = int(target_num) - 1
    except (TypeError, ValueError):
        msg = f"道友编号应全部为数字！"
        await handle_send(bot, event, msg, md_type="虚神界", k1="对决", v1="虚神界对决", k2="信息", v2="虚神界信息", k3="帮助", v3="虚神界帮助")
        await impart_pk_now.finish()

    xu_world_list = xu_world.all_xu_world_user()

    if num + 1 > len(xu_world_list) or num < 0:
        msg = f"虚神界没有这个编号的道友！"
        await handle_send(bot, event, msg, md_type="虚神界", k1="对决", v1="虚神界对决", k2="信息", v2="虚神界信息", k3="帮助", v3="虚神界帮助")
        await impart_pk_now.finish()

    player_1 = user_info['user_id']
    player_2 = xu_world_list[num]
    
    if str(player_1) == str(player_2):
        msg = f"道友不能挑战自己的投影!"
        await handle_send(bot, event, msg, md_type="虚神界", k1="对决", v1="虚神界对决", k2="信息", v2="虚神界信息", k3="帮助", v3="虚神界帮助")
        await impart_pk_now.finish()

    player_1_name = user_info['user_name']
    player_2_name = _sql_message().get_user_info_with_id(player_2)['user_name']
    player_2_legacy = impart_pk.find_user_data(player_2)
    expected_player_2_pk_num = _impart_battle_batch_service().get_pk_num(
        player_2, player_2_legacy["pk_num"]
    )
    player_2_pk_num = expected_player_2_pk_num

    # 检查对方是否还在虚神界
    if not xu_world.check_xu_world_user_id(player_2):
        msg = f"道友{player_2_name}已离开虚神界！"
        await handle_send(bot, event, msg, md_type="虚神界", k1="对决", v1="虚神界对决", k2="信息", v2="虚神界信息", k3="帮助", v3="虚神界帮助")
        await impart_pk_now.finish()

    player_1_wins = 0
    player_2_wins = 0
    
    while current_loss_count < max_loss_count and user_data["pk_num"] > 0:
        total_battles += 1
        msg_list, win = await impart_pk_uitls.impart_pk_now_msg(player_1, player_1_name, player_2, player_2_name)
        
        battle_combined_msg = f"【第{total_battles}场对决】\n"
        
        if win is None:
            battle_combined_msg += f"对决异常，不计结果\n"
            combined_msg += battle_combined_msg + "\n"
            continue

        if win == 1:  # 1号玩家胜利
            player_1_stones += 20
            player_2_stones += 10
            player_1_wins += 1
            total_wins += 1
            player_2_pk_num -= 1
            
            battle_combined_msg += "\n".join([node['data']['content'] for node in msg_list]) + "\n"
            battle_combined_msg += f"道友{player_1_name}获得了胜利，获得思恋结晶20颗！\n"
            battle_combined_msg += f"道友{player_2_name}败了，获得思恋结晶10颗！\n"
            
            # 检查对方次数是否用尽
            if player_2_pk_num <= 0:
                battle_combined_msg += f"道友{player_2_name}次数耗尽，离开了虚神界！\n"
                combined_msg += battle_combined_msg
                break
                
        elif win == 2:  # 2号玩家胜利
            player_2_stones += 20
            player_1_stones += 10
            player_2_wins += 1
            current_loss_count += 1
            total_losses += 1
            user_data["pk_num"] -= 1
            
            battle_combined_msg += "\n".join([node['data']['content'] for node in msg_list]) + "\n"
            battle_combined_msg += f"道友{player_2_name}获得了胜利，获得思恋结晶20颗！\n"
            battle_combined_msg += f"道友{player_1_name}败了，获得思恋结晶10颗！\n"
            
            # 检查自己次数是否用尽
            if user_data["pk_num"] <= 0:
                battle_combined_msg += f"道友{player_1_name}次数耗尽！\n"
                if xu_world.check_xu_world_user_id(player_1):
                    battle_combined_msg += "已帮助道友退出虚神界！\n"
                combined_msg += battle_combined_msg
                break
        
        combined_msg += battle_combined_msg + "\n"

    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"impart-battle:{event_id}:{player_1}:{player_2}" if event_id else f"impart-battle:{player_1}:{player_2}:{runtime_ids.new_id()}"
    settlement = impart_pk_application.battle_settle(
        operation_id=operation_id,
        user_id=player_1,
        expected_challenger_pk_num=expected_player_1_pk_num,
        challenger_wins=player_1_wins,
        challenger_losses=player_2_wins,
        challenger_stones=player_1_stones,
        opponent_id=player_2,
        expected_opponent_pk_num=expected_player_2_pk_num,
        opponent_wins=player_2_wins,
        opponent_losses=player_1_wins,
        opponent_stones=player_2_stones,
    )
    if settlement.status == "duplicate":
        msg = f"**对决结束**（显示原结果）\n---\n剩余对决次数\n> {settlement.challenger_pk_num}\n该对决请求已经处理，无需重复提交。"
        await handle_send(bot, event, msg, md_type="虚神界", k1="对决", v1="虚神界对决", k2="信息", v2="虚神界信息", k3="祈愿", v3="传承祈愿")
        await impart_pk_now.finish()
    if not settlement.succeeded:
        if settlement.status == "state_changed":
            msg = result_failure("虚神界对决", settlement)
        elif settlement.status == "operation_conflict":
            msg = "对决失败：请求冲突。"
        elif settlement.status == "user_missing":
            msg = "对决失败：未找到角色数据。"
        else:
            msg = result_failure("虚神界对决", settlement)
        await handle_send(bot, event, msg, md_type="虚神界", k1="对决", v1="虚神界对决", k2="信息", v2="虚神界信息", k3="祈愿", v3="传承祈愿")
        await impart_pk_now.finish()

    msg = f"【对决结束】\n"
    msg += f"共进行{total_battles}场对决\n"
    msg += f"{player_1_name}获胜{player_1_wins}场，{player_2_name}获胜{player_2_wins}场\n"
    msg += f"道友失败{current_loss_count}次（设定上限：{max_loss_count}次）\n"
    msg += f"{player_1_name}获得思恋结晶{player_1_stones}颗，{player_2_name}获得思恋结晶{player_2_stones}颗\n"

    list_msg.append({
        "type": "node", 
        "data": {
            "name": f"虚神界对决（失败{current_loss_count}/{max_loss_count}次）", 
            "uin": bot.self_id,
            "content": combined_msg
        }
    })
    
    await send_msg_handler(bot, event, list_msg)
    log_message(
        player_1,
        f"[虚神界对决] 挑战{player_2_name}，共{total_battles}场，胜{player_1_wins}场，败{player_2_wins}场，获得思恋结晶{player_1_stones}颗"
    )
    log_message(
        player_2,
        f"[虚神界对决] 被{player_1_name}挑战，共{total_battles}场，胜{player_2_wins}场，败{player_1_wins}场，获得思恋结晶{player_2_stones}颗"
    )
    await handle_send(bot, event, msg, md_type="虚神界", k1="对决", v1="虚神界对决", k2="信息", v2="虚神界信息", k3="祈愿", v3="传承祈愿")
    await impart_pk_now.finish()

@impart_pk_exp.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("虚神界修炼", known_rejections=("impart_crystal_precision_unavailable",))
async def impart_pk_exp_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """虚神界修炼"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await impart_pk_exp.finish()
    user_id = user_info['user_id']
    impaer_exp_time = args.extract_plain_text().strip()
    if not impaer_exp_time.isdigit():
        impaer_exp_time = 1
    else:
        impaer_exp_time = int(impaer_exp_time)
    impaer_exp_time = max(1, impaer_exp_time)
    # 先回放：成功后时间/日额度变化会挡住同事件幂等。
    op_id = _impart_operation_id(event, "training", user_id)

    impart_data_draw = await impart_pk_check(user_id)
    if impart_data_draw is None:
        msg = "传承角色资料初始化未完成，请联系管理员检查初始化记录。"
        await handle_send(bot, event, msg, md_type="虚神界", k1="修炼", v1="虚神界修炼", k2="信息", v2="虚神界信息", k3="帮助", v3="虚神界帮助")
        await impart_pk_exp.finish()

    level = user_info['level']
    
    # 检查可用时间
    if impaer_exp_time > int(impart_data_draw['exp_day']):
        msg = f"累计时间不足，修炼失败!"
        await handle_send(bot, event, msg, md_type="虚神界", k1="修炼", v1="虚神界修炼", k2="信息", v2="虚神界信息", k3="帮助", v3="虚神界帮助")
        await impart_pk_exp.finish()

    if user_info['root_type'] == '伪灵根':
        msg = f"凡人无法进行修炼!"
        await handle_send(bot, event, msg, md_type="虚神界", k1="修炼", v1="虚神界修炼", k2="信息", v2="虚神界信息", k3="帮助", v3="虚神界帮助")
        await impart_pk_exp.finish()

    # 计算每分钟获得的经验值
    level_rate = _sql_message().get_root_rate(user_info['root_type'], user_id)  # 灵根倍率
    realm_rate = jsondata.level_data()[level]["spend"]  # 境界倍率
    user_buff_data = UserBuffDate(user_id)
    mainbuffdata = user_buff_data.get_user_main_buff_data()
    mainbuffratebuff = mainbuffdata['ratebuff'] if mainbuffdata is not None else 0  # 功法修炼倍率
    mainbuffcloexp = mainbuffdata['clo_exp'] if mainbuffdata != None else 0  # 功法闭关经验
    impart_lv = impart_data_draw['impart_lv'] if impart_data_draw is not None else 0
    # No successful-path suspension or impart write since the repaired state read.
    impart_exp_up_raw = impart_data_draw['impart_exp_up']
    impart_exp_up = effective_xu_impart_exp_up(impart_exp_up_raw)
    impart_exp_up2 = xu_impart_lv_bonus(impart_lv)
    
    # 计算每分钟基础经验（卡/lv 走虚神界成长曲线，非结算外挂限速）
    exp_per_minute = int(XiuConfig().closing_exp * ((level_rate * realm_rate * (1 + mainbuffratebuff) * (1 + mainbuffcloexp) * (1 + impart_exp_up) * (1 + impart_exp_up2))))

    closing_type = OtherSet().set_closing_type(user_info['level'])
    max_exp = int(closing_type * XiuConfig().closing_exp_upper_limit)
    current_exp = as_int_like(user_info['exp'])
    realm_remaining_exp = max(0, max_exp - current_exp)
    if realm_remaining_exp <= 0:
        msg = "道友当前修为已达本境界可承载上限，请先尝试突破后再修炼。"
        await handle_send(bot, event, msg, md_type="虚神界", k1="修炼", v1="虚神界修炼", k2="信息", v2="虚神界信息", k3="帮助", v3="虚神界帮助")
        await impart_pk_exp.finish()

    user_data = _daily_impart_state(user_id)
    used_load = clamp_xu_soul_load(user_data.get("exp_load", 0) if user_data else 0)
    used_exp_time = int(user_data.get("exp_used", 0) or 0) if user_data else 0
    exp_cost_time = impaer_exp_time
    exp_load, load_details = calc_xu_soul_load_gain(exp_cost_time, used_exp_time)
    new_load = min(XU_SOUL_LOAD_LIMIT, used_load + exp_load)
    actual_exp_load = max(0, new_load - used_load)
    load_is_capped = new_load >= XU_SOUL_LOAD_LIMIT
    if load_is_capped:
        exp = min(XU_SOUL_LOAD_CAP_EXP, realm_remaining_exp)
    else:
        exp = min(int(exp_cost_time * exp_per_minute), realm_remaining_exp)
    if exp <= 0:
        msg = "虚神界灵机淡薄，暂未参悟出有效修为。"
        await handle_send(bot, event, msg, md_type="虚神界", k1="修炼", v1="虚神界修炼", k2="信息", v2="虚神界信息", k3="帮助", v3="虚神界帮助")
        await impart_pk_exp.finish()

    result = impart_pk_application.training_settle(
        operation_id=op_id,
        user_id=user_id,
        expected_exp=current_exp,
        expected_exp_day=int(impart_data_draw['exp_day']),
        expected_daily={key: user_data[key] for key in ("exp_used", "exp_count", "exp_load", "exp_gain")},
        exp_cost=exp_cost_time,
        exp_gain=exp,
        exp_load_gain=actual_exp_load,
        power=int(round((current_exp + exp) * level_rate * realm_rate)),
        legacy_state=user_data,
    )
    if result.status == "duplicate":
        msg = (
            f"虚神界修炼结束（显示原结果），共修炼{impaer_exp_time}分钟\n"
            f"今日虚神界修炼收益：{number_to(result.exp_gain)}\n"
            f"该修炼请求已经处理，无需重复提交。"
        )
        await handle_send(bot, event, msg, md_type="虚神界", k1="修炼", v1="虚神界修炼", k2="信息", v2="虚神界信息", k3="帮助", v3="虚神界帮助")
        await impart_pk_exp.finish()
    if not result.succeeded:
        if result.status == "time_insufficient":
            msg = "累计时间不足，修炼失败!"
        elif result.status == "state_changed":
            msg = result_failure("虚神界修炼", result)
        elif result.status == "user_missing":
            msg = "修炼失败：未找到角色数据。"
        elif result.status == "schema_missing":
            msg = result_failure("虚神界修炼", result)
        else:
            msg = result_failure("虚神界修炼", result)
        await handle_send(bot, event, msg, md_type="虚神界", k1="修炼", v1="虚神界修炼", k2="信息", v2="虚神界信息", k3="帮助", v3="虚神界帮助")
        await impart_pk_exp.finish()
    
    # 计算修炼效率百分比
    efficiency_percent = int((level_rate + mainbuffratebuff + mainbuffcloexp + impart_exp_up + impart_exp_up2) * 100)
    current_load = result.exp_load
    load_detail_msg = "、".join(load_details)
    cap_msg = ""
    if load_is_capped:
        cap_msg = f"\n神魂承载已达上限，本次修为固定为{XU_SOUL_LOAD_CAP_EXP}。"
    msg = (
        f"虚神界修炼结束，共修炼{round(exp_cost_time)}分钟，本次增加修为：{number_to(exp)}"
        f"（修炼效率：{efficiency_percent}%）"
        f"\n神魂承载：{used_load}% -> {current_load}%（{load_detail_msg}，实际+{actual_exp_load}%）"
        f"\n今日虚神界修炼收益：{number_to(result.exp_gain)}"
        f"\n今日修炼次数：{result.exp_count}次"
        f"{cap_msg}"
    )
    log_message(
        user_id,
        f"[虚神界修炼] 修炼{exp_cost_time}分钟，获得修为{number_to(exp)}，承载{used_load}%->{current_load}%(+{actual_exp_load}%)"
    )
    await handle_send(bot, event, msg, md_type="虚神界", k1="修炼", v1="虚神界修炼", k2="信息", v2="虚神界信息", k3="帮助", v3="虚神界帮助")
    await impart_pk_exp.finish()

@impart_pk_info.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("虚神界信息", known_rejections=("impart_crystal_precision_unavailable",))
async def impart_pk_info_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """虚神界信息"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await impart_pk_info.finish()
    user_id = user_info['user_id']
    user_data = _daily_impart_state(user_info['user_id'])
    pk_num = user_data["pk_num"]
    impart_num = user_data["impart_num"]
    impart_data_draw = await impart_pk_check(user_id)
    impart_lv = impart_data_draw['impart_lv'] if impart_data_draw is not None else 0
    stone_num = impart_data_draw["stone_num"] if impart_data_draw is not None else 0
    user_blessed_spot_data = UserBuffDate(user_id).BuffInfo['blessed_spot'] * 0.5 / 1.5
    if user_blessed_spot_data == 0 or user_blessed_spot_data is None:
        user_blessed_spot_msg = ""
    else:
        user_blessed_spot_msg = f"（聚灵旗加成：{int((user_blessed_spot_data) * 100)}%）"
    
    impart_level = {
        0:"凡尘迷雾", 1:"灵气初现", 2:"感气之渊",
        3:"练气云海", 4:"筑基灵台", 5:"金丹道场",
        6:"元神幻境", 7:"化神星域", 8:"炼神火宅",
        9:"返虚古路", 10:"大乘天阶", 11:"虚道玄门",
        12:"斩我剑冢", 13:"遁一星河", 14:"至尊王座",
        15:"微光圣境", 16:"星芒神域", 17:"月华仙宫",
        18:"耀日天穹", 19:"祭道荒原", 20:"自在净土",
        21:"破虚之隙", 22:"无界瀚海", 23:"混元道源",
        24:"造化玉池", 25:"永恒神庭", 26:"至高天阙",
        27:"大道尽头", 28:"法则本源", 29:"混沌核心",
        30:"虚神本源"
    }
    
    impart_time = impart_data_draw['exp_day']
    impart_exp_up = xu_impart_lv_bonus(impart_lv)
    impart_name_new = impart_level.get(impart_lv, "未知秘境")
    msg += f"\n现位于：{impart_name_new}（LV {impart_lv}）"
    msg += f"\n虚神界修炼时间：{impart_time} 分钟"
    msg += f"\n修炼效率：{int((impart_exp_up + user_blessed_spot_data) * 100)}% {user_blessed_spot_msg}"
    msg += f"\n今日神魂承载：{clamp_xu_soul_load(user_data.get('exp_load', 0))}%/{XU_SOUL_LOAD_LIMIT}%"
    msg += f"\n今日可探索次数：{impart_num}"
    msg += f"\n今日可对决次数：{pk_num}"
    msg += f"\n思恋结晶：{stone_num}"
    try:
        max_exp_limit = int(
            int(OtherSet().set_closing_type(user_info["level"]))
            * XiuConfig().closing_exp_upper_limit
        )
    except (KeyError, TypeError, ValueError):
        max_exp_limit = 0
    closing_lines = closing_status_lines(
        _sql_message().get_user_cd(user_id),
        exp_day=impart_data_draw["exp_day"],
        current_exp=user_info["exp"],
        max_exp=max_exp_limit,
        now=runtime_clock.now(),
    )
    if closing_lines:
        msg += "\n" + "\n".join(closing_lines)
    await handle_send(bot, event, msg, md_type="虚神界", k1="对决", v1="虚神界对决", k2="探索", v2="虚神界探索", k3="修炼", v3="虚神界修炼")
    await impart_pk_info.finish()

def get_rates_by_floor(floor):
    """根据层数动态返回概率权重"""
    floor = min(max(floor, 1), 30)  # 确保在1-30范围内

    # 基础概率（第1层）
    base_rates = [0.20, 0.10, 0.20, 0.30, 0.05, 0.15]  # stay, fail, down, up, down_rate, up_rate
    # 终点概率（第30层）
    final_rates = [0.10, 0.20, 0.25, 0.25, 0.10, 0.10]
    # 线性插值
    t = (floor - 1) / 29  # 标准化到0-1

    rates = []
    for b, f in zip(base_rates, final_rates):
        value = b + (f - b) * t
        rates.append(round(value, 3))

    return rates

@impart_pk_go.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("虚神界探索", known_rejections=("impart_crystal_precision_unavailable",))
async def impart_pk_go_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """探索虚神界"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await impart_pk_go.finish()
    user_id = user_info['user_id']
    # 先回放：成功后次数/层数变化会挡住同事件幂等。
    op_id = _impart_operation_id(event, "explore", user_id)
    user_data = _daily_impart_state(user_info['user_id'])
    if user_data["impart_num"] <= 0:
        msg = f"\n道友今日探索次数耗尽，需打坐调息，明日方可再探虚神界！"
        await handle_send(bot, event, msg, md_type="虚神界", k1="探索", v1="虚神界探索", k2="信息", v2="虚神界信息", k3="帮助", v3="虚神界帮助")
        await impart_pk_go.finish()
    impart_data_draw = await impart_pk_check(user_id)
    impart_lv = impart_data_draw['impart_lv'] if impart_data_draw is not None else 0
    
    impart_level = {
        0:"凡尘迷雾", 1:"灵气初现", 2:"感气之渊",
        3:"练气云海", 4:"筑基灵台", 5:"金丹道场",
        6:"元神幻境", 7:"化神星域", 8:"炼神火宅",
        9:"返虚古路", 10:"大乘天阶", 11:"虚道玄门",
        12:"斩我剑冢", 13:"遁一星河", 14:"至尊王座",
        15:"微光圣境", 16:"星芒神域", 17:"月华仙宫",
        18:"耀日天穹", 19:"祭道荒原", 20:"自在净土",
        21:"破虚之隙", 22:"无界瀚海", 23:"混元道源",
        24:"造化玉池", 25:"永恒神庭", 26:"至高天阙",
        27:"大道尽头", 28:"法则本源", 29:"混沌核心",
        30:"虚神本源"
    }
    
    impart_name = impart_level.get(impart_lv, "未知秘境")
    if impart_lv == 30:
        msg = f"\n已登临{impart_name}！"
        impart_exp_up = xu_impart_lv_bonus(impart_lv)
        msg += f"\n获得虚神界终极加持：修为增益{int(impart_exp_up * 100)}%"
        await handle_send(bot, event, msg, md_type="虚神界", k1="探索", v1="虚神界探索", k2="信息", v2="虚神界信息", k3="帮助", v3="虚神界帮助")
        await impart_pk_go.finish()
    else:
        if impart_data_draw['exp_day'] < 100:
            msg = f"\n道友探索虚神界时间不足，难以突破{impart_name}的禁制！"
            impart_exp_up = xu_impart_lv_bonus(impart_lv)
            msg += f"\n当前区域加持：修为增益{int(impart_exp_up * 100)}%"
            await handle_send(bot, event, msg, md_type="虚神界", k1="探索", v1="虚神界探索", k2="信息", v2="虚神界信息", k3="帮助", v3="虚神界帮助")
            await impart_pk_go.finish()
    
    impart_suc = runtime_random.randint(1, 100)
    impart_time = runtime_random.randint(1, 100)
    impart_rate = runtime_random.randint(1, 3)
    rates = get_rates_by_floor(impart_lv) # 概率权重线性渐变
    all_msgs : Dict[str, List[str]] = {
        "stay": [
            f"道友突然心有所感，决定原地静修，参悟{impart_name}的玄机",
            f"《{runtime_random.choice(['太虚','九幽','混元'])}经》自行运转，道友决定暂缓探索",
            f"冥冥中似有警示，道友决定今日不宜继续探索虚神界",
            f"道友在{impart_name}中偶得顿悟，决定就地闭关参悟",
            f"「{runtime_random.choice(['青萍剑','昆仑镜','造化玉碟'])}」发出共鸣，道友决定停下脚步"
        ],
        "fail": [
            f"遭遇{impart_name}守护大阵反噬，道友元神受创退回！",
            f"虚空突现《{runtime_random.choice(['太虚','九幽','混元'])}禁制》，将道友逼退！",
            f"心魔劫显化{runtime_random.choice(['天魔','域外邪神','上古怨灵'])}虚影，道友不得不暂避锋芒！",
            f"{runtime_random.choice(['青冥','玄黄','混沌'])}道则显化，阻断道友前进之路！",
            f"道友本命法宝「{runtime_random.choice(['青萍剑','昆仑镜','造化玉碟'])}」震颤示警，被迫撤退！"
        ],
        "down": [
            f"道友误触{runtime_random.choice(['周天','洪荒','太古'])}禁制，境界暂时跌落",
            f"遭遇{runtime_random.choice(['虚空风暴','法则乱流','混沌潮汐'])}，被迫退守",
            f"{runtime_random.choice(['诛仙','戮神','陷仙'])}剑气纵横，斩落道友一缕元神",
            f"神秘存在「{runtime_random.choice(['荒天帝','叶天帝','楚天尊'])}」虚影显现，威压逼退道友",
            f"《{runtime_random.choice(['道藏','佛经','魔典'])}》显化天碑，道友参悟有误反受其害"
        ],
        "up": [
            f"道友顿悟{runtime_random.choice(['太初','鸿蒙','混沌'])}真意，境界突破！",
            f"得「{runtime_random.choice(['菩提树','悟道石','混沌青莲'])}」相助，勘破一层玄机",
            f"以《{runtime_random.choice(['大衍诀','神象镇狱劲','他化自在法'])}》破开禁制",
            f"献祭{runtime_random.choice(['千年修为','本命精血','先天灵宝'])}，强行突破桎梏",
            f"引动{runtime_random.choice(['周天星辰','地脉龙气','混沌雷劫'])}之力，开辟前路"
        ],
        "down_rate": [
            f"遭逢{runtime_random.choice(['量劫','天人五衰','纪元更迭'])}天象，道基受损！",
            f"{runtime_random.choice(['天道','大道','混沌'])}反噬，境界连跌！",
            f"被「{runtime_random.choice(['时间长河','命运长河','因果长河'])}」冲刷，丢失部分道果",
            f"{runtime_random.choice(['上苍之上','界海彼岸','黑暗源头'])}传来诡异低语，道友道心几近崩溃",
            f"《{runtime_random.choice(['葬经','度人经','灭世书'])}》显化，强行削去道友修为"
        ],
        "up_rate": [
            f"触发{runtime_random.choice(['混沌青莲','世界树','玄黄母气'])}异象，连破数关！",
            f"得「{runtime_random.choice(['盘古斧','造化玉碟','东皇钟'])}」道韵洗礼，修为暴涨",
            f"参透《{runtime_random.choice(['道经','佛经','魔典'])}》终极奥义，直指大道本源",
            f"{runtime_random.choice(['鸿钧','陆压','扬眉'])}老祖显圣点化，醍醐灌顶",
            f"吞噬{runtime_random.choice(['先天灵宝','混沌至宝','大道碎片'])}，实力飙升"
        ]
    }
    msg_type = runtime_random.choices(list(all_msgs.keys()), weights=rates)[0]
    
    msg = runtime_random.choice(all_msgs[msg_type])
    match msg_type:
        case "stay":
            impart_time = 0
        case "fail":
            pass
        case "down":
            impart_lv = max(impart_lv - 1, 0)
        case "up":
            impart_lv = min(impart_lv + 1, 30)
        case "down_rate":
            impart_lv = max(impart_lv - impart_rate, 0)
        case "up_rate":
            impart_lv = min(impart_lv + impart_rate, 30)

    result = impart_pk_application.explore_settle(
        operation_id=op_id,
        user_id=user_id,
        event_type=msg_type,
        expected_exp_day=int(impart_data_draw['exp_day']),
        expected_impart_lv=int(impart_data_draw['impart_lv']),
        expected_impart_num=int(user_data['impart_num']),
        time_cost=impart_time,
        new_impart_lv=impart_lv,
        legacy_state=user_data,
    )
    if result.status == "duplicate":
        msg = (
            f"探索完成（显示原结果）。\n现位于层级：{result.impart_lv}\n"
            f"剩余时间：{result.exp_day}\n该探索请求已经处理，无需重复提交。"
        )
        await handle_send(bot, event, msg, md_type="虚神界", k1="探索", v1="虚神界探索", k2="信息", v2="虚神界信息", k3="帮助", v3="虚神界帮助")
        await impart_pk_go.finish()
    if not result.succeeded:
        if result.status == "time_insufficient":
            msg = "虚神界时间不足，探索失败。"
        elif result.status == "state_changed":
            msg = result_failure("虚神界探索", result)
        elif result.status == "user_missing":
            msg = "探索失败：未找到角色数据。"
        elif result.status == "schema_missing":
            msg = result_failure("虚神界探索", result)
        else:
            msg = result_failure("虚神界探索", result)
        await handle_send(bot, event, msg, md_type="虚神界", k1="探索", v1="虚神界探索", k2="信息", v2="虚神界信息", k3="帮助", v3="虚神界帮助")
        await impart_pk_go.finish()
    
    impart_exp_up = xu_impart_lv_bonus(impart_lv)
    impart_name_new = impart_level.get(impart_lv, "未知秘境")
    msg += f"\n现位于：{impart_name_new}"
    msg += f"\n消耗虚神界时间：{impart_time} 分钟"
    msg += f"\n获得区域道则加持：修为增益{int(impart_exp_up * 100)}%"
    log_message(
        user_id,
        f"[虚神界探索] 从{impart_name}探索至{impart_name_new}，消耗虚神界时间{impart_time}分钟，结果：{msg_type}"
    )
    await handle_send(bot, event, msg, md_type="虚神界", k1="探索", v1="虚神界探索", k2="信息", v2="虚神界信息", k3="帮助", v3="虚神界帮助")
    await impart_pk_go.finish()

@impart_pk_in_closing.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("虚神界闭关", known_rejections=("impart_crystal_precision_unavailable",))
async def impart_pk_in_closing_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """虚神界闭关"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await impart_pk_in_closing.finish()
    user_id = user_info['user_id']
    # 先回放：成功后 type=4 会挡住同事件幂等；started_at 每次不同不能进 payload。
    op_id = _impart_operation_id(event, "closing-enter", user_id)
    from ....infrastructure.clock_parsing import format_cd_time
    started_at = format_cd_time()
    result = impart_pk_application.closing_enter(
        operation_id=op_id,
        user_id=user_id,
        started_at=started_at,
    )
    if result.status == "ineligible":
        msg = "凡人无法虚神界闭关！"
        await handle_send(bot, event, msg)
        await impart_pk_in_closing.finish()
    if result.status == "duplicate":
        msg = "进入虚神界闭关状态，如需出关，发送【虚神界出关】！\n该闭关请求已经处理，无需重复提交。"
        await handle_send(bot, event, msg, md_type="虚神界", k1="出关", v1="虚神界出关", k2="信息", v2="虚神界信息", k3="帮助", v3="虚神界帮助")
        await impart_pk_in_closing.finish()
    if result.succeeded:
        msg = f"进入虚神界闭关状态，如需出关，发送【虚神界出关】！"
        log_message(user_id, "[虚神界闭关] 进入虚神界闭关状态")
        await handle_send(bot, event, msg, md_type="虚神界", k1="出关", v1="虚神界出关", k2="信息", v2="虚神界信息", k3="帮助", v3="虚神界帮助")
        await impart_pk_in_closing.finish()
    if result.status == "schema_missing":
        msg = result_failure("虚神界闭关", result)
        await handle_send(bot, event, msg, md_type="虚神界", k1="闭关", v1="虚神界闭关", k2="信息", v2="虚神界信息", k3="帮助", v3="虚神界帮助")
        await impart_pk_in_closing.finish()
    msg = "当前状态无法进入虚神界闭关。"
    await handle_send(bot, event, msg, md_type="0", k2="修仙帮助", v2="修仙帮助", k3="虚神界帮助", v3="虚神界帮助")
    await impart_pk_in_closing.finish()
        
@impart_pk_out_closing.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("虚神界出关", known_rejections=("impart_crystal_precision_unavailable",))
async def impart_pk_out_closing_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """虚神界出关"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    user_type = 0  # 状态0为无事件
    
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await impart_pk_out_closing.finish()
    
    user_id = _resolve_impart_closing_user_id(event, user_info)
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    # 先回放：出关成功后 type!=4 会挡住同事件幂等。
    operation_id = f"impart-closing:{event_id}:{user_id}" if event_id else f"impart-closing:{user_id}:{runtime_ids.new_id()}"
    
    # 直接读 user_cd：避免 check_user_type 再映射到 active 化身导致误判
    user_cd_message = _sql_message().get_user_cd(user_id)
    if user_cd_message is None or int(user_cd_message.get("type") or 0) != 4:
        is_type, msg = check_user_type(user_id, 4)
        if not is_type:
            await handle_send(bot, event, msg, md_type="4", k2="修仙帮助", v2="修仙帮助", k3="虚神界帮助", v3="虚神界帮助")
            await impart_pk_out_closing.finish()
        user_cd_message = _sql_message().get_user_cd(user_id)
    
    # 获取用户信息和传承数据
    user_mes = _sql_message().get_user_info_with_id(user_id)
    level = user_mes['level']
    use_exp = user_mes['exp']
    
    impart_data_draw = await impart_pk_check(user_id)
    if impart_data_draw is None:
        msg = "传承角色资料初始化未完成，请联系管理员检查初始化记录。"
        await handle_send(bot, event, msg)
        await impart_pk_out_closing.finish()

    # 计算经验上限（兼容科学计数法 / 超大修为）
    max_exp = int(OtherSet().set_closing_type(level)) * XiuConfig().closing_exp_upper_limit
    use_exp = as_int_like(use_exp)
    user_get_exp_max = max(0, as_int_like(max_exp) - use_exp)  # 确保不为负数

    now_time = runtime_clock.now()
    # 计算闭关时长：坏 create_time → 0 分钟，仍可出关清 type=4
    from ....infrastructure.clock_parsing import elapsed_minutes_from_cd_time, normalize_cd_time_token
    create_time_token = normalize_cd_time_token(user_cd_message.get("create_time"))
    exp_time = elapsed_minutes_from_cd_time(user_cd_message.get("create_time"), on_error=0)

    # 获取各种增益倍率
    level_rate = _sql_message().get_root_rate(user_mes['root_type'], user_id)
    realm_rate = jsondata.level_data()[level]["spend"]
    user_buff_data = UserBuffDate(user_id)
    user_blessed_spot_data = user_buff_data.BuffInfo['blessed_spot'] * 0.5 / 1.5
    
    mainbuffdata = user_buff_data.get_user_main_buff_data()
    mainbuffratebuff = mainbuffdata['ratebuff'] if mainbuffdata is not None else 0
    mainbuffcloexp = mainbuffdata['clo_exp'] if mainbuffdata is not None else 0
    mainbuffclors = mainbuffdata['clo_rs'] if mainbuffdata is not None else 0

    # 计算传承增益（虚神界修为用成长曲线后的有效值）
    impart_exp_up_raw = impart_data_draw['impart_exp_up']
    impart_exp_up = effective_xu_impart_exp_up(impart_exp_up_raw)
    impart_lv = impart_data_draw['impart_lv'] if impart_data_draw is not None else 0
    impart_exp_up2 = xu_impart_lv_bonus(impart_lv)

    # 计算基础经验倍率
    base_exp_rate = XiuConfig().closing_exp * (
        level_rate * realm_rate * (1 + mainbuffratebuff) * (1 + mainbuffcloexp) * 
        (1 + user_blessed_spot_data) * (1 + impart_exp_up)
    )
    base_exp_rate2 = f"{int((level_rate + mainbuffratebuff + mainbuffcloexp + user_blessed_spot_data + impart_exp_up + impart_exp_up2) * 100)}%"

    # 计算可用虚神界修炼时间
    available_exp_day = as_int_like(impart_data_draw['exp_day'])
    max_double_exp_time = available_exp_day
    double_exp_time = min(exp_time, max_double_exp_time)
    double_exp = int(double_exp_time * base_exp_rate * (1 + impart_exp_up2))

    single_exp_time = exp_time - double_exp_time
    single_exp = int(single_exp_time * base_exp_rate) if single_exp_time > 0 else 0

    # 检查是否超过经验上限并调整时间
    total_exp = double_exp + single_exp
    effective_double_exp_time = double_exp_time
    effective_single_exp_time = single_exp_time
    exp_day_cost = double_exp_time

    if total_exp > user_get_exp_max:
        remaining_exp = user_get_exp_max
        if double_exp >= remaining_exp:
            effective_double_exp_time = remaining_exp / (base_exp_rate * (1 + impart_exp_up2)) if base_exp_rate else 0
            double_exp = int(effective_double_exp_time * base_exp_rate * (1 + impart_exp_up2))
            effective_single_exp_time = 0
            single_exp = 0
            exp_day_cost = int(effective_double_exp_time)
        else:
            remaining_exp -= double_exp
            effective_single_exp_time = remaining_exp / base_exp_rate if base_exp_rate else 0
            single_exp = int(effective_single_exp_time * base_exp_rate)
        
        total_exp = double_exp + single_exp

    total_exp, spirit_vein_msg = _apply_spirit_vein_exp_bonus(total_exp, user_get_exp_max)

    # 更新HP和MP
    result_msg, result_hp_mp = OtherSet().send_hp_mp(
        user_id, int(use_exp / 10 * exp_time), int(use_exp / 5 * exp_time)
    )
    new_power = as_int_like(round((use_exp + total_exp) * level_rate * realm_rate))
    settlement = impart_pk_application.closing_settle(
        operation_id=operation_id,
        user_id=user_id,
        expected_create_time=create_time_token,
        expected_exp=use_exp,
        expected_exp_day=available_exp_day,
        exp_gain=total_exp,
        blessing_cost=int(exp_day_cost),
        closing_minutes=exp_time,
        hp=result_hp_mp[0],
        mp=result_hp_mp[1],
        atk=int(result_hp_mp[2] / 10),
        power=new_power,
    )
    if settlement.status == "duplicate":
        msg = (
            f"虚神界闭关结束（显示原结果），本次闭关增加修为：{number_to(settlement.exp_gain)}\n"
            f"该出关请求已经处理，无需重复提交。"
        )
        replay_lines = closing_settlement_lines(
            blessing_cost=settlement.blessing_cost,
            exp_day_remaining=settlement.exp_day_remaining,
        )
        if replay_lines:
            msg += "\n" + "\n".join(replay_lines)
        await handle_send(bot, event, msg, md_type="虚神界", k1="闭关", v1="虚神界闭关", k2="信息", v2="虚神界信息", k3="帮助", v3="虚神界帮助")
        await impart_pk_out_closing.finish()
    if not settlement.succeeded:
        if settlement.status == "schema_missing":
            msg = result_failure("虚神界出关", settlement)
        else:
            msg = result_failure("虚神界出关", settlement)
        await handle_send(bot, event, msg)
        await impart_pk_out_closing.finish()

    # 构造返回消息（分条排版，祝福明细统一由下方回执段说明，不重复赘述）
    double_minutes = int(round(effective_double_exp_time))
    title = f"虚神界闭关结束（共闭关{exp_time}分钟）"
    if double_minutes > 0:
        title += f"，祝福加持 {double_minutes} 分钟"
    if total_exp >= user_get_exp_max:
        title += "，已达本境上限"
    recovery_parts = []
    for part in (*result_msg[:2],):
        cleaned = str(part or "").strip().lstrip(",").rstrip("！!。 ")
        if cleaned:
            recovery_parts.append(cleaned.replace("已回满", "已回满"))
    lines = [
        title,
        f"本次增加修为：{number_to(total_exp)}（修炼效率：{base_exp_rate2}）",
    ]
    if recovery_parts:
        lines.append("状态恢复：" + "、".join(recovery_parts))
    if spirit_vein_msg:
        lines.append(spirit_vein_msg.strip())
    msg = "\n".join(lines)
    log_message(
        user_id,
        f"[虚神界出关] 闭关{exp_time}分钟，祝福{int(exp_day_cost)}分钟，获得修为{number_to(total_exp)}"
    )
    settlement_lines = closing_settlement_lines(
        blessing_cost=settlement.blessing_cost,
        exp_day_remaining=settlement.exp_day_remaining,
        minutes=0,
    )
    if settlement_lines:
        msg += "\n" + "\n".join(settlement_lines)
    record_task_progress(
        user_id,
        "xu_out_closing",
        exp_time,
        operation_id=f"task-progress:{operation_id}",
    )
    await handle_send(bot, event, msg, md_type="虚神界", k1="闭关", v1="虚神界闭关", k2="信息", v2="虚神界信息", k3="帮助", v3="虚神界帮助")
    await impart_pk_out_closing.finish()
