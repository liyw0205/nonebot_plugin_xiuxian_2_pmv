import random
import asyncio
import re
import json
import sqlite3
from types import SimpleNamespace
from nonebot.log import logger
from ....paths import get_paths
from ..application import BuffApplication
from ....adapters.nonebot.command_guard import guard_command, result_failure, report_exception
from ...base.economy_application import PlayerEconomyApplication
from ...player_state.application import PlayerStateApplication
from ...mixelixir.harvest_rules import field_status_text
from ..pvp_battle import calculate_battle
from ....infrastructure.clock import SystemClock
from ....infrastructure.random_source import SystemRandom
from ....infrastructure.ids import UUIDGenerator
from datetime import datetime, timedelta
from ....adapters.nonebot.matchers import on_command
from ....adapters.nonebot.event_bridge import (
    Bot,
    GROUP,
    Message,
    GroupMessageEvent,
    PrivateMessageEvent,
    MessageSegment,
    get_at_user_id,
)
from ....infrastructure.database.game_storage import (
    XiuxianDateManage, OtherSet, get_player_info, 
    UserBuffDate, get_main_info_msg,
    get_user_buff, get_sec_msg, get_sub_info_msg, get_effect_info_msg,
    XIUXIAN_IMPART_BUFF, leave_harm_time, PlayerDataManager,
    get_base_attributes
)
from ....infrastructure.config.main import XiuConfig, convert_rank
from ....infrastructure.config.game_catalog import jsondata
from nonebot.params import CommandArg
from ....core.number_format import number_to
from ....adapters.nonebot.player_checks import check_user
from ....adapters.nonebot.player_checks import get_player_attributes
from ....adapters.nonebot.message_helpers import send_msg_handler
from ....adapters.nonebot.player_checks import check_user_type
from ....infrastructure.messaging.text_image import get_msg_pic
from ....adapters.nonebot.message_helpers import handle_send
from ....infrastructure.observability.player_logs import log_message
from ...info.statistics_service import update_statistics_value
from ....adapters.nonebot.message_helpers import send_help_message
from ....adapters.nonebot.player_checks import update_last_check_info_time
from ...map.spirit_vein import apply_spirit_vein_exp_bonus as _apply_spirit_vein_exp_bonus
from ...tasks.task_data import record_task_progress
from ....adapters.nonebot.cooldown import assign_bot, Cooldown
from ...work.presentation.work_commands import count
from ...impart_pk.impart_pk_uitls import impart_pk_check
from ...impart_pk.presentation.xu_world import xu_world
from ...impart_pk.presentation.impart_pk import impart_pk
from ...boss.boss_limit import boss_limit, DAILY_BATTLE_COUNT
from ...sect.presentation.sect_commands import get_user_sect_task
from ...sect.sectconfig import get_config
from ...rift.presentation.rift_commands import GLOBAL_RIFT_KEY, group_rift
from ...rift.jsondata import read_rift_data
from ...training.training_limit import training_limit
from ...illusion.presentation import IllusionData
from ...dungeon.presentation.dungeon_commands import dungeon_manager
from .two_exp_cd import two_exp_cd
from ..relation_utils import remaining_whole_count, whole_count_limit
from ..transaction_service import BlessedSpotService
from ..transaction_service import ClosingSettlementService
from ..transaction_service import StoneTrainingSettlementService
from nonebot.permission import SUPERUSER
from .partner import (  # noqa: F401
    get_mentor_team_attack_buffs,
    load_mentor,
    load_partner,
    load_player_user,
    trigger_mentor_breakthrough_reward,
    trigger_partner_exp_share,
    two_exp_cd_up,
    two_exp_limit,
    use_two_exp_token,
)

cache_help = {}
_sql_message_instance = None
xiuxian_impart = XIUXIAN_IMPART_BUFF()
_player_data_manager_instance = None
_blessed_spot_service_instance = None
_closing_settlement_service_instance = None
_stone_training_settlement_service_instance = None
buff_application = BuffApplication(get_paths().game_db, get_paths().player_db)
player_economy_application = PlayerEconomyApplication(get_paths().game_db)
player_state_application = PlayerStateApplication(get_paths().player_db)
runtime_clock = SystemClock()
runtime_random = SystemRandom()
runtime_ids = UUIDGenerator()


def configure_buff_application(application: BuffApplication) -> None:
    global buff_application
    buff_application = application


def _resolve_player_data_manager():
    global _player_data_manager_instance
    if _player_data_manager_instance is None:
        _player_data_manager_instance = PlayerDataManager()
    return _player_data_manager_instance


class _LazyPlayerDataManager:
    def __getattr__(self, name):
        return getattr(_resolve_player_data_manager(), name)


player_data_manager = _LazyPlayerDataManager()


def _player_data_manager():
    return player_data_manager


def _sql_message():
    global _sql_message_instance
    if _sql_message_instance is None:
        _sql_message_instance = XiuxianDateManage()
    return _sql_message_instance


def _initialize_player_state(user_id: str, profile=None):
    # Compatibility fallback remains available as _sql_message().update_user_hp(user_id).
    result = player_state_application.initialize_if_empty(
        user_id,
        fallback=lambda value: _sql_message().update_user_hp(value),
    )
    if profile is not None and result.hp is not None:
        profile["hp"], profile["mp"], profile["atk"] = result.hp, result.mp, result.atk
    return result


def _blessed_spot_service():
    global _blessed_spot_service_instance
    if _blessed_spot_service_instance is None:
        _blessed_spot_service_instance = BlessedSpotService(
            get_paths().game_db, get_paths().player_db
        )
    return _blessed_spot_service_instance


def _closing_settlement_service():
    global _closing_settlement_service_instance
    if _closing_settlement_service_instance is None:
        _closing_settlement_service_instance = ClosingSettlementService(
            get_paths().game_db
        )
    return _closing_settlement_service_instance


def _stone_training_settlement_service():
    global _stone_training_settlement_service_instance
    if _stone_training_settlement_service_instance is None:
        _stone_training_settlement_service_instance = StoneTrainingSettlementService(
            get_paths().game_db, get_paths().player_db
        )
    return _stone_training_settlement_service_instance

def _blessed_spot_operation_id(event, action, user_id):
    event_id = str(
        getattr(event, "message_id", "") or getattr(event, "id", "") or ""
    ).strip()
    if event_id:
        return f"blessed-spot:{event_id}:{action}:{user_id}"
    return f"blessed-spot:{action}:{user_id}:{runtime_ids.new_id()}"


def _closing_enter_operation_id(event, user_id):
    """Build a stable id for one inbound ``闭关`` command."""
    event_id = str(
        getattr(event, "message_id", "") or getattr(event, "id", "") or ""
    ).strip()
    if event_id:
        return f"buff-closing-enter:{event_id}:{user_id}"
    return f"buff-closing-enter:{user_id}:{runtime_ids.new_id()}"


def _closing_settlement_operation_id(event, user_id):
    """Build a stable id for ordinary ``出关`` settlement only."""
    event_id = str(
        getattr(event, "message_id", "") or getattr(event, "id", "") or ""
    ).strip()
    if event_id:
        return f"buff-closing-settle:{event_id}:{user_id}"
    return f"buff-closing-settle:{user_id}:{runtime_ids.new_id()}"


def _closing_reward_inputs(user_id, user_mes, user_cd_message):
    """Read the legacy snapshot once before the feature-owned calculation."""
    from ...world_events.presentation.world_events_commands import (
        get_spirit_vein_exp_bonus_msg,
        get_spirit_vein_exp_multiplier,
    )
    from ....infrastructure.clock_parsing import (
        elapsed_minutes_from_cd_time,
        normalize_cd_time_token,
    )
    from ....infrastructure.database.number_binding import as_int_like

    level = user_mes["level"]
    current_exp = as_int_like(user_mes["exp"])
    exp_cap = max(
        0,
        int(OtherSet().set_closing_type(level)) * XiuConfig().closing_exp_upper_limit
        - current_exp,
    )
    create_time = normalize_cd_time_token(user_cd_message.get("create_time"))
    exp_time = elapsed_minutes_from_cd_time(
        user_cd_message.get("create_time"), on_error=0
    )
    level_rate = _sql_message().get_root_rate(
        user_mes["root_type"], user_id, root_level=user_mes.get("root_level", 0)
    )
    realm_rate = jsondata.level_data()[level]["spend"]
    user_buff_data = UserBuffDate(user_id)
    blessed_rate = user_buff_data.BuffInfo["blessed_spot"] * 0.5
    main = user_buff_data.get_user_main_buff_data() or {}
    return {
        "expected_create_time": create_time,
        "exp_time": exp_time,
        "current_exp": current_exp,
        "current_stone": user_mes.get("stone", 0),
        "current_hp": user_mes.get("hp", 0),
        "current_mp": user_mes.get("mp", 0),
        "exp_cap": exp_cap,
        "closing_exp": XiuConfig().closing_exp,
        "level_rate": level_rate,
        "realm_rate": realm_rate,
        "main_rate": main.get("ratebuff", 0),
        "closing_rate": main.get("clo_exp", 0),
        "blessed_rate": blessed_rate,
        "spirit_vein_multiplier": get_spirit_vein_exp_multiplier(),
        "spirit_vein_message": get_spirit_vein_exp_bonus_msg(),
    }


def _normal_training_operation_id(event, user_id):
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    if event_id:
        return f"training:{event_id}:normal:{user_id}"
    return f"training:normal:{user_id}:{runtime_ids.new_id()}"


def _stone_training_operation_id(event, user_id):
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    if event_id:
        return f"training:{event_id}:stone:{user_id}"
    return f"training:stone:{user_id}:{runtime_ids.new_id()}"


def _normal_pvp_operation_id(event, user_id, opponent_id):
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    if event_id:
        return f"normal-pvp:{event_id}:{user_id}:{opponent_id}"
    return f"normal-pvp:{user_id}:{opponent_id}:{runtime_ids.new_id()}"
BLESSEDSPOTCOST = 3500000 # 洞天福地购买消耗
PLAYERSDATA = get_paths().players

buffinfo = on_command("我的功法", priority=25, block=True)
out_closing = on_command("出关", aliases={"灵石出关"}, priority=5, block=True)
in_closing = on_command("闭关", priority=5, block=True)
up_exp = on_command("修炼", priority=5, block=True)
reset_exp = on_command("重置修炼状态", priority=5, block=True)
stone_exp = on_command("灵石修炼", aliases={"灵石修仙"}, priority=5, block=True)
mind_state = on_command("我的状态", priority=7, block=True)
my_exp = on_command('我的修为', aliases={'修为'}, priority=10, block=True)
qc = on_command("切磋", priority=6, block=True)
buff_help = on_command("功法帮助", aliases={"灵田帮助", "洞天福地帮助"}, priority=5, block=True)
blessed_spot_creat = on_command("洞天福地购买", priority=10, block=True)
blessed_spot_info = on_command("洞天福地查看", priority=11, block=True)
blessed_spot_rename = on_command("洞天福地改名", priority=7, block=True)
ling_tian_up = on_command("灵田开垦", priority=5, block=True)
del_exp_decimal = on_command("抑制黑暗动乱", priority=9, block=True)
daily_info = on_command("日常", priority=9, block=True)


__buff_help__ = """
**功法帮助**
---
**功法**
- 我的功法
> 查看当前修炼的功法
- 抑制黑暗动乱
> 清除修为浮点数，稳定境界

**洞天福地**
- 洞天福地购买
> 购买专属修炼福地
- 洞天福地查看
> 查看福地状态
- 洞天福地改名+名字
> 为福地命名

**灵田**
- 灵田开垦
> 提升灵田等级，增加药材产量（最高9级）

**切磋**
- 切磋@道友
> 友好比试（不消耗气血）

> 洞天福地可加速修炼；灵田约每23小时可收获。
""".strip()

@buff_help.handle(parameterless=[Cooldown(cd_time=0)])
async def buff_help_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """功法帮助"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    msg = __buff_help__
    await send_help_message(bot, event, msg, k1="功法", v1="我的功法", k2="关系", v2="关系帮助", k3="福地", v3="洞天福地")
    await buff_help.finish()

@blessed_spot_creat.handle(parameterless=[Cooldown(cd_time=0)])
async def blessed_spot_creat_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """洞天福地购买"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await blessed_spot_creat.finish()
    user_id = user_info['user_id']
    default_name = f"{user_info['user_name']}道友的家"
    harvest_time = runtime_clock.now().strftime('%Y-%m-%d %H:%M:%S')
    # 先走 operation，避免已拥有洞天福地时同事件重放被前置拦截。
    outcome = buff_application.open(
        operation_id=_blessed_spot_operation_id(event, "open", user_id),
        user_id=user_id,
        stone_cost=BLESSEDSPOTCOST,
        default_name=default_name,
        harvest_time=harvest_time,
    )
    result = SimpleNamespace(**dict(outcome.data or {})); result.status = (outcome.data or {}).get("status", outcome.code or outcome.status); result.succeeded = outcome.ok

    if result.succeeded and (result.status == "duplicate" or outcome.replayed):
        msg = (
            f"恭喜道友拥有了自己的洞天福地，请收集聚灵旗来提升洞天福地的等级吧~\n"
            f"默认名称为：{result.name}\n"
            f"该购买请求已经处理，无需重复提交。"
        )
        await handle_send(bot, event, msg, md_type="buff", k1="查看", v1="洞天福地查看", k2="购买", v2="洞天福地购买", k3="开垦", v3="灵田开垦")
        await blessed_spot_creat.finish()
    if result.status == "already_owned":
        msg = f"道友已经拥有洞天福地了，请发送洞天福地查看吧~"
        await handle_send(bot, event, msg, md_type="buff", k1="查看", v1="洞天福地查看", k2="购买", v2="洞天福地购买", k3="开垦", v3="灵田开垦")
        await blessed_spot_creat.finish()
    if result.status == "stone_insufficient":
        msg = f"道友的灵石不足{BLESSEDSPOTCOST}枚，无法购买洞天福地"
        await handle_send(bot, event, msg, md_type="buff", k1="查看", v1="洞天福地查看", k2="购买", v2="洞天福地购买", k3="开垦", v3="灵田开垦")
        await blessed_spot_creat.finish()
    if not result.succeeded:
        msg = result_failure("购买洞天福地", result)
        await handle_send(bot, event, msg, md_type="buff", k1="查看", v1="洞天福地查看", k2="购买", v2="洞天福地购买", k3="开垦", v3="灵田开垦")
        await blessed_spot_creat.finish()
    msg = "恭喜道友拥有了自己的洞天福地，请收集聚灵旗来提升洞天福地的等级吧~\n"
    msg += f"默认名称为：{result.name}"
    await handle_send(bot, event, msg, md_type="buff", k1="查看", v1="洞天福地查看", k2="购买", v2="洞天福地购买", k3="开垦", v3="灵田开垦")
    await blessed_spot_creat.finish()


@blessed_spot_info.handle(parameterless=[Cooldown(cd_time=0)])
async def blessed_spot_info_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """洞天福地信息"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await blessed_spot_info.finish()
    user_id = user_info['user_id']
    if int(user_info['blessed_spot_flag']) == 0:
        msg = f"道友还没有洞天福地呢，请发送洞天福地购买来购买吧~"
        await handle_send(bot, event, msg, md_type="buff", k1="查看", v1="洞天福地查看", k2="购买", v2="洞天福地购买", k3="开垦", v3="灵田开垦")
        await blessed_spot_info.finish()
    msg = f"\n道友的洞天福地:\n"
    user_buff_data = UserBuffDate(user_id).BuffInfo
    if user_info['blessed_spot_name'] == 0:
        blessed_spot_name = "尚未命名"
    else:
        blessed_spot_name = user_info['blessed_spot_name']
    mix_elixir_info = get_player_info(user_id, "mix_elixir_info")
    msg += f"名字：{blessed_spot_name}\n"
    msg += f"修炼速度：增加{user_buff_data['blessed_spot'] * 0.5 * 100}%\n"
    msg += f"药材速度：增加{mix_elixir_info['药材速度'] * 100}%\n"
    msg += f"灵田数量：{mix_elixir_info['灵田数量']}"
    await handle_send(bot, event, msg, md_type="buff", k1="收取", v1="灵田收取", k2="购买", v2="洞天福地购买", k3="开垦", v3="灵田开垦")
    await blessed_spot_info.finish()


@ling_tian_up.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("灵田开垦")
async def ling_tian_up_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """洞天福地灵田升级"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await ling_tian_up.finish()
    user_id = user_info['user_id']
    if int(user_info['blessed_spot_flag']) == 0:
        msg = f"道友还没有洞天福地呢，请发送洞天福地购买吧~"
        await handle_send(bot, event, msg, md_type="buff", k1="查看", v1="洞天福地查看", k2="购买", v2="洞天福地购买", k3="开垦", v3="灵田开垦")
        await ling_tian_up.finish()
    LINGTIANCONFIG = {
        "1": {
            "level_up_cost": 350_0000
        },
        "2": {
            "level_up_cost": 500_0000
        },
        "3": {
            "level_up_cost": 700_0000
        },
        "4": {
            "level_up_cost": 1000_0000
        },
        "5": {
            "level_up_cost": 1500_0000
        },
        "6": {
            "level_up_cost": 2300_0000
        },
        "7": {
            "level_up_cost": 3000_0000
        },
        "8": {
            "level_up_cost": 4000_0000
        },
        "9": {
            "level_up_cost": 5000_0000
        }
    }
    mix_elixir_info = get_player_info(user_id, "mix_elixir_info")
    now_num = mix_elixir_info['灵田数量']
    if now_num == len(LINGTIANCONFIG) + 1:
        msg = f"道友的灵田已全部开垦完毕，无法继续开垦了！"
    else:
        cost = LINGTIANCONFIG[str(now_num)]['level_up_cost']
        if int(user_info['stone']) < cost:
            msg = f"本次开垦需要灵石：{cost}，道友的灵石不足！"
        else:
            outcome = buff_application.upgrade_field(
                operation_id=_blessed_spot_operation_id(event, "upgrade", user_id),
                user_id=user_id,
                expected_level=now_num,
                stone_cost=cost,
                max_level=len(LINGTIANCONFIG) + 1,
            )
            result = SimpleNamespace(**dict(outcome.data or {})); result.succeeded = outcome.ok

            if outcome.code == "schema_missing":
                msg = "洞天福地数据尚未就绪，请检查启动迁移。"
            elif result.succeeded:
                msg = f"道友成功消耗灵石：{result.stone_cost}，灵田数量+1,目前数量:{result.current_level}"
            else:
                msg = result_failure("灵田开垦", result)
    await handle_send(bot, event, msg, md_type="buff", k1="查看", v1="洞天福地查看", k2="购买", v2="洞天福地购买", k3="开垦", v3="灵田开垦")
    await ling_tian_up.finish()


@blessed_spot_rename.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("洞天改名")
async def blessed_spot_rename_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """洞天福地改名"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await blessed_spot_rename.finish()
    user_id = user_info['user_id']
    if int(user_info['blessed_spot_flag']) == 0:
        msg = f"道友还没有洞天福地呢，请发送洞天福地购买吧~"
        await handle_send(bot, event, msg, md_type="buff", k1="查看", v1="洞天福地查看", k2="购买", v2="洞天福地购买", k3="开垦", v3="灵田开垦")
        await blessed_spot_rename.finish()
    arg = args.extract_plain_text().strip()
    arg = str(arg)
    if arg == "":
        msg = "请输入洞天福地的名字！"
        await handle_send(bot, event, msg, md_type="buff", k1="查看", v1="洞天福地查看", k2="改名", v2="洞天福地改名", k3="开垦", v3="灵田开垦")
        await blessed_spot_rename.finish()
    if len(arg) > 9:
        msg = f"洞天福地的名字不可大于9位,请重新命名"
    else:
        outcome = buff_application.rename(
            operation_id=_blessed_spot_operation_id(event, "rename", user_id),
            user_id=user_id,
            expected_name=str(user_info.get("blessed_spot_name", "") or ""),
            new_name=arg,
        )
        result = SimpleNamespace(**dict(outcome.data or {})); result.status = (outcome.data or {}).get("status", outcome.code or outcome.status); result.succeeded = outcome.ok

        if outcome.code == "schema_missing":
            msg = "洞天福地数据尚未就绪，请检查启动迁移。"
        elif result.status == "duplicate":
            msg = f"道友的洞天福地成功改名为：{result.name}\n该改名请求已经处理，无需重复提交。"
        elif result.succeeded:
            msg = f"道友的洞天福地成功改名为：{result.name}"
        else:
            msg = result_failure("洞天改名", result)
    await handle_send(bot, event, msg, md_type="buff", k1="查看", v1="洞天福地查看", k2="购买", v2="洞天福地购买", k3="开垦", v3="灵田开垦")
    await blessed_spot_rename.finish()


@qc.handle(parameterless=[Cooldown(cd_time=60)])
@guard_command("切磋")
async def qc_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """切磋"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await qc.finish()
    user_id = user_info['user_id']

    give_qq = get_at_user_id(args)  # 艾特的时候存到这里
    give_info = None
    if give_qq:
        if give_qq == str(user_id):
            msg = "道友不会左右互搏之术！"
            await handle_send(bot, event, msg, md_type="buff", k1="切磋", v1="切磋", k2="状态", v2="我的状态", k3="修为", v3="我的修为")
            await qc.finish()
    else:
        arg = args.extract_plain_text().strip()
        give_info = _sql_message().get_user_info_with_name(str(arg))
        give_qq = give_info['user_id'] if give_info else None

    # Raw profile rows seed CAS values; dynamic attributes are only an availability check.
    base1 = dict(user_info)
    base2 = give_info if give_info is not None else (
        _sql_message().get_user_info_with_id(give_qq) if give_qq else None
    )
    user1 = get_player_attributes(user_id)
    user2 = get_player_attributes(give_qq) if give_qq else None

    if base1 and (base1['hp'] is None or base1['hp'] == 0):
        _initialize_player_state(user_id, base1)
        base1 = _sql_message().get_user_info_with_id(user_id)
        user1 = get_player_attributes(user_id)

    if not base1 or not base2 or not user1 or not user2:
        msg = "修仙界没有对方的信息，快邀请对方加入修仙界吧！"
        await handle_send(bot, event, msg, md_type="buff", k1="切磋", v1="切磋", k2="状态", v2="我的状态", k3="修为", v3="我的修为")
        await qc.finish()

    operation_id = _normal_pvp_operation_id(event, base1['user_id'], base2['user_id'])
    replay_data = buff_application.pvp_replay(
        operation_id=operation_id,
        challenger_id=base1['user_id'],
        opponent_id=base2['user_id'],
    )
    if replay_data is not None:
        if replay_data.get("status") == "duplicate":
            await send_msg_handler(bot, event, replay_data.get("battle_messages", []))
            msg = f"获胜的是{replay_data.get('winner_name')}" if replay_data.get("winner_id") else "没有人获胜"
            msg += "\n该切磋请求已经处理，无需重复提交。"
        else:
            msg = "本次切磋请求与已结算记录不一致，请重新发起。"
        await handle_send(bot, event, msg, md_type="buff", k1="切磋", v1="切磋", k2="状态", v2="我的状态", k3="修为", v3="我的修为")
        await qc.finish()

    if int(base1['hp']) <= int(base1['exp']) / 10:
        time = leave_harm_time(user_id)
        msg = f"重伤未愈，动弹不得！距离脱离危险还需要{time}分钟！"
        msg += f"请道友进行闭关，或者使用药品恢复气血，不要干等，没有自动回血！！！"
        await handle_send(bot, event, msg, md_type="buff", k1="切磋", v1="切磋", k2="状态", v2="我的状态", k3="修为", v3="我的修为")
        await qc.finish()

    result, winner_id, winner_name, final = calculate_battle(
        base1['user_id'], base2['user_id'], bot.self_id
    )
    settlement_outcome = buff_application.pvp_settle(
        operation_id=operation_id, user_id=str(base1['user_id']),
        opponent_id=str(base2['user_id']),
        expected_challenger_hp=base1['hp'], expected_challenger_mp=base1['mp'],
        expected_challenger_stamina=base1['user_stamina'], expected_challenger_exp=base1['exp'],
        expected_opponent_hp=base2['hp'], expected_opponent_mp=base2['mp'],
        expected_opponent_stamina=base2['user_stamina'], expected_opponent_exp=base2['exp'],
        challenger_final_hp=final[str(base1['user_id'])][0], challenger_final_mp=final[str(base1['user_id'])][1],
        opponent_final_hp=final[str(base2['user_id'])][0], opponent_final_mp=final[str(base2['user_id'])][1],
        winner_id=winner_id, winner_name=winner_name, battle_messages=result,
    )
    settlement_data = dict(settlement_outcome.data or {})
    settlement = SimpleNamespace(**settlement_data)
    settlement.status = str(
        settlement_data.get("status", settlement_outcome.code or settlement_outcome.status)
    )
    settlement.succeeded = settlement_outcome.ok
    if settlement.succeeded:
        await send_msg_handler(bot, event, settlement.battle_messages)
        msg = f"获胜的是{settlement.winner_name}" if settlement.winner_id else "没有人获胜"
        if settlement.status == "duplicate":
            msg += "\n该切磋请求已经处理，无需重复提交。"
    elif settlement.status == "stamina_insufficient":
        msg = "你没有足够的体力，请等待体力恢复后再试！"
    else:
        msg = result_failure("切磋", settlement, subjects={str(base1["user_id"]):"发起方", str(base2["user_id"]):"应战方"})
    await handle_send(bot, event, msg, md_type="buff", k1="切磋", v1="切磋", k2="状态", v2="我的状态", k3="修为", v3="我的修为")
    await qc.finish()


@reset_exp.handle(parameterless=[Cooldown(cd_time=60)])
async def reset_exp_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """重置修炼状态"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    user_type = 5  # 状态5为修炼
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await reset_exp.finish()
    user_id = user_info['user_id']
    is_type, msg = check_user_type(user_id, user_type)
    if not is_type:
        await handle_send(bot, event, msg, md_type=f"{user_type}", k2="修仙帮助", v2="修仙帮助", k3="秘境帮助", v3="秘境帮助")
        await reset_exp.finish()
    user_cd_message = _sql_message().get_user_cd(user_id) or {}
    reset_create_time = user_cd_message.get("create_time")
    msg = "请等待一分钟生效即可！"
    await handle_send(bot, event, msg)
    await asyncio.sleep(60)
    if _sql_message().clear_user_type_if_match(user_id, user_type, reset_create_time):
        msg = "已重置修炼状态！"
        await handle_send(bot, event, msg, md_type="buff", k1="修炼", v1="修炼", k2="状态", v2="我的状态", k3="修为", v3="我的修为")
    else:
        msg = "修炼状态已是目标状态，无需重复重置。"
        await handle_send(bot, event, msg, md_type="buff", k1="修炼", v1="修炼", k2="状态", v2="我的状态", k3="修为", v3="我的修为")
    await reset_exp.finish()
        
    
@up_exp.handle(parameterless=[Cooldown(cd_time=60)])
async def up_exp_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """修炼"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await up_exp.finish()
    user_id = user_info['user_id']
    user_mes = dict(user_info)
    level = user_mes['level']
    use_exp = user_mes['exp']

    max_exp = (
            int(OtherSet().set_closing_type(level)) * XiuConfig().closing_exp_upper_limit
    )  # 获取下个境界需要的修为 * 1.5为闭关上限
    user_get_exp_max = int(max_exp) - use_exp

    if user_get_exp_max < 0:
        # 校验当当前修为超出上限的问题，不可为负数
        user_get_exp_max = 0

    is_type, msg = check_user_type(user_id, 0)
    if not is_type:
        await handle_send(bot, event, msg, md_type="0", k2="修仙帮助", v2="修仙帮助", k3="重置修炼", v3="重置修炼状态")
        await up_exp.finish()
    else:
        level_rate = _sql_message().get_root_rate(
            user_mes['root_type'], user_id, root_level=user_mes.get('root_level', 0)
        )
        realm_rate = jsondata.level_data()[level]["spend"]  # 境界倍率
        user_buff_data = UserBuffDate(user_id)
        user_blessed_spot_data = user_buff_data.BuffInfo['blessed_spot'] * 0.5
        mainbuffdata = user_buff_data.get_user_main_buff_data()
        mainbuffratebuff = mainbuffdata['ratebuff'] if mainbuffdata != None else 0  # 功法修炼倍率
        mainbuffcloexp = mainbuffdata['clo_exp'] if mainbuffdata != None else 0  # 功法闭关经验
        mainbuffclors = mainbuffdata['clo_rs'] if mainbuffdata != None else 0  # 功法闭关回复
        
        exp = int(
            XiuConfig().closing_exp * ((level_rate * realm_rate * (1 + mainbuffratebuff) * (1 + mainbuffcloexp) * (1 + user_blessed_spot_data)))
            # 洞天福地为加法
        )  # 本次闭关获取的修为
        exp_rate = runtime_random.uniform(0.9, 1.3)
        exp = int(exp * exp_rate)
        operation_id = _normal_training_operation_id(event, user_id)
        if user_info['root_type'] == '伪灵根':
            give_stone_num = int(runtime_random.randint(10000, 300000) * exp_rate)
            start_result = buff_application.training_start(
                operation_id=operation_id, user_id=str(user_id), kind="mining",
                expected_exp=use_exp, expected_stone=int(user_mes['stone']), reward=give_stone_num,
                exp_cap=max_exp, power_multiplier=level_rate * realm_rate,
            )
            if not start_result.ok:
                await handle_send(bot, event, result_failure("挖矿", start_result))
                await up_exp.finish()
            msg = f"开始挖矿⛏️！【{user_info['user_name']}开始挖矿】\n挥起玄铁镐砸向发光岩壁\n碎石里蹦出带灵气的矿石\n预计时间：60秒"
            await handle_send(bot, event, msg)
            await asyncio.sleep(60)
            iso = runtime_clock.now().isocalendar()
            result = buff_application.training_complete(
                operation_id=operation_id, user_id=str(user_id), task_period=f"{iso.year}-W{iso.week:02d}"
            )
            if not result.ok:
                await handle_send(bot, event, result_failure("挖矿结算", result))
                await up_exp.finish()
            stone_gain = int((result.data or {}).get("stone_gain", 0))
            msg = f"挖矿结束，增加灵石：{stone_gain}"
            log_message(user_id, f"[凡人挖矿] 获得灵石{number_to(stone_gain)}")
            await handle_send(bot, event, msg, button_id=XiuConfig().button_id, md_type="buff", k1="修炼", v1="修炼", k2="存档", v2="我的修仙信息", k3="修为", v3="我的修为")
            await up_exp.finish()
        else:
            exp, spirit_vein_msg = _apply_spirit_vein_exp_bonus(exp, user_get_exp_max)
            start_result = buff_application.training_start(
                operation_id=operation_id, user_id=str(user_id), kind="cultivation",
                expected_exp=use_exp, expected_stone=int(user_mes['stone']), reward=exp,
                exp_cap=max_exp, power_multiplier=level_rate * realm_rate,
            )
            if not start_result.ok:
                await handle_send(bot, event, result_failure("修炼", start_result))
                await up_exp.finish()
            msg = f"【{user_info['user_name']}开始修炼】\n盘膝而坐，五心朝天，闭目凝神，渐入空明之境...\n周身灵气如涓涓细流汇聚，在经脉中缓缓流转\n丹田内真元涌动，与天地灵气相互呼应\n渐入佳境，物我两忘，进入深度修炼状态\n预计修炼时间：60秒"
        await handle_send(bot, event, msg)
        await asyncio.sleep(60)
        iso = runtime_clock.now().isocalendar()
        result = buff_application.training_complete(
            operation_id=operation_id, user_id=str(user_id),
            task_period=f"{iso.year}-W{iso.week:02d}",
        )
        if not result.ok:
            await handle_send(bot, event, result_failure("修炼结算", result))
            await up_exp.finish()
        result_data = result.data or {}
        exp_gain = int(result_data.get("exp_gain", 0))
        hp_gain = int(result_data.get("hp_gain", 0))
        mp_gain = int(result_data.get("mp_gain", 0))
        recovery_msg = ""
        if hp_gain:
            recovery_msg += f",回复气血：{number_to(hp_gain)}"
        if mp_gain:
            recovery_msg += f",回复真元：{number_to(mp_gain)}"
        capped = exp_gain >= user_get_exp_max
        prefix = "修炼结束，本次修炼到达上限，共增加修为：" if capped else "修炼结束，增加修为："
        msg = f"{prefix}{number_to(exp_gain)}{recovery_msg}{spirit_vein_msg}"
        log_message(user_id, f"[修炼] 修炼60秒，获得修为{number_to(exp_gain)}")
        await handle_send(bot, event, msg, button_id=XiuConfig().button_id, md_type="buff", k1="修炼", v1="修炼", k2="存档", v2="我的修仙信息", k3="修为", v3="我的修为")
        await up_exp.finish()

 
@stone_exp.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("灵石修炼")
async def stone_exp_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """灵石修炼"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await stone_exp.finish()
    user_id = user_info['user_id']
    user_mes = user_info
    level = user_mes['level']
    use_exp = user_mes['exp']
    use_stone = user_mes['stone']
    max_exp = (
            int(OtherSet().set_closing_type(level)) * XiuConfig().closing_exp_upper_limit
    )  # 获取下个境界需要的修为 * 1.5为闭关上限
    user_get_exp_max = int(max_exp) - use_exp

    if user_get_exp_max < 0:
        # 校验当当前修为超出上限的问题，不可为负数
        user_get_exp_max = 0

    msg = args.extract_plain_text().strip()
    stone_num = re.findall(r"\d+", msg)  # 灵石数

    if stone_num:
        pass
    else:
        msg = "请输入正确的灵石数量！"
        await handle_send(bot, event, msg, md_type="buff", k1="灵石修炼", v1="灵石修炼", k2="存档", v2="我的修仙信息", k3="修为", v3="我的修为")
        await stone_exp.finish()
    stone_num = int(stone_num[0])
    # 先 settle：成功后灵石减少，前置“灵石不足”会挡住同事件重放。
    level_rate = _sql_message().get_root_rate(
        user_mes['root_type'], user_id, root_level=user_mes.get('root_level', 0)
    )
    realm_rate = jsondata.level_data()[level]["spend"]
    stone_op_id = _stone_training_operation_id(event, user_id)
    outcome = buff_application.stone_training(
        operation_id=stone_op_id, user_id=str(user_id),
        requested_stone=stone_num, expected_exp=use_exp, expected_stone=use_stone,
        exp_cap=max_exp, power_multiplier=level_rate * realm_rate,
    )
    result = SimpleNamespace(**dict(outcome.data or {}))
    result.status = (outcome.data or {}).get("status", outcome.code or outcome.status)
    result.succeeded = outcome.ok
    if result.succeeded and (result.status == "duplicate" or outcome.replayed):
        msg = f"修炼结束，共增加修为：{result.exp_gain},消耗灵石：{result.stone_cost}\n该修炼请求已经处理，无需重复提交。"
    elif result.status == "stone_insufficient":
        msg = "你的灵石还不够呢，快去赚点灵石吧！"
    elif result.status == "exp_capped":
        msg = "当前修为已到达上限，无法继续灵石修炼！"
    elif not result.succeeded:
        msg = result_failure("灵石修炼", result)
    else:
        capped = result.exp_gain >= user_get_exp_max
        prefix = "修炼结束，本次修炼到达上限" if capped else "修炼结束"
        msg = f"{prefix}，共增加修为：{result.exp_gain},消耗灵石：{result.stone_cost}"
        log_message(user_id, f"[灵石修炼] 消耗灵石{number_to(result.stone_cost)}，获得修为{number_to(result.exp_gain)}")
    await handle_send(bot, event, msg, md_type="buff", k1="灵石修炼", v1="灵石修炼", k2="存档", v2="我的修仙信息", k3="修为", v3="我的修为")
    await stone_exp.finish()


@in_closing.handle(parameterless=[Cooldown(cd_time=0)])
async def in_closing_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """闭关"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await in_closing.finish()
    user_id = user_info['user_id']

    # The application owns the type/root checks and the game/player transaction;
    # keep this adapter limited to operation identity and reply rendering.
    result = buff_application.closing_enter(
        operation_id=_closing_enter_operation_id(event, user_id),
        user_id=str(user_id),
        started_at=runtime_clock.now().strftime("%Y-%m-%d %H:%M:%S.%f"),
    )
    result_data = result.data if isinstance(result.data, dict) else {}
    result_status = str(result_data.get("status") or result.code or result.status)

    if result_status == "ineligible":
        msg = "凡人无法闭关！"
        await handle_send(bot, event, msg, md_type="buff", k1="重入仙途", v1="重入仙途", k2="存档", v2="我的修仙信息", k3="修为", v3="我的修为")
        await in_closing.finish()
    if result.ok and (result_status == "duplicate" or result.replayed):
        msg = "进入闭关状态，如需出关，发送【出关】！\n该闭关请求已经处理，无需重复提交。"
        await handle_send(bot, event, msg, md_type="buff", k1="出关", v1="出关", k2="存档", v2="我的修仙信息", k3="修为", v3="我的修为")
        await in_closing.finish()
    if result.ok:
        msg = "进入闭关状态，如需出关，发送【出关】！"
        log_message(user_id, "[闭关] 进入闭关状态")
        await handle_send(bot, event, msg, md_type="buff", k1="出关", v1="出关", k2="存档", v2="我的修仙信息", k3="修为", v3="我的修为")
        await in_closing.finish()

    msg = result.message or "当前状态无法进入闭关。"
    await handle_send(bot, event, msg, md_type="0", k2="修仙帮助", v2="修仙帮助", k3="闭关", v3="闭关")
    await in_closing.finish()
@out_closing.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("闭关结算")
async def out_closing_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """结算闭关收益、恢复和灵石消耗。"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await out_closing.finish()
    user_id = user_info["user_id"]
    closing_operation_id = _closing_settlement_operation_id(event, user_id)
    try:
        previous = buff_application.closing_replay(closing_operation_id)
    except Exception as exc:
        await handle_send(bot, event, report_exception("查询出关回执", exc))
        await out_closing.finish()
    if previous is not None:
        if previous.ok:
            data = previous.data if isinstance(previous.data, dict) else {}
            replay_message = (
                f"出关结算已完成：修为+{number_to(data.get('exp_gain', 0))}\n"
                "该出关请求已经处理，无需重复提交。"
            )
            if previous.message:
                replay_message += f"\n{previous.message}"
        else:
            replay_message = result_failure("出关回执", previous)
        await handle_send(
            bot,
            event,
            replay_message,
            md_type="buff",
            k1="闭关",
            v1="闭关",
            k2="存档",
            v2="我的修仙信息",
            k3="修为",
            v3="我的修为",
        )
        await out_closing.finish()
    user_mes = dict(user_info)
    user_cd_message = _sql_message().get_user_cd(user_id)
    is_type, msg = check_user_type(user_id, 1)
    if not is_type or not user_cd_message:
        await handle_send(bot, event, msg, md_type="1", k2="修仙帮助", v2="修仙帮助", k3="闭关", v3="闭关")
        await out_closing.finish()

    snapshot = _closing_reward_inputs(user_id, user_mes, user_cd_message)
    expected_create_time = snapshot.pop("expected_create_time")
    reward = buff_application.calculate_closing_reward(
        **snapshot,
        stone_exit=str(event.message) == "灵石出关",
    )
    try:
        result = buff_application.closing_settle(
            operation_id=closing_operation_id, user_id=str(user_id),
            expected_create_time=expected_create_time,
            exp_gain=reward.exp_gain,
            stone_cost=reward.stone_cost,
            new_hp=reward.new_hp,
            new_mp=reward.new_mp,
            new_atk=reward.new_atk,
            new_power=reward.new_power,
            exp_time=reward.exp_time,
        )
    except Exception as exc:
        await handle_send(bot, event, report_exception("出关结算", exc))
        await out_closing.finish()
    if not result.ok:
        await handle_send(bot, event, result_failure("出关结算", result))
        await out_closing.finish()

    hp_msg = (
        ",气血已回满！"
        if reward.new_hp >= int(reward.new_exp / 2)
        else f",回复气血：{number_to(reward.hp_gain)}"
    )
    mp_msg = (
        ",真元已回满！"
        if reward.new_mp >= reward.new_exp
        else f",回复真元：{number_to(reward.mp_gain)}"
    )
    efficiency = f"{int(reward.efficiency * 100)}%"
    if reward.reached_limit:
        msg = f"闭关结束，本次闭关到达上限，共增加修为：{number_to(reward.exp_gain)}{hp_msg}{mp_msg}{reward.spirit_vein_message}"
    else:
        cost_msg = f"，消耗灵石{reward.stone_cost}枚" if reward.stone_cost else ""
        msg = f"闭关结束，共闭关{reward.exp_time}分钟，本次闭关增加修为：{number_to(reward.exp_gain)}(修炼效率：{efficiency}){cost_msg}{hp_msg}{mp_msg}{reward.spirit_vein_message}"
    if result.message:
        msg += f"\n{result.message}"
    await handle_send(bot, event, msg, md_type="buff", k1="闭关", v1="闭关", k2="存档", v2="我的修仙信息", k3="修为", v3="我的修为")
    await out_closing.finish()


@mind_state.handle(parameterless=[Cooldown(cd_time=0)])
async def mind_state_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """我的状态信息"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_msg, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await mind_state.finish()

    user_id = user_msg['user_id']
    update_last_check_info_time(user_id)

    user_info = user_msg
    current_status = load_player_user(user_id)

    user_buff_data = UserBuffDate(user_id)
    base_attr = get_base_attributes(user_id, user_info=user_info)
    final_attr = get_player_attributes(
        user_id,
        base_provider=lambda _user_id: base_attr,
        buff_data_provider=user_buff_data,
    )

    if not base_attr or not final_attr:
        msg = "属性读取失败，请稍后再试。"
        await handle_send(bot, event, msg)
        await mind_state.finish()

    # The checked profile and final projection already contain every field this
    # status view displays; avoid rebuilding the full dynamic player object.
    player_data = {
        "道号": user_info["user_name"],
        "气血": final_attr["current_hp"],
        "真元": final_attr["current_mp"],
    }

    status_map = {
        "on": "🔓 开启",
        "off": "🔒 关闭",
        "refusal": "🚫 拒绝"
    }
    current_status_display = status_map.get(current_status, "🔒 关闭")

    level_rate = _sql_message().get_root_rate(
        user_info['root_type'], user_id, root_level=user_info.get('root_level', 0)
    )
    realm_rate = jsondata.level_data()[user_info['level']]["spend"]
    user_blessed_spot_data = user_buff_data.BuffInfo['blessed_spot'] * 0.5 if user_buff_data.BuffInfo else 0
    main_buff_data = user_buff_data.get_user_main_buff_data()

    boss_damage_bonus = float(final_attr.get("boss_damage_bonus", 0) * 100)

    main_buff_rate_buff = main_buff_data['ratebuff'] if main_buff_data is not None else 0
    leveluprate = int(user_info['level_up_rate'])
    main_buff_number = main_buff_data["number"] if main_buff_data is not None else 0

    user_attack = int(final_attr["final_atk"])
    total_crit_rate = float(final_attr["crit_rate"] * 100)
    crit_damage = float(final_attr.get("crit_damage", 1.5) * 100)
    user_js = float(final_attr["damage_reduction"] * 100)
    max_hp = int(final_attr["max_hp"])
    max_mp = int(final_attr["max_mp"])

    crit_resist = float(final_attr.get("crit_resist", 0) * 100)
    crit_damage_reduction = float(final_attr.get("crit_damage_reduction", 0) * 100)
    armor_penetration = float(final_attr.get("armor_penetration", 0) * 100)
    panel_speed = int(final_attr.get("speed", 0))

    accessory_effect = final_attr.get("accessory_effect", {}) or {}
    set_bonus_effects = final_attr.get("set_bonus_effects", []) or []

    # 饰品加成展示
    accessory_lines = []
    if accessory_effect:
        hp_pct = accessory_effect.get("hp_pct", 0)
        atk_pct = accessory_effect.get("atk_pct", 0)
        crit_rate_pct = accessory_effect.get("crit_rate", 0)
        crit_damage_pct = accessory_effect.get("crit_damage", 0)
        dmg_reduction_pct = accessory_effect.get("dmg_reduction", 0)
        crit_resist_pct = accessory_effect.get("crit_resist", 0)
        accessory_speed_flat = accessory_effect.get("speed", 0)
        accessory_speed_pct = accessory_effect.get("speed_pct", 0)

        if hp_pct:
            accessory_lines.append(f"气血+{hp_pct * 100:.2f}%")
        if atk_pct:
            accessory_lines.append(f"攻击+{atk_pct * 100:.2f}%")
        if crit_rate_pct:
            accessory_lines.append(f"会心+{crit_rate_pct * 100:.2f}%")
        if crit_damage_pct:
            accessory_lines.append(f"会伤+{crit_damage_pct * 100:.2f}%")
        if dmg_reduction_pct:
            accessory_lines.append(f"减伤+{dmg_reduction_pct * 100:.2f}%")
        if crit_resist_pct:
            accessory_lines.append(f"抗暴+{crit_resist_pct * 100:.2f}%")
        if accessory_speed_flat:
            accessory_lines.append(f"速度+{accessory_speed_flat:.0f}点")
        if accessory_speed_pct:
            accessory_lines.append(f"速度+{accessory_speed_pct * 100:.2f}%")

    # 套装效果展示
    set_bonus_lines = []
    if set_bonus_effects:
        type_name_map = {
            "attack": "攻击提升",
            "true_damage": "附加真伤",
            "shield": "开场护盾",
            "reflect": "反伤",
            "armor_pen": "护甲穿透",
            "dmg_reduction": "伤害减免",
            "crit_rate": "会心率",
            "dodge": "闪避",
            "shield_break": "护盾穿透",
            "speed_pct": "速度提升",
        }
        for sb in set_bonus_effects:
            set_name = sb.get("set", "未知")
            pieces = sb.get("pieces", 0)
            sb_type = sb.get("type", "")
            sb_value = float(sb.get("value", 0))
            show_name = type_name_map.get(sb_type, sb_type)

            if sb_type == "dodge":
                set_bonus_lines.append(f"{set_name}{pieces}件：{show_name}+{sb_value:.0f}点")
            else:
                set_bonus_lines.append(f"{set_name}{pieces}件：{show_name}+{sb_value * 100:.2f}%")

    list_all = len(OtherSet().level) - 1
    now_index = OtherSet().level.index(user_info['level'])
    if list_all == now_index:
        exp_meg = "👑 位面至高"
    else:
        is_updata_level = OtherSet().level[now_index + 1]
        need_exp = _sql_message().get_level_power(is_updata_level)
        get_exp = need_exp - user_info['exp']
        if get_exp > 0:
            exp_meg = f"⏳ 还需{number_to(get_exp)}修为可突破！"
        else:
            exp_meg = "❗ 可突破！"

    accessory_msg = "无"
    if accessory_lines:
        accessory_msg = "、".join(accessory_lines)

    set_bonus_msg = "无"
    if set_bonus_lines:
        set_bonus_msg = "；".join(set_bonus_lines)

    msg = f"""
**我的状态**
---
道号
> {player_data['道号']}
气血
> {number_to(player_data['气血'])}/{number_to(max_hp)} ({((player_data['气血'] / max_hp) * 100):.2f}%)
真元
> {number_to(player_data['真元'])}/{number_to(max_mp)} ({((player_data['真元'] / max_mp) * 100):.2f}%)
攻击
> {number_to(user_attack)}

突破状态
> {exp_meg}
突破概率
> {jsondata.level_rate_data()[user_info['level']] + leveluprate + main_buff_number}%

攻击修炼
> {user_info['atkpractice']}级（+{user_info['atkpractice'] * 4}%）
元血修炼
> {user_info['hppractice']}级（+{user_info['hppractice'] * 5}%）
灵海修炼
> {user_info['mppractice']}级（+{user_info['mppractice'] * 5}%）

修炼效率
> {int(((level_rate * realm_rate) * (1 + main_buff_rate_buff) * (1 + user_blessed_spot_data)) * 100)}%
会心率
> {total_crit_rate:.2f}%
会心伤害
> {crit_damage:.2f}%
减伤率
> {user_js:.2f}%
抗暴率
> {crit_resist:.2f}%
减会伤
> {crit_damage_reduction:.2f}%
护甲穿透
> {armor_penetration:.2f}%
速度
> {panel_speed}
boss增伤
> {boss_damage_bonus:.2f}%

双修保护
> {current_status_display}
""".strip()

    await handle_send(bot, event, msg, md_type="0", k2="修仙帮助", v2="修仙帮助", k3="修为", v3="我的修为")
    await mind_state.finish()

@my_exp.handle(parameterless=[Cooldown(cd_time=10)])
async def my_exp_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """我的修为（群聊/私聊；高境界修为走 as_int_like 避免科学计数/超大数炸）"""
    from ....infrastructure.database.number_binding import as_int_like

    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await my_exp.finish()

    try:
        user_id = user_info['user_id']
        user_msg = user_info
        user_buff_data = UserBuffDate(user_id)
        level_name = user_msg.get('level') or user_info.get('level') or '未知'
        leveluprate = as_int_like(user_msg.get('level_up_rate', 0))
        main_buff_data = user_buff_data.get_user_main_buff_data()
        main_buff_number_buff = main_buff_data['number'] if main_buff_data is not None else 0
        main_buff_rate_buff = main_buff_data['ratebuff'] if main_buff_data is not None else 0
        main_buff_clo_exp = main_buff_data['clo_exp'] if main_buff_data is not None else 0
        level_rate = _sql_message().get_root_rate(
            user_info['root_type'], user_id, root_level=user_info.get('root_level', 0)
        )
        realm_rate = jsondata.level_data()[user_info['level']]["spend"]
        blessed = 0.0
        try:
            blessed = float(user_buff_data.BuffInfo.get('blessed_spot') or 0) * 0.5
        except Exception:
            blessed = 0.0
        levels = OtherSet().level
        list_all = len(levels) - 1
        try:
            now_index = levels.index(user_info['level'])
        except ValueError:
            now_index = 0
        user_exp = as_int_like(user_info.get('exp', 0))
        exp_efficiency = (
            float(level_rate)
            * float(realm_rate)
            * (1 + float(main_buff_rate_buff or 0))
            * (1 + float(main_buff_clo_exp or 0))
            * (1 + blessed)
        )
        exp_per_min = as_int_like(XiuConfig().closing_exp * exp_efficiency)

        if list_all == now_index:
            need_exp = user_exp
            exp_meg = "👑 位面至高"
        else:
            is_updata_level = levels[now_index + 1]
            need_exp = as_int_like(_sql_message().get_level_power(is_updata_level))
            get_exp = need_exp - user_exp
            if get_exp > 0:
                exp_meg = f"⏳ 还需{number_to(get_exp)}修为可突破！"
            else:
                exp_meg = "❗ 可突破！"

        try:
            base_rate = int(jsondata.level_rate_data()[level_name])
        except Exception:
            base_rate = 0
        next_rate = base_rate + leveluprate + as_int_like(main_buff_number_buff)

        # 上限展示：need*1.5 对超大 int 安全；用 as_int_like 避免 float 精度坑
        cap_exp = as_int_like(need_exp * 3 // 2) if need_exp else 0

        msg = (
            f"**我的修为**\n"
            f"---\n"
            f"境界\n"
            f"> {level_name}\n"
            f"修为\n"
            f"> {number_to(user_exp)}（上限{number_to(cap_exp)}）\n"
            f"状态\n"
            f"> {exp_meg}\n"
            f"概率\n"
            f"> 下一次突破成功概率为{next_rate}%\n"
            f"效率\n"
            f"> {int(exp_efficiency * 100)}%\n"
            f"每分钟修为\n"
            f"> {number_to(exp_per_min)}"
        )
    except Exception:
        logger.exception("我的修为查询失败 user_id={}", user_info.get("user_id"))
        msg = "修为信息读取失败：查询过程异常。"

    await handle_send(
        bot, event, msg,
        md_type="buff",
        k1="突破", v1="突破",
        k2="存档", v2="我的修仙信息",
        k3="状态", v3="我的状态",
    )
    await my_exp.finish()

@buffinfo.handle(parameterless=[Cooldown(cd_time=0)])
async def buffinfo_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """我的功法"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await buffinfo.finish()

    user_id = user_info['user_id']
    buff_reader = UserBuffDate(user_id)
    buff_info = buff_reader.BuffInfo
    mainbuffdata = buff_reader.get_user_main_buff_data()
    if mainbuffdata != None:
        s, mainbuffmsg = get_main_info_msg(str(buff_info['main_buff']))
    else:
        mainbuffmsg = ''
        
    subbuffdata = buff_reader.get_user_sub_buff_data()#辅修功法13
    if subbuffdata != None:
        sub, subbuffmsg = get_sub_info_msg(str(buff_info['sub_buff']))
    else:
        subbuffmsg = ''
        
    effect1buffdata = buff_reader.get_user_effect1_buff_data()
    if effect1buffdata != None:
        effect1, effect1buffmsg = get_effect_info_msg(str(buff_info['effect1_buff']))
    else:
        effect1buffmsg = ''
        
    effect2buffdata = buff_reader.get_user_effect2_buff_data()
    if effect2buffdata != None:
        effect2, effect2buffmsg = get_effect_info_msg(str(buff_info['effect2_buff']))
    else:
        effect2buffmsg = ''
        
    secbuffdata = buff_reader.get_user_sec_buff_data()
    secbuffmsg = get_sec_msg(secbuffdata) if get_sec_msg(secbuffdata) != '无' else ''
    msg = f"""
**我的功法**
---
主功法：{mainbuffdata["name"] if mainbuffdata != None else '无'}
> {mainbuffmsg}

辅修功法：{subbuffdata["name"] if subbuffdata != None else '无'}
> {subbuffmsg}

神通：{secbuffdata["name"] if secbuffdata != None else '无'}
> {secbuffmsg}

身法：{effect1buffdata["name"] if effect1buffdata != None else '无'}
> {effect1buffmsg}

瞳术：{effect2buffdata["name"] if effect2buffdata != None else '无'}
> {effect2buffmsg}
"""

    await handle_send(bot, event, msg, md_type="buff", k1="日常", v1="日常", k2="修为", v2="我的修为", k3="背包", v3="我的背包", k4="帮助", v4="修仙帮助")
    await buffinfo.finish()


@del_exp_decimal.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("抑制黑暗动乱")
async def del_exp_decimal_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """清除修为浮点数"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await del_exp_decimal.finish()
    user_id = user_info['user_id']
    exp = user_info['exp']
    result = player_economy_application.normalize_experience(user_id, exp)
    if result.status == "schema_missing":
        msg = "修为数据尚未就绪，请检查数据库。"
    elif result.status == "user_missing":
        msg = "未找到用户数据，请重新查询后操作。"
    elif result.status == "state_changed":
        msg = result_failure("整理修为", {"status":"exp_changed"})
    elif result.succeeded:
        msg = "黑暗动乱暂时抑制成功！"
    else:
        msg = result_failure("整理修为", result)
    await handle_send(bot, event, msg)
    await del_exp_decimal.finish()


@daily_info.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("日常")
async def daily_info_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """日常信息"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await daily_info.finish()
    
    user_id = user_info['user_id']
    
    # 1. 获取签到状态信息
    sign_status = user_info['is_sign']
    if sign_status == 1:
        sign_msg = "✅ 今日已签到"
    else:
        sign_msg = "❗ 今日未签到"
    
    # 2. 获取双修次数信息
    limt = two_exp_cd.find_user(user_id)
    impart_data = xiuxian_impart.get_user_impart_info_with_id(user_id)
    impart_two_exp = impart_data['impart_two_exp'] if impart_data is not None else 0
    main_two_data = UserBuffDate(user_id).get_user_main_buff_data()
    main_two = main_two_data['two_buff'] if main_two_data is not None else 0
    max_two_exp = whole_count_limit(two_exp_limit, impart_two_exp, main_two)
    remaining_two_exp = max(max_two_exp - limt, 0)
    if remaining_two_exp <= 0:
        two_exp_msg = f"✅ 已用尽 0/{max_two_exp}"
    else:
        two_exp_msg = f"❗ {remaining_two_exp}/{max_two_exp}"
    
    # 3. 获取灵田收取时间信息
    mix_elixir_info = get_player_info(user_id, "mix_elixir_info")
    if mix_elixir_info and '收取时间' in mix_elixir_info:
        lingtian_msg = field_status_text(mix_elixir_info['收取时间'], runtime_clock.now())
    else:
        lingtian_msg = "⬜ 未开启"
    
    # 4. 获取宗门任务信息
    if user_info['sect_id']:
        user_now_num = int(user_info['sect_task'])
        max_task_num = get_config()["每日宗门任务次上限"]
        remaining_task = max(max_task_num - user_now_num, 0)
        
        # 检查是否有未完成的任务
        active_sect_task = get_user_sect_task(user_id)
        if active_sect_task:
            task_name = active_sect_task['任务名称']
            sect_task_msg = f"🔄 进行中({task_name}) {remaining_task}/{max_task_num}"
        elif remaining_task <= 0:
            sect_task_msg = f"✅ 已完成 0/{max_task_num}"
        else:
            sect_task_msg = f"❗ 可接取 {remaining_task}/{max_task_num}"
    else:
        sect_task_msg = "⬜ 未加入宗门"
    
    # 5. 获取悬赏令次数信息
    work_nums = _sql_message().get_work_num(user_id)
    max_work_nums = count
    if work_nums <= 0:
        work_msg = "✅ 已完成"
    else:
        work_msg = f"❗ {work_nums}/{max_work_nums}"
    
    # 6. 获取虚神界对决次数信息
    impart_pk_data = impart_pk.find_user_data(user_id)
    max_pk_num = 7
    if impart_pk_data:
        pk_num = impart_pk_data["pk_num"]
        if pk_num == 0:
            pk_msg = "✅ 已完成"
        else:
            pk_msg = f"❗ {pk_num}/{max_pk_num}"
    else:
        pk_msg = f"❗ {max_pk_num}/{max_pk_num}"
    
    # 7. 获取虚神界探索次数信息
    max_impart_num = 10
    if impart_pk_data:
        impart_num = impart_pk_data["impart_num"]
        if impart_num == 0:
            impart_msg = "✅ 已完成"
        else:
            impart_msg = f"❗ {impart_num}/{max_impart_num}"
    else:
        impart_msg = f"❗ {max_impart_num}/{max_impart_num}"
    
    # 8. 获取宗门丹药信息
    sect_id = user_info['sect_id']
    if sect_id:
        sect_info = _sql_message().get_sect_info(sect_id)
        if sect_info and int(sect_info['elixir_room_level']) > 0:
            # 检查用户是否已领取今日丹药
            user_elixir_get = user_info.get('sect_elixir_get', 0)
            if user_elixir_get == 1:
                sect_elixir_msg = "✅ 已领取"
            else:
                # 检查贡献度是否足够
                if int(user_info['sect_contribution']) >= get_config()['宗门丹房参数']['领取贡献度要求']:
                    sect_elixir_msg = "❗ 可领取"
                else:
                    sect_elixir_msg = f"❌ 贡献不足(需{get_config()['宗门丹房参数']['领取贡献度要求']})"
        else:
            sect_elixir_msg = "⬜ 无丹房"
    else:
        sect_elixir_msg = "⬜ 未加入宗门"

    # 9. 获取讨伐次数信息
    today_battle_count = boss_limit.get_battle_count(user_id)
    max_battle_count = DAILY_BATTLE_COUNT
    battle_count = max_battle_count - today_battle_count
    if battle_count == 0:
        battle_msg = "✅ 已完成"
    else:
        battle_msg = f"❗ {battle_count}/{max_battle_count}"

    # 10. 获取秘境状态信息
    # 检查当前是否有秘境
    try:
        group_rift_data = group_rift[GLOBAL_RIFT_KEY]
        rift_exists = True
    except KeyError:
        rift_exists = False
    
    if rift_exists:
        # 检查用户是否在秘境中
        user_cd_data = _sql_message().get_user_cd(user_id)
        user_in_rift = user_cd_data and user_cd_data['type'] == 3  # 状态3表示在秘境中
        
        # 检查用户是否已参与当前秘境
        user_participated = user_id in group_rift_data.l_user_id
        
        if user_in_rift:
            # 检查是否可结算
            rift_info = read_rift_data(user_id)
            user_cd_message = _sql_message().get_user_cd(user_id)
            from ....infrastructure.clock_parsing import elapsed_minutes_from_cd_time

            # create_time 可能无微秒（%H:%M:%S），不能写死 .%f
            exp_time = elapsed_minutes_from_cd_time(
                user_cd_message.get("create_time") if user_cd_message else None,
                on_error=0,
            )
            time2 = int(rift_info.get("time") or 0)
            
            if exp_time >= time2:
                rift_status = "❗ 可结算"
            else:
                rift_status = f"⏳ 探索{rift_info['name']} {max(0, time2 - exp_time)}分后"
        elif user_participated:
            rift_status = "✅ 已探索"
        else:
            # 检查用户是否符合进入条件
            user_rank = convert_rank(user_info["level"])[0]
            required_rank = convert_rank("感气境中期")[0] - group_rift_data.rank
            
            if user_rank > required_rank:
                rank_name_list = convert_rank(user_info["level"])[1]
                required_rank_name = rank_name_list[len(rank_name_list) - required_rank - 1]
                rift_status = f"❌ 境界不足(需{required_rank_name})"
            else:
                rift_status = "❗ 可探索"
    else:
        rift_status = "⬜ 无秘境"

    # 11. 获取历练状态信息
    training_info = training_limit.get_user_training_info(user_id)
    now = runtime_clock.now()
    
    if training_info["last_time"]:
        last_time = training_info["last_time"]
        in_same_hour = last_time.year == now.year and last_time.month == now.month and last_time.day == now.day and last_time.hour == now.hour
        
        if in_same_hour:
            next_time = (last_time + timedelta(hours=1)).replace(minute=0, second=0, microsecond=0)
            wait_minutes = (next_time - now).seconds // 60
            training_msg = f"⏳ 已历练({wait_minutes}分后)"
        else:
            training_msg = "❗ 可历练"
    else:
        training_msg = "❗ 可历练"
    
    # 12. 获取幻境寻心状态信息
    illusion_info = IllusionData.get_or_create_user_illusion_info(user_id)
    
    if illusion_info["today_choice"] is not None:
        illusion_msg = "✅ 已参与"
    else:
        # 检查是否需要重置(每天8点)
        if IllusionData._check_reset(illusion_info.get("last_participate")):
            illusion_msg = "❗ 可参与"
        else:
            illusion_msg = "❗ 可参与"
    
    # 13. 获取副本状态信息（新增）
    dungeon_msg = "⬜ 未开始"
    try:
        # 获取玩家副本状态
        player_dungeon_data = dungeon_manager.get_player_status(user_id)
        
        if player_dungeon_data:
            dungeon_status = player_dungeon_data.get("dungeon_status", "not_started")
            current_layer = player_dungeon_data.get("current_layer", 0)
            total_layers = player_dungeon_data.get("total_layers", 0)
            
            if dungeon_status == "completed":
                dungeon_msg = f"✅ 已完成({current_layer}/{total_layers})"
            elif dungeon_status == "exploring":
                dungeon_msg = f"🔄 进行中({current_layer}/{total_layers})"
            else:
                dungeon_msg = "❗ 可挑战"
    except Exception as e:
        # 如果副本功能未启用或出现错误，显示默认状态
        dungeon_msg = "⬜ 未开启"

    msg = f"""
**日常中心**
---
修仙签到
> {sign_msg}
灵田状态
> {lingtian_msg}
秘境状态
> {rift_status}
宗门任务
> {sect_task_msg}
宗门丹药
> {sect_elixir_msg}
悬赏令
> {work_msg}
讨伐次数
> {battle_msg}
双修次数
> {two_exp_msg}
虚神界对决
> {pk_msg}
虚神界探索
> {impart_msg}
历练状态
> {training_msg}
幻境寻心
> {illusion_msg}
副本状态
> {dungeon_msg}
"""
    from ...info.status_card import daily_action_buttons, is_can_do_line, nav_kwargs

    flags = {
        "sign": is_can_do_line(sign_msg),
        "work": is_can_do_line(work_msg),
        "field": is_can_do_line(lingtian_msg),
        "sect_task": is_can_do_line(sect_task_msg),
        "sect_elixir": is_can_do_line(sect_elixir_msg),
        "rift": is_can_do_line(rift_status),
        "training": is_can_do_line(training_msg),
        "dual": is_can_do_line(two_exp_msg),
    }
    btns = daily_action_buttons(flags)
    await handle_send(bot, event, msg, **nav_kwargs(md_type="修仙", buttons=btns))
    await daily_info.finish()


# 获取所有用户的 ID
def get_all_user_ids():
    user_ids = []
    if not PLAYERSDATA.exists():
        return user_ids
    for user_dir in PLAYERSDATA.iterdir():
        if user_dir.is_dir():
            user_id = user_dir.name
            user_ids.append(user_id)
    return user_ids

def load_partner2(user_id):
    """加载用户道侣数据，如果文件不存在或为空，返回默认数据"""
    partner_file = PLAYERSDATA / str(user_id) / "partner.json"
    
    if not partner_file.exists():
        return {'partner_id': None, 'bind_time': None, 'affection': None}
    
    try:
        with open(partner_file, 'r', encoding='utf-8') as f:
            content = f.read().strip()
            if not content:
                return {'partner_id': None, 'bind_time': None, 'affection': None}
            return json.loads(content)
    except (json.JSONDecodeError, UnicodeDecodeError, FileNotFoundError):
        return {'partner_id': None, 'bind_time': None, 'affection': None}

def load_player_user3(user_id, file_name):
    """加载用户数据，如果文件不存在或为空，返回默认数据"""
    user_file = PLAYERSDATA / str(user_id) / f"{file_name}.json"
    
    if not user_file.exists():
        return {}
    
    try:
        with open(user_file, 'r', encoding='utf-8') as f:
            content = f.read().strip()
            if not content:
                return {}
            return json.loads(content)
    except (json.JSONDecodeError, UnicodeDecodeError, FileNotFoundError):
        return {}

migrate_data = on_command("player数据同步", permission=SUPERUSER, priority=25, block=True)
@migrate_data.handle(parameterless=[Cooldown(cd_time=0)])
async def migrate_data_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    user_ids = get_all_user_ids()
    user_num = 0
    for user_id in user_ids:
        user_num += 1
        
        # 加载灵田数据
        mix_elixir_info = load_player_user3(user_id, "mix_elixir_info")
        if mix_elixir_info:
            # 迁移灵田数据到数据库
            player_id_str = str(user_id)
            _player_data_manager().update_or_write_data(player_id_str, "mix_elixir_info", "收取时间", mix_elixir_info.get("收取时间", ""))
            _player_data_manager().update_or_write_data(player_id_str, "mix_elixir_info", "收取等级", mix_elixir_info.get("收取等级", 0))
            _player_data_manager().update_or_write_data(player_id_str, "mix_elixir_info", "灵田数量", mix_elixir_info.get("灵田数量", 1))
            _player_data_manager().update_or_write_data(player_id_str, "mix_elixir_info", "药材速度", mix_elixir_info.get("药材速度", 0))
            _player_data_manager().update_or_write_data(player_id_str, "mix_elixir_info", "灵田傀儡", mix_elixir_info.get("灵田傀儡", 0))
            _player_data_manager().update_or_write_data(player_id_str, "mix_elixir_info", "丹药控火", mix_elixir_info.get("丹药控火", 0))
            _player_data_manager().update_or_write_data(player_id_str, "mix_elixir_info", "丹药耐药性", mix_elixir_info.get("丹药耐药性", 0))
            _player_data_manager().update_or_write_data(player_id_str, "mix_elixir_info", "炼丹记录", json.dumps(mix_elixir_info.get("炼丹记录", {})))
            _player_data_manager().update_or_write_data(player_id_str, "mix_elixir_info", "炼丹经验", mix_elixir_info.get("炼丹经验", 0))
            logger.info(f"更新灵田数据: {user_id}")
        
        partner_data = load_partner2(user_id)
        if partner_data:
            from .partner import save_partner

            logger.info(f"更新道侣: {user_id}")
            save_partner(user_id, partner_data)
        from ...boss.boss_limit import boss_limit
        boss_limit._load_data(user_id)
        boss_integral = load_player_user3(user_id, "boss_fight_info").get("boss_integral", 0)
        _player_data_manager().update_or_write_data(user_id, "boss", "integral", boss_integral)
        logger.info(f"更新BOSS积分: {user_id}")
    await handle_send(bot, event, f"同步完成，共：{user_num}")

migrate_data2 = on_command("player数据同步2", permission=SUPERUSER, priority=25, block=True)
@migrate_data2.handle(parameterless=[Cooldown(cd_time=0)])
async def migrate_data2_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    user_ids = get_all_user_ids()
    user_num = 0
    for user_id in user_ids:
        user_num += 1
        from ...training.training_limit import training_limit
        training_limit.get_user_training_info(user_id)
        progress = load_player_user3(user_id, "training_info").get("progress", 0)
        _player_data_manager().update_or_write_data(user_id, "training", "progress", progress)
        max_progress = load_player_user3(user_id, "training_info").get("max_progress", 0)
        _player_data_manager().update_or_write_data(user_id, "training", "max_progress", max_progress)
        completed = load_player_user3(user_id, "training_info").get("completed", 0)
        _player_data_manager().update_or_write_data(user_id, "training", "completed", completed)
        points = load_player_user3(user_id, "training_info").get("points", 0)
        _player_data_manager().update_or_write_data(user_id, "training", "points", int(points))
        logger.info(f"更新历练: {user_id}")
    await handle_send(bot, event, f"同步完成，共：{user_num}")

migrate_data3 = on_command("player数据同步3", permission=SUPERUSER, priority=25, block=True)
@migrate_data3.handle(parameterless=[Cooldown(cd_time=0)])
async def migrate_data3_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    user_ids = get_all_user_ids()
    user_num = 0
    for user_id in user_ids:
        user_num += 1
        from ...tower.presentation.tower_commands import tower_limit
        tower_limit.get_user_tower_info(user_id)
        current_floor = load_player_user3(user_id, "tower_info").get("current_floor", 0)
        _player_data_manager().update_or_write_data(user_id, "tower", "current_floor", current_floor)
        max_floor = load_player_user3(user_id, "tower_info").get("max_floor", 0)
        _player_data_manager().update_or_write_data(user_id, "tower", "max_floor", max_floor)
        score = load_player_user3(user_id, "tower_info").get("score", 0)
        _player_data_manager().update_or_write_data(user_id, "tower", "score", score)
        logger.info(f"更新通天塔: {user_id}")
    await handle_send(bot, event, f"同步完成，共：{user_num}")

migrate_data4 = on_command("player数据同步4", permission=SUPERUSER, priority=25, block=True)


def _migrate_statistics_data_sync(players_dir):
    user_num = 0
    sync_num = 0
    fail_num = 0

    if not players_dir.exists():
        return user_num, sync_num, fail_num

    for user_dir in players_dir.iterdir():
        if not user_dir.is_dir():
            continue
        user_id = user_dir.name
        user_num += 1
        statistics_file = user_dir / "statistics.json"
        if not statistics_file.exists():
            continue

        try:
            content = statistics_file.read_text(encoding="utf-8").strip()
            if not content:
                continue
            stats_data = json.loads(content)
            if not isinstance(stats_data, dict):
                raise TypeError("统计数据根节点必须是对象")
            for key in sorted(stats_data):
                _player_data_manager().update_or_write_data(
                    user_id, "statistics", key, stats_data[key]
                )
            sync_num += 1
            logger.info(f"更新统计数据: {user_id}")
        except (
            OSError,
            UnicodeError,
            json.JSONDecodeError,
            TypeError,
            sqlite3.DatabaseError,
        ) as exc:
            fail_num += 1
            logger.warning(f"统计数据同步失败 {user_id}: {exc}")

    return user_num, sync_num, fail_num


@migrate_data4.handle(parameterless=[Cooldown(cd_time=0)])
async def migrate_data4_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    players_dir = get_paths().players
    if not players_dir.exists():
        await handle_send(bot, event, "未找到 players 数据目录，无需同步。")
        return

    user_num, sync_num, fail_num = await asyncio.to_thread(
        _migrate_statistics_data_sync, players_dir
    )
    await handle_send(
        bot,
        event,
        f"统计数据同步完成！扫描用户:{user_num}，成功:{sync_num}，失败:{fail_num}",
    )

migrate_bank_data = on_command("同步灵庄", permission=SUPERUSER, priority=25, block=True)


def _migrate_bank_data_sync(players_dir, game_database=None):
    user_num = 0
    sync_num = 0
    fail_num = 0

    if not players_dir.exists():
        return user_num, sync_num, fail_num

    from ...bank.account_import_application import BankAccountImportApplication

    importer = BankAccountImportApplication(game_database or get_paths().game_db)

    for user_dir in players_dir.iterdir():
        if not user_dir.is_dir():
            continue
        user_id = user_dir.name
        user_num += 1

        bank_file = user_dir / "bankinfo.json"
        if not bank_file.exists():
            continue

        try:
            content = bank_file.read_text(encoding="utf-8").strip()
            if not content:
                continue
            data = json.loads(content)
            if not isinstance(data, dict):
                raise ValueError("bankinfo must be a JSON object")
            savestone = int(data.get("savestone", 0))
            savetime = str(data.get("savetime", runtime_clock.now().strftime('%Y-%m-%d %H:%M:%S')))
            banklevel = str(data.get("banklevel", "1"))
            status = importer.import_if_missing(
                user_id=user_id,
                saved_stone=savestone,
                updated_at=savetime,
                bank_level=banklevel,
            )
            if status == "user_missing":
                fail_num += 1
                logger.warning(f"灵庄同步跳过不存在的修仙账户: {user_id}")
                continue
            sync_num += 1
            logger.info(f"灵庄同步完成 {user_id}: {status}")
        except (OSError, json.JSONDecodeError, TypeError, ValueError, RuntimeError, sqlite3.DatabaseError) as exc:
            fail_num += 1
            logger.error(f"灵庄同步失败 {user_id}: {exc}")

    return user_num, sync_num, fail_num


@migrate_bank_data.handle(parameterless=[Cooldown(cd_time=0)])
async def migrate_bank_data_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, send_group_id = await assign_bot(bot=bot, event=event)

    players_dir = get_paths().players
    if not players_dir.exists():
        await handle_send(bot, event, "未找到 players 数据目录，无需同步。")
        return

    user_num, sync_num, fail_num = await asyncio.to_thread(
        _migrate_bank_data_sync, players_dir, get_paths().game_db
    )

    await handle_send(bot, event, f"灵庄同步完成！扫描用户:{user_num}，成功:{sync_num}，失败:{fail_num}")
