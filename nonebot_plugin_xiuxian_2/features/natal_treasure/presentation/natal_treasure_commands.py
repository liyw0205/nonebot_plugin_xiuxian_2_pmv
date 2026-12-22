import random
from types import SimpleNamespace
import asyncio
from datetime import datetime
from pathlib import Path
from ....adapters.nonebot.matchers import on_command
from ....adapters.nonebot.command_guard import guard_command, result_failure
from ....adapters.nonebot.event_bridge import (
    Bot,
    GROUP,
    Message,
    GroupMessageEvent,
    PrivateMessageEvent,
    MessageSegment
)
from ....compatibility.framework import CommandArg
from ....compatibility.framework import logger
from ....compatibility.framework import T_State  # 保留导入，不影响其他代码

from ....infrastructure.database.game_storage import XiuxianDateManage
from ....adapters.nonebot.player_checks import check_user
from ....adapters.nonebot.message_helpers import handle_send
from ....core.number_format import number_to
from ....adapters.nonebot.message_helpers import send_help_message
from ....adapters.nonebot.cooldown import Cooldown
from ....infrastructure.config.main import XiuConfig
from ....infrastructure.config.item_catalog import Items
from ....paths import get_paths
from ....infrastructure.ids import UUIDGenerator
from ..application import NatalTreasureApplication

from ..natal_data import *
from ..natal_config import (
    INVINCIBLE_GROWTH_PER_LEVEL_NATAL_TREASURE,
    IMMORTAL_REVIVE_CHANCE,
    MYSTERIOUS_SCRIPTURE_COST_ENGRAVE,
    MYSTERIOUS_SCRIPTURE_COST_FORGET,
    MAX_EFFECT_SLOTS,
    EFFECT_NAME_TO_TYPE,
    EFFECT_NAME_MAP
)
from ..transaction_service import NatalTrainingService
from ..transaction_service import EffectUpgradeService
from ..transaction_service import EngravingService
from ..transaction_service import ForgetEffectService
from ..transaction_service import ReawakenService
from ..transaction_service import AwakenService

items = Items()
_sql_message_instance = None
_natal_training_service_instance = None
_natal_effect_upgrade_service_instance = None
_natal_engraving_service_instance = None
_natal_forget_service_instance = None
_natal_reawaken_service_instance = None
_natal_awaken_service_instance = None
runtime_ids = UUIDGenerator()
natal_treasure_application = NatalTreasureApplication(
    get_paths().player_db,
    get_paths().game_db,
)


def _sql_message():
    global _sql_message_instance
    if _sql_message_instance is None:
        _sql_message_instance = XiuxianDateManage()
    return _sql_message_instance


def _natal_training_service():
    global _natal_training_service_instance
    if _natal_training_service_instance is None:
        _natal_training_service_instance = NatalTrainingService(
            get_paths().game_db, get_paths().player_db
        )
    return _natal_training_service_instance


def _natal_effect_upgrade_service():
    global _natal_effect_upgrade_service_instance
    if _natal_effect_upgrade_service_instance is None:
        _natal_effect_upgrade_service_instance = EffectUpgradeService(
            get_paths().game_db, get_paths().player_db
        )
    return _natal_effect_upgrade_service_instance


def _natal_engraving_service():
    global _natal_engraving_service_instance
    if _natal_engraving_service_instance is None:
        _natal_engraving_service_instance = EngravingService(
            get_paths().game_db, get_paths().player_db
        )
    return _natal_engraving_service_instance


def _natal_awaken_service():
    global _natal_awaken_service_instance
    if _natal_awaken_service_instance is None:
        _natal_awaken_service_instance = AwakenService(get_paths().player_db)
    return _natal_awaken_service_instance


def _natal_reawaken_service():
    global _natal_reawaken_service_instance
    if _natal_reawaken_service_instance is None:
        _natal_reawaken_service_instance = ReawakenService(
            get_paths().game_db, get_paths().player_db
        )
    return _natal_reawaken_service_instance


def _natal_forget_service():
    global _natal_forget_service_instance
    if _natal_forget_service_instance is None:
        _natal_forget_service_instance = ForgetEffectService(
            get_paths().game_db, get_paths().player_db
        )
    return _natal_forget_service_instance


def _natal_choice_seed(operation_id: str) -> int:
    # Stable per event/op so same-event replay reuses first roll.
    return int.from_bytes(str(operation_id).encode("utf-8"), "little") % (2**63)


# 定义觉醒本命法宝命令
natal_awaken = on_command(
    "觉醒本命法宝",
    aliases={"本命觉醒", "觉醒法宝", "本命法宝觉醒"},
    priority=25,
    block=True
)


@natal_awaken.handle(parameterless=[Cooldown(cd_time=5)])
@guard_command("觉醒本命法宝")
async def natal_awaken_handler(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, state: T_State):
    """
    处理觉醒本命法宝命令。
    首次觉醒免费；若已觉醒则提示使用独立命令【重塑本命法宝】。
    """
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await natal_awaken.finish()

    user_id = user_info['user_id']
    nt = NatalTreasure(user_id)

    if not nt.exists():
        fixed_base_effects = {
            NatalEffectType.INVINCIBLE, NatalEffectType.TWIN_STRIKE,
            NatalEffectType.SLEEP, NatalEffectType.PETRIFY, NatalEffectType.STUN,
            NatalEffectType.FATIGUE, NatalEffectType.SILENCE,
            NatalEffectType.NIRVANA, NatalEffectType.SOUL_RETURN,
            NatalEffectType.SOUL_SUMMON, NatalEffectType.ENLIGHTENMENT,
            NatalEffectType.SPEED,
        }
        event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
        operation_id = f"natal-awaken:{event_id}:{user_id}" if event_id else f"natal-awaken:{user_id}:{runtime_ids.new_id()}"
        awakened = natal_treasure_application.awaken(
            operation_id=operation_id,
            user_id=user_id,
            max_slots=MAX_EFFECT_SLOTS,
            effect_configs={
                effect_type.value: (config["min_value"], config["max_value"])
                for effect_type, config in EFFECT_BASE_AND_GROWTH.items()
            },
            effect_names={
                effect_type.value: names
                for effect_type, names in NATAL_TREASURE_NAMES.items()
            },
            fixed_base_effects={effect_type.value for effect_type in fixed_base_effects},
            choice_seed=_natal_choice_seed(operation_id),
        )
        awakened_data = awakened.data or {}
        awakened_status = str(awakened_data.get("status", awakened.code))
        if awakened.ok and (awakened.replayed or awakened_status == "duplicate"):
            await handle_send(
                bot, event,
                f"恭喜！本命法宝觉醒成功！\n形态已固化，效果类型：{awakened_data.get('effect_type', 0)}\n该觉醒请求已经处理，无需重复提交。",
                md_type="法宝", k1="法宝", v1="我的本命法宝", k2="铭刻", v2="铭刻道纹", k3="养成", v3="养成本命法宝"
            )
            await natal_awaken.finish()
        if awakened_status not in {"awakened", "applied"}:
            failure_reasons = {
                "treasure_missing": "法宝数据结构尚未准备完成",
                "schema_missing": "本命法宝数据尚未就绪，请稍后重试",
                "already_awakened": "本命法宝已经觉醒",
            }
            reason = result_failure("觉醒", {**awakened_data, "status":awakened_status}, messages=failure_reasons)
            await handle_send(
                bot, event, reason,
                md_type="法宝", k1="法宝", v1="我的本命法宝", k2="帮助", v2="本命法宝帮助", k3="觉醒", v3="觉醒本命法宝"
            )
            await natal_awaken.finish()
        nt._natal_data_cache = None
        desc = nt.get_effect_desc()
        await handle_send(
            bot, event,
            f"恭喜！本命法宝觉醒成功！\n{desc}\n首次觉醒默认获得一个道纹，你可以通过铭刻道纹来增加效果槽位。",
            md_type="法宝", k1="法宝", v1="我的本命法宝", k2="铭刻", v2="铭刻道纹", k3="养成", v3="养成本命法宝"
        )
        await natal_awaken.finish()

    current_desc = nt.get_effect_desc()
    await handle_send(
        bot, event,
        f"你已拥有本命法宝：\n\n{current_desc}\n\n"
        f"如需重新随机重塑，请发送【重塑本命法宝】。\n"
        f"注意：重塑会重置法宝等级、所有道纹等级和所有复活/无敌次数统计。",
        md_type="法宝", k1="重塑", v1="重塑本命法宝", k2="法宝", v2="我的本命法宝", k3="帮助", v3="本命法宝操作帮助"
    )
    await natal_awaken.finish()


# 新增：独立重塑命令（不再使用“确定/取消”会话）
natal_reawaken = on_command(
    "重塑本命法宝",
    aliases={"本命法宝重塑", "重塑法宝"},
    priority=25,
    block=True
)


@natal_reawaken.handle(parameterless=[Cooldown(cd_time=5)])
@guard_command("重塑本命法宝")
async def natal_reawaken_handler(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """
    处理重塑本命法宝命令。
    基础消耗1个神秘经书；根据旧法宝道纹升阶返还经书，最终按净变化扣/返。
    """
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    user_id = user_info["user_id"]
    nt = NatalTreasure(user_id)

    if not nt.exists():
        await handle_send(
            bot, event, "你尚未觉醒本命法宝，请先发送【觉醒本命法宝】。",
            md_type="法宝", k1="觉醒", v1="觉醒本命法宝", k2="法宝", v2="我的本命法宝", k3="帮助", v3="本命法宝帮助"
        )
        return

    scripture_cost_for_reawaken = 1
    mysterious_scripture_info = items.get_data_by_item_id(MYSTERIOUS_SCRIPTURE_ID)

    fixed_base_effects = {
        NatalEffectType.INVINCIBLE, NatalEffectType.TWIN_STRIKE,
        NatalEffectType.SLEEP, NatalEffectType.PETRIFY, NatalEffectType.STUN,
        NatalEffectType.FATIGUE, NatalEffectType.SILENCE,
        NatalEffectType.NIRVANA, NatalEffectType.SOUL_RETURN,
        NatalEffectType.SOUL_SUMMON, NatalEffectType.ENLIGHTENMENT,
        NatalEffectType.SPEED,
    }
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"natal-reawaken:{event_id}:{user_id}" if event_id else f"natal-reawaken:{user_id}:{runtime_ids.new_id()}"
    reawakened = natal_treasure_application.reawaken(
        operation_id=operation_id,
        user_id=user_id,
        scripture_id=MYSTERIOUS_SCRIPTURE_ID,
        scripture_name=mysterious_scripture_info["name"],
        scripture_type=mysterious_scripture_info["type"],
        scripture_cost=scripture_cost_for_reawaken,
        max_slots=MAX_EFFECT_SLOTS,
        max_goods_num=XiuConfig().max_goods_num,
        effect_configs={effect_type.value: (config["min_value"], config["max_value"]) for effect_type, config in EFFECT_BASE_AND_GROWTH.items()},
        effect_names={effect_type.value: names for effect_type, names in NATAL_TREASURE_NAMES.items()},
        fixed_base_effects={effect_type.value for effect_type in fixed_base_effects},
        choice_seed=_natal_choice_seed(operation_id),
    )
    if not reawakened.succeeded:
        failure_reasons = {
            "treasure_missing": "尚未觉醒本命法宝或法宝数据不完整",
            "item_insufficient": "神秘经书数量不足",
            "inventory_full": "神秘经书已达到背包上限",
            "schema_missing": "本命法宝数据尚未就绪，请稍后重试",
        }
        reason = result_failure("重塑", reawakened, messages=failure_reasons)
        await handle_send(
            bot, event, reason,
            md_type="法宝", k1="法宝", v1="我的本命法宝", k2="升阶", v2="本命法宝升阶", k3="铭刻", v3="铭刻道纹"
        )
        return

    nt._natal_data_cache = None
    desc = nt.get_effect_desc()

    result_msg = f"本命法宝已重塑！\n{desc}\n"
    if reawakened.scripture_change > 0:
        result_msg += f"返还了{reawakened.scripture_change}个【{mysterious_scripture_info['name']}】。"
    elif reawakened.scripture_change < 0:
        result_msg += f"消耗了{abs(reawakened.scripture_change)}个【{mysterious_scripture_info['name']}】。"
    else:
        result_msg += f"本次重塑无需额外消耗【{mysterious_scripture_info['name']}】。"

    await handle_send(
        bot, event, result_msg,
        md_type="法宝", k1="法宝", v1="我的本命法宝", k2="铭刻", v2="铭刻道纹", k3="养成", v3="养成本命法宝"
    )


# 定义查看本命法宝信息命令
natal_info = on_command(
    "我的本命法宝",
    aliases={"本命法宝", "法宝信息"},
    priority=25,
    block=True
)


@natal_info.handle(parameterless=[Cooldown(cd_time=3)])
async def natal_info_handler(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    user_id = user_info['user_id']
    nt = NatalTreasure(user_id)
    msg = nt.get_effect_desc()

    await handle_send(bot, event, msg,
                      md_type="法宝", k1="觉醒", v1="觉醒本命法宝", k2="铭刻", v2="铭刻道纹", k3="养成", v3="养成本命法宝")


# 定义养成本命法宝命令
natal_upgrade = on_command(
    "养成本命法宝",
    aliases={"法宝养成", "提升本命法宝"},
    priority=25,
    block=True
)


@natal_upgrade.handle(parameterless=[Cooldown(cd_time=5)])
@guard_command("养成本命法宝")
async def natal_upgrade_handler(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    user_id = user_info['user_id']
    exp_amount_str = args.extract_plain_text().strip()
    try:
        exp_to_add = int(exp_amount_str) if exp_amount_str else 1
        if exp_to_add <= 0:
            await handle_send(bot, event, "养成的经验数量必须是正整数！",
                              md_type="法宝", k1="养成", v1="养成本命法宝", k2="升阶", v2="本命法宝升阶", k3="法宝", v3="我的本命法宝")
            return
    except ValueError:
        await handle_send(bot, event, "养成的经验数量必须是整数！",
                          md_type="法宝", k1="养成", v1="养成本命法宝", k2="升阶", v2="本命法宝升阶", k3="法宝", v3="我的本命法宝")
        return
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"natal-train:{event_id}:{user_id}" if event_id else f"natal-train:{user_id}:{runtime_ids.new_id()}"

    nt = NatalTreasure(user_id)

    if not nt.exists():
        msg = "你尚未觉醒本命法宝，无法养成！"
        await handle_send(bot, event, msg,
                          md_type="法宝", k1="觉醒", v1="觉醒本命法宝", k2="法宝", v2="我的本命法宝", k3="帮助", v3="本命法宝帮助")
        return

    nt_data = nt.get_data()
    current_level = nt_data.get("level", 0)

    if current_level >= nt.max_treasure_level:
        msg = f"你的本命法宝已达最高等级 {nt.max_treasure_level}，无法继续养成。"
        await handle_send(bot, event, msg,
                          md_type="法宝", k1="法宝", v1="我的本命法宝", k2="升阶", v2="本命法宝升阶", k3="帮助", v3="本命法宝帮助")
        return

    exp_amount_str = args.extract_plain_text().strip()
    try:
        exp_to_add = int(exp_amount_str) if exp_amount_str else 1
        if exp_to_add <= 0:
            await handle_send(bot, event, "养成的经验数量必须是正整数！",
                              md_type="法宝", k1="养成", v1="养成本命法宝", k2="升阶", v2="本命法宝升阶", k3="法宝", v3="我的本命法宝")
            return
    except ValueError:
        await handle_send(bot, event, "养成的经验数量必须是整数！",
                          md_type="法宝", k1="养成", v1="养成本命法宝", k2="升阶", v2="本命法宝升阶", k3="法宝", v3="我的本命法宝")
        return

    max_exp_for_current_level_up = int(MAX_EXP_BASE + current_level * MAX_EXP_GROWTH_PER_LEVEL)
    current_exp_gained = nt_data.get("exp", 0)
    remaining_exp_needed = max_exp_for_current_level_up - current_exp_gained

    if remaining_exp_needed <= 0:
        await handle_send(bot, event, "你的本命法宝当前等级经验已满，请等待自动升级或继续养成以触发升级。",
                          md_type="法宝", k1="法宝", v1="我的本命法宝", k2="升阶", v2="本命法宝升阶", k3="养成", v3="养成本命法宝")
        return

    if exp_to_add > remaining_exp_needed:
        exp_to_add = remaining_exp_needed
        await handle_send(bot, event, f"你本次最多只能再增加{remaining_exp_needed}点经验达到当前等级上限，已为你调整为{exp_to_add}点。",
                          md_type="法宝", k1="养成", v1="养成本命法宝", k2="升阶", v2="本命法宝升阶", k3="法宝", v3="我的本命法宝")

    training_outcome = natal_treasure_application.train(
        operation_id=operation_id, user_id=user_id, requested_exp=exp_to_add,
        base_cost=1_000_000, growth_rate=0.5,
        max_level=nt.max_treasure_level,
        max_exp_base=MAX_EXP_BASE,
        max_exp_growth=MAX_EXP_GROWTH_PER_LEVEL,
    )
    training_data = training_outcome.data or {}
    training = SimpleNamespace(**{**training_data, "status":training_data.get("status", training_outcome.code or training_outcome.status), "succeeded":training_outcome.ok})
    if training.status == "stone_insufficient":
        msg = f"本次养成{training.exp_added}点经验需要{number_to(training.stone_cost)}灵石，你灵石不足！"
        await handle_send(bot, event, msg,
                          md_type="法宝", k1="养成", v1="养成本命法宝", k2="法宝", v2="我的本命法宝", k3="灵石", v3="灵石")
        return
    if training.status == "duplicate":
        final_msg = f"**本命法宝养成**\n---\n消耗灵石\n> {number_to(training.stone_cost)}\n法宝经验\n> +{training.exp_added}（当前 {training.exp}/{training.max_exp}）\n该养成请求已经处理，无需重复提交。"
        await handle_send(bot, event, final_msg,
                          md_type="法宝", k1="法宝", v1="我的本命法宝", k2="铭刻", v2="铭刻道纹", k3="升阶", v3="本命法宝升阶")
        return
    if not training.succeeded:
        await handle_send(bot, event, result_failure("法宝养成", training, messages={"treasure_missing":"尚未觉醒法宝，请先觉醒。","exp_full":"法宝经验已满，请先升阶。","max_level":"法宝已到等级上限。"}))
        return
    nt._natal_data_cache = None
    if training.level > current_level:
        upgrade_msg = f"本命法宝等级提升至 {training.level}！"
    else:
        upgrade_msg = f"法宝经验 +{training.exp_added}，当前经验 {training.exp}/{training.max_exp}。"
    final_msg = f"**本命法宝养成**\n---\n消耗灵石\n> {number_to(training.stone_cost)}\n{upgrade_msg}"
    await handle_send(bot, event, final_msg,
                      md_type="法宝", k1="法宝", v1="我的本命法宝", k2="铭刻", v2="铭刻道纹", k3="升阶", v3="本命法宝升阶")


# 定义本命法宝效果升阶命令
natal_effect_upgrade = on_command(
    "本命法宝升阶",
    aliases={"法宝升阶", "升阶本命法宝", "本命效果升阶"},
    priority=25,
    block=True
)


@natal_effect_upgrade.handle(parameterless=[Cooldown(cd_time=5)])
@guard_command("本命法宝升阶")
async def natal_effect_upgrade_handler(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    user_id = user_info['user_id']
    nt = NatalTreasure(user_id)

    if not nt.exists():
        msg = "你尚未觉醒本命法宝，无法进行效果升阶！"
        await handle_send(bot, event, msg,
                          md_type="法宝", k1="觉醒", v1="觉醒本命法宝", k2="法宝", v2="我的本命法宝", k3="帮助", v3="本命法宝帮助")
        return

    scripture_cost = 1
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"natal-effect-upgrade:{event_id}:{user_id}" if event_id else f"natal-effect-upgrade:{user_id}:{runtime_ids.new_id()}"

    scripture_num = _sql_message().goods_num(user_id, MYSTERIOUS_SCRIPTURE_ID)
    if scripture_num < scripture_cost:
        mysterious_scripture_info = items.get_data_by_item_id(MYSTERIOUS_SCRIPTURE_ID)
        await handle_send(bot, event, f"效果升阶需要消耗{scripture_cost}个【{mysterious_scripture_info['name']}】，你目前只有{scripture_num}个！",
                          md_type="法宝", k1="升阶", v1="本命法宝升阶", k2="法宝", v2="我的本命法宝", k3="觉醒", v3="觉醒本命法宝")
        return

    upgrade_outcome = natal_treasure_application.upgrade(
        operation_id=operation_id, user_id=str(user_id), item_id=MYSTERIOUS_SCRIPTURE_ID,
        scripture_cost=scripture_cost, max_effect_slots=MAX_EFFECT_SLOTS,
        max_effect_level=nt.max_effect_level_all_effects,
        choice_seed=_natal_choice_seed(operation_id),
    )
    upgrade_data = upgrade_outcome.data or {}
    upgrade = SimpleNamespace(**{**upgrade_data, "status":upgrade_data.get("status", upgrade_outcome.code or upgrade_outcome.status), "succeeded":upgrade_outcome.ok})
    if upgrade.status == "duplicate" or upgrade.succeeded:
        nt._natal_data_cache = None
        effect_name = EFFECT_NAME_MAP.get(NatalEffectType(upgrade.effect_type), "未知效果")
        upgrade_result_msg = f"效果【{effect_name}】等级提升至 {upgrade.level}。"
        msg = f"效果升阶成功！消耗{scripture_cost}个【神秘经书】。\n{upgrade_result_msg}"
        if upgrade.status == "duplicate":
            msg += "\n该升阶请求已经处理，无需重复提交。"
        await handle_send(bot, event, msg,
                          md_type="法宝", k1="法宝", v1="我的本命法宝", k2="铭刻", v2="铭刻道纹", k3="升阶", v3="本命法宝升阶")
    else:
        reason = result_failure("法宝升阶", upgrade, messages={"treasure_missing":"尚未觉醒法宝，请先觉醒。","max_level":"全部道纹已到等级上限。","all_maxed":"全部道纹已到等级上限。","item_insufficient":"神秘经书数量不足，请补足后再升阶。"})
        await handle_send(bot, event, reason,
                          md_type="法宝", k1="升阶", v1="本命法宝升阶", k2="法宝", v2="我的本命法宝", k3="帮助", v3="本命法宝帮助")


# 定义铭刻道纹命令
natal_engrave = on_command(
    "铭刻道纹",
    aliases={"铭刻", "法宝铭刻"},
    priority=25,
    block=True
)


@natal_engrave.handle(parameterless=[Cooldown(cd_time=5)])
@guard_command("铭刻道纹")
async def natal_engrave_handler(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    user_id = user_info['user_id']
    scripture_cost = MYSTERIOUS_SCRIPTURE_COST_ENGRAVE
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"natal-engrave:{event_id}:{user_id}" if event_id else f"natal-engrave:{user_id}:{runtime_ids.new_id()}"

    nt = NatalTreasure(user_id)

    if not nt.exists():
        msg = "你尚未觉醒本命法宝，无法铭刻道纹！"
        await handle_send(bot, event, msg,
                          md_type="法宝", k1="觉醒", v1="觉醒本命法宝", k2="法宝", v2="我的本命法宝", k3="帮助", v3="本命法宝帮助")
        return

    nt_data = nt.get_data()
    current_effect_count = sum(1 for i in range(1, MAX_EFFECT_SLOTS + 1) if int(nt_data.get(f"effect{i}_type", 0) or 0) > 0)

    if current_effect_count >= MAX_EFFECT_SLOTS:
        await handle_send(bot, event, f"你的本命法宝效果槽位已满 ({MAX_EFFECT_SLOTS}个)，无法继续铭刻新的道纹。",
                          md_type="法宝", k1="法宝", v1="我的本命法宝", k2="升阶", v2="本命法宝升阶", k3="帮助", v3="本命法宝帮助")
        await natal_engrave.finish()

    scripture_num = _sql_message().goods_num(user_id, MYSTERIOUS_SCRIPTURE_ID)
    mysterious_scripture_info = items.get_data_by_item_id(MYSTERIOUS_SCRIPTURE_ID)

    if scripture_num < scripture_cost:
        await handle_send(bot, event, f"铭刻道纹需要消耗{scripture_cost}个【{mysterious_scripture_info['name']}】，你目前只有{scripture_num}个！",
                          md_type="法宝", k1="铭刻", v1="铭刻道纹", k2="法宝", v2="我的本命法宝", k3="觉醒", v3="觉醒本命法宝")
        await natal_engrave.finish()

    fixed_base_effects = {
        NatalEffectType.INVINCIBLE, NatalEffectType.TWIN_STRIKE,
        NatalEffectType.SLEEP, NatalEffectType.PETRIFY, NatalEffectType.STUN,
        NatalEffectType.FATIGUE, NatalEffectType.SILENCE,
        NatalEffectType.NIRVANA, NatalEffectType.SOUL_RETURN,
        NatalEffectType.SOUL_SUMMON, NatalEffectType.ENLIGHTENMENT,
        NatalEffectType.SPEED,
    }
    effect_configs = {
        effect_type.value: (config["min_value"], config["max_value"])
        for effect_type, config in EFFECT_BASE_AND_GROWTH.items()
    }
    engraving_outcome = natal_treasure_application.engrave(
        operation_id=operation_id, user_id=user_id, scripture_id=MYSTERIOUS_SCRIPTURE_ID,
        scripture_cost=scripture_cost, max_slots=MAX_EFFECT_SLOTS,
        effect_configs=effect_configs,
        fixed_base_effects={effect_type.value for effect_type in fixed_base_effects},
        choice_seed=_natal_choice_seed(operation_id),
    )
    engraving_data = engraving_outcome.data or {}
    engraving = SimpleNamespace(**engraving_data, status=engraving_outcome.status, succeeded=engraving_outcome.ok)
    if engraving.status == "duplicate" or engraving.succeeded:
        nt._natal_data_cache = None
        effect_name = EFFECT_NAME_MAP.get(NatalEffectType(engraving.effect_type), "未知效果")
        result_msg = f"成功铭刻道纹：【{effect_name}】，等级1。"
        msg = f"铭刻道纹成功！消耗{scripture_cost}个【神秘经书】。\n{result_msg}"
        if engraving.status == "duplicate":
            msg += "\n该铭刻请求已经处理，无需重复提交。"
        await handle_send(bot, event, msg,
                          md_type="法宝", k1="法宝", v1="我的本命法宝", k2="养成", v2="养成本命法宝", k3="升阶", v3="本命法宝升阶")
    else:
        failure_reasons = {
            "treasure_missing": "尚未觉醒本命法宝或法宝数据不完整",
            "slots_full": "效果槽位已满",
            "effect_exhausted": "没有可供铭刻的新道纹",
            "item_insufficient": "神秘经书数量不足",
            "schema_missing": "本命法宝数据尚未就绪，请稍后重试",
        }
        reason = result_failure("铭刻", engraving, messages=failure_reasons)
        await handle_send(bot, event, reason,
                          md_type="法宝", k1="铭刻", v1="铭刻道纹", k2="法宝", v2="我的本命法宝", k3="帮助", v3="本命法宝帮助")
    await natal_engrave.finish()


# 定义遗忘道纹命令
natal_forget = on_command(
    "遗忘道纹",
    aliases={"遗忘", "法宝遗忘"},
    priority=25,
    block=True
)


@natal_forget.handle(parameterless=[Cooldown(cd_time=5)])
@guard_command("遗忘道纹")
async def natal_forget_handler(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    user_id = user_info['user_id']
    nt = NatalTreasure(user_id)

    if not nt.exists():
        msg = "你尚未觉醒本命法宝，无法遗忘道纹！"
        await handle_send(bot, event, msg,
                          md_type="法宝", k1="觉醒", v1="觉醒本命法宝", k2="法宝", v2="我的本命法宝", k3="帮助", v3="本命法宝帮助")
        return

    effect_name_to_forget = args.extract_plain_text().strip()
    if not effect_name_to_forget:
        await handle_send(bot, event, "请指定要遗忘的道纹名称，例如：遗忘道纹 流血",
                          md_type="法宝", k1="遗忘", v1="遗忘道纹 流血", k2="法宝", v2="我的本命法宝", k3="帮助", v3="本命法宝帮助")
        await natal_forget.finish()

    effect_type_to_forget = EFFECT_NAME_TO_TYPE.get(effect_name_to_forget)
    if not effect_type_to_forget:
        await handle_send(bot, event, f"未识别的道纹名称【{effect_name_to_forget}】，道纹列表：本命法宝道纹帮助。",
                          md_type="法宝", k1="遗忘", v1="遗忘道纹", k2="帮助", v2="本命法宝帮助", k3="法宝", v3="我的本命法宝")
        await natal_forget.finish()

    scripture_cost = MYSTERIOUS_SCRIPTURE_COST_FORGET
    mysterious_scripture_info = items.get_data_by_item_id(MYSTERIOUS_SCRIPTURE_ID)
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"natal-forget:{event_id}:{user_id}" if event_id else f"natal-forget:{user_id}:{runtime_ids.new_id()}"
    forgotten_outcome = natal_treasure_application.forget(
        operation_id=operation_id, user_id=user_id, effect_type=effect_type_to_forget.value,
        scripture_id=MYSTERIOUS_SCRIPTURE_ID, scripture_name=mysterious_scripture_info["name"],
        scripture_type=mysterious_scripture_info["type"], scripture_cost=scripture_cost,
        max_slots=MAX_EFFECT_SLOTS, max_goods_num=XiuConfig().max_goods_num,
    )
    forgotten_data = forgotten_outcome.data or {}
    forgotten = SimpleNamespace(**forgotten_data, status=forgotten_outcome.status, succeeded=forgotten_outcome.ok)

    if forgotten.succeeded:
        nt._natal_data_cache = None
        refund_scripture = max(0, forgotten.effect_level - 1)
        if forgotten.scripture_change < 0:
            extra = f"净消耗{abs(forgotten.scripture_change)}个【神秘经书】（遗忘消耗{scripture_cost}，返还{refund_scripture}）。"
        elif forgotten.scripture_change > 0:
            extra = f"净返还{forgotten.scripture_change}个【神秘经书】（遗忘消耗{scripture_cost}，返还{refund_scripture}）。"
        else:
            extra = f"本次刚好抵消（遗忘消耗{scripture_cost}，返还{refund_scripture}）。"
        effect_name_cn = EFFECT_NAME_MAP.get(effect_type_to_forget, "未知效果")
        await handle_send(bot, event, f"遗忘道纹成功！\n成功遗忘道纹：【{effect_name_cn}】。\n{extra}",
                          md_type="法宝", k1="法宝", v1="我的本命法宝", k2="铭刻", v2="铭刻道纹", k3="遗忘", v3="遗忘道纹")
    else:
        failure_reasons = {
            "treasure_missing": "尚未觉醒本命法宝或法宝数据不完整",
            "effect_missing": "法宝上没有该道纹",
            "last_effect": "本命法宝至少需要保留一个道纹",
            "item_insufficient": "神秘经书数量不足",
            "inventory_full": "神秘经书已达到背包上限",
            "schema_missing": "本命法宝数据尚未就绪，请稍后重试",
        }
        reason = result_failure("遗忘", forgotten, messages=failure_reasons)
        await handle_send(bot, event, reason,
                          md_type="法宝", k1="遗忘", v1="遗忘道纹", k2="法宝", v2="我的本命法宝", k3="帮助", v3="本命法宝帮助")
    await natal_forget.finish()


natal_help = on_command("本命法宝帮助", aliases={"法宝帮助"}, priority=25, block=True)


@natal_help.handle(parameterless=[Cooldown(cd_time=3)])
async def natal_help_handler(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    msg = """
**本命法宝帮助**

---

**管理操作**
> 本命法宝操作帮助
    > 觉醒、重塑、铭刻、遗忘道纹、养成、升阶

**道纹详情**
> 本命法宝道纹帮助
    > 查看所有道纹的具体效果说明

**战斗机制**
> 本命法宝战斗帮助
    > 了解法宝效果在战斗中如何触发和作用

**查看信息**
> 我的本命法宝
    > 查看你的法宝当前状态

"""
    await send_help_message(
        bot, event, msg,
        k1="操作帮助", v1="本命法宝操作帮助",
        k2="道纹帮助", v2="本命法宝道纹帮助",
        k3="战斗帮助", v3="本命法宝战斗帮助"
    )


natal_operation_help = on_command("本命法宝操作帮助", aliases={"法宝操作帮助"}, priority=25, block=True)


@natal_operation_help.handle(parameterless=[Cooldown(cd_time=3)])
async def natal_operation_help_handler(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    msg = f"""
**本命法宝操作帮助**

---

1.  **觉醒 / 重塑**
    >   发送：【觉醒本命法宝】
    >   首次觉醒免费，随机获得形态和初始一个道纹。
    >   已有法宝后可发送【重塑本命法宝】进行重塑（名称、形态与所有道纹全部随机），基础消耗1个【神秘经书】。
    >   重塑时会根据旧法宝的道纹升阶情况，返还相应的【神秘经书】。
    >   **注意：重塑会重置法宝等级、所有道纹等级和所有复活/无敌次数统计。**

2.  **铭刻道纹**
    >   发送：【铭刻道纹】
    >   消耗{MYSTERIOUS_SCRIPTURE_COST_ENGRAVE}个【神秘经书】，为本命法宝增加一个随机新道纹。
    >   法宝最多可拥有{MAX_EFFECT_SLOTS}个道纹。

3.  **遗忘道纹**
    >   发送：【遗忘道纹 <道纹名称>】
    >   例如：【遗忘道纹 流血】
    >   消耗{MYSTERIOUS_SCRIPTURE_COST_FORGET}个【神秘经书】，去除法宝指定的某个道纹。
    >   若该道纹有升阶，返还对应升阶消耗（等级-1）。
    >   法宝至少需要保留一个道纹。

4.  **养成法宝**
    >   发送：【养成本命法宝 (数量)】
    >   例如：【养成本命法宝 50】，默认【养成本命法宝 1】
    >   每次养成消耗灵石（消耗随法宝总等级递增），增加指定数量的法宝经验。
    >   经验满后法宝总等级提升1级，每级所需经验递增。
    >   法宝总等级上限{MAX_TREASURE_LEVEL}级。

5.  **道纹升阶**
    >   发送：【本命法宝升阶】
    >   每次升阶消耗1个【神秘经书】，提升一个法宝道纹的等级。
    >   法宝有多个道纹时，优先等级较低的道纹升阶；如果等级相同，则随机选择一个。
    >   所有道纹等级上限统一为{MAX_EFFECT_LEVEL_ALL_EFFECTS}级。

"""
    await send_help_message(
        bot, event, msg,
        k1="觉醒", v1="觉醒本命法宝",
        k2="重塑", v2="重塑本命法宝",
        k3="养成", v3="养成本命法宝"
    )


# ==== 本命法宝道纹帮助命令 ====
natal_effects_help = on_command("本命法宝道纹帮助", aliases={"法宝道纹帮助", "道纹帮助"}, priority=25, block=True)


@natal_effects_help.handle(parameterless=[Cooldown(cd_time=3)])
async def natal_effects_help_handler(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    death_strike_base_value = EFFECT_BASE_AND_GROWTH[NatalEffectType.DEATH_STRIKE]["min_value"] * 100
    shield_break_base_value = EFFECT_BASE_AND_GROWTH[NatalEffectType.SHIELD_BREAK]["min_value"] * 100

    invincible_first_base_chance = INVINCIBLE_FIRST_GAIN_CHANCE * 100
    invincible_sub_base_chance = INVINCIBLE_SUBSEQUENT_GAIN_CHANCE * 100
    invincible_growth_per_level = INVINCIBLE_GROWTH_PER_LEVEL_NATAL_TREASURE * 100

    twin_strike_config = EFFECT_BASE_AND_GROWTH[NatalEffectType.TWIN_STRIKE]
    twin_strike_base_chance_single = twin_strike_config["min_value"] * 100
    twin_strike_effect_growth = twin_strike_config.get("growth", 0.0) * 100
    twin_strike_damage_multiplier = twin_strike_config["max_value"] * 100

    sleep_chance_base = EFFECT_BASE_AND_GROWTH[NatalEffectType.SLEEP]["min_value"] * 100
    sleep_duration = SLEEP_DURATION

    petrify_chance_base = EFFECT_BASE_AND_GROWTH[NatalEffectType.PETRIFY]["min_value"] * 100
    petrify_duration = PETRIFY_DURATION

    stun_chance_base = EFFECT_BASE_AND_GROWTH[NatalEffectType.STUN]["min_value"] * 100
    stun_duration = STUN_DURATION

    fatigue_chance_base = EFFECT_BASE_AND_GROWTH[NatalEffectType.FATIGUE]["min_value"] * 100
    fatigue_duration = FATIGUE_DURATION
    fatigue_atk_reduction = FATIGUE_ATTACK_REDUCTION * 100

    silence_chance_base = EFFECT_BASE_AND_GROWTH[NatalEffectType.SILENCE]["min_value"] * 100
    silence_duration = SILENCE_DURATION

    charge_bonus_base = CHARGE_BONUS_DAMAGE * 100
    charge_effect_bonus_base = EFFECT_BASE_AND_GROWTH[NatalEffectType.CHARGE]["min_value"] * 100

    divine_power_bonus_base = EFFECT_BASE_AND_GROWTH[NatalEffectType.DIVINE_POWER]["min_value"] * 100
    speed_bonus_base = EFFECT_BASE_AND_GROWTH[NatalEffectType.SPEED]["min_value"] * 100

    nirvana_duration = NIRVANA_DURATION
    nirvana_shield_base = NIRVANA_SHIELD_BASE * 100
    nirvana_revive_limit = NIRVANA_REVIVE_LIMIT

    soul_return_duration = SOUL_RETURN_DURATION
    soul_return_hp_base = SOUL_RETURN_HP_BASE * 100
    soul_return_revive_limit = SOUL_RETURN_REVIVE_LIMIT

    soul_summon_chance_base = EFFECT_BASE_AND_GROWTH[NatalEffectType.SOUL_SUMMON]["min_value"] * 100
    enlightenment_chance_base = EFFECT_BASE_AND_GROWTH[NatalEffectType.ENLIGHTENMENT]["min_value"] * 100
    enlightenment_revive_hp = ENLIGHTENMENT_REVIVE_HP_PERCENT * 100

    msg = f"""
**本命法宝道纹帮助**

共有{len(NatalEffectType)}种道纹效果。

• **{EFFECT_NAME_MAP[NatalEffectType.BLEED]}**
> 每回合对敌方造成最大生命值百分比的持续伤害。
• **{EFFECT_NAME_MAP[NatalEffectType.ARMOR_BREAK]}**
> 降低敌方防御，提升自身穿甲。
• **{EFFECT_NAME_MAP[NatalEffectType.EVASION]}**
> 提升自身闪避率。
• **{EFFECT_NAME_MAP[NatalEffectType.SHIELD]}**
> 开局获得护盾，周期性刷新。
• **{EFFECT_NAME_MAP[NatalEffectType.SHIELD_BREAK]}**
> 攻击有护盾的敌人时，无视其{round(shield_break_base_value, 2)}%护盾并额外造成{round(SHIELD_BREAK_BONUS_DAMAGE * 100, 2)}%伤害。
• **{EFFECT_NAME_MAP[NatalEffectType.REFLECT_DAMAGE]}**
> 被攻击时反还部分伤害给攻击者。
• **{EFFECT_NAME_MAP[NatalEffectType.TRUE_DAMAGE]}**
> 攻击时额外造成真实伤害，无视减伤和护盾。
• **{EFFECT_NAME_MAP[NatalEffectType.CRIT_RESIST]}**
> 减少被暴击时受到的伤害。
• **{EFFECT_NAME_MAP[NatalEffectType.FATE]}**
> 生命值低于0时有低概率恢复满血，每场战斗上限{FATE_REVIVE_COUNT_LIMIT}次。
• **{EFFECT_NAME_MAP[NatalEffectType.IMMORTAL]}**
> 生命值低于0时有{round(IMMORTAL_REVIVE_CHANCE * 100, 2)}%概率恢复部分血量，每场战斗上限{IMMORTAL_REVIVE_COUNT_LIMIT}次。
• **{EFFECT_NAME_MAP[NatalEffectType.DEATH_STRIKE]}**
> 攻击方拥有此效果时，目标的天命效果被禁止。且当目标血量低于{death_strike_base_value:.0f}%时，对其造成致命打击直接斩杀。
• **{EFFECT_NAME_MAP[NatalEffectType.INVINCIBLE]}**
> 周期性获得无敌效果，可免疫下次所受到的所有伤害，存储上限{INVINCIBLE_COUNT_LIMIT}次。首次获得概率{round(invincible_first_base_chance, 2)}%，后续获得概率{round(invincible_sub_base_chance, 2)}%，法宝总等级每提升1级，获得概率增加{round(invincible_growth_per_level, 2)}%。
• **{EFFECT_NAME_MAP[NatalEffectType.TWIN_STRIKE]}**
> 普通攻击时有{round(twin_strike_base_chance_single, 2)}%概率触发连击，再造成一次额外{round(twin_strike_damage_multiplier, 2)}%伤害的攻击。道纹等级每提升1级，触发概率增加{round(twin_strike_effect_growth, 2)}%。
• **{EFFECT_NAME_MAP[NatalEffectType.SLEEP]}**
> 攻击时有{round(sleep_chance_base, 2)}%概率使目标睡眠{sleep_duration}回合。
• **{EFFECT_NAME_MAP[NatalEffectType.PETRIFY]}**
> 攻击时有{round(petrify_chance_base, 2)}%概率使目标石化{petrify_duration}回合。
• **{EFFECT_NAME_MAP[NatalEffectType.STUN]}**
> 攻击时有{round(stun_chance_base, 2)}%概率使目标眩晕{stun_duration}回合。
• **{EFFECT_NAME_MAP[NatalEffectType.FATIGUE]}**
> 攻击时有{round(fatigue_chance_base, 2)}%概率使目标疲劳{fatigue_duration}回合，攻击力降低{round(fatigue_atk_reduction, 2)}%。
• **{EFFECT_NAME_MAP[NatalEffectType.SILENCE]}**
> 攻击时有{round(silence_chance_base, 2)}%概率使目标沉默{silence_duration}回合。
• **{EFFECT_NAME_MAP[NatalEffectType.CHARGE]}**
> 本回合不攻击，下回合攻击力额外提升{round(charge_bonus_base + charge_effect_bonus_base, 2)}%（基础{round(charge_bonus_base, 2)}% + 道纹等级提升）。
• **{EFFECT_NAME_MAP[NatalEffectType.DIVINE_POWER]}**
> 攻击力额外提升{round(divine_power_bonus_base, 2)}%。
• **{EFFECT_NAME_MAP[NatalEffectType.SPEED]}**
> 战斗中提升{round(speed_bonus_base, 2)}%速度，道纹等级越高提升越高。
• **{EFFECT_NAME_MAP[NatalEffectType.NIRVANA]}**
> 阵亡时有队友在场，进入涅槃状态{nirvana_duration}回合后满血复活，并使友方全体获得最大生命{round(nirvana_shield_base, 2)}%护盾，仅{nirvana_revive_limit}次。涅槃期间免疫所有伤害，但若所有队友阵亡则复活失败。
• **{EFFECT_NAME_MAP[NatalEffectType.SOUL_RETURN]}**
> 阵亡时有队友在场，进入灵体状态{soul_return_duration}回合后回复最大生命{round(soul_return_hp_base, 2)}%复活，期间可正常攻击且免疫所有伤害，仅{soul_return_revive_limit}次。魂返期间只可进行普通攻击，且若所有队友阵亡则复活失败。
• **{EFFECT_NAME_MAP[NatalEffectType.SOUL_SUMMON]}**
> 攻击时有{round(soul_summon_chance_base, 2)}%概率让已死亡的队友进入魂返状态，仅队友战斗触发，每个队友仅可触发{SOUL_SUMMON_LIMIT}次。
• **{EFFECT_NAME_MAP[NatalEffectType.ENLIGHTENMENT]}**
> 攻击时有{round(enlightenment_chance_base, 2)}%概率让已死亡的队友回复{round(enlightenment_revive_hp, 2)}%生命值复活，仅队友战斗触发，每个队友仅可触发{ENLIGHTENMENT_LIMIT}次。
"""
    await send_help_message(
        bot, event, msg,
        k1="主帮助", v1="本命法宝帮助",
        k2="遗忘", v2="遗忘道纹",
        k3="查看", v3="我的本命法宝"
    )


natal_battle_help = on_command("本命法宝战斗帮助", aliases={"法宝战斗帮助", "战斗帮助"}, priority=25, block=True)


@natal_battle_help.handle(parameterless=[Cooldown(cd_time=3)])
async def natal_battle_help_handler(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    periodic_true_dmg_rate_base = PERIODIC_TRUE_DAMAGE_BASE * 100
    periodic_true_dmg_growth_rate = PERIODIC_TRUE_DAMAGE_GROWTH_PER_LEVEL * 100

    msg = f"""
**本命法宝战斗帮助**

本命法宝的道纹效果在战斗中会以不同方式触发：

---

1.  **道韵效果**
    >   每4回合对所有敌方造成当前生命 **{round(periodic_true_dmg_rate_base, 2)}% + (法宝总等级 x {round(periodic_true_dmg_growth_rate, 2)}%)** 的真实伤害。

2.  **周期性效果**
    >   流血、护盾、无敌、破甲、闪避等。

3.  **被动效果**
    >   破盾、反伤、真伤、抗暴、双生、控制类道纹（睡眠、石化、眩晕、疲劳、沉默）、蓄力、神力。

4.  **复活 / 支援效果**
    >   天命、不灭、斩命、涅槃、魂返、招魂、启明。

5.  **石化Debuff**
    >   石化状态下被攻击伤害减免**{PETRIFY_DAMAGE_REDUCTION_PERCENT * 100:.0f}%**。

6.  **特殊说明**
    >   某些效果可能存在内部冷却或每场战斗触发次数上限。具体请参阅【本命法宝道纹帮助】中各个道纹的详细描述。

"""
    await send_help_message(
        bot, event, msg,
        k1="道纹帮助", v1="本命法宝道纹帮助",
        k2="操作帮助", v2="本命法宝操作帮助",
        k3="主帮助", v3="本命法宝帮助"
    )
