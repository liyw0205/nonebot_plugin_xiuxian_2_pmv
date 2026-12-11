import random
import time
from ....compatibility.framework import require
from ....compatibility.framework import logger
from ....adapters.nonebot.matchers import on_command
from ....adapters.nonebot.event_bridge import Bot, Message, GroupMessageEvent, PrivateMessageEvent

from ....paths import get_paths
from ....infrastructure.config.main import XiuConfig, convert_rank
from ....infrastructure.config.item_catalog import Items
from ....adapters.nonebot.cooldown import assign_bot
from ....adapters.nonebot.player_checks import check_user
from ....infrastructure.observability.player_logs import log_message
from ....adapters.nonebot.message_helpers import handle_send
from ....adapters.nonebot.message_helpers import send_help_message
from ....infrastructure.database.game_storage import (
    get_player_info,
    UserBuffDate,
    XIUXIAN_IMPART_BUFF,
)
from ..transaction_service import (
    PuppetHarvestReward,
    PuppetOperation,
)
from ..application import PuppetApplication
from ..field_view import PuppetFieldApplication, format_puppet_field

from ....infrastructure.ids import UUIDGenerator
from ....infrastructure.clock import SystemClock

xiuxian_impart = XIUXIAN_IMPART_BUFF()
items = Items()
puppet_application = PuppetApplication(
    get_paths().game_db,
    get_paths().player_db,
)
field_application = PuppetFieldApplication(
    get_paths().game_db,
    get_paths().player_db,
    clock=SystemClock(),
    status_reader=lambda user_id: puppet_application.get_status(user_id),
)
runtime_ids = UUIDGenerator()
runtime_clock = SystemClock()


# 引入定时任务
scheduler = require("nonebot_plugin_apscheduler").scheduler

# 命令处理器
buy_puppet = on_command("购买灵田傀儡", aliases={"购买傀儡", "灵田傀儡购买"}, priority=5, block=True)
upgrade_puppet = on_command("灵田傀儡升级", aliases={"傀儡升级", "升级傀儡"}, priority=5, block=True)
start_puppet = on_command("灵田傀儡开启", aliases={"开启傀儡", "启动傀儡"}, priority=5, block=True)
stop_puppet = on_command("灵田傀儡关闭", aliases={"关闭傀儡", "停止傀儡"}, priority=5, block=True)
puppet_info = on_command("我的灵田", aliases={"灵田信息", "灵田状态"}, priority=5, block=True)
puppet_help = on_command("傀儡帮助", aliases={"灵田傀儡帮助", "灵田傀儡指令"}, priority=5, block=True)

__puppet_help__ = """
**傀儡帮助**

- 购买灵田傀儡：消耗 1000 万灵石
- 灵田傀儡升级：降低每次灵田收取的灵石（最高 3 级）
- 灵田傀儡开启：自动收取成熟灵药
- 灵田傀儡关闭：关闭自动收取
- 我的灵田：查看灵田与傀儡信息
- 傀儡帮助：查看本帮助
""".strip()

# 傀儡配置
PUPPET_CONFIG = {
    1: {
        "upgrade_cost": 50000000,
        "harvest_cost": 5000000,
        "next_level": 2
    },
    2: {
        "upgrade_cost": 100000000,
        "harvest_cost": 3500000,
        "next_level": 3
    },
    3: {
        "upgrade_cost": 0,
        "harvest_cost": 2000000,
        "next_level": None
    }
}


def _puppet_operation_id(event, action: str, user_id: str) -> str:
    event_id = str(
        getattr(event, "message_id", "") or getattr(event, "id", "") or ""
    ).strip()
    user_id = str(user_id)
    if event_id:
        return f"puppet:{action}:{event_id}:{user_id}"
    return f"puppet:{action}:{user_id}:{runtime_ids.new_id()}"


def _puppet_operation_message(result: PuppetOperation) -> str:
    if result.status == "duplicate":
        base = (
            f"恭喜道友成功购买灵田傀儡！消耗灵石：{result.stone_cost}，当前傀儡等级：{result.current_level}级"
            if result.action == "purchase"
            else f"恭喜道友成功将灵田傀儡升级到{result.current_level}级！消耗灵石：{result.stone_cost}"
        )
        return base + "\n该请求已经处理，无需重复提交。"
    if result.status == "blessed_spot_missing":
        return "道友还没有洞天福地呢，请发送洞天福地购买来购买吧~"
    if result.status == "already_owned":
        return "道友已经拥有灵田傀儡了！"
    if result.status == "puppet_missing":
        return "道友还没有灵田傀儡，请先购买！"
    if result.status == "max_level":
        return "道友的灵田傀儡已经达到最高等级！"
    if result.status in {"stone_insufficient", "stone_changed"}:
        if result.action == "purchase":
            return f"购买灵田傀儡需要 {result.stone_cost} 灵石，道友的灵石不足！"
        return (
            f"升级到{result.current_level + 1}级需要 {result.stone_cost} 灵石，"
            "道友的灵石不足！"
        )
    if result.status in {"player_info_missing", "puppet_level_changed"}:
        return "傀儡操作未完成：傀儡状态已更新，请重新操作。"
    if result.status == "user_missing":
        return "未找到道友信息，请重新开始修仙后再试！"
    if result.status == "invalid_puppet_level":
        return "灵田傀儡等级异常，请联系管理员处理！"
    if result.status == "schema_missing":
        return "傀儡回执表尚未迁移，请重启机器人完成启动迁移后再试。"
    if result.action == "purchase":
        return (
            "恭喜道友成功购买灵田傀儡！"
            f"消耗灵石：{result.stone_cost}，当前傀儡等级：{result.current_level}级"
        )
    return (
        f"恭喜道友成功将灵田傀儡升级到{result.current_level}级！"
        f"消耗灵石：{result.stone_cost}"
    )


def _legacy_operation(outcome) -> PuppetOperation:
    """Project the application outcome back to the historical message DTO."""
    data = outcome.data or {}
    return PuppetOperation(
        str(data.get("status", outcome.code or "failed")),
        str(data.get("user_id", "")),
        str(data.get("action", "")),
        int(data.get("previous_level", 0) or 0),
        int(data.get("current_level", 0) or 0),
        int(data.get("stone_cost", 0) or 0),
    )


@puppet_help.handle()
async def puppet_help_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """傀儡帮助"""
    bot, _ = await assign_bot(bot=bot, event=event)
    msg = __puppet_help__
    await send_help_message(bot, event, msg, k1="购买", v1="购买灵田傀儡", k2="开启", v2="灵田傀儡开启", k3="灵田", v3="我的灵田")
    await puppet_help.finish()


# 每小时整点执行（比如 15:00、16:00、17:00）
@scheduler.scheduled_job(
    "cron",
    minute=1,
    id="auto_harvest",
    coalesce=True,
    max_instances=1,
    misfire_grace_time=300,
)
async def auto_harvest_scheduled():
    """每小时自动收取任务"""
    try:
        through_row_id = puppet_application.enabled_user_high_watermark()
        after_row_id = 0
        while True:
            enabled_users = puppet_application.list_enabled_users(
                after_row_id,
                through_row_id,
                limit=200,
            )
            if not enabled_users:
                break
            for enabled_user in enabled_users:
                after_row_id = enabled_user.row_id
                await check_and_harvest(enabled_user.user_id, scheduled=True)

    except Exception as e:
        logger.exception(f"自动收取任务出错: {e}")
        raise


async def check_and_harvest(user_id, *, scheduled: bool = False):
    """检查并执行收取"""
    GETCONFIG = {
        "time_cost": 23,  # 单位小时
        "加速基数": 0.05
    }
    impart_data = xiuxian_impart.get_user_impart_info_with_id(user_id)
    impart_reap_per = impart_data['impart_reap_per'] if impart_data is not None else 0
    main_reap = UserBuffDate(user_id).get_user_main_buff_data()
    reap_buff = main_reap['reap_buff'] if main_reap is not None else 0

    def create_rewards(level, quantity):
        yaocai_id_list = items.get_random_id_list_by_rank_and_item_type(
            max(convert_rank(level)[0] - 22, 16), ['药材'])
        if not yaocai_id_list:
            return [PuppetHarvestReward(3001, '恒心草', '药材', quantity)]
        give_dict = {}
        for _ in range(quantity):
            goods_id = random.choice(yaocai_id_list)
            give_dict[goods_id] = give_dict.get(goods_id, 0) + 1
        return [
            PuppetHarvestReward(
                goods_id,
                items.get_data_by_item_id(goods_id)['name'],
                '药材',
                amount,
            )
            for goods_id, amount in give_dict.items()
        ]

    harvest_now = runtime_clock.now()
    harvest_operation_id = f"puppet:harvest:{user_id}:{harvest_now.strftime('%Y%m%d%H%M%S')}"
    result = puppet_application.harvest(
        operation_id=harvest_operation_id,
        user_id=user_id,
        now=harvest_now,
        time_cost_hours=GETCONFIG['time_cost'],
        speed_base=GETCONFIG['加速基数'],
        harvest_costs={
            level: data['harvest_cost'] for level, data in PUPPET_CONFIG.items()
        },
        harvest_bonus=impart_reap_per + reap_buff,
        reward_factory=create_rewards,
        max_goods_num=XiuConfig().max_goods_num,
    )
    if scheduled and result.status not in {
        "harvested", "duplicate", "user_missing", "blessed_spot_missing", "puppet_disabled",
        "stone_insufficient", "not_ready", "inventory_full",
    }:
        raise RuntimeError(f"傀儡自动收取失败：user_id={user_id} status={result.status}")
    if result.harvested:
        msg = '傀儡收取\n' + ''.join(
            f"道友成功收获药材：{reward.goods_name} {reward.quantity} 个！\n"
            for reward in result.rewards
        )
        if result.status == "duplicate":
            msg += "该收取请求已经处理，无需重复提交。\n"
        log_message(user_id, msg)
        return msg
    if result.status == "blessed_spot_missing":
        return "道友还没有洞天福地呢，请发送洞天福地购买吧~"
    if result.status == "puppet_disabled":
        return None
    if result.status == "stone_insufficient":
        msg = "道友灵石数量不足，无法驱动傀儡，灵田傀儡已关闭"
        log_message(user_id, msg)
        return msg
    if result.status == "not_ready":
        hours = int(result.remaining_hours)
        minutes = int((result.remaining_hours - hours) * 60)
        return f"道友的灵田还不能收取，下次收取时间为：{hours}小时{minutes}分钟之后"
    if result.status == "inventory_full":
        return "道友背包中对应药材已达上限，傀儡暂未收取"
    if result.status == "schema_missing":
        msg = (
            "傀儡收取回执表尚未迁移，本次未发放药材也未扣除灵石；"
            "请重启机器人完成启动迁移后再试。"
        )
        log_message(user_id, msg)
        return msg
    msg = (
        "傀儡收取未完成"
        f"（{result.status}），本次未发放药材也未扣除灵石，请稍后重试。"
    )
    log_message(user_id, msg)
    return msg


@buy_puppet.handle()
async def buy_puppet_handler(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """购买灵田傀儡"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)

    if not isUser:
        await handle_send(bot, event, msg)
        await buy_puppet.finish()

    user_id = user_info['user_id']
    get_player_info(user_id, "mix_elixir_info")
    cost = 10000000
    operation_id = _puppet_operation_id(event, "purchase", user_id)
    # Legacy facade call: puppet_operation_service.purchase(...)
    result = _legacy_operation(
        puppet_application.purchase(operation_id=operation_id, user_id=user_id, stone_cost=cost)
    )
    msg = _puppet_operation_message(result)
    await handle_send(bot, event, msg)
    await buy_puppet.finish()


@upgrade_puppet.handle()
async def upgrade_puppet_handler(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """灵田傀儡升级"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)

    if not isUser:
        await handle_send(bot, event, msg)
        await upgrade_puppet.finish()

    user_id = user_info['user_id']
    get_player_info(user_id, "mix_elixir_info")
    operation_id = _puppet_operation_id(event, "upgrade", user_id)
    # Legacy facade call: puppet_operation_service.upgrade(...)
    result = _legacy_operation(
        puppet_application.upgrade(
            operation_id=operation_id,
            user_id=user_id,
            upgrade_costs={level: config["upgrade_cost"] for level, config in PUPPET_CONFIG.items()},
            max_level=max(PUPPET_CONFIG),
        )
    )
    msg = _puppet_operation_message(result)
    await handle_send(bot, event, msg)
    await upgrade_puppet.finish()


@start_puppet.handle()
async def start_puppet_handler(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """开启灵田傀儡"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)

    if not isUser:
        await handle_send(bot, event, msg)
        await start_puppet.finish()

    user_id = user_info['user_id']
    mix_elixir_info = get_player_info(user_id, "mix_elixir_info")
    puppet_level = mix_elixir_info['灵田傀儡']

    if puppet_level == 0:
        msg = "道友还没有灵田傀儡，请先购买！"
        await handle_send(bot, event, msg)
        await start_puppet.finish()

    harvest_cost = PUPPET_CONFIG[puppet_level]['harvest_cost']
    # 数据库灵田傀儡 参数设置成 1
    result = puppet_application.set_enabled(
        operation_id=_puppet_operation_id(event, "enable", user_id),
        user_id=user_id,
        enabled=True,
    )
    if result.status == "schema_missing":
        msg = "傀儡状态服务尚未就绪，请检查启动迁移。"
    elif result.status == "operation_conflict":
        msg = "本次傀儡开启请求与已记录操作冲突。"
    elif result.status == "user_missing":
        msg = "傀儡状态未找到，请重新查询玩家状态。"
    elif result.succeeded:
        msg = f"灵田傀儡已开启！每小时将自动检测并收取灵田，每次收取消耗灵石：{harvest_cost}"
    else:
        msg = "灵田傀儡开启未完成，请检查服务日志。"

    await handle_send(bot, event, msg)
    await start_puppet.finish()


@stop_puppet.handle()
async def stop_puppet_handler(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """关闭灵田傀儡"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)

    if not isUser:
        await handle_send(bot, event, msg)
        await stop_puppet.finish()

    user_id = user_info['user_id']
    mix_elixir_info = get_player_info(user_id, "mix_elixir_info")
    puppet_level = mix_elixir_info['灵田傀儡']

    if puppet_level == 0:
        msg = "道友还没有灵田傀儡，请先购买！"
        await handle_send(bot, event, msg)
        await stop_puppet.finish()

    # 数据库灵田傀儡 参数设置成 0 关闭
    result = puppet_application.set_enabled(
        operation_id=_puppet_operation_id(event, "disable", user_id),
        user_id=user_id,
        enabled=False,
    )
    if result.status == "schema_missing":
        msg = "傀儡状态服务尚未就绪，请检查启动迁移。"
    elif result.status == "operation_conflict":
        msg = "本次傀儡关闭请求与已记录操作冲突。"
    elif result.status == "user_missing":
        msg = "傀儡状态未找到，请重新查询玩家状态。"
    elif result.succeeded:
        msg = "灵田傀儡已关闭！"
    else:
        msg = "灵田傀儡关闭未完成，请检查服务日志。"
    await handle_send(bot, event, msg)
    await stop_puppet.finish()


@puppet_info.handle()
async def puppet_info_handler(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """灵田信息"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)

    if not isUser:
        await handle_send(bot, event, msg)
        await puppet_info.finish()

    if int(user_info['blessed_spot_flag']) == 0:
        msg = f"道友还没有洞天福地呢，请发送洞天福地购买来购买吧~"
        await handle_send(bot, event, msg)
        await puppet_info.finish()

    snapshot = field_application.snapshot(str(user_info['user_id']))
    msg = format_puppet_field(snapshot, format_number=lambda value: f"{int(value):,}")

    await handle_send(bot, event, msg)
    await puppet_info.finish()
