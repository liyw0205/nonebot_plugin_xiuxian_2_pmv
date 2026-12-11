from ....compatibility.framework import CommandArg
from ....compatibility.framework import SUPERUSER
import time

from ....adapters.nonebot.event_bridge import Bot, GroupMessageEvent, Message, MessageEvent, PrivateMessageEvent
from ....adapters.nonebot.matchers import on_command
from ....adapters.nonebot.cooldown import Cooldown, assign_bot
from ....adapters.nonebot.markdown import strip_md_command_links
from ....adapters.nonebot.command_guard import guard_command, result_failure
from ....adapters.nonebot.player_checks import check_user
from ....adapters.nonebot.message_helpers import handle_send
from ....adapters.nonebot.message_helpers import send_help_message
from ..application import ActivityApplication
from ....paths import get_paths
from ....infrastructure.ids import UUIDGenerator

from ..service import (
    build_collect_bag_text,
    build_activity_points_text,
    build_activity_shop_text,
)


activity_help_cmd = on_command("活动帮助", priority=7, block=True)
activity_manage_cmd = on_command("活动管理", permission=SUPERUSER, priority=5, block=True)
activity_info_cmd = on_command("活动", aliases={"活动信息", "活动进度", "活动日程"}, priority=10, block=True)
activity_center_cmd = on_command("活动中心", aliases={"活动大厅"}, priority=10, block=True)
activity_claim_cmd = on_command("活动领取", aliases={"活动一键领取", "领取活动奖励", "活动领奖"}, priority=10, block=True)
activity_rewards_cmd = on_command("活动奖励", priority=10, block=True)
activity_tasks_cmd = on_command("活动任务", aliases={"活动目标", "活动日常"}, priority=10, block=True)
activity_task_claim_cmd = on_command("活动任务领取", aliases={"领取活动任务"}, priority=10, block=True)
activity_pass_cmd = on_command("活动战令", aliases={"活动通行证", "活动活跃"}, priority=10, block=True)
activity_pass_claim_cmd = on_command("活动战令领取", aliases={"领取活动战令", "领取活动通行证"}, priority=10, block=True)
activity_gameplay_cmd = on_command("活动玩法", priority=10, block=True)
activity_sign_cmd = on_command("活动签到", aliases={"节日签到"}, priority=10, block=True)
activity_rank_cmd = on_command("活动排行", priority=10, block=True)
activity_rank_claim_cmd = on_command("活动排行领取", aliases={"领取排行奖励"}, priority=10, block=True)
activity_bag_cmd = on_command("活动背包", aliases={"活动字牌", "集字背包"}, priority=10, block=True)
activity_exchange_cmd = on_command("活动兑换", aliases={"集字兑换"}, priority=10, block=True)
activity_synthesis_cmd = on_command("活动换字", aliases={"集字换字"}, priority=10, block=True)
activity_points_cmd = on_command("活动积分", aliases={"积分活动"}, priority=10, block=True)
activity_shop_cmd = on_command("活动商店", aliases={"积分商店"}, priority=10, block=True)
activity_buy_cmd = on_command("活动购买", aliases={"活动兑换商品", "活动商城兑换"}, priority=10, block=True)
activity_boss_cmd = on_command("活动首领", aliases={"活动BOSS", "活动Boss"}, priority=10, block=True)
activity_boss_rank_cmd = on_command("活动首领排行", aliases={"活动BOSS排行", "首领伤害榜"}, priority=10, block=True)
activity_boss_atk_cmd = on_command("活动讨伐", aliases={"活动首领攻击", "使用爆竹", "使用烟花"}, priority=10, block=True)
activity_boss_claim_cmd = on_command("活动首领领奖", aliases={"领取首领奖励", "首领领奖"}, priority=10, block=True)
activity_stage_cmd = on_command("活动阶段", priority=10, block=True)
activity_stage_claim_cmd = on_command("活动阶段领取", aliases={"领取阶段奖励"}, priority=10, block=True)
activity_lottery_cmd = on_command("活动抽奖", priority=10, block=True)
activity_community_cmd = on_command("活动共建", priority=10, block=True)
activity_community_claim_cmd = on_command("共建领奖", priority=10, block=True)

activity_open_cmd = on_command("开启活动", permission=SUPERUSER, priority=5, block=True)
activity_close_cmd = on_command("关闭活动", permission=SUPERUSER, priority=5, block=True)

# Gameplay mutations use the feature application; configuration has its own
# database owner and is handled by ActivityApplication.config.
activity_application = ActivityApplication(get_paths().game_db)
runtime_ids = UUIDGenerator()


def _run_activity_action(action: str, operation_id: str, user_id: str, **payload):
    outcome = activity_application.execute(
        operation_id=operation_id,
        user_id=user_id,
        payload={"action": action, **payload},
    )
    data = dict(outcome.data or {})
    message = str(outcome.message or data.get("message") or data.get("response") or "")
    return outcome.ok, message, data


def _activity_action_reply(action: str, ok: bool, text: str, data: dict) -> str:
    """Render a rejection without dropping its persisted reason or subject."""
    if ok:
        return text
    reason = str(data.get("reason") or "").strip()
    if not reason:
        return f"{action}：{text}"
    return result_failure(action, data, messages={reason: text})


async def _ensure_user(event) -> tuple[bool, dict | None, str]:
    is_user, user_info, msg = check_user(event)
    return is_user, user_info, msg


def _activity_operation_id(event, action: str, user_id: str) -> str:
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    return f"activity:{action}:{user_id}:{event_id or runtime_ids.new_id()}"


@activity_lottery_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动抽奖")
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await assign_bot(bot=bot, event=event)
    valid, user, message = await _ensure_user(event)
    if not valid:
        await handle_send(bot, event, message, md_type="我要修仙")
        return
    uid = str(user["user_id"])
    ok, text, data = _run_activity_action("draw_activity_lottery", _activity_operation_id(event, "lottery", uid), uid, query=args.extract_plain_text())
    await handle_send(bot, event, _activity_action_reply("活动抽奖失败", ok, text, data))


@activity_community_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动共建")
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await assign_bot(bot=bot, event=event)
    valid, user, _ = await _ensure_user(event)
    text = activity_application.read_model.festival_progress_text(str(user["user_id"]) if valid else None, kind="community_goal", query=args.extract_plain_text())
    await handle_send(bot, event, text, native_markdown=True, fallback_msg=strip_md_command_links(text))


@activity_community_claim_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("共建领奖")
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await assign_bot(bot=bot, event=event)
    valid, user, message = await _ensure_user(event)
    if not valid:
        await handle_send(bot, event, message, md_type="我要修仙")
        return
    uid = str(user["user_id"])
    ok, text, data = _run_activity_action("claim_community_rewards", _activity_operation_id(event, "community", uid), uid, query=args.extract_plain_text())
    await handle_send(bot, event, _activity_action_reply("共建领奖失败", ok, text, data))


@activity_help_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await assign_bot(bot=bot, event=event)
    await send_help_message(
        bot,
        event,
        ACTIVITY_HELP,
        k1="信息",
        v1="活动",
        k2="签到",
        v2="活动签到",
        k3="背包",
        v3="活动背包",
    )


@activity_manage_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: MessageEvent):
    await assign_bot(bot=bot, event=event)
    await send_help_message(
        bot,
        event,
        ACTIVITY_MANAGE_HELP,
        k1="开启",
        v1="开启活动 集字",
        k2="关闭",
        v2="关闭活动 集字",
    )


@activity_info_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = await _ensure_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    text = activity_application.read_model.activity_info_text(
        str(user_info["user_id"])
    )
    await handle_send(
        bot,
        event,
        text,
        native_markdown=True,
        fallback_msg=text,
    )


@activity_center_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = await _ensure_user(event)
    user_id = str(user_info["user_id"]) if is_user else None
    text = activity_application.read_model.activity_center_text(user_id)
    await handle_send(
        bot,
        event,
        text,
        native_markdown=True,
        fallback_msg=strip_md_command_links(text),
    )


@activity_stage_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = await _ensure_user(event)
    user_id = str(user_info["user_id"]) if is_user else None
    text = activity_application.read_model.activity_stage_text(user_id)
    await handle_send(
        bot,
        event,
        text,
        native_markdown=True,
        fallback_msg=strip_md_command_links(text),
    )


@activity_stage_claim_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = await _ensure_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return
    uid = str(user_info["user_id"])
    ok, text, data = _run_activity_action(
        "claim_stage_rewards",
        _activity_operation_id(event, "stage-claim", uid),
        uid,
        query=args.extract_plain_text(),
    )
    await handle_send(bot, event, _activity_action_reply("活动阶段领取失败", ok, text, data))


@activity_rewards_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = await _ensure_user(event)
    user_id = str(user_info["user_id"]) if is_user else ""
    # 解析到用户时给出六来源档位与本人状态；否则回退配置口径的奖励文案。
    text = (
        activity_application.read_model.reward_catalog_text(user_id)
        if user_id
        else activity_application.read_model.rewards_text()
    )
    await handle_send(
        bot,
        event,
        text,
        native_markdown=True,
        # 奖励目录只有文字，没有蓝字命令链接；纯文本降级仍走后端同一约定。
        fallback_msg=strip_md_command_links(text),
    )


@activity_claim_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = await _ensure_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    user_id = str(user_info["user_id"])
    ok, text, data = _run_activity_action(
        "claim_activity_rewards",
        _activity_operation_id(event, "claim-all", user_id),
        user_id,
    )
    await handle_send(bot, event, _activity_action_reply("活动领取失败", ok, text, data))


@activity_tasks_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = await _ensure_user(event)
    if is_user:
        text = activity_application.read_model.task_progress_text(
            str(user_info["user_id"])
        )
    else:
        text = activity_application.read_model.task_catalog_text()
    await handle_send(
        bot,
        event,
        text,
        native_markdown=True,
        fallback_msg=text,
    )


@activity_task_claim_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = await _ensure_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    user_id = str(user_info["user_id"])
    ok, text, data = _run_activity_action(
        "claim_activity_tasks",
        _activity_operation_id(event, "task-claim", user_id),
        user_id,
        query=args.extract_plain_text(),
    )
    await handle_send(bot, event, _activity_action_reply("活动任务领取失败", ok, text, data))


@activity_pass_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = await _ensure_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    text = activity_application.read_model.pass_text(str(user_info["user_id"]))
    await handle_send(bot, event, text)


@activity_pass_claim_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = await _ensure_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    user_id = str(user_info["user_id"])
    ok, text, data = _run_activity_action(
        "claim_activity_pass_rewards",
        _activity_operation_id(event, "pass-claim", user_id),
        user_id,
        query=args.extract_plain_text(),
    )
    await handle_send(bot, event, _activity_action_reply("活动战令领取失败", ok, text, data))


@activity_gameplay_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await assign_bot(bot=bot, event=event)
    is_user, user_info, _ = await _ensure_user(event)
    text = (
        activity_application.read_model.gameplay_personal_text(str(user_info["user_id"]))
        if is_user
        else activity_application.read_model.gameplay_text()
    )
    await handle_send(
        bot,
        event,
        text,
        native_markdown=True,
        fallback_msg=strip_md_command_links(text),
    )


@activity_sign_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = await _ensure_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    user_id = str(user_info["user_id"])
    ok, text, data = _run_activity_action(
        "claim_sign",
        _activity_operation_id(event, "sign", user_id),
        user_id,
    )
    await handle_send(bot, event, _activity_action_reply("活动签到失败", ok, text, data))


@activity_rank_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = await _ensure_user(event)
    user_id = str(user_info["user_id"]) if is_user else ""
    query = args.extract_plain_text().strip()
    text = (
        activity_application.read_model.rank_board_text(user_id, query)
        if query
        else activity_application.read_model.rank_overview_text(user_id)
    )
    await handle_send(
        bot,
        event,
        text,
        native_markdown=True,
        fallback_msg=strip_md_command_links(text),
    )


@activity_rank_claim_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = await _ensure_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return
    uid = str(user_info["user_id"])
    ok, text, data = _run_activity_action(
        "claim_rank_rewards",
        _activity_operation_id(event, "rank-claim", uid),
        uid,
        query=args.extract_plain_text(),
    )
    await handle_send(bot, event, _activity_action_reply("活动排行领取失败", ok, text, data))


@activity_bag_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = await _ensure_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    text = (
        activity_application.read_model.collect_bag_guidance_text(
            str(user_info["user_id"])
        )
        or activity_application.read_model.collect_bag_text(
            str(user_info["user_id"])
        )
    )
    await handle_send(
        bot,
        event,
        text,
        native_markdown=True,
        fallback_msg=strip_md_command_links(text),
    )


@activity_exchange_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动兑换")
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = await _ensure_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    user_id = str(user_info["user_id"])
    ok, text, data = _run_activity_action(
        "claim_collect_phrase",
        _activity_operation_id(event, "collect-exchange", user_id),
        user_id,
        query=args.extract_plain_text(),
    )
    await handle_send(bot, event, _activity_action_reply("活动兑换失败", ok, text, data))


@activity_synthesis_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动换字")
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = await _ensure_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return
    user_id = str(user_info["user_id"])
    ok, text, data = _run_activity_action(
        "synthesize_collect_token",
        _activity_operation_id(event, "collect-synthesis", user_id),
        user_id, query=args.extract_plain_text(),
    )
    reply = _activity_action_reply("活动换字失败", ok, text, data)
    await handle_send(bot, event, reply, k1="背包", v1="活动背包")


@activity_points_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = await _ensure_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    text = activity_application.read_model.points_text(str(user_info["user_id"]))
    await handle_send(bot, event, text)


@activity_shop_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = await _ensure_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    uid = str(user_info["user_id"])
    # 商店视图与「活动中心/活动阶段/活动玩法」同一投递合同：原生 markdown 保留
    # 命令链接，降级走剥链接纯文本。此前这里只发纯文本，QQ 原生 markdown 下
    # 购买引导没有蓝字命令。
    text = (
        activity_application.read_model.point_shop_guidance_text(uid)
        or activity_application.read_model.point_shop_text(uid)
    )
    await handle_send(
        bot,
        event,
        text,
        native_markdown=True,
        fallback_msg=strip_md_command_links(text),
    )


@activity_buy_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动购买")
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = await _ensure_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    user_id = str(user_info["user_id"])
    ok, text, data = _run_activity_action(
        "claim_point_shop_item",
        _activity_operation_id(event, "point-shop", user_id),
        user_id,
        query=args.extract_plain_text(),
    )
    await handle_send(bot, event, _activity_action_reply("活动购买失败", ok, text, data))


@activity_boss_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await assign_bot(bot=bot, event=event)
    user_id = event.get_user_id()
    text = activity_application.read_model.boss_status_text(str(user_id))
    await handle_send(
        bot,
        event,
        text,
        native_markdown=True,
        fallback_msg=strip_md_command_links(text),
    )


@activity_boss_rank_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await assign_bot(bot=bot, event=event)
    text = activity_application.read_model.boss_rank_text("", 15)
    await handle_send(
        bot,
        event,
        text,
        native_markdown=True,
        fallback_msg=strip_md_command_links(text),
    )


@activity_boss_atk_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = await _ensure_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return
    raw = args.extract_plain_text().strip()
    uid = str(user_info["user_id"])
    operation_id = _activity_operation_id(event, "boss-item" if raw else "boss-coop", uid)
    if raw:
        ok, text, _ = _run_activity_action(
            "activity_boss.use_item_on_boss", operation_id, uid, query=raw,
        )
        await handle_send(bot, event, text)
        return
    ok, text, _ = _run_activity_action(
        "activity_boss.fight_cooperative_boss", operation_id, uid,
    )
    await handle_send(bot, event, text)


@activity_boss_claim_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = await _ensure_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return
    from ..activity_boss import claim_boss_rewards

    uid = str(user_info["user_id"])
    ok, text, _ = _run_activity_action(
        "activity_boss.claim_boss_rewards",
        _activity_operation_id(event, "boss-claim", uid),
        uid,
        query=args.extract_plain_text(),
    )
    await handle_send(bot, event, text if ok else text)


@activity_open_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: MessageEvent, args: Message = CommandArg()):
    await assign_bot(bot=bot, event=event)
    operator_id = str(event.get_user_id())
    text = activity_application.config.set_enabled(
        operation_id=_activity_operation_id(event, "config-open", operator_id),
        enabled=True,
        target=args.extract_plain_text(),
        operator_id=operator_id,
    )
    await handle_send(bot, event, text)


@activity_close_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: MessageEvent, args: Message = CommandArg()):
    await assign_bot(bot=bot, event=event)
    operator_id = str(event.get_user_id())
    text = activity_application.config.set_enabled(
        operation_id=_activity_operation_id(event, "config-close", operator_id),
        enabled=False,
        target=args.extract_plain_text(),
        operator_id=operator_id,
    )
    await handle_send(bot, event, text)


ACTIVITY_HELP = """
**活动帮助**
---
**查看**
- 活动中心 / 活动大厅
> 查看活动状态、奖励和快捷入口
- 活动阶段
> 查看当前阶段、剩余时间和开放内容
- 活动 / 活动信息
> 查看活动概览
- 活动奖励
> 查看活动奖励
- 活动玩法
> 查看活动玩法
- 活动任务 / 活动任务领取
> 查看/领取活动任务
- 活动背包 / 活动字牌
> 查看活动物品
- 活动积分
> 查看活动积分

**领取与兑换**
- 活动领取
> 任务、战令、首领、阶段、排行奖励一键领取
- 活动阶段领取
> 领取已结束阶段的奖励
- 活动签到
> 每日活动签到
- 活动战令 / 活动战令领取
> 查看/领取战令
- 活动商店
> 查看活动商店
- 活动购买 灵石补给
> 用积分购买
- 活动兑换 端午安康
> 集字兑换示例
- 活动换字 源字 目标字 [活动名] / 集字换字
> 按活动背包规则消耗指定源字，定向获得一张缺字

**首领**
- 活动首领 / 活动首领排行
> 查看协作首领
- 活动讨伐
> 直接挑战，或 活动讨伐 爆竹/烟花
- 活动首领领奖 排行 / 进度
> 按排行或进度领奖
- 活动排行 / 活动排行 积分榜
> 查看榜单与我的名次
- 活动排行领取
> 领取排行奖励

**抽奖与共建**
- 活动抽奖 [活动名称]
> 消耗活动抽奖券，抽取一份奖励；多项抽奖活动时填写名称
- 活动共建 [活动名称]
> 查看全服贡献、个人参与和阶段奖励
- 共建领奖 [活动名称]
> 参与活动后，领取全服已达成目标的奖励
""".strip()


ACTIVITY_MANAGE_HELP = """
**活动管理**
---
**管理指令**
- 开启活动
- 关闭活动
- 开启活动 集字
- 关闭活动 集字
- 开启活动 积分
- 关闭活动 积分
- 开启活动 首领 / 关闭活动 首领
- 开启活动 战令 / 关闭活动 战令
- 开启活动 抽奖 / 关闭活动 抽奖
- 开启活动 共建 / 关闭活动 共建
- 开启活动 全部 / 关闭活动 全部
- 活动后台可维护模板、任务、玩法和奖励
""".strip()
