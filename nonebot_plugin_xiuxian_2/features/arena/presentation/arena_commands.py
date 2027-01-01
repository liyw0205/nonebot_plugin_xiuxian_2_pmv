import asyncio
import random
import re
import time
from datetime import datetime
from ....compatibility.framework import logger
from ....compatibility.framework import CommandArg
from ....adapters.nonebot.matchers import on_command
from ....adapters.nonebot.event_bridge import Bot, Message, GroupMessageEvent, PrivateMessageEvent
from ....compatibility.framework import SUPERUSER
from ....adapters.nonebot.cooldown import assign_bot, Cooldown
from ....adapters.nonebot.player_checks import check_user
from ....infrastructure.observability.player_logs import log_message
from ....adapters.nonebot.message_helpers import handle_send
from ....adapters.nonebot.message_helpers import send_msg_handler
from ....adapters.nonebot.battle_report_delivery import persist_only, safe_bounded_send
from ...info.statistics_service import update_statistics_value
from ....core.number_format import number_to
from ....core.quantity import parse_quantity
from ....adapters.nonebot.message_helpers import send_help_message
from ....infrastructure.database.game_storage import XiuxianDateManage, PlayerDataManager
from ...combat_settlement.engine import BattleSystem, Entity, apply_player_buffs, copy_battle_attributes, get_players_attributes
from ...combat_settlement.scheduling import run_battle_compute
from ....infrastructure.config.item_catalog import Items
from ....infrastructure.config.main import XiuConfig
from ....paths import get_paths

items = Items()
_player_data_manager_instance = None
_sql_message_instance = None

from ..arena_limit import arena_limit
from ..arena_shop import arena_shop_data
from ....compatibility.legacy_arena_transactions import (
    ArenaPurchaseResult,
    ArenaChallengePurchaseResult,
    ArenaChallengeTicketResult,
    ArenaChallengeSettlementResult,
)
from ...base.ranking_position import personal_rank_line
from ...base.shop_limit import shop_limit_line
from ..application import ArenaApplication
from ..opponent_application import ArenaOpponentApplication
from ..opponent_repository import ArenaOpponentRepository
from ..state_application import ArenaStateApplication
from ...info.profile_application import PlayerProfileApplication
from ....adapters.nonebot.command_guard import result_failure, report_exception
from ....core.errors import ConflictError, DomainError
from ..repository import ArenaChallengePurchaseSqlRepository
from ..match_history import (
    ArenaMatchHistoryApplication,
    format_arena_match_history,
)
from ..season_reward_application import ArenaSeasonRewardApplication
from ..weekly_rank_application import ArenaWeeklyRankApplication
from ....infrastructure.ids import UUIDGenerator
from ....infrastructure.clock import SystemClock

arena_application = ArenaApplication(
    get_paths().game_db,
    get_paths().player_db,
    repository=ArenaChallengePurchaseSqlRepository(get_paths().game_db, get_paths().player_db),
)
arena_ids = UUIDGenerator()
runtime_clock = SystemClock()
arena_state_application = ArenaStateApplication(get_paths().player_db, clock=runtime_clock)
arena_profile_application = PlayerProfileApplication(get_paths().game_db)
arena_match_history_application = ArenaMatchHistoryApplication(
    get_paths().game_db,
    clock=runtime_clock,
    name_resolver=lambda user_id: (
        (arena_profile_application.get_user_profile(user_id) or {}).get("user_name")
    ),
)
arena_opponent_application = ArenaOpponentApplication(
    ArenaOpponentRepository(get_paths().game_db, get_paths().player_db, clock=runtime_clock),
    arena_state_application,
)
arena_weekly_rank_application = ArenaWeeklyRankApplication(
    get_paths().player_db,
    clock=runtime_clock,
)
arena_season_reward_application = ArenaSeasonRewardApplication(
    get_paths().game_db,
    get_paths().player_db,
    clock=runtime_clock,
)


def _sql_message():
    global _sql_message_instance
    if _sql_message_instance is None:
        _sql_message_instance = XiuxianDateManage()
    return _sql_message_instance


def _player_data_manager():
    global _player_data_manager_instance
    if _player_data_manager_instance is None:
        _player_data_manager_instance = PlayerDataManager()
    return _player_data_manager_instance


arena_challenge = on_command("竞技场挑战", priority=10, block=True)
arena_view = on_command("竞技场查看", priority=10, block=True)
arena_ranking = on_command("竞技场排行榜", priority=10, block=True)
arena_myinfo = on_command("我的竞技场", priority=10, block=True)
arena_record = on_command(
    "我的竞技场战绩", aliases={"竞技场战绩", "竞技场记录"}, priority=10, block=True
)
arena_help = on_command("竞技场帮助", priority=10, block=True)
arena_shop = on_command("竞技场商店", priority=10, block=True)
arena_buy = on_command("竞技场兑换", priority=10, block=True)
arena_honor = on_command("我的荣誉", priority=10, block=True)
arena_buy_challenge = on_command("竞技场购买次数", aliases={"购买竞技场次数", "竞技场买次数"}, priority=10, block=True)

ARENA_CHALLENGE_BUY_COST = 2000000
ARENA_CHALLENGE_STAMINA_COST = 0


async def _arena_fight(user_id, opponent_id, bot_id, operation_id):
    from ...combat_settlement.engine import scoped_battle_random
    players = []
    for current_id in (user_id, opponent_id):
        players.append(get_players_attributes(current_id))

    def compute():
        import hashlib
        seed_int = int.from_bytes(hashlib.sha256(f"arena:{operation_id}".encode("utf-8")).digest(), "big")
        rng = random.Random(seed_int)
        with scoped_battle_random(rng):
            entities = []
            for team_id, data in enumerate(players):
                attributes = copy_battle_attributes(data["属性"])
                attributes["natal_data"] = data.get("本命法宝")
                player = Entity(attributes, team_id=team_id)
                apply_player_buffs(player, data)
                entities.append(player)
            # BattleSystem requires two teams, not a single flat player list.
            return BattleSystem([entities[0]], [entities[1]], bot_id).run_battle()

    return await run_battle_compute(compute, actors=(user_id, opponent_id))


def _arena_final_vitals(status_list, user_id, fallback):
    for item in status_list:
        for attributes in item.values():
            if str(attributes.get("user_id")) == str(user_id):
                hp_multiplier = attributes.get("hp_multiplier", 1) or 1
                mp_multiplier = attributes.get("mp_multiplier", 1) or 1
                return max(1, int(attributes.get("hp", 1) / hp_multiplier)), max(1, int(attributes.get("mp", 1) / mp_multiplier))
    return int(fallback["hp"]), int(fallback["mp"])


def _arena_challenge_result_message(result):
    if result.outcome == "win":
        return (
            f"挑战胜利！获得{result.score_delta}积分！\n"
            f"当前积分：{result.challenger_score} ({result.challenger_rank})"
        )
    if result.outcome in {"loss", "draw"}:
        return (
            "挑战失败，积分不变。\n"
            f"当前积分：{result.challenger_score} ({result.challenger_rank})"
        )
    return (
        f"未找到有效对手，获得安慰积分{result.score_delta}点！\n"
        f"当前积分：{result.challenger_score} ({result.challenger_rank})"
    )


def _arena_purchase_result(outcome) -> ArenaPurchaseResult:
    data = outcome if isinstance(outcome, dict) else outcome.data or {}
    return ArenaPurchaseResult(
        str(data.get("status") or getattr(outcome, "code", None) or "failed"),
        int(data.get("quantity", 0) or 0),
        int(data.get("cost", 0) or 0),
        int(data.get("honor_points", 0) or 0),
        int(data.get("purchased", 0) or 0),
        int(data.get("inventory", 0) or 0),
        reason=str(data.get("reason", "")),
        subject=str(data.get("subject", "")),
    )


def _arena_purchase_message(result, item_name):
    if result.succeeded:
        return f"成功兑换{item_name}×{result.quantity}，消耗{result.cost}荣誉值！"
    messages = {
        "honor_insufficient": "兑换失败：荣誉值不足。",
        "limit_reached": "该物品已到限购，无法再购买。",
        "inventory_full": "该物品持有数量已达上限。",
        "user_missing": "兑换失败：未找到角色数据。",
        "schema_missing": "竞技场兑换功能暂不可用，请联系管理员处理。",
    }
    return result_failure("竞技场兑换", result, messages=messages)


def _arena_challenge_purchase_result(outcome) -> ArenaChallengePurchaseResult:
    data = outcome.data or {}
    return ArenaChallengePurchaseResult(
        str(data.get("status", outcome.code or "failed")),
        int(data.get("amount", 0) or 0),
        int(data.get("cost", 0) or 0),
        int(data.get("stone", 0) or 0),
        int(data.get("bought", 0) or 0),
        int(data.get("extra", 0) or 0),
        reason=str(data.get("reason", "")),
        subject=str(data.get("subject", "")),
    )


def _arena_challenge_ticket_result(outcome) -> ArenaChallengeTicketResult:
    data = outcome.data or {}
    return ArenaChallengeTicketResult(str(data.get("status", outcome.code or "failed")), int(data.get("used_tickets", 0) or 0), int(data.get("item_remaining", 0) or 0), int(data.get("challenges_used", 0) or 0), int(data.get("challenges_remaining", 0) or 0), int(data.get("challenge_cap", 0) or 0), reason=str(data.get("reason", "")), subject=str(data.get("subject", "")))


def _arena_settlement_result(outcome) -> ArenaChallengeSettlementResult:
    data = outcome if isinstance(outcome, dict) else outcome.data or {}
    return ArenaChallengeSettlementResult(
        str(data.get("status") or getattr(outcome, "code", None) or "failed"),
        str(data.get("outcome", "")),
        int(data.get("challenger_score", 0) or 0),
        str(data.get("challenger_rank", "")),
        None if data.get("opponent_score") is None else int(data.get("opponent_score")),
        int(data.get("score_delta", 0) or 0),
        int(data.get("used", 0) or 0),
        int(data.get("remaining", 0) or 0),
        int(data.get("stamina", 0) or 0),
        str(data.get("challenged_at", "")),
        reason=str(data.get("reason", "")), subject=str(data.get("subject", "")),
    )

__arena_help__ = """
**竞技场帮助**
---
**指令**
- 竞技场挑战
> 进行竞技场挑战
- 竞技场商店
> 查看竞技场商店
- 竞技场兑换
> 兑换商店物品
- 竞技场购买次数 [次数]
> 花费灵石购买今日挑战次数
- 我的荣誉
> 查看荣誉信息
- 竞技场排行榜
> 查看排行榜
- 我的竞技场
> 查看个人战绩
- 我的竞技场战绩
> 查看近7天挑战结果与积分变化
- 竞技场查看
> 查看与你积分相近的3位道友

**规则**
- 初始积分：1000
- 每日挑战次数：10次
每日购买次数
> 每次2000000灵石，最多3次
> 胜利：+20积分
> 失败：积分不变
无匹配
> +10积分

**段位与荣誉**
王者（3200+）
> 1000荣誉
钻石（2700-3199）
> 600荣誉
铂金（2300-2699）
> 400荣誉
黄金（1900-2299）
> 300荣誉
白银（1500-1899）
> 200荣誉
青铜（1500以下）
> 100荣誉

**排名额外荣誉（前100）**
第1名
> +500荣誉
第2-3名
> +300
第4-10名
> +200
第11-50名
> +100
第51-100名
> +50
""".strip()

@arena_help.handle(parameterless=[Cooldown(cd_time=0)])
async def arena_help_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """竞技场帮助信息"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    await send_help_message(
        bot, event, __arena_help__,
        k1="挑战", v1="竞技场挑战",
        k2="商店", v2="竞技场商店",
        k3="排行", v3="竞技场排行榜",
        k4="战绩", v4="我的竞技场战绩"
    )
    await arena_help.finish()

@arena_challenge.handle(parameterless=[Cooldown(cd_time=30, allow_same_message=True)])
async def arena_challenge_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """竞技场挑战，支持挑战最近查看缓存的1/2/3号对手"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    arg_text = args.extract_plain_text().strip()
    if arg_text not in {"", "1", "2", "3"}:
        await handle_send(bot, event, "格式：竞技场挑战，或竞技场挑战 1/2/3。")
        return
    try:
        isUser, user_info, msg = check_user(event)
        if not isUser:
            await handle_send(bot, event, msg, md_type="我要修仙")
            return
        user_id = str(user_info["user_id"])
        event_id = (str(getattr(event, 'message_id', '') or '').strip()
                    or str(getattr(event, 'id', '') or '').strip() or arena_ids.new_id())
        operation_id = f"arena-challenge:{event_id}:{user_id}"
        previous = arena_application.settlement_result(operation_id=operation_id, challenger_id=user_id)
        if previous is not None:
            if isinstance(previous, dict):
                previous = _arena_settlement_result(previous)
            message = _arena_challenge_result_message(previous) if previous.succeeded else "竞技场挑战结果暂无法确认，请联系管理员核对原挑战记录。"
            await handle_send(bot, event, message)
            return
        challenger_player = arena_profile_application.get_user_profile(user_id)
        if challenger_player is None:
            await handle_send(bot, event, "未找到可用角色数据，挑战未开始。")
            return
        challenger_arena = arena_opponent_application.state(user_id)
        challenge_cap = arena_limit.daily_challenges + int(challenger_arena.get("daily_extra_challenges", 0))
        if int(challenger_arena.get("daily_challenges_used", 0)) >= challenge_cap:
            await handle_send(bot, event, "今日挑战次数已用完，请明日再来！")
            return
        if int(challenger_player.get("user_stamina", 0)) < ARENA_CHALLENGE_STAMINA_COST:
            await handle_send(bot, event, "体力不足，无法发起竞技场挑战。")
            return
        use_cached_target = bool(arg_text)
        if use_cached_target:
            cache_targets = get_arena_opponent_cache(user_id)
            if not cache_targets or int(arg_text) > len(cache_targets):
                await handle_send(bot, event, "这份对手名单已过期或没有该对手，请重新发送【竞技场查看】。")
                return
            opponent_id = str(cache_targets[int(arg_text) - 1]["user_id"])
        else:
            opponent_id = await find_arena_opponent(user_id, operation_id)
        challenged_at = runtime_clock.now().strftime("%Y-%m-%d %H:%M:%S.%f")
        opponent_arena = opponent_player = None
        outcome = "no_match"
        final_challenger = (int(challenger_player["hp"]), int(challenger_player["mp"]))
        final_opponent = (None, None)
        battle_messages = None
        if opponent_id:
            opponent_player = arena_profile_application.get_user_profile(opponent_id)
            if opponent_player is None:
                clear_arena_opponent_cache(user_id)
                await handle_send(bot, event, "对手角色数据不可用，请重新查看；本次未结算挑战。")
                return
            opponent_arena = arena_opponent_application.state(opponent_id)
            battle_messages, winner, status_list = await _arena_fight(user_id, opponent_id, bot.self_id, operation_id)
            final_challenger = _arena_final_vitals(status_list, user_id, challenger_player)
            final_opponent = _arena_final_vitals(status_list, opponent_id, opponent_player)
            outcome = "win" if winner == 0 else "loss" if winner == 1 else "draw"
        settlement = _arena_settlement_result(arena_application.settle(
            operation_id=operation_id,
            challenger_id=user_id,
            opponent_id=opponent_id,
            outcome=outcome,
            challenge_cap=challenge_cap,
            stamina_cost=ARENA_CHALLENGE_STAMINA_COST,
            challenged_at=challenged_at,
            expected_challenger_arena=challenger_arena,
            expected_opponent_arena=opponent_arena,
            expected_challenger_player=challenger_player,
            expected_opponent_player=opponent_player,
            final_challenger_hp=final_challenger[0],
            final_challenger_mp=final_challenger[1],
            final_opponent_hp=final_opponent[0],
            final_opponent_mp=final_opponent[1],
            win_points=arena_limit.win_points,
            lose_points=arena_limit.lose_points,
            no_match_points=arena_limit.no_match_points,
        ))
    except ConflictError as exc:
        await handle_send(bot, event, report_exception("竞技场挑战", exc))
        return
    except DomainError as exc:
        await handle_send(bot, event, report_exception("竞技场", exc))
        return
    except Exception as exc:
        logger.warning("arena challenge failed: {}", type(exc).__name__)
        await handle_send(bot, event, "竞技场挑战结果暂无法确认，请联系管理员核对原挑战记录。")
        return
    if not settlement.succeeded:
        if settlement.status == "limit_reached":
            message = "今日挑战次数已用完，请明日再来！"
        elif settlement.status == "stamina_insufficient":
            message = "体力不足，无法发起竞技场挑战。"
        elif settlement.status == "schema_missing":
            message = "竞技场功能暂不可用，请联系管理员处理。"
        else:
            message = result_failure("竞技场挑战" + {"challenger": "（你）", "opponent": "（对方）"}.get(settlement.subject, ""), settlement)
        await handle_send(bot, event, message)
        return
    if use_cached_target:
        clear_arena_opponent_cache(user_id)
    msg = _arena_challenge_result_message(settlement)
    rid = None
    if battle_messages is not None:
        rid = persist_only(
            battle_messages, operation_id=operation_id, owner_id=str(user_id),
            gameplay="arena", title="竞技场挑战", outcome_label=msg.split('\n')[0],
            participants=(str(user_id), str(opponent_id)),
        )
        if rid:
            msg += f"\n📜 战报编号：{rid}（发送「战报 回放 {rid}」查看）"
    await handle_send(bot, event, msg)
    if battle_messages is not None:
        await safe_bounded_send(send_msg_handler, bot, event, battle_messages, max_messages=2)
    await arena_challenge.finish()

@arena_view.handle(parameterless=[Cooldown(cd_time=5)])
async def arena_view_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """竞技场查看：优先展示缓存，没有缓存才重新生成"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    try:
        isUser, user_info, msg = check_user(event)
        if not isUser:
            await handle_send(bot, event, msg, md_type="我要修仙")
            return
        view = arena_opponent_application.view(str(user_info["user_id"]))
    except DomainError as exc:
        await handle_send(bot, event, exc.message)
        return
    except Exception as exc:
        logger.warning("arena opponent view failed: {}", type(exc).__name__)
        await handle_send(bot, event, "竞技场对手数据暂不可用，请稍后重试。")
        return
    my_score, nearest_three, from_cache = view["score"], view["targets"], view["from_cache"]
    if not nearest_three:
        await handle_send(bot, event, "当前竞技场暂无可挑战的对手。")
        return

    msg_lines = [
        "⚔️ 【竞技场查看】",
        f"当前积分：{my_score}",
    ]

    if from_cache:
        msg_lines.append("以下为上次查看的对手（积分之后可能有变化）：")
    else:
        msg_lines.append("以下是与你积分最近的3位道友：")

    for idx, opponent in enumerate(nearest_three, start=1):
        msg_lines.append(
            f"{idx}. {opponent['user_name']} | 积分：{opponent['score']} | 差值：{opponent['diff']}"
        )

    msg_lines.append("")
    msg_lines.append("请输入【竞技场挑战 1】、【竞技场挑战 2】或【竞技场挑战 3】发起挑战")
    msg_lines.append("这份对手名单 3 分钟内有效，对手被挑战后需要重新查看")
    msg_lines.append("挑战时会按对手实时数据进行结算")

    await handle_send(
        bot, event, "\n".join(msg_lines),
        md_type="竞技场",
        k1="挑战1", v1="竞技场挑战 1",
        k2="挑战2", v2="竞技场挑战 2",
        k3="挑战3", v3="竞技场挑战 3"
    )
    await arena_view.finish()

@arena_ranking.handle(parameterless=[Cooldown(cd_time=0)])
async def arena_ranking_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """竞技场排行榜"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    
    viewer_id = str(event.get_user_id())
    ranking, viewer_rank = arena_limit.get_arena_ranking_with_rank(
        limit=10, user_id=viewer_id
    )
    user_names = _sql_message().get_user_names_by_ids([user_id for user_id, _ in ranking])
    
    msg = "🏆 【竞技场排行榜】🏆\n"
    msg += "═" * 12 + "\n"
    
    for i, (user_id, score) in enumerate(ranking, 1):
        user_id_key = str(user_id)
        if user_id_key in user_names:
            rank_icon = ["🥇", "🥈", "🥉", "4️⃣", "5️⃣", "6️⃣", "7️⃣", "8️⃣", "9️⃣", "🔟"]
            icon = rank_icon[i-1] if i <= 10 else f"{i}."
            msg += f"{icon} {user_names[user_id_key]} - {score}分 ({arena_limit.calculate_rank(score)})\n"
    
    msg += personal_rank_line(
        viewer_rank,
        label="竞技场积分",
        unit="分",
        number=number_to,
    )

    await handle_send(bot, event, msg)
    await arena_ranking.finish()

@arena_myinfo.handle(parameterless=[Cooldown(cd_time=0)])
async def arena_myinfo_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """我的竞技场信息"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await arena_myinfo.finish()
    
    user_id = user_info['user_id']
    arena_data = arena_limit.get_user_arena_info(user_id)
    challenge_cap = arena_limit.daily_challenge_cap_from_state(arena_data)
    challenge_used = int(arena_data.get("daily_challenges_used", 0))
    challenge_remaining = max(0, challenge_cap - challenge_used)
    daily_buys = int(arena_data.get("daily_challenge_buys", 0))
    
    # 计算胜率
    total_battles = arena_data['total_wins'] + arena_data['total_losses']
    win_rate = (arena_data['total_wins'] / total_battles * 100) if total_battles > 0 else 0
    
    msg = f"""
**竞技场信息**
---
> 道号：{user_info['user_name']}
> 当前积分：{arena_data['score']}
> 当前段位：{arena_data['rank']}
> 今日挑战：{challenge_remaining}/{challenge_cap}次
> 今日购买：{daily_buys}/{arena_limit.daily_buy_limit}次（{number_to(ARENA_CHALLENGE_BUY_COST)}灵石/次）

**战斗统计**
> 总战斗：{total_battles}次
> 胜利：{arena_data['total_wins']}次
> 失败：{arena_data['total_losses']}次
> 胜率：{win_rate:.1f}%

**连胜记录**
> 当前连胜：{arena_data['win_streak']}次
> 最高连胜：{arena_data['max_win_streak']}次
"""
    await handle_send(bot, event, msg)
    await arena_myinfo.finish()

@arena_record.handle(parameterless=[Cooldown(cd_time=0)])
async def arena_record_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """我的竞技场战绩：近7天挑战结果与积分变化（只读）"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await arena_record.finish()

    summary = arena_match_history_application.summary(str(user_info["user_id"]))
    await handle_send(bot, event, format_arena_match_history(summary))
    await arena_record.finish()

@arena_shop.handle(parameterless=[Cooldown(cd_time=0)])
async def arena_shop_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """查看竞技场商店"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    shop_items = arena_shop_data.config["商店商品"]
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await arena_shop.finish()
    
    user_id = user_info["user_id"]
    arena_info = arena_limit.get_user_arena_info(user_id)
    
    # 获取页码参数
    page_input = args.extract_plain_text().strip()
    try:
        page = int(page_input) if page_input else 1
    except ValueError:
        page = 1
    
    # 分页设置
    items_per_page = 8
    total_pages = (len(shop_items) + items_per_page - 1) // items_per_page
    page = max(1, min(page, total_pages))
    
    # 获取当前页的商品
    sorted_items = sorted(shop_items.items(), key=lambda x: x[1]["cost"])
    start_idx = (page - 1) * items_per_page
    end_idx = start_idx + items_per_page
    current_page_items = sorted_items[start_idx:end_idx]
    
    title = f"道友当前荣誉值：{arena_info['honor_points']}点 | 段位：{arena_info['rank']}"
    msg_list = []
    msg_list.append(f"════════════\n【竞技场商店】第{page}/{total_pages}页")
    
    for item_id, item_data in current_page_items:
        item_info = items.get_data_by_item_id(item_id)
        if not item_info:
            continue
            
        # 检查段位要求
        rank_requirement = item_data.get("required_rank", "青铜")
        already_purchased = arena_limit.get_weekly_purchases(user_id, item_id)
        
        msg_list.append(
            f"编号：{item_id}\n"
            f"名称：{item_info['name']}\n"
            f"要求段位：{rank_requirement}\n" 
            f"价格：{item_data['cost']}荣誉值\n"
            f"{shop_limit_line(item_data['weekly_limit'], already_purchased)}"
        )
    
    msg_list.append(f"提示：发送 竞技场商店+页码 查看其他页（共{total_pages}页）")
    await send_msg_handler(bot, event, "竞技场商店", bot.self_id, msg_list, title=title)
    await arena_shop.finish()

@arena_buy.handle(parameterless=[Cooldown(cd_time=0)])
async def arena_buy_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """竞技场商店兑换"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    msg_text = args.extract_plain_text().strip()
    parsed = re.fullmatch(r"([0-9]{1,12})(?:\s+([0-9]{1,9}))?", msg_text) if len(msg_text) <= 64 else None
    if parsed is None:
        await handle_send(bot, event, "格式：竞技场兑换 编号 [正整数数量]。")
        return
    shop_id = str(int(parsed.group(1)))
    maximum = XiuConfig().max_goods_num
    quantity = parse_quantity(parsed.group(2) or "1", maximum)
    if quantity is None or int(shop_id) <= 0:
        await handle_send(bot, event, f"商品编号和数量必须为正整数，每次最多兑换{maximum}件。")
        return
    try:
        isUser, user_info, msg = check_user(event)
        if not isUser:
            await handle_send(bot, event, msg, md_type="我要修仙")
            return
        user_id = str(user_info["user_id"])
        event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or arena_ids.new_id()).strip()
        operation_id = f"arena-purchase:{event_id}:{user_id}"
        previous = arena_application.purchase_result(
            operation_id=operation_id, user_id=user_id, item_id=int(shop_id), quantity=quantity,
        )
        if previous is not None:
            await handle_send(bot, event, _arena_purchase_message(
                _arena_purchase_result(previous), previous.get("item_name") or f"物品{shop_id}",
            ))
            return
        shop_items = arena_shop_data.config["商店商品"]
        if shop_id not in shop_items:
            await handle_send(bot, event, "没有这个商品编号！")
            return
        item_data = shop_items[shop_id]
        item_info = items.get_data_by_item_id(shop_id)
        if not item_info:
            await handle_send(bot, event, "商品目录暂不可用，兑换未开始。")
            return
        arena_info = arena_opponent_application.state(user_id)
        rank_requirement = item_data.get("required_rank", "青铜")
        if not check_rank_requirement(arena_info["rank"], rank_requirement):
            await handle_send(bot, event, f"段位不足！需要{rank_requirement}段位才能购买{item_info['name']}")
            return
        purchase_result = _arena_purchase_result(arena_application.purchase(
            operation_id=operation_id, user_id=user_id, item_id=int(shop_id),
            item_name=item_info["name"], item_type=item_info["type"], quantity=quantity,
            unit_cost=item_data["cost"], weekly_limit=item_data["weekly_limit"],
            expected_honor=arena_info["honor_points"], expected_weekly_purchases=arena_info["weekly_purchases"],
            max_goods_num=maximum, bind_flag=1, clamp_quantity=True,
        ))
        msg = _arena_purchase_message(purchase_result, item_info["name"])
    except ConflictError:
        await handle_send(bot, event, "竞技场兑换请求冲突，本次未兑换。")
        return
    except DomainError as exc:
        await handle_send(bot, event, exc.message)
        return
    except Exception as exc:
        logger.warning("arena purchase failed: {}", type(exc).__name__)
        await handle_send(bot, event, "竞技场兑换结果暂无法确认，请联系管理员核对原兑换记录。")
        return
    await handle_send(bot, event, msg)
    await arena_buy.finish()

@arena_honor.handle(parameterless=[Cooldown(cd_time=0)])
async def arena_honor_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """查看我的荣誉信息"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await arena_honor.finish()
    
    user_id = user_info['user_id']
    from ..honor_settlement_view import render_honor_settlements
    settlements = arena_season_reward_application.recent_settlements(user_id)
    arena_data = arena_limit.get_user_arena_info(user_id)
    
    # 计算明日预计奖励
    user_ranking = arena_limit.get_user_ranking(user_id)
    tomorrow_honor, base_honor, ranking_bonus = arena_limit.daily_honor_from_state(
        arena_data, user_ranking
    )
    
    msg = f"""
**我的荣誉**
---
> 道号：{user_info['user_name']}
> 当前段位：{arena_data['rank']}
> 当前排名：第{user_ranking}名
> 当前荣誉值：{arena_data['honor_points']}点
> 累计获得荣誉值：{arena_data['total_honor_earned']}点

**明日预计奖励**
> 基础奖励：{base_honor}点（{arena_data['rank']}段位）
> 排名奖励：{ranking_bonus}点（第{user_ranking}名）
> 总计：{tomorrow_honor}点
{render_honor_settlements(settlements)}
"""
    await handle_send(bot, event, msg)
    await arena_honor.finish()

@arena_buy_challenge.handle(parameterless=[Cooldown(cd_time=0)])
async def arena_buy_challenge_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """花费灵石购买今日竞技场挑战次数"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await arena_buy_challenge.finish()

    user_id = str(user_info["user_id"])
    msg_text = args.extract_plain_text().strip()
    buy_amount = parse_quantity(msg_text or "1", arena_limit.daily_buy_limit)
    if buy_amount is None:
        await handle_send(bot, event, f"购买次数必须为1至{arena_limit.daily_buy_limit}的整数，例如：竞技场购买次数 1")
        return

    arena_info = arena_limit.get_user_arena_info(user_id)
    bought = int(arena_info.get("daily_challenge_buys", 0))
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = (
        f"arena-challenge-purchase:{event_id}:{user_id}"
        if event_id
        else f"arena-challenge-purchase:{arena_ids.new_id()}:{user_id}"
    )
    # 先走 operation：同一事件重放不能被“今日已买满”前置拦截。
    # Legacy facade call: arena_challenge_purchase_service.purchase(...)
    result = _arena_challenge_purchase_result(
        arena_application.purchase_challenges(
            operation_id=operation_id,
            user_id=user_id,
            amount=buy_amount,
            unit_cost=ARENA_CHALLENGE_BUY_COST,
            daily_limit=arena_limit.daily_buy_limit,
            expected_stone=int(user_info.get("stone", 0)),
            expected_bought=bought,
            expected_extra=int(arena_info.get("daily_extra_challenges", 0)),
            expected_last_buy_date=arena_info["last_buy_date"],
        )
    )
    if result.status == "duplicate" or result.succeeded:
        real_amount, new_bought, total_cap = (
            result.amount,
            result.bought,
            arena_limit.daily_challenges + result.extra,
        )
        arena_info = arena_limit.get_user_arena_info(user_id)
        remaining = max(0, int(total_cap) - int(arena_info.get("daily_challenges_used", 0)))
        await handle_send(
            bot,
            event,
            f"竞技场挑战次数购买成功！\n"
            f"本次购买：{real_amount}次\n"
            f"消耗灵石：{number_to(result.cost)}\n"
            f"今日购买：{new_bought}/{arena_limit.daily_buy_limit}\n"
            f"今日剩余挑战：{remaining}/{total_cap}",
            md_type="竞技场",
            k1="挑战", v1="竞技场挑战",
            k2="查看", v2="竞技场查看",
            k3="我的", v3="我的竞技场",
        )
        await arena_buy_challenge.finish()
    if result.status == "limit_reached":
        await handle_send(
            bot,
            event,
            f"今日竞技场购买次数已用完（{arena_limit.daily_buy_limit}/{arena_limit.daily_buy_limit}）。",
        )
        await arena_buy_challenge.finish()
    if result.status == "schema_missing":
        await handle_send(bot, event, "竞技场功能暂不可用，请联系管理员处理。")
        await arena_buy_challenge.finish()
    if result.status == "stone_insufficient":
        total_cost = ARENA_CHALLENGE_BUY_COST * buy_amount
        await handle_send(
            bot,
            event,
            f"灵石不足，购买{buy_amount}次需要{number_to(total_cost)}灵石。\n"
            f"当前灵石：{number_to(int(user_info.get('stone', 0)))}",
        )
        await arena_buy_challenge.finish()
    await handle_send(bot, event, result_failure("购买竞技场次数", result))
    await arena_buy_challenge.finish()

def check_rank_requirement(current_rank, required_rank):
    """检查段位要求"""
    rank_order = ["青铜", "白银", "黄金", "铂金", "钻石", "王者"]
    current_index = rank_order.index(current_rank)
    required_index = rank_order.index(required_rank)
    return current_index >= required_index

async def find_arena_opponent(user_id, operation_id=None):
    """为玩家寻找合适的竞技场对手，优先积分相近，否则返回最近的一个"""
    return arena_opponent_application.find(str(user_id), operation_id)

def set_arena_opponent_cache(user_id: str, targets: list):
    """设置竞技场对手缓存"""
    arena_opponent_application.set_cache(str(user_id), targets)


def get_arena_opponent_cache(user_id: str):
    """获取竞技场对手缓存，若过期则自动清除"""
    return arena_opponent_application.get_cache(str(user_id))


def clear_arena_opponent_cache(user_id: str):
    """清除竞技场对手缓存"""
    arena_opponent_application.clear_cache(str(user_id))

async def reset_arena_daily_challenges():
    """每日重置竞技场挑战次数并发放荣誉值奖励"""
    if not arena_season_reward_application.schema_ready():
        logger.opt(colors=True).warning(
            "<yellow>竞技场每日重置未执行：竞技场数据尚未就绪，请检查启动迁移。</yellow>"
        )
        return
    settled = arena_season_reward_application.reset_daily()
    honor_distribution = {
        record["user_id"]: {
            "total": record["total"],
            "base": record["base"],
            "bonus": record["bonus"],
        }
        for record in settled
    }
    logger.opt(colors=True).info(f"<green>竞技场每日挑战次数已重置！荣誉值发放完成，共发放{len(honor_distribution)}名玩家</green>")

async def reduce_arena_rank(reduce_steps=2, business_week=None, *, chunk_size=500):
    """每周竞技场统一降段"""
    while True:
        result = arena_weekly_rank_application.reduce(
            business_week,
            reduce_steps,
            chunk_size=chunk_size,
        )
        if result.status == "schema_missing":
            logger.opt(colors=True).warning(
                "<yellow>竞技场降段未执行：竞技场数据尚未就绪，请检查启动迁移。</yellow>"
            )
            return result
        if result.status != "applied" or result.task_status == "completed":
            break
        await asyncio.sleep(0)
    logger.opt(colors=True).info(
        f"<green>竞技场降段任务{result.task_status}！"
        f"已处理{result.completed}/{result.total}名玩家，"
        f"实际降段{result.changed}名，跳过{result.skipped}名，"
        f"降段数：{result.reduce_steps}</green>"
    )
    return result

async def use_arena_challenge_ticket(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, item_id, quantity):
    """使用竞技场挑战券增加今日竞技场挑战次数"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    user_id = user_info["user_id"]
    arena_info = arena_limit.get_user_arena_info(user_id)
    used_count = int(arena_info.get("daily_challenges_used", 0))
    item_count = int(_sql_message().goods_num(user_id, item_id))
    extra_challenges = int(arena_info.get("daily_extra_challenges", 0))
    challenge_cap = arena_limit.daily_challenges + extra_challenges
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    # 先走 operation：成功后 used_count 可能已归零，重放不能被前置拦截。
    operation_id = (
        f"arena-challenge-ticket:{event_id}:{user_id}"
        if event_id
        else f"arena-challenge-ticket:{arena_ids.new_id()}:{user_id}"
    )
    outcome = arena_application.use_challenge_ticket(
        operation_id=operation_id,
        user_id=user_id,
        item_id=item_id,
        requested_count=int(quantity),
        expected_item_count=item_count,
        expected_challenges_used=used_count,
        expected_extra_challenges=extra_challenges,
        challenge_cap=challenge_cap,
    )
    result = _arena_challenge_ticket_result(outcome)
    if result.status == "duplicate" or result.succeeded:
        await handle_send(
            bot, event,
            f"使用竞技场挑战券 {result.used_tickets} 张，今日剩余竞技场挑战次数："
            f"{result.challenges_remaining}/{result.challenge_cap}",
            md_type="竞技场",
            k1="挑战", v1="竞技场挑战",
            k2="查看", v2="竞技场查看",
            k3="我的", v3="我的竞技场"
        )
        return
    if result.status == "no_challenges_used":
        message = "今日竞技场挑战次数未消耗，无需使用挑战券。"
    elif result.status == "item_missing":
        message = "背包中没有可用的竞技场挑战券。"
    elif result.status == "schema_missing":
        message = "竞技场功能暂不可用，请联系管理员处理。"
    else:
        message = result_failure("使用竞技场挑战券", result)
    await handle_send(bot, event, message, md_type="竞技场")
