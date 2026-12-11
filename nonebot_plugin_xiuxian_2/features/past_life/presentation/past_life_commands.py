"""
前尘往事 - 命令入口
修仙版人生重开 · 剧本杀
"""
import asyncio
import hashlib
from types import SimpleNamespace
from ....adapters.nonebot.matchers import on_command
from ....compatibility.framework import SUPERUSER
from ....compatibility.framework import MatcherException, ProcessException
from ....adapters.nonebot.event_bridge import Bot, Message, GroupMessageEvent, PrivateMessageEvent, get_at_user_id
from ....compatibility.framework import CommandArg
from ....adapters.nonebot.cooldown import assign_bot, Cooldown
from ....adapters.nonebot.player_checks import check_user
from ....adapters.nonebot.message_helpers import handle_send
from ....adapters.nonebot.message_helpers import send_msg_handler
from ....adapters.nonebot.command_guard import guard_command, report_exception
from ....core.errors import DomainError
from ....infrastructure.observability.player_logs import log_message
from ....core.number_format import number_to
from ....adapters.nonebot.message_helpers import send_help_message
from ....infrastructure.database.game_storage import XiuxianDateManage
from ....infrastructure.cache.shared_read_cache import process_read_cache
from ..past_life_limit import past_life_limit
from ..past_life_events import past_life_engine
from ..transaction_service import PastLifeResetService
from ....paths import get_paths
from ..application import PastLifeApplication

_sql_message_instance = None
_paths = get_paths()
_past_life_reset_service_instance = None
past_life_application = PastLifeApplication(_paths.game_db, _paths.player_db)


def _sql_message():
    global _sql_message_instance
    if _sql_message_instance is None:
        _sql_message_instance = XiuxianDateManage()
    return _sql_message_instance


def _past_life_reset_service():
    global _past_life_reset_service_instance
    if _past_life_reset_service_instance is None:
        _past_life_reset_service_instance = PastLifeResetService(
            _paths.game_db, _paths.player_db
        )
    return _past_life_reset_service_instance


class _LegacyResult(dict):
    __getattr__ = dict.get


def _run_past_life_action(action, operation_id, user_id, call, **payload):
    outcome = past_life_application.execute_legacy_call(
        operation_id=operation_id,
        user_id=str(user_id),
        action=action,
        payload=payload,
        call=call,
    )
    data = dict(outcome.data or {})
    data.setdefault("status", outcome.status)
    data["succeeded"] = outcome.ok
    return _LegacyResult(data)

PAST_LIFE_RESET_ALL_TOKENS = {"all", "全部", "全体", "所有"}
PAST_LIFE_RESET_CLEAR_TOKENS = {"全清", "清空", "清空历史"}
PAST_LIFE_RESET_HELP_TOKENS = {"help", "帮助", "用法", "?"}

# ═══ 命令定义 ═══
past_life_cmd = on_command("前尘往事", aliases={"前世今生"}, priority=5, block=True)
reincarnate_cmd = on_command("投胎", priority=5, block=True)
past_choice_cmd = on_command("前尘选择", aliases={"前世选择"}, priority=5, block=True)
past_memory_cmd = on_command("前尘回忆", aliases={"前世回忆"}, priority=5, block=True)
past_rank_cmd = on_command("前尘排行", aliases={"前世排行"}, priority=5, block=True)
past_help_cmd = on_command("前尘帮助", priority=5, block=True)
reset_past_life_cmd = on_command("重置前尘", permission=SUPERUSER, priority=5, block=True)


# ═══ 前尘帮助 ═══
@past_help_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    msg = (
        "**前尘帮助**\n"
        "---\n"
        "**指令**\n"
        "- 前尘往事\n"
        "> 查看/开启前世回忆\n"
        "- 投胎\n"
        "> 定下并锁定本轮先天资质\n"
        "- 前尘选择 1/2/3\n"
        "> 在剧情中做出选择\n"
        "- 前尘回忆\n"
        "> 查看过往前世记录\n"
        "- 前尘排行\n"
        "> 查看前世评分排行\n"
        "\n"
        "**规则**\n"
        "> 投胎后五项先天资质即刻定下，本轮不可重抽。\n"
        "> 初始资质总和15~20随机，单项不低于3，也可能偏科。\n"
        "> 经历十幕人生，每幕做出抉择；选择会随资质产生更好、受挫或平稳结果。\n"
        "> 评分百分制：抉择50、最终资质30、完成幕数20；不同结局奖励不同。\n"
        "> 每日00:00与12:00刷新，每个刷新段可完成一次。\n"
        "\n"
        "> 共有十九种结局可解锁。"
    )
    await send_help_message(bot, event, msg, k1="开始", v1="前尘往事", k2="回忆", v2="前尘回忆", k3="排行", v3="前尘排行")
    await past_help_cmd.finish()


# ═══ 前尘往事（主入口） ═══
@past_life_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await past_life_cmd.finish()

    user_id = user_info["user_id"]
    result = past_life_engine.get_current_display(user_id)

    if result["state"] == 0:
        await handle_send(bot, event, result["message"], md_type="前尘", k1="投胎", v1="投胎", k2="回忆", v2="前尘回忆", k3="排行", v3="前尘排行")
    elif result["state"] == 1:
        await handle_send(bot, event, result["message"], md_type="前尘", k1="投胎", v1="投胎", k2="回忆", v2="前尘回忆", k3="排行", v3="前尘排行")
    elif result["state"] == 2:
        await handle_send(bot, event, result["message"], md_type="前尘", k1="选择1", v1="前尘选择 1", k2="选择2", v2="前尘选择 2", k3="选择3", v3="前尘选择 3")
    else:
        await handle_send(bot, event, result["message"])

    await past_life_cmd.finish()


# ═══ 投胎（定下资质） ═══
@reincarnate_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await reincarnate_cmd.finish()

    user_id = user_info["user_id"]
    legacy_text = args.extract_plain_text().strip()
    event_id = _stable_event_id(event)
    operation_id = f"past-life-start:{user_id}:{event_id}"
    result = _run_past_life_action(
        "start", operation_id, user_id,
        call=lambda: past_life_engine.start_new_life(user_id, operation_id),
    )
    if legacy_text and result["status"] in {"applied", "duplicate"}:
        result["message"] = "投胎时资质已由命数定下，输入的分配不会生效。\n" + result["message"]
    if result["status"] == "duplicate":
        result["message"] = result["message"].rstrip() + "\n该投胎请求已经处理，无需重复提交。"
    if result["status"] == "applied":
        log_message(user_id, f"[前尘往事] 开始新人生 - {result['alloc']}")

    if result["state"] == 2:
        await handle_send(bot, event, result["message"], md_type="前尘",
                          k1="选择1", v1="前尘选择 1",
                          k2="选择2", v2="前尘选择 2",
                          k3="选择3", v3="前尘选择 3")
    else:
        await handle_send(bot, event, result["message"], md_type="前尘",
                          k1="往事", v1="前尘往事",
                          k2="回忆", v2="前尘回忆",
                          k3="帮助", v3="前尘帮助")
    await reincarnate_cmd.finish()


# ═══ 前尘选择 ═══
@past_choice_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await past_choice_cmd.finish()

    user_id = user_info["user_id"]
    text = args.extract_plain_text().strip()

    try:
        choice_idx = int(text)
    except ValueError:
        msg = "请输入数字选项！例如：前尘选择 1"
        await handle_send(bot, event, msg, md_type="前尘", k1="往事", v1="前尘往事", k2="回忆", v2="前尘回忆", k3="帮助", v3="前尘帮助")
        await past_choice_cmd.finish()

    # 处理选择
    event_id = _stable_event_id(event)
    operation_id = f"past-life-choice:{user_id}:{event_id}"
    result = _run_past_life_action(
        "choice", operation_id, user_id,
        call=lambda: past_life_engine.process_choice(user_id, choice_idx, operation_id),
        choice=choice_idx,
    )

    if result["is_end"] and result.get("operation_status") == "applied":
        log_message(user_id, f"[前尘往事] 结局：{result['ending']['name']}")
    if result.get("operation_status") == "duplicate":
        result["message"] = result["message"].rstrip() + "\n该前尘选择请求已经处理，无需重复提交。"
    if result["is_end"]:
        await handle_send(bot, event, result["message"], md_type="前尘",
                          k1="回忆", v1="前尘回忆",
                          k2="排行", v2="前尘排行",
                          k3="再来", v3="前尘往事")
    else:
        await handle_send(bot, event, result["message"], md_type="前尘",
                          k1="选择1", v1="前尘选择 1",
                          k2="选择2", v2="前尘选择 2",
                          k3="选择3", v3="前尘选择 3")

    await past_choice_cmd.finish()


# ═══ 前尘回忆 ═══
@past_memory_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await past_memory_cmd.finish()

    user_id = user_info["user_id"]
    state = past_life_limit.get_user_state(user_id)

    endings_log = past_life_limit.normalize_endings_log(state.get("endings_log", []))

    if not endings_log:
        msg = "道友尚未经历任何前世，发送【投胎】开始你的第一段前尘往事吧！"
        await handle_send(bot, event, msg, md_type="前尘", k1="投胎", v1="投胎", k2="往事", v2="前尘往事", k3="帮助", v3="前尘帮助")
        await past_memory_cmd.finish()

    try:
        total_runs = int(state.get("total_runs", 0))
    except (TypeError, ValueError):
        total_runs = len(endings_log)
    fallback_start = max(total_runs - len(endings_log) + 1, 1)

    msg = "【前尘回忆录】\n"
    for i, log in enumerate(endings_log):
        try:
            run_number = int(log.get("run_number", 0))
        except (TypeError, ValueError):
            run_number = 0
        if run_number <= 0:
            run_number = fallback_start + i
        msg += f"\n第{run_number}世 | {log.get('time', '未知')}\n"
        msg += f"结局：【{log.get('name', '未知')}】 评分：{log.get('score', 0)}分\n"

    msg += (
        f"\n累计前世：{total_runs}次\n"
        f"最佳结局：{state.get('best_ending', '无')}（{state.get('best_score', 0)}分）"
    )

    await handle_send(bot, event, msg, md_type="前尘", k1="再来", v1="前尘往事", k2="排行", v2="前尘排行", k3="帮助", v3="前尘帮助")
    await past_memory_cmd.finish()


# ═══ 前尘排行 ═══
@past_rank_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await past_rank_cmd.finish()

    ranking = past_life_limit.public_rank_snapshot(30)

    if not ranking["has_scores"]:
        msg = "暂无前尘排行数据！快去开启你的前世回忆吧！"
        await handle_send(bot, event, msg)
        await past_rank_cmd.finish()

    rank_msg = "【前尘排行榜】\n"
    rank_msg += "排名 | 道号 | 前世评分 | 最佳结局\n"

    for i, user_name, score, best_ending in ranking["rows"]:
        rank_msg += f"第{i}位 | {user_name} | {score}分 | {best_ending}\n"

    await handle_send(bot, event, rank_msg)
    await past_rank_cmd.finish()

@reset_past_life_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("重置前尘")
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    text = args.extract_plain_text().strip()

    if _is_reset_help(text):
        await handle_send(
            bot, event,
            "用法：\n"
            "重置前尘（重置所有用户，保留历史）\n"
            "重置前尘 all\n"
            "重置前尘 all 全清（清空所有历史）\n"
            "重置前尘 道号\n"
            "重置前尘 @某人\n"
            "重置前尘 道号 全清（清空历史）"
        )
        return

    # 是否全清
    clear_history = _has_clear_history_token(text)
    event_id = _stable_event_id(event)

    if _is_reset_all(text):
        pending = past_life_application.reset_all_pending()
        if pending is not None and pending.clear_history != clear_history:
            pending_mode = "全清" if pending.clear_history else "保留历史"
            await handle_send(
                bot,
                event,
                f"已有未完成的全服前尘重置任务（{pending_mode}），请先续跑完成。",
            )
            return
        operation_id = (
            pending.operation_id
            if pending is not None
            else f"past-life-reset-all:{event_id}"
        )
        try:
            result = pending or past_life_application.reset_all_create(
                operation_id=operation_id,
                user_id=str(getattr(event, "user_id", "admin")),
                clear_history=clear_history,
            )
        except DomainError as exc:
            if exc.code not in {
                "past_life_reset_freeze_operation_write_rejected",
                "past_life_reset_freeze_target_write_rejected",
            }:
                raise
            await handle_send(
                bot, event,
                f"全服前尘重置名单保存被拒绝（原因：{exc.details['reason']}；主体：{exc.details['subject']}）。",
            )
            return
        if not result.succeeded:
            message = (
                "前尘数据尚未就绪，请检查启动迁移。"
                if result.status == "schema_missing"
                else "已有不同模式的全服前尘重置任务正在执行，本次未创建新任务。"
            )
            await handle_send(bot, event, message)
            return
        operation_id = result.operation_id
        try:
            while not result.complete:
                result = past_life_application.reset_all_batch(
                    operation_id=operation_id,
                    user_id=str(getattr(event, "user_id", "admin")),
                    batch_size=500,
                )
                await asyncio.sleep(0)
        except (MatcherException, ProcessException):
            raise
        except Exception as exc:
            failure = report_exception("全服前尘重置", exc, event=event)
            progress = past_life_application.reset_all_pending() or result
            await handle_send(
                bot,
                event,
                f"{failure}\n全服前尘重置暂时中断，已保存进度 "
                f"{progress.processed}/{progress.total}，再次执行同模式命令可续跑。",
            )
            return
        mode = "（已清空历史）" if clear_history else "（保留历史）"
        if clear_history:
            process_read_cache.invalidate_snapshot_database(_paths.player_db)
        await handle_send(
            bot,
            event,
            f"已重置所有用户的前尘状态，共{result.total}条记录，"
            f"成功{result.applied}，冲突{result.conflicted}，缺失{result.missing} {mode}",
        )
        return

    # 先尝试@目标
    target_user = None
    qq = get_at_user_id(args)
    if qq:
        target_user = _sql_message().get_user_info_with_id(qq)

    # 没@就按道号
    if not target_user:
        target_name = _get_reset_target_name(text)
        if target_name:
            target_user = _sql_message().get_user_info_with_name(target_name)

    if not target_user:
        await handle_send(bot, event, "未找到目标用户（请@或输入正确道号）")
        return

    operation_id = f"past-life-reset-one:{event_id}"
    outcome = past_life_application.reset_one(
        operation_id=operation_id,
        user_id=str(target_user["user_id"]),
        clear_history=clear_history,
    )
    result_data = dict(outcome.data or {})
    result_data.setdefault("status", "duplicate" if outcome.replayed else outcome.status)
    result_data["succeeded"] = outcome.ok
    result = _LegacyResult(result_data)
    if not result.succeeded:
        message = (
            "前尘数据尚未就绪，请检查启动迁移。"
            if result.status == "schema_missing"
            else "前尘重置 operation 冲突，本次未修改状态。"
        )
        await handle_send(bot, event, message)
        return
    if clear_history:
        process_read_cache.invalidate_snapshot_database(_paths.player_db)
    mode = "（已清空历史）" if clear_history else "（保留历史）"
    msg = f"已重置 {target_user['user_name']} 的前尘状态 {mode}"
    if result.status == "duplicate":
        msg += "\n该重置请求已经处理，无需重复提交。"
    await handle_send(bot, event, msg)


# ═══ 工具函数 ═══
def _stable_event_id(event):
    direct = str(
        getattr(event, "message_id", "") or getattr(event, "id", "") or ""
    ).strip()
    if direct:
        return direct

    values = [event.__class__.__module__, event.__class__.__qualname__]
    for name in ("time", "timestamp", "user_id", "group_id", "message", "raw_message"):
        values.append(str(getattr(event, name, "") or ""))
    for method_name in ("get_user_id", "get_session_id", "get_event_description"):
        method = getattr(event, method_name, None)
        if callable(method):
            try:
                values.append(str(method()))
            except Exception:
                values.append("")
    return hashlib.sha256("\x1f".join(values).encode("utf-8")).hexdigest()[:24]


def _split_reset_tokens(text: str):
    return [part.strip() for part in text.split() if part.strip()]


def _is_reset_help(text: str):
    parts = _split_reset_tokens(text)
    return bool(parts) and all(part.lower() in PAST_LIFE_RESET_HELP_TOKENS for part in parts)


def _has_clear_history_token(text: str):
    parts = _split_reset_tokens(text)
    return any(part in PAST_LIFE_RESET_CLEAR_TOKENS for part in parts) or "全清" in text


def _get_reset_target_name(text: str):
    for part in _split_reset_tokens(text):
        if part in PAST_LIFE_RESET_CLEAR_TOKENS:
            continue
        return part.lstrip("@＠")
    return ""


def _is_reset_all(text: str):
    parts = _split_reset_tokens(text)
    if not parts:
        return True

    meaningful_parts = [
        part for part in parts
        if part not in PAST_LIFE_RESET_CLEAR_TOKENS
    ]
    if not meaningful_parts:
        return True

    return any(part.lower() in PAST_LIFE_RESET_ALL_TOKENS for part in meaningful_parts)
