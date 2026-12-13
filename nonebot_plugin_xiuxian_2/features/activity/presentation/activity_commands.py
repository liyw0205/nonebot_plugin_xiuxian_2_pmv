"""Compatibility exports for the activity feature's NoneBot entrypoints."""

from ....adapters.nonebot.activity_mutations import (
    activity_application,
    activity_boss_atk_cmd,
    activity_boss_claim_cmd,
    activity_buy_cmd,
    activity_claim_cmd,
    activity_close_cmd,
    activity_community_claim_cmd,
    activity_exchange_cmd,
    activity_lottery_cmd,
    activity_open_cmd,
    activity_pass_claim_cmd,
    activity_rank_claim_cmd,
    activity_sign_cmd,
    activity_stage_claim_cmd,
    activity_synthesis_cmd,
    activity_task_claim_cmd,
    execute as execute_mutation,
    send as send_mutation,
)
from ....adapters.nonebot.activity_queries import (
    activity_bag_cmd,
    activity_boss_cmd,
    activity_boss_rank_cmd,
    activity_center_cmd,
    activity_community_cmd,
    activity_gameplay_cmd,
    activity_help_cmd,
    activity_info_cmd,
    activity_manage_cmd,
    activity_pass_cmd,
    activity_points_cmd,
    activity_rank_cmd,
    activity_rewards_cmd,
    activity_shop_cmd,
    activity_stage_cmd,
    activity_tasks_cmd,
)
from ....adapters.nonebot.command_guard import result_failure
from ....adapters.nonebot.player_checks import check_user
from ..service import (
    build_activity_points_text,
    build_activity_shop_text,
    build_collect_bag_text,
)


async def _ensure_user(event) -> tuple[bool, dict | None, str]:
    is_user, user_info, message = check_user(event)
    return is_user, user_info, message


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
    if ok:
        return text
    reason = str(data.get("reason") or "").strip()
    if not reason:
        return f"{action}：{text}"
    return result_failure(action, data, messages={reason: text})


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


__all__ = [
    "ACTIVITY_HELP", "ACTIVITY_MANAGE_HELP", "_activity_action_reply",
    "_ensure_user", "_run_activity_action", "activity_application", "activity_bag_cmd",
    "activity_boss_atk_cmd", "activity_boss_claim_cmd", "activity_boss_cmd", "activity_boss_rank_cmd",
    "activity_buy_cmd", "activity_center_cmd", "activity_claim_cmd", "activity_close_cmd",
    "activity_community_claim_cmd", "activity_community_cmd", "activity_exchange_cmd",
    "activity_gameplay_cmd", "activity_help_cmd", "activity_info_cmd", "activity_lottery_cmd",
    "activity_manage_cmd", "activity_open_cmd", "activity_pass_claim_cmd", "activity_pass_cmd",
    "activity_points_cmd", "activity_rank_claim_cmd", "activity_rank_cmd", "activity_rewards_cmd",
    "activity_shop_cmd", "activity_sign_cmd", "activity_stage_claim_cmd", "activity_stage_cmd",
    "activity_synthesis_cmd", "activity_task_claim_cmd", "activity_tasks_cmd", "execute_mutation",
    "send_mutation", "build_activity_points_text", "build_activity_shop_text",
    "build_collect_bag_text",
]
