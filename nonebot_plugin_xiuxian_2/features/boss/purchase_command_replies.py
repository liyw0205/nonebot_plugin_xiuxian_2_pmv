from __future__ import annotations

from typing import Any, Mapping

from ...adapters.nonebot.markdown import build_md_command_link
from ...core.player_reasons import reason_text


def render_boss_purchase_reply(result: Mapping[str, Any]) -> str:
    """Render a purchase result without consulting the live shop or inventory."""
    status = str(result.get("status", "failed"))
    if status not in {"applied", "duplicate"}:
        messages = {
            "invalid_argument": "请输入正确的商品编号和数量。",
            "integral_insufficient": "兑换失败：世界积分不足。",
            "boss_integral_write_rejected": "世界BOSS积分扣除结果保存失败，本次兑换已撤销，请检查后使用同一条指令重试。",
            "boss_weekly_write_rejected": "世界BOSS周限购记录保存失败，本次兑换已撤销，请检查后使用同一条指令重试。",
            "boss_inventory_write_rejected": "世界BOSS兑换物品未能保存到背包，本次兑换已撤销，请检查后使用同一条指令重试。",
            "boss_receipt_write_rejected": "世界BOSS兑换记录保存失败，本次兑换已撤销，请检查后使用同一条指令重试。",
            "limit_reached": "该商品已到限购数量，无法继续兑换。",
            "inventory_full": "该商品持有数量已达上限。",
            "state_changed": "兑换未完成，请查看当前积分和商店限购次数后再试。",
            "user_missing": "未找到道友数据，世界BOSS兑换失败！",
            "schema_missing": "世界积分数据未就绪，请稍后重试。",
            "receipt_invalid": "世界BOSS兑换记录有误，无法确认原结果，请联系管理员核对。",
            "config_invalid": "世界积分商店数据暂不可用，本次未结算。",
            "operation_conflict": "这条指令已用于另一笔兑换，请重新发送指令。",
            "operation_pending": "这笔兑换正在处理，请稍后查询结果，不要重复兑换。",
            "operation_failed": "这笔兑换未完成，请稍后核对结果。",
        }
        message = messages.get(status, "兑换未完成，请联系管理员核对结果后再试。")
        reason = result.get("reason")
        subject = result.get("subject")
        if status == "state_changed":
            message = {
                "boss_integral_changed": "世界积分余额已变化，本次兑换未完成，请查看当前积分后重新兑换。",
                "weekly_purchase_changed": "本周购买数量已变化，本次兑换未完成，请查看商店限购次数后重新兑换。",
            }.get(reason, message)
        if status.endswith("_write_rejected") and reason and subject:
            explanation = reason_text(reason)
            if explanation and reason != status:
                message += f"\n{explanation}"
            if subject != "actor":
                label = {"target": "对方", "receipt": "兑换记录", "operation": "本次兑换"}.get(str(subject), f"玩家【{subject}】")
                message += f"\n需要核对：{label}。"
        return message
    quantity = result.get("quantity")
    if type(quantity) is not int or quantity <= 0:
        return "世界BOSS兑换记录有误，无法确认原结果，请联系管理员核对。"
    item_name = result.get("item_name")
    if not isinstance(item_name, str) or not item_name.strip():
        return "世界BOSS兑换记录有误，无法确认原结果，请联系管理员核对。"
    if result.get("item_id") and not item_name.startswith("未知") and item_name not in {"灵石", "修为", "无"}:
        item_name = build_md_command_link(item_name, f"查看效果 {item_name}")
    message = f"道友成功兑换获得：{item_name}{quantity}个"
    if status == "duplicate" or result.get("replayed"):
        message += "\n这笔兑换已完成，不会重复扣除积分或发放物品。"
    return message


__all__ = ["render_boss_purchase_reply"]
