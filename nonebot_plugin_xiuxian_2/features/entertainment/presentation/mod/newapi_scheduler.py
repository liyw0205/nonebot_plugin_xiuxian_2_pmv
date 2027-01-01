"""NewAPI 自动签到辅助逻辑（定时任务与指令已下架，函数保留用于内部兼容调用与测试）。"""
from __future__ import annotations

from .....adapters.nonebot.framework import require
from .....adapters.nonebot.framework import logger

from .newapi_commands import run_scheduled_auto_checkins



async def newapi_auto_checkin_daily():
    try:
        n = await run_scheduled_auto_checkins()
        logger.opt(colors=True).info(
            f"<green>NewAPI 自动签到完成，共处理 {n} 个账号</green>"
        )
    except Exception as e:
        logger.opt(colors=True).error(f"<red>NewAPI 自动签到失败：{e}</red>")
        raise
