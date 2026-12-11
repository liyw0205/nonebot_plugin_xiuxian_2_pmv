from __future__ import annotations

from collections.abc import Callable
from typing import Any

from ...core.result import ReplyPlan
from ...infrastructure.messaging import MessageGatewayAdapter
from ...infrastructure.scheduler.background_jobs import spawn_background_job
from .context import context_from_event
from .message_helpers import handle_send


async def spawn_admin_job(
    bot: Any,
    event: Any,
    *,
    job_key: str,
    start_msg: str,
    work: Callable[[], Any],
    done_msg: Callable[[Any], str],
    fail_prefix: str = "后台任务失败",
) -> bool:
    """Bind a legacy command event at the adapter boundary, then schedule neutrally."""

    command_context = context_from_event(event, bot=bot)
    context = command_context.to_platform_context()

    async def send(_context: Any, reply: ReplyPlan) -> Any:
        return await handle_send(bot, event, reply.content)

    gateway = MessageGatewayAdapter(send, propagate_errors=True)
    return await spawn_background_job(
        gateway,
        context,
        job_key=job_key,
        start_msg=start_msg,
        work=work,
        done_msg=done_msg,
        fail_prefix=fail_prefix,
    )


__all__ = ["spawn_admin_job"]
