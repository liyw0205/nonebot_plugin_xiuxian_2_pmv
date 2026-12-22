"""Isolated best effort delivery for committed dungeon team invitations."""

import logging

from nonebot.exception import MatcherException, ProcessException

from ...infrastructure.messaging.delivery import delivery_service


logger = logging.getLogger(__name__)


async def notify_invitee(bot, target_id: str, message: str) -> None:
    try:
        await delivery_service.send_to_user(bot, target_id, message)
    except (MatcherException, ProcessException):
        raise
    except Exception:
        logger.warning("私聊通知被邀请者失败", exc_info=True)


__all__ = ["notify_invitee"]
