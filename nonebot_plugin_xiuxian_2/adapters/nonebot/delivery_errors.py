from __future__ import annotations

from ...infrastructure.messaging.reliability import (
    DeliveryErrorKind,
    classify_delivery_error,
)


def _exception_code(exc: BaseException) -> int | None:
    for name in ("code", "retcode", "status_code"):
        try:
            value = getattr(exc, name, None)
            if value is not None:
                return int(value)
        except (TypeError, ValueError):
            continue
    return None


def is_msg_seq_conflict(exc: BaseException) -> bool:
    code = _exception_code(exc)
    text = str(exc).lower()
    return code == 40054005 or any(
        marker in text for marker in ("40054005", "消息被去重", "msgseq", "msg_seq")
    )


def is_passive_reply_limit(exc: BaseException) -> bool:
    code = _exception_code(exc)
    text = str(exc)
    return code == 40034128 or "40034128" in text or (
        "被动回复" in text and "超过" in text
    )


def is_bot_not_group_member(exc: BaseException) -> bool:
    current: BaseException | None = exc
    for _ in range(4):
        if current is None:
            break
        code = _exception_code(current)
        text = str(current)
        if code == 11293 or "11293" in text or "机器人非群成员" in text or (
            "非群成员" in text and "机器人" in text
        ):
            return True
        current = current.__cause__ or getattr(current, "cause", None)
    return False


def classify_nonebot_delivery_error(
    exc: BaseException,
) -> tuple[DeliveryErrorKind, bool]:
    if is_passive_reply_limit(exc):
        return "rate_limited", False
    if is_bot_not_group_member(exc):
        return "unauthorized", False
    return classify_delivery_error(exc)


def is_qq_bot_not_group_member(exc: BaseException) -> bool:
    return is_bot_not_group_member(exc)


__all__ = [
    "classify_nonebot_delivery_error",
    "is_bot_not_group_member",
    "is_qq_bot_not_group_member",
    "is_msg_seq_conflict",
    "is_passive_reply_limit",
]
