"""Compatibility entry; the NoneBot adapter owns cooperative trial matchers."""

from ....adapters.nonebot.cooperative import (
    execute,
    help_,
    help_command,
    parse,
    scene_for,
    send,
    trial_,
    trial_command,
    withdraw_,
    withdraw_command,
)


__all__ = [
    "execute", "help_", "help_command", "parse", "scene_for", "send", "trial_",
    "trial_command", "withdraw_", "withdraw_command",
]
