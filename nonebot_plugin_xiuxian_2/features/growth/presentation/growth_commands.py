"""Compatibility plugin entry; NoneBot matchers are owned by the adapter."""

from ....adapters.nonebot.growth import (
    claim,
    claim_,
    execute,
    help_,
    help_command,
    send,
    status,
    status_,
)


__all__ = ["claim", "claim_", "execute", "help_", "help_command", "send", "status", "status_"]
