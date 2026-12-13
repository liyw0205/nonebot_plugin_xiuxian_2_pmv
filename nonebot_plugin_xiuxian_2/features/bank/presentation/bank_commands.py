"""Compatibility exports for the bank feature's NoneBot command entrypoint."""

from ....adapters.nonebot.bank import (
    BANKLEVEL,
    bank,
    bank_,
    bank_command_application,
    execute,
    send,
)
from ..command_service import BANK_HELP


__bank_help__ = BANK_HELP


def savef(user_id, data):
    from ....compatibility.legacy_bank_account_storage import savef as legacy_savef

    return legacy_savef(user_id, data)


__all__ = [
    "BANKLEVEL", "__bank_help__", "bank", "bank_", "bank_command_application",
    "execute", "savef", "send",
]
