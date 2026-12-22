"""Compatibility shims retained until their callers have migrated."""

from importlib import import_module
from typing import Any

_EXPORTS = {
    "compatibility_hits": ".commands",
    "forward_daily_fortune": ".commands",
    "record_compatibility_hit": ".commands",
    "CompatibilityReleaseGate": ".release_gate",
    "ReleaseGateReport": ".release_gate",
    "SignInResult": ".sign_in",
    "SignInService": ".sign_in",
    "StoneGiftResult": ".stone_gift",
    "StoneGiftService": ".stone_gift",
}


def __getattr__(name: str) -> Any:
    module_name = _EXPORTS.get(name)
    if module_name is None:
        raise AttributeError(name)
    value = getattr(import_module(module_name, __name__), name)
    globals()[name] = value
    return value

__all__ = [
    "SignInResult",
    "SignInService",
    "StoneGiftResult",
    "StoneGiftService",
    "compatibility_hits",
    "CompatibilityReleaseGate",
    "forward_daily_fortune",
    "record_compatibility_hit",
    "ReleaseGateReport",
]
