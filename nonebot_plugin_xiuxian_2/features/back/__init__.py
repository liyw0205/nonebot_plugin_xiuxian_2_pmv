"""Backpack feature boundary; read-only projections need no host bootstrap."""


def __getattr__(name):
    if name == "FEATURE":
        from .manifest import FEATURE

        return FEATURE
    raise AttributeError(name)

__all__ = ["FEATURE"]
