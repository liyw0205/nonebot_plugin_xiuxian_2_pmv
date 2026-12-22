"""Buff feature boundary with lazy host assembly."""


def __getattr__(name):
    if name == "FEATURE":
        from .manifest import FEATURE

        return FEATURE
    if name == "ClosingEffectsApplication":
        from .closing_effects_application import ClosingEffectsApplication

        return ClosingEffectsApplication
    raise AttributeError(name)

__all__ = ["FEATURE", "ClosingEffectsApplication"]
