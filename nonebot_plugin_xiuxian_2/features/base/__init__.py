"""Base feature boundary; pure rules do not initialize the host."""


def __getattr__(name):
    if name == "FEATURE":
        from .manifest import FEATURE

        return FEATURE
    raise AttributeError(name)

__all__ = ["FEATURE"]
