"""Skin feature boundary; importing it does not initialize a host."""


def __getattr__(name):
    if name == "SkinApplication":
        from .application import SkinApplication

        return SkinApplication
    if name == "FEATURE":
        from .manifest import FEATURE

        return FEATURE
    raise AttributeError(name)


__all__ = ["SkinApplication", "FEATURE"]
