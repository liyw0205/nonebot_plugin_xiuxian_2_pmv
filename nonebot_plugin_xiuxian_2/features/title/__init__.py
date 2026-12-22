"""Titles feature boundary; pure eligibility rules do not initialize a host."""


def __getattr__(name):
    if name in {"TitleApplication", "TitleGrantTargetApplication"}:
        from .application import TitleApplication, TitleGrantTargetApplication

        return {"TitleApplication": TitleApplication, "TitleGrantTargetApplication": TitleGrantTargetApplication}[name]
    if name == "FEATURE":
        from .manifest import FEATURE

        return FEATURE
    raise AttributeError(name)

__all__ = ["TitleApplication", "TitleGrantTargetApplication", "FEATURE"]
