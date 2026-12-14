"""Durable projections for legacy game events."""


def __getattr__(name):
    if name == "FEATURE":
        from .manifest import FEATURE

        return FEATURE
    if name == "GameEventApplication":
        from .application import GameEventApplication

        return GameEventApplication
    if name == "GameEventStatisticsRepository":
        from .statistics import GameEventStatisticsRepository

        return GameEventStatisticsRepository
    raise AttributeError(name)

__all__ = ["FEATURE", "GameEventApplication", "GameEventStatisticsRepository"]
