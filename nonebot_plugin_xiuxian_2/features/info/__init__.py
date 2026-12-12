"""Player information feature boundary."""

from .application import InfoApplication
from .activity_application import PlayerActivityApplication
from .activity_repository import PlayerActivitySqlRepository
from .attribute_application import PlayerAttributeApplication
from .profile_application import PlayerProfileApplication
from .profile_repository import (
    MAX_USER_SEARCH_QUERY_CHARS,
    MAX_USER_SEARCH_RESULTS,
    PlayerProfileSqlRepository,
)


def __getattr__(name):
    if name == "FEATURE":
        from .manifest import FEATURE

        return FEATURE
    raise AttributeError(name)


__all__ = [
    "InfoApplication",
    "PlayerActivityApplication",
    "PlayerActivitySqlRepository",
    "PlayerAttributeApplication",
    "PlayerProfileApplication",
    "PlayerProfileSqlRepository",
    "MAX_USER_SEARCH_QUERY_CHARS",
    "MAX_USER_SEARCH_RESULTS",
    "FEATURE",
]
