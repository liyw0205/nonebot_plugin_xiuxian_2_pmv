from __future__ import annotations

from collections import defaultdict
from typing import Any

from ...infrastructure.random_source import SystemRandom


class MessageSequenceStrategy:
    """Generate monotonic per-account, scene and target message sequences."""

    def __init__(self, random_source: Any | None = None) -> None:
        self.random = random_source or SystemRandom()
        self._values: dict[tuple[str, str, str], int] = defaultdict(
            lambda: self.random.randint(1000, 900000)
        )

    def next(self, account_id: str, scene: str, target_id: str) -> int:
        key = (str(account_id), str(scene), str(target_id))
        value = self._values[key] + self.random.randint(1, 3)
        if value > 1_000_000:
            value = self.random.randint(1000, 10000)
        self._values[key] = value
        return value


__all__ = ["MessageSequenceStrategy"]
