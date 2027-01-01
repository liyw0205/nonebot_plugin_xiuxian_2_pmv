"""Data contracts for 流派预设."""

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class GameplayOutcome:
    ok: bool = False
    reason: str = ""
    subject: str = ""
    message: str = ""
    text: str = ""
    data: dict[str, Any] = field(default_factory=dict)

__all__ = ["GameplayOutcome"]
