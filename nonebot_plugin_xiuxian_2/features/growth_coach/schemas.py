"""Data contracts for 成长建议."""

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
