from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any, Mapping, Protocol, Sequence


CLAIM_SOURCES = ("tasks", "sect_weekly", "pet_travel", "activity", "demon_reward")
STEP_STATES = frozenset({"applied", "already_claimed", "rejected", "retryable"})
TERMINAL_STEPS = STEP_STATES - {"retryable"}


def encode(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


@dataclass(frozen=True)
class DailyActor:
    namespace: str
    user_id: str

    def __post_init__(self) -> None:
        if not self.namespace.strip() or not self.user_id.strip():
            raise ValueError("namespace and resolved character are required")


@dataclass(frozen=True)
class PreparedClaim:
    source_key: str
    instance_key: str
    payload: Mapping[str, Any]

    def __post_init__(self) -> None:
        if self.source_key not in CLAIM_SOURCES or not self.instance_key.strip():
            raise ValueError("a registered source and stable instance are required")
        encode(dict(self.payload))


@dataclass(frozen=True)
class ClaimStepResult:
    status: str
    data: Mapping[str, Any] = field(default_factory=dict)
    reason: str = ""
    subject: str = ""

    def __post_init__(self) -> None:
        if self.status not in STEP_STATES:
            raise ValueError("invalid daily claim step state")
        if self.status in {"rejected", "retryable"} and (not self.reason or not self.subject):
            raise ValueError("failed steps require their reason and subject")
        encode(dict(self.data))


@dataclass(frozen=True)
class PrepareFailure:
    source_key: str
    reason: str
    subject: str
    reference: str = ""

    def __post_init__(self) -> None:
        if self.source_key not in CLAIM_SOURCES or not self.reason or not self.subject:
            raise ValueError("preparation failure requires source, reason and subject")


@dataclass(frozen=True)
class ClaimBatch:
    operation_id: str
    actor: DailyActor
    scope: str
    status: str
    steps: tuple[dict[str, Any], ...]
    prepare_failures: tuple[PrepareFailure, ...] = ()


class ClaimSource(Protocol):
    def prepare(self, actor: DailyActor) -> Sequence[PreparedClaim]: ...

    def claim(self, actor: DailyActor, operation_id: str, payload: Mapping[str, Any]) -> ClaimStepResult: ...
