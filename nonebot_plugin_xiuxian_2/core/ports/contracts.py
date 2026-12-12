from __future__ import annotations

from collections.abc import Callable, Mapping
from contextlib import AbstractContextManager
from datetime import datetime
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any, Protocol, TypeVar

from ..result import DeliveryResult, ReplyPlan


@dataclass(frozen=True)
class CommandContext:
    """Normalized message identity without a framework event or bot object."""

    platform: str
    scene: str
    user_id: str | None = None
    group_id: str | None = None
    channel_id: str | None = None
    account_id: str | None = None
    message_id: str | None = None
    reply_to_message_id: str | None = None
    event_id: str | None = None
    extensions: Mapping[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "extensions", MappingProxyType(dict(self.extensions)))


# Retain the first-pass name while callers migrate to the neutral contract name.
PlatformContext = CommandContext


@dataclass(frozen=True)
class PlatformCapabilities:
    """Capabilities reported by one platform/account adapter."""

    platform: str
    features: frozenset[str] = frozenset()

    def __post_init__(self) -> None:
        object.__setattr__(self, "features", frozenset(self.features))

    def supports(self, feature: str) -> bool:
        return str(feature) in self.features


class Clock(Protocol):
    def now(self) -> datetime: ...


class RandomSource(Protocol):
    def random(self) -> float: ...

    def randint(self, start: int, end: int) -> int: ...


class IdGenerator(Protocol):
    def new_id(self) -> str: ...


class MessageGateway(Protocol):
    async def send(self, context: CommandContext, reply: ReplyPlan) -> DeliveryResult: ...


class ConfigProvider(Protocol):
    def get(self, key: str, default: Any = None) -> Any: ...


class LifecyclePort(Protocol):
    async def start(self) -> Any: ...

    async def shutdown(self) -> Any: ...


class JobScheduler(Protocol):
    def schedule(
        self,
        job_id: str,
        callback: Callable[..., Any],
        *,
        trigger: Mapping[str, Any],
    ) -> Any: ...

    def remove(self, job_id: str) -> bool: ...


T = TypeVar("T")


class Repository(Protocol[T]):
    def get(self, identifier: str) -> T | None: ...


class UnitOfWork(AbstractContextManager["UnitOfWork"], Protocol):
    """Transaction boundary shared by application use cases."""

    def __enter__(self) -> "UnitOfWork": ...

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> bool | None: ...

    def execute(self, sql: str, params: Any = None) -> Any: ...

    def query_one(self, sql: str, params: Any = None) -> Mapping[str, Any] | None: ...

    def query_all(self, sql: str, params: Any = None) -> list[Mapping[str, Any]]: ...


class OperationLedgerPort(Protocol):
    def begin(self, uow: UnitOfWork, operation_id: str, action: str, payload: Any) -> Any: ...

    def finish(self, uow: UnitOfWork, outcome: Any) -> None: ...


__all__ = [
    "Clock",
    "CommandContext",
    "ConfigProvider",
    "IdGenerator",
    "JobScheduler",
    "LifecyclePort",
    "MessageGateway",
    "RandomSource",
    "Repository",
    "PlatformCapabilities",
    "PlatformContext",
    "UnitOfWork",
    "OperationLedgerPort",
]
