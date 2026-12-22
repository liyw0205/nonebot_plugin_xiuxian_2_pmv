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


class MessageTransport(Protocol):
    """Host operations required by the infrastructure delivery workflow."""

    def get_chat_scene(self, event: Any) -> str: ...

    def get_group_id(self, event: Any) -> Any: ...

    def get_message_reference_id(self, source: Any) -> str | None: ...

    def get_source_message_id(self, event: Any) -> str: ...

    def get_event_id(self, event: Any) -> str | None: ...

    def get_guild_id(self, event: Any) -> Any: ...

    def get_user_id(self, event: Any) -> Any: ...

    def supports(self, bot: Any, capability: str) -> bool: ...

    def next_message_sequence(self, bot: Any, scene: str, target_id: str) -> int: ...

    def is_sequence_conflict(self, exc: BaseException) -> bool: ...

    def classify_error(self, exc: BaseException) -> tuple[str, bool]: ...

    async def send_group_message(self, bot: Any, *, group_id: Any, message: Any, **kwargs: Any) -> Any: ...

    async def send_private_message(self, bot: Any, *, user_id: Any, message: Any, **kwargs: Any) -> Any: ...

    async def send_channel_message(self, bot: Any, *, channel_id: Any, message: Any, **kwargs: Any) -> Any: ...

    async def send_channel_private_message(self, bot: Any, *, guild_id: Any, message: Any, **kwargs: Any) -> Any: ...

    async def send_event_message(self, bot: Any, *, event: Any, message: Any, **kwargs: Any) -> Any: ...

    def extract_result_message_id(self, result: Any) -> str: ...

    def extract_result_reference_id(self, result: Any) -> str: ...

    def record_send_message(self, bot: Any, **kwargs: Any) -> Any: ...

    def prepare_markdown(
        self, markdown: str, rows: list[list[tuple[str, str]]]
    ) -> tuple[str, list[list[tuple[str, str]]]]: ...

    def build_markdown(self, bot: Any, markdown: str, button_id: str) -> Any: ...

    def build_markdown_keyboard(
        self, bot: Any, markdown: str, rows: list[list[tuple[str, str]]]
    ) -> Any: ...

    def build_media_segment(self, bot: Any, media: Any) -> Any: ...

    def is_audit_exception(self, exc: BaseException) -> bool: ...

    def get_audit_id(self, exc: BaseException) -> str | None: ...

    async def resolve_audit_result(
        self, exc: BaseException, timeout: float
    ) -> tuple[bool, Any]: ...

    def is_audit_passed(self, result: Any) -> bool: ...

    def audit_failure_detail(self, result: Any) -> str: ...

    async def delete_message(
        self,
        bot: Any,
        *,
        scene: str,
        message_id: str,
        group_id: str = "",
        user_id: str = "",
    ) -> Any: ...


class ConfigProvider(Protocol):
    def get(self, key: str, default: Any = None) -> Any: ...


class LifecyclePort(Protocol):
    async def start(self) -> Any: ...

    async def shutdown(self) -> Any: ...


class JobScheduler(Protocol):
    """Schedule by stable ID; trigger['type'] selects interval, cron or date.

    Timing, concurrency and misfire options remain in the trigger mapping.
    Omitted timezone uses the host scheduler's timezone, not a core default.
    """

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
    "MessageTransport",
    "RandomSource",
    "Repository",
    "PlatformCapabilities",
    "PlatformContext",
    "UnitOfWork",
    "OperationLedgerPort",
]
