"""Explicit ordinary-breakthrough inputs; no host or catalog initialization."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from math import isfinite
from pathlib import Path
import sqlite3
from typing import Any

from ...core.errors import DomainError
from ...core.numeric import as_int_like, compute_fate_root_rate


@dataclass(frozen=True)
class DirectBreakthroughInputs:
    status: str
    main_buff_id: int = 0
    main_rate: float = 0.0
    exp_buff: float = 0.0
    message: str = ""
    reason: str = ""
    subject: str = ""

    @property
    def ok(self) -> bool:
        return self.status == "ready"


class DirectBreakthroughInputsReader:
    def __init__(self, game_database: str | Path,
                 item_data_provider: Callable[[int], Mapping[str, Any] | None]) -> None:
        self.game_database = Path(game_database)
        self.item_data_provider = item_data_provider

    def read(self, user_id: str) -> DirectBreakthroughInputs:
        from ...infrastructure.database import DatabaseUnitOfWork

        owner = str(user_id or "").strip()
        if not owner:
            return DirectBreakthroughInputs("rejected", reason="user_missing", subject="actor")
        if not self.game_database.is_file():
            return DirectBreakthroughInputs("rejected", reason="game_database_missing", subject="game_db")
        try:
            with DatabaseUnitOfWork(self.game_database, read_only=True, require_exists=True) as uow:
                columns = {row["name"] for row in uow.query_all("PRAGMA table_info(BuffInfo)")}
                if not {"user_id", "main_buff"} <= columns:
                    return DirectBreakthroughInputs(
                        "rejected", reason="breakthrough_buff_schema_missing", subject="BuffInfo",
                    )
                row = uow.query_one(
                    "SELECT main_buff FROM BuffInfo WHERE user_id=? ORDER BY rowid LIMIT 1", (owner,),
                )
        except sqlite3.Error as exc:
            raise DomainError(
                "breakthrough_inputs_read_failed", "breakthrough inputs could not be read",
                {"reason": "breakthrough_inputs_read_failed", "subject": "BuffInfo"},
            ) from exc
        if row is None:
            return DirectBreakthroughInputs("rejected", reason="breakthrough_buff_info_missing", subject=owner)
        buff_id = as_int_like(row["main_buff"], default=-1)
        if buff_id < 0:
            return DirectBreakthroughInputs("rejected", reason="breakthrough_main_buff_invalid", subject=owner)
        if buff_id == 0:
            return DirectBreakthroughInputs("ready")
        item = self.item_data_provider(buff_id)
        if item is None:
            return DirectBreakthroughInputs(
                "rejected", buff_id, reason="breakthrough_main_buff_catalog_missing", subject=str(buff_id),
            )
        try:
            main_rate, exp_buff = float(item["number"]), float(item["exp_buff"])
            if not isfinite(main_rate) or not isfinite(exp_buff) or not 0 <= exp_buff <= 1:
                raise ValueError("invalid breakthrough skill values")
        except (KeyError, TypeError, ValueError, OverflowError):
            return DirectBreakthroughInputs(
                "rejected", buff_id, reason="breakthrough_main_buff_data_invalid", subject=str(buff_id),
            )
        return DirectBreakthroughInputs("ready", buff_id, main_rate, exp_buff)


def check_direct_breakthrough_preconditions(
    *, level: str, elapsed_seconds: int | None, cooldown_minutes: Any,
    tribulation_levels: Sequence[str], tribulation_min_level: str,
) -> DirectBreakthroughInputs:
    """Check a host-resolved cooldown first, then the configured tribulation gate.

    ``None`` means no persisted cooldown. The caller resolves legacy timestamp
    formats using its explicit clock/timezone; no stamina or receipt is written.
    A stored receipt must be replayed before this check or the buff reader.
    """
    try:
        duration = float(cooldown_minutes)
        if not isfinite(duration) or duration < 0:
            raise ValueError("invalid cooldown")
        if elapsed_seconds is not None:
            elapsed_seconds = max(0, int(elapsed_seconds))
            if elapsed_seconds < duration * 60:
                remaining = duration - (elapsed_seconds // 60)
                return DirectBreakthroughInputs(
                    "rejected", message=f"**突破**\n---\n⏳ 冷却中，还需{remaining:g}分钟",
                    reason="breakthrough_cooldown", subject="level_up_cd",
                )
    except (TypeError, ValueError, OverflowError):
        return DirectBreakthroughInputs(
            "rejected", reason="breakthrough_config_invalid", subject="level_up_cd",
        )
    if str(level).endswith("圆满"):
        try:
            required = tribulation_levels.index(level) >= tribulation_levels.index(tribulation_min_level)
        except ValueError:
            return DirectBreakthroughInputs(
                "rejected", reason="breakthrough_config_invalid", subject="tribulation_min_level",
            )
        if required:
            return DirectBreakthroughInputs(
                "rejected", message=f"道友当前境界{level}需要渡劫才能突破，请使用【渡劫】指令！",
                reason="tribulation_required", subject="realm",
            )
    return DirectBreakthroughInputs("ready")


def direct_breakthrough_root_rate(
    snapshot: Mapping[str, Any], root_data: Mapping[str, Mapping[str, Any]], *,
    fate_root_calculator: Callable[..., float] = compute_fate_root_rate,
) -> float:
    root_type = snapshot["root_type"]
    if root_type == "命运道果":
        return fate_root_calculator(
            snapshot.get("root_level", 0), root_data["永恒道果"]["type_speeds"],
            root_data[root_type]["type_speeds"],
        )
    return root_data[root_type]["type_speeds"]
