"""Read existing ordinary-training buff inputs without legacy initialization."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from math import isfinite
from pathlib import Path
from typing import Any

from ...core.numeric import as_int_like
from ...infrastructure.database import DatabaseUnitOfWork


@dataclass(frozen=True)
class NormalTrainingInputs:
    status: str
    main_buff_id: int = 0
    main_rate: float = 0.0
    closing_rate: float = 0.0
    blessed_rate: float = 0.0
    reason: str = ""
    subject: str = ""

    @property
    def ok(self) -> bool:
        return self.status == "ready"


class NormalTrainingInputsReader:
    """Project BuffInfo's existing row plus injected main-skill catalog data."""

    def __init__(
        self,
        game_database: str | Path,
        item_data_provider: Callable[[int], Mapping[str, Any] | None],
    ) -> None:
        self.game_database = Path(game_database)
        self.item_data_provider = item_data_provider

    def read(self, user_id: str) -> NormalTrainingInputs:
        user_id = str(user_id).strip()
        if not user_id:
            return NormalTrainingInputs("user_missing", reason="user_missing", subject="actor")
        if not self.game_database.is_file():
            return NormalTrainingInputs("schema_missing", reason="game_database_missing", subject="game_db")

        with DatabaseUnitOfWork(
            self.game_database, read_only=True, require_exists=True
        ) as uow:
            row = uow.query_one(
                "SELECT user_id,main_buff,blessed_spot FROM BuffInfo WHERE user_id=? "
                "ORDER BY rowid ASC LIMIT 1",
                (user_id,),
            )
        if row is None:
            return NormalTrainingInputs("ready")

        main_buff_id = max(0, as_int_like(row["main_buff"], default=0))
        blessed_level = max(0, as_int_like(row["blessed_spot"], default=0))

        main_rate = closing_rate = 0.0
        if main_buff_id:
            item = self.item_data_provider(main_buff_id)
            if item is not None:
                try:
                    main_rate = float(item.get("ratebuff", 0) or 0)
                    closing_rate = float(item.get("clo_exp", 0) or 0)
                except (TypeError, ValueError, OverflowError):
                    main_rate = closing_rate = 0.0
                if not isfinite(main_rate) or not isfinite(closing_rate):
                    main_rate = closing_rate = 0.0

        return NormalTrainingInputs(
            "ready", main_buff_id, main_rate, closing_rate, blessed_level * 0.5,
        )


__all__ = ["NormalTrainingInputs", "NormalTrainingInputsReader"]
