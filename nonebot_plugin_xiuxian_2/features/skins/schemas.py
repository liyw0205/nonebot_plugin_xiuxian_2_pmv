"""Request shapes documented for non-command callers such as activities."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class SkinRequest:
    operation_id: str
    user_id: str
    skin_ref: str

    def validate(self) -> None:
        if not self.operation_id.strip() or not self.user_id.strip() or not self.skin_ref.strip():
            raise ValueError("operation_id, user_id and skin_ref are required")


__all__ = ["SkinRequest"]
