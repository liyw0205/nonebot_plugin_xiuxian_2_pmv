from dataclasses import dataclass

from ...core.errors import DomainError


def require_cultivation_write(cursor, reason: str) -> None:
    if cursor.rowcount != 1:
        raise DomainError(reason, "cultivation write count mismatch",
                          {"reason": reason, "subject": "actor"})


@dataclass(frozen=True)
class BuffOperation:
    operation_id: str
    user_id: str

    def validate(self) -> None:
        if not self.operation_id or not self.user_id:
            raise ValueError("operation_id and user_id are required")


__all__ = ["BuffOperation"]
