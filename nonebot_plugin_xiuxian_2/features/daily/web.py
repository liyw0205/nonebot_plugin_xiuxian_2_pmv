from __future__ import annotations

from typing import Any


def blueprint(application: Any, *, permission: Any):
    """Daily commands have no dedicated HTTP routes."""
    return None


__all__ = ["blueprint"]
