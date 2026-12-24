from __future__ import annotations

from typing import Any


def blueprint(application: Any, *, permission: Any):
    """This slice currently exposes commands only, without independent HTTP routes."""
    return None


__all__ = ["blueprint"]
