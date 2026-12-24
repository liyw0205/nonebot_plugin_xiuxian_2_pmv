"""Read-only presentation helper that applies equipped skin copy to a message.

Existing gameplay commands call :func:`apply_skin_text` on their final player
visible text.  The helper never changes business records or numeric values; it
only swaps configured phrases and adds the skin's emoji header/footer.  When no
skin is equipped (or the skin tables are not ready yet) the original text is
returned unchanged.
"""

from __future__ import annotations

from typing import Any, Mapping

import logging

from ...paths import get_paths
from .application import SkinApplication

_logger = logging.getLogger(__name__)
from .data import CATEGORY_NAMES


def apply_skin_effect(effect: Mapping[str, Any] | None, text: str) -> str:
    if not effect:
        return text
    result = str(text)
    replacements = effect.get("replacements") or {}
    if isinstance(replacements, Mapping):
        for old, new in replacements.items():
            old_text, new_text = str(old), str(new)
            if old_text and old_text in result:
                result = result.replace(old_text, new_text)
    header = str(effect.get("header") or "").strip()
    footer = str(effect.get("footer") or "").strip()
    if header and not result.startswith(header):
        result = f"{header}\n{result}" if result else header
    if footer and not result.endswith(footer):
        result = f"{result}\n{footer}" if result else footer
    return result


def apply_skin_text(user_id: Any, category: str, text: str) -> str:
    if not text or category not in CATEGORY_NAMES:
        return text
    try:
        application = SkinApplication(get_paths().player_db)
        skin = application.equipped_skin(str(user_id), category)
    except Exception as exc:
        _logger.warning("皮肤外观读取失败，本次使用默认文案：%s", type(exc).__name__)
        return text
    if skin is None:
        return text
    effect = skin.effects.get(category)
    return apply_skin_effect(effect, text)


__all__ = ["apply_skin_effect", "apply_skin_text"]
