"""Read-only presentation helper that applies equipped skin copy to a message.

Effects decorate player-visible wording and icons only.  They never rewrite
numeric values or change business state.  Supported effect keys:

- ``title_label``: replaces the label of the first non-empty title/field line
  (for example ``道号: 张三`` -> ``🐉 祥龙献瑞 · 张三`` when title_label is set and
  ``replace_first_line`` is enabled, or ``**日常中心**`` -> ``**🏮 元宵清单**``).
- ``replacements``: plain phrase replacements inside the body.
- ``line_icons``: mapping of field labels to icons; supports both ``标签: 值`` and
  ``标签\\n> 值`` layouts without touching the value portion.
- ``header`` / ``footer`` / ``poem``: header line, footer line and a poetic motto.
"""

from __future__ import annotations

import logging
import re
from typing import Any, Mapping

from ...paths import get_paths
from .application import SkinApplication
from .data import CATEGORY_NAMES

_logger = logging.getLogger(__name__)


def _decorate_title_line(line: str, title_label: str) -> str:
    stripped = line.strip()
    # Markdown bold heading such as **日常中心**
    if stripped.startswith("**") and stripped.endswith("**") and len(stripped) > 4:
        inner = stripped[2:-2]
        return line.replace(inner, title_label, 1)
    # Heading with emoji or bracket already present: append theme name once.
    if stripped.startswith("【") and "】" in stripped:
        end = stripped.index("】")
        return line.replace(stripped[1:end], title_label, 1)
    return line


def apply_skin_effect(effect: Mapping[str, Any] | None, text: str) -> str:
    if not effect:
        return text
    result = str(text)
    title_label = str(effect.get("title_label") or "").strip()
    if title_label:
        lines = result.split("\n")
        for index, line in enumerate(lines):
            if not line.strip():
                continue
            # Keep first field label intact for info blocks (道号: ...), decorate headings only.
            if ":" in line or "：" in line:
                break
            lines[index] = _decorate_title_line(line, title_label)
            break
        result = "\n".join(lines)

    replacements = effect.get("replacements") or {}
    if isinstance(replacements, Mapping):
        for old, new in replacements.items():
            old_text, new_text = str(old), str(new)
            if old_text and old_text in result:
                result = result.replace(old_text, new_text)

    line_icons = effect.get("line_icons") or {}
    if isinstance(line_icons, Mapping) and line_icons:
        decorated: list[str] = []
        for line in result.split("\n"):
            stripped = line.strip()
            # "标签: 值" or "标签：值" — put icon before label only when not already there.
            matched = False
            for label, icon in line_icons.items():
                label_s = str(label).strip()
                icon_s = str(icon).strip()
                if stripped.startswith(f"{label_s}:") or stripped.startswith(f"{label_s}："):
                    leading = line[: len(line) - len(line.lstrip())]
                    decorated.append(f"{leading}{icon_s} {line.lstrip()}")
                    matched = True
                    break
                # Standalone label line followed by "> value" in next line.
                if stripped == label_s:
                    leading = line[: len(line) - len(line.lstrip())]
                    decorated.append(f"{leading}{icon_s} {label_s}")
                    matched = True
                    break
            if not matched:
                decorated.append(line)
        result = "\n".join(decorated)

    header = str(effect.get("header") or "").strip()
    footer = str(effect.get("footer") or "").strip()
    poem = str(effect.get("poem") or "").strip()
    tail = "\n".join(part for part in (poem, footer) if part)
    if header and not result.startswith(header):
        result = f"{header}\n{result}" if result else header
    if tail and not result.endswith(tail):
        result = f"{result}\n{tail}" if result else tail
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
