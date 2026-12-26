"""Read-only presentation helper applying equipped skin copy to player messages.

Cosmetic only: numeric values, item names and player-written names are never
rewritten by ``label_map`` / ``standalone_map`` because label replacements are
anchored to line labels rather than free-text substrings.
"""

from __future__ import annotations

import logging
from typing import Any, Mapping

from ...paths import get_paths
from .application import SkinApplication
from .data import CATEGORY_NAMES

_logger = logging.getLogger(__name__)

SEPARATORS = ("：", ":")


def _split_colon_line(line: str) -> tuple[str, str, str] | None:
    """Return (leading_ws, label, rest_including_sep) for 'label: value' lines."""
    stripped = line.lstrip()
    lead = line[: len(line) - len(stripped)]
    if stripped.startswith(">"):
        # Support compact quoted field rows like `> 标签：值`; keep `> ` in lead so output stays quoted small font.
        after_quote = stripped[1:].lstrip()
        quote_lead_len = len(stripped[1:]) - len(stripped[1:].lstrip())
        lead = lead + ">" + stripped[1:1 + quote_lead_len]
        stripped = after_quote
    if not stripped or stripped.startswith(("*", "【", "---")):
        return None
    sep_positions = [stripped.find(sep) for sep in SEPARATORS if sep in stripped]
    if not sep_positions:
        return None
    pos = min(p for p in sep_positions if p >= 0)
    label = stripped[:pos].strip()
    if not label or len(label) > 24 or "，" in label or "。" in label:
        return None
    sep = "：" if stripped[pos:].startswith("：") else ":"
    # Keep exact spacing between separator and value
    rest = stripped[pos:]
    return lead, label, rest


def apply_skin_effect(effect: Mapping[str, Any] | None, text: str) -> str:
    if not effect:
        return text
    result = str(text)

    title_label = str(effect.get("title_label") or "").strip()
    replacements = {
        str(k): str(v)
        for k, v in (effect.get("replacements") or {}).items()
        if str(k) and str(k) != str(v)
    }
    label_map = {
        str(k).rstrip("：:").strip(): str(v).strip()
        for k, v in (effect.get("label_map") or {}).items()
        if str(k).strip() and str(v).strip()
    }
    standalone_map = {
        str(k).strip(): str(v).strip()
        for k, v in (effect.get("standalone_map") or {}).items()
        if str(k).strip() and str(v).strip()
    }
    # Explicit icons + optional per-category icon palette to auto-decorate every renamed row
    icons: dict[str, str] = {}
    for label, icon in (effect.get("line_icons") or {}).items():
        if str(label).strip() and str(icon).strip():
            icons[str(label).strip()] = str(icon).strip()
    auto_map = effect.get("auto_label_icons") or {}
    if isinstance(auto_map, Mapping):
        for orig_label, icon in auto_map.items():
            key_orig = str(orig_label).rstrip("：:").strip()
            new_label = standalone_map.get(key_orig, label_map.get(key_orig, key_orig))
            if new_label and str(icon).strip():
                icons.setdefault(new_label, str(icon).strip())

    field_value_map = effect.get("field_value_map") or {}
    role_badges = effect.get("role_badges") or {}
    position_fields = set(str(x).strip() for x in (effect.get("position_fields") or ("宗门职位", "道友职位")))
    # Also match renamed position labels to original names for role_badges lookup
    position_new_labels = {standalone_map.get(p, label_map.get(p, p)) for p in position_fields}

    # Pass 1: headings, exact phrase replacements, colon labels and standalone labels
    lines: list[str] = []
    for line in result.split("\n"):
        stripped = line.strip()
        if title_label and stripped and stripped != "---":
            if stripped.startswith("**") and stripped.endswith("**") and len(stripped) > 4:
                inner = stripped[2:-2]
                line = line.replace(inner, title_label, 1)
            elif stripped.startswith("【") and "】" in stripped:
                line = line.replace(stripped[1:stripped.index("】")], title_label, 1)
            # Consume title_label only on first heading-like line
            title_label = ""

        # Exact phrase replacements (safe non-label vocab, longest first)
        for old, new in sorted(replacements.items(), key=lambda kv: len(kv[0]), reverse=True):
            if old in line:
                line = line.replace(old, new)
        stripped = line.strip()
        if not stripped or stripped == "---":
            lines.append(line)
            continue

        kv = _split_colon_line(line)
        if kv is not None:
            lead, label, rest = kv
            new_label = standalone_map.get(label, label_map.get(label, label))
            if new_label in icons and icons[new_label] and not new_label.startswith(icons[new_label]):
                rendered_label = f"{icons[new_label]} {new_label}"
            else:
                rendered_label = new_label
            new_rest = rest
            # field_value_map keyed by original OR current label
            orig_field = label if label in field_value_map else None
            orig_field = label if label in field_value_map else None
            if orig_field is None:
                for k_orig, k_new in label_map.items():
                    if k_new == new_label and k_orig in field_value_map:
                        orig_field = k_orig
                        break
            if orig_field and isinstance(field_value_map.get(orig_field), Mapping):
                val_stripped = rest.lstrip("：: ")
                sep_part = rest[: len(rest) - len(val_stripped)]
                # Replace all matching value phrases within THIS field's value only
                # (never touches other fields, so user/item names outside matching keys stay intact).
                for old_v, new_v in sorted(field_value_map[orig_field].items(), key=lambda kv: len(kv[0]), reverse=True):
                    if old_v and old_v in val_stripped:
                        val_stripped = val_stripped.replace(old_v, new_v)
                new_rest = sep_part + val_stripped            # Role badges on inline position fields (e.g. "宗门职位: 内门弟子")
            if new_label in position_new_labels and isinstance(role_badges, Mapping):
                val_stripped = new_rest.lstrip("：: ")
                for rank_name, binfo in sorted(role_badges.items(), key=lambda kv: len(str(kv[0])), reverse=True):
                    if val_stripped == rank_name or val_stripped.startswith(rank_name + "(") or val_stripped.startswith(rank_name + "（"):
                        badge = str(binfo.get("badge") or "").strip() if isinstance(binfo, Mapping) else str(binfo).strip()
                        themed = str(binfo.get("title") or "").strip() if isinstance(binfo, Mapping) else ""
                        entry = f"{badge} {themed}（{rank_name}）" if (badge and themed) else (f"{badge} {rank_name}" if badge else rank_name)
                        sep_char = "：" if new_rest.lstrip().startswith("：") else ": "
                        new_rest = f"{sep_char} {entry}" if "：" in sep_char else f": {entry}"
                        break
            if orig_field == "宗门储备" or label == "宗门储备":
                # Keep the inventory convention label\n> value for this single inline line too
                inline_sep = "：" if "：" in new_rest else ": "
                val_only = new_rest.split("：", 1)[1] if "：" in new_rest else (new_rest.split(":", 1)[1].strip() if ":" in new_rest else new_rest.strip())
                lines.append(f"{lead}{rendered_label}\n{lead}> {val_only}")
            else:
                lines.append(f"{lead}{rendered_label}{new_rest}")
            continue

        # Standalone label (for `标签\n> 值` blocks)
        if stripped in standalone_map:
            new_label = standalone_map[stripped]
            orig_label = stripped
        elif stripped in label_map:
            new_label = label_map[stripped]
            orig_label = stripped
        else:
            new_label = stripped
            orig_label = None

        icon_str = icons.get(new_label, "")
        # Remember metadata on a parallel index for pass 2
        out_line = f"{icon_str} {new_label}" if icon_str else new_label
        lines.append(out_line)

    # Pass 2: for `> value` lines following standalone labels, apply role_badges and field_value_map
    out_lines = list(lines)
    prev_orig_label = None
    for idx, line in enumerate(out_lines):
        stripped = line.strip()
        if stripped.startswith(">"):
            if prev_orig_label:
                val_stripped = stripped[1:].strip()
                new_val = val_stripped
                if prev_orig_label in position_fields and isinstance(role_badges, Mapping):
                    for rank_name, binfo in role_badges.items():
                        if val_stripped == rank_name:
                            badge = str(binfo.get("badge") or "").strip() if isinstance(binfo, Mapping) else str(binfo).strip()
                            themed = str(binfo.get("title") or "").strip() if isinstance(binfo, Mapping) else ""
                            new_val = f"{badge} {themed}（{rank_name}）" if (badge and themed) else (f"{badge} {rank_name}" if badge else rank_name)
                            break
                if prev_orig_label in field_value_map and isinstance(field_value_map[prev_orig_label], Mapping):
                    for old_v, new_v in sorted(field_value_map[prev_orig_label].items(), key=lambda kv: len(kv[0]), reverse=True):
                        if old_v and old_v in new_val:
                            new_val = new_val.replace(old_v, new_v)
                if new_val != val_stripped:
                    pos = line.index(">")
                    out_lines[idx] = line[:pos + 1] + " " + new_val
            continue
        if not stripped or stripped == "---":
            continue
        # Find which original standalone label this line came from (by matching any mapped value + optional icon)
        matched_orig = None
        for orig, new_l in list(standalone_map.items()) + list(label_map.items()):
            cand = f"{icons[new_l]} {new_l}" if icons.get(new_l) else new_l
            if stripped == cand or stripped == new_l:
                matched_orig = orig
                break
        prev_orig_label = matched_orig

    result = "\n".join(out_lines)

    header = str(effect.get("header") or "").strip()
    footer = str(effect.get("footer") or "").strip()
    poem = str(effect.get("poem") or "").strip()
    tail_parts = [part for part in (poem, footer) if part]
    tail = "\n".join(f"> {part}" for part in tail_parts)
    quoted_header = "\n".join(
        line if line.lstrip().startswith(">") else f"> {line}"
        for line in header.split("\n") if line.strip()
    ) if header else ""
    if quoted_header and not result.startswith(quoted_header):
        # 页头诗句放在主标题之后、正文之前，用 `> ` 小字引用展示，避免抢走标题层级
        first_line, sep, rest = result.partition("\n")
        if first_line.strip().startswith(("**", "【", "#")):
            result = f"{first_line}{sep}{quoted_header}{sep}{rest}" if sep else f"{first_line}\n{quoted_header}"
        else:
            result = f"{quoted_header}\n{result}" if result else quoted_header
    if tail and not result.endswith(tail):
        result = f"{result}\n{tail}" if result else tail
    return result


def equipped_skin_effect(user_id: Any, category: str) -> Mapping[str, Any] | None:
    """Return the raw effect mapping for the user's equipped skin in ``category``."""
    if category not in CATEGORY_NAMES:
        return None
    try:
        from .global_theme import current_skin_database

        application = SkinApplication(current_skin_database())
        skin = application.equipped_skin(str(user_id), category)
    except Exception as exc:
        _logger.warning("皮肤外观读取失败：%s", type(exc).__name__)
        return None
    return dict(skin.effects.get(category)) if skin and category in skin.effects else None


_DAILY_LINE_ICONS = {
    "修仙签到": "📅",
    "灵田状态": "🌾",
    "秘境状态": "🗝️",
    "宗门任务": "📋",
    "宗门丹药": "💊",
    "悬赏令": "🎯",
    "讨伐次数": "👹",
    "双修次数": "☯️",
    "虚神界对决": "🌌",
    "虚神界探索": "🧭",
    "历练状态": "🥾",
    "幻境寻心": "💭",
    "副本状态": "🏰",
}


_DAILY_KEYS_ORDER = (
    "修仙签到", "灵田状态", "秘境状态", "宗门任务", "宗门丹药", "悬赏令",
    "讨伐次数", "双修次数", "虚神界对决", "虚神界探索", "历练状态", "幻境寻心", "副本状态",
)


def apply_daily_skin(effect: Mapping[str, Any] | None, text: str) -> str:
    """Apply themed title, themed line icons and footer; status values stay real."""
    if not effect:
        return text
    # Theme-specific daily icon sequence (stored as ordered list so themes never collapse to a shared set)
    daily_palette = effect.get("daily_icons") or []
    if isinstance(daily_palette, list) and len(daily_palette) >= 13:
        daily_palette = list(daily_palette)[:13]
    else:
        raw_icons = list(dict.fromkeys((effect.get("line_icons") or {}).values()))
        daily_palette = (raw_icons * 3)[:13] if raw_icons else [_DAILY_LINE_ICONS[k] for k in _DAILY_KEYS_ORDER]

    title_label = str(effect.get("title_label") or "").strip()
    out_lines: list[str] = []
    for line in str(text).split("\n"):
        stripped = line.strip()
        if stripped == "日常中心" or stripped == "**日常中心**":
            if title_label:
                out_lines.append(f"**{title_label}**" if stripped.startswith("**") else title_label)
            else:
                out_lines.append(line)
            continue
        if stripped in _DAILY_KEYS_ORDER:
            idx = _DAILY_KEYS_ORDER.index(stripped)
            icon = daily_palette[idx]
            leading = line[: len(line) - len(line.lstrip())]
            out_lines.append(f"{leading}{icon} {stripped}")
            continue
        # New compact quoted row: `> 修仙签到：值` -> `> {icon} 修仙签到：值` (icon after `>` keeps whole line quoted small font)
        if stripped.startswith(">"):
            body = stripped[1:].strip()
            matched_key = next(
                (k for k in _DAILY_KEYS_ORDER if body.startswith(k + "：") or body.startswith(k + ":")),
                None,
            )
            if matched_key is not None:
                rest_val = body[len(matched_key):].lstrip("：: ")
                idx = _DAILY_KEYS_ORDER.index(matched_key)
                icon = daily_palette[idx]
                out_lines.append(f"> {icon} {matched_key}：{rest_val}" if icon else f"> {matched_key}：{rest_val}")
                continue
        out_lines.append(line)
    result = "\n".join(out_lines)
    poem = str(effect.get("poem") or "").strip()
    footer = str(effect.get("footer") or "").strip()
    tail_parts = [p for p in (poem, footer) if p]
    if tail_parts:
        quoted_tail = "\n".join(f"> {t}" for t in tail_parts)
        result = f"{result}\n{quoted_tail}" if result else quoted_tail
    return result


def apply_skin_text(user_id: Any, category: str, text: str) -> str:
    if not text or category not in CATEGORY_NAMES:
        return text
    # Global override (if active and unexpired) temporarily takes precedence over personal skin
    try:
        from .global_theme import global_skin_for_slot

        gskin = global_skin_for_slot(category)
        if gskin is not None and category in gskin.effects:
            effect = gskin.effects[category]
            return apply_daily_skin(effect, text) if category == "日常" else apply_skin_effect(effect, text)
    except Exception as exc:
        _logger.warning("全局主题读取失败，回退个人皮肤：%s", type(exc).__name__)
    effect = equipped_skin_effect(user_id, category)
    if not effect:
        return text
    if category == "日常":
        return apply_daily_skin(effect, text)
    return apply_skin_effect(effect, text)


def apply_rank_skin_text(text: str) -> str:
    """排行榜：仅应用管理员设置的全局主题（默认无主题时保持原版）。"""
    if not text:
        return text
    try:
        from .global_theme import global_skin_for_slot, global_rank_effect_text

        gskin = global_skin_for_slot("rank")
        if gskin is not None:
            return global_rank_effect_text(gskin, text)
    except Exception as exc:
        _logger.warning("排行榜全局主题读取失败，保持原版：%s", type(exc).__name__)
    return text


_DEFAULT_ARCHIVE_ICONS = (
    "📜", "🎖️", "⛰️", "✨", "💰", "⚔️", "🌱", "🔥", "🗡️", "📈", "🩸", "🌊", "🏯",
    "🎋", "📘", "📙", "🔮", "💨", "👁️", "⚱️", "🛡️", "🤝", "💎", "🔢", "🏆", "🪙",
)

_ARCHIVE_KEY_ORDER = (
    "道号", "称号", "境界", "修为", "灵石", "战力", "灵根", "突破状态", "攻击力",
    "攻修等级", "元血等级", "灵海等级", "所在宗门", "宗门职位", "主修功法", "辅修功法",
    "副修神通", "身法", "瞳术", "法器", "防具", "关系", "本命法宝", "注册位数", "修为排行", "灵石排行",
)


_IMAGE_DECOR_SETS = (
    ("❖", "✦", "✧", "❀"),
    ("◆", "☆", "✦", "❖"),
    ("✿", "❀", "❖", "✦"),
    ("☯", "◆", "☆", "✧"),
    ("※", "§", "✦", "✧"),
)


def skin_label_aliases_with_icons(effect: Mapping[str, Any] | None, *, for_image: bool = False) -> dict[str, str]:
    """Return original-label -> decorated new-label mapping."""
    if not effect:
        return {}
    lmap = {str(k).strip(): str(v).strip() for k, v in (effect.get("label_map") or {}).items() if str(v).strip()}
    icons = effect.get("line_icons") or {}
    set_idx = sum(ord(ch) for ch in (lmap.get("道号") or "云")) % len(_IMAGE_DECOR_SETS)
    decor_set = _IMAGE_DECOR_SETS[set_idx]
    out: dict[str, str] = {}
    for idx, orig in enumerate(_ARCHIVE_KEY_ORDER):
        new_lbl = lmap.get(orig)
        if not new_lbl:
            continue
        if for_image:
            sym = decor_set[idx % len(decor_set)]
            out[orig] = f"{sym} {new_lbl}"
        else:
            icon = str(icons.get(new_lbl) or _DEFAULT_ARCHIVE_ICONS[idx % len(_DEFAULT_ARCHIVE_ICONS)]).strip()
            out[orig] = f"{icon} {new_lbl}" if icon else new_lbl
    if "攻修等级" in out:
        if for_image:
            out["修炼等级"] = f"✧ {lmap['攻修等级'][:2]}三修"
        else:
            out["修炼等级"] = f"{_DEFAULT_ARCHIVE_ICONS[9]} {lmap['攻修等级'][:2]}·三修"
    for orig, new_lbl in (effect.get("standalone_map") or {}).items():
        if for_image:
            out[str(orig).strip()] = f"❖ {str(new_lbl).strip()}"
        else:
            icon = str(icons.get(str(new_lbl).strip()) or "🏷️").strip()
            out[str(orig).strip()] = f"{icon} {str(new_lbl).strip()}" if icon else str(new_lbl).strip()
    return out


async def send_skinned_text(bot: Any, event: Any, msg: str, *, buttons: list[tuple[str, str]] | None = None) -> None:
    """Send skin-rendered text via native Markdown (never swallowed by md_type fixed templates).

    Appends buttons as a pure-link ASCII '|' row so they render as inline keyboard buttons
    when ``markdown_button_status`` is enabled, or clean blue links otherwise.
    Non-Markdown environments automatically receive ``strip_md_links`` plain fallback.
    """
    from urllib.parse import quote
    from ...adapters.nonebot.message_helpers import handle_send

    full_md = str(msg)
    if buttons:
        pairs = []
        for label, cmd in buttons[:5]:
            if label and cmd:
                pairs.append(f"[{label}](mqqapi://aio/inlinecmd?command={quote(str(cmd), safe='')}&enter=false&reply=false)")
        if pairs:
            full_md = f"{full_md}\n\n" + " | ".join(pairs)
    # Clean plain fallback (no link syntax, keeps labels & values)
    import re
    plain_fb = re.sub(r"\[([^\]]+)\]\(mqqapi://aio/inlinecmd\?[^)]+\)", r"\1", msg)
    await handle_send(bot, event, full_md, native_markdown=True, fallback_msg=plain_fb, at_msg=False)


__all__ = [
    "apply_skin_effect",
    "apply_skin_text",
    "apply_daily_skin",
    "apply_rank_skin_text",
    "equipped_skin_effect",
    "skin_label_aliases_with_icons",
    "send_skinned_text",
]
