"""修仙管理面板 —— 全局皮肤主题设置页。"""

from __future__ import annotations

from ...features.skins.data import CATEGORY_NAMES, sorted_skins
from ...features.skins.global_theme import (
    ALL_SLOTS,
    PERSONAL_SLOTS,
    PUBLIC_SLOTS,
    SLOT_LABELS,
    apply_theme_to_slots,
    clear_overrides,
    list_active_overrides,
    set_slot_override,
)
from flask import flash

from .core import app, redirect, render_template, request, session, url_for


def _require_admin() -> bool:
    return "admin_id" in session


@app.route("/skin_theme", methods=["GET"])
def skin_theme_page():
    if not _require_admin():
        return redirect(url_for("login"))
    overrides = list_active_overrides()
    all_skins = list(sorted_skins())
    skin_by_name = {s.name: s for s in all_skins}
    # Also index by id in case override stores id
    skin_by_id = {s.id: s for s in all_skins}

    def _skin_meta(s):
        eff = (s.effects or {}).get("rank") or (s.effects or {}).get("日常") or {}
        icon_map = eff.get("daily_icons") or []
        first_icon = icon_map[0] if icon_map else ("✨" if s.kind == "theme" else "🎐")
        if s.kind == "theme":
            poem_src = s.effects.get("日常") or next(iter(s.effects.values()), {})
            poem = poem_src.get("poem", "")
        else:
            poem_src = next(iter(s.effects.values()), {}) if s.effects else {}
            poem = poem_src.get("poem", "")
        return {
            "id": s.id, "name": s.name, "kind": s.kind,
            "kind_label": s.kind_label, "icon": first_icon,
            "desc": s.desc, "poem": poem,
        }

    themes = [s.name for s in all_skins if s.kind == "theme"]
    theme_items = [_skin_meta(s) for s in all_skins if s.kind == "theme"]
    skins_by_slot = {}
    for slot in ALL_SLOTS:
        if slot == "rank":
            skins_by_slot[slot] = [
                (s.id, f"{s.name}（{s.kind_label}）", _skin_meta(s)) for s in all_skins
            ]
        else:
            skins_by_slot[slot] = [
                (s.id, f"{s.name}（{'主题' if s.kind == 'theme' else '单个'}）", _skin_meta(s))
                for s in all_skins if slot in s.effect_categories
            ]
    slot_cards = []
    for slot in ALL_SLOTS:
        ov = overrides.get(slot)
        ov_dict = ov.as_dict() if ov else None
        ov_poem = ""
        ov_icon = "✨"
        if ov_dict:
            matched = skin_by_id.get(ov_dict.get("skin_id")) or skin_by_name.get(ov_dict.get("theme_name"))
            if matched is not None:
                m = _skin_meta(matched)
                ov_poem, ov_icon = m["poem"], m["icon"]
        slot_cards.append({
            "slot": slot,
            "label": SLOT_LABELS.get(slot, slot),
            "is_public": slot in PUBLIC_SLOTS,
            "override": ov_dict,
            "override_poem": ov_poem,
            "override_icon": ov_icon,
            "options": skins_by_slot[slot],
        })
    batches: dict[str, dict] = {}
    for ov in overrides.values():
        b = batches.setdefault(ov.batch_id, {
            "batch_id": ov.batch_id, "theme_name": ov.theme_name,
            "end_date": ov.end_date, "slots": [],
        })
        b["slots"].append(SLOT_LABELS.get(ov.slot, ov.slot))
    return render_template(
        "skin_theme.html",
        slot_cards=slot_cards,
        theme_names=themes,
        theme_items=theme_items,
        public_slots=list(PUBLIC_SLOTS),
        personal_slots=list(PERSONAL_SLOTS),
        slot_labels=SLOT_LABELS,
        active_overrides={k: v.as_dict() for k, v in overrides.items()},
        batches=list(batches.values()),
    )


@app.route("/skin_theme/apply", methods=["POST"])
def skin_theme_apply():
    if not _require_admin():
        return redirect(url_for("login"))
    theme = str(request.form.get("theme_name") or "").strip()
    days_raw = request.form.get("days") or "1"
    try:
        days = int(days_raw)
    except ValueError:
        flash("持续天数必须是整数。", "error")
        return redirect(url_for("skin_theme_page"))
    selected = request.form.getlist("slots")
    selected = [s for s in selected if s in ALL_SLOTS]
    if not theme or not selected:
        flash("请选择主题套装并至少勾选一个玩法。", "error")
        return redirect(url_for("skin_theme_page"))
    result = apply_theme_to_slots(
        theme_name=theme,
        slots=selected,
        days=days,
        batch_id=f"theme:{theme}:{int(__import__('time').time())}",
    )
    flash(result.get("message", "操作完成"), "success" if result.get("success") else "error")
    return redirect(url_for("skin_theme_page"))


@app.route("/skin_theme/set_slot", methods=["POST"])
def skin_theme_set_slot():
    if not _require_admin():
        return redirect(url_for("login"))
    slot = str(request.form.get("slot") or "").strip()
    skin_name = str(request.form.get("skin_name") or "").strip()
    days_raw = request.form.get("days") or "1"
    try:
        days = int(days_raw)
    except ValueError:
        flash("持续天数必须是整数。", "error")
        return redirect(url_for("skin_theme_page"))
    if not skin_name:
        clear_overrides(slot=slot)
        flash(f"已清除「{SLOT_LABELS.get(slot, slot)}」的全局覆盖，恢复默认。", "success")
        return redirect(url_for("skin_theme_page"))
    result = set_slot_override(slot, skin_name, days)
    flash(result.get("message", "操作完成"), "success" if result.get("success") else "error")
    return redirect(url_for("skin_theme_page"))


@app.route("/skin_theme/clear", methods=["POST"])
def skin_theme_clear():
    if not _require_admin():
        return redirect(url_for("login"))
    slot = str(request.form.get("slot") or "").strip()
    batch_id = str(request.form.get("batch_id") or "").strip()
    all_flag = request.form.get("all") == "1"
    result = clear_overrides(
        slot=slot or None,
        batch_id=batch_id or None,
        all_slots=all_flag,
    )
    flash(result.get("message", "操作完成"), "success" if result.get("success") else "error")
    return redirect(url_for("skin_theme_page"))
