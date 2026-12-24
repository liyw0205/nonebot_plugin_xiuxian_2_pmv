"""Player-facing skin rendering with clickable Markdown actions and clean fallbacks.

Every renderer returns ``(markdown_text, plain_text)``:
- ``markdown_text`` uses ``build_md_command_link`` for inline command blue links
  (clicking fills the command in the player's input box, same as music links).
- ``plain_text`` is a tidy structured layout with no Markdown syntax or ID clutter,
  used as ``fallback_msg`` when native Markdown is unavailable.
"""

from __future__ import annotations

from typing import Any, Iterable, Mapping

from ....adapters.nonebot.markdown import build_md_command_link
from ..data import (
    CATEGORY_LABELS,
    CATEGORY_NAMES,
    CURRENCY_LABELS,
    SkinDefinition,
)
from ..domain import SkinOperationResult

# Short category navigation labels (concise on mobile screens)
CATEGORY_SHORT = {
    "修炼": "修炼",
    "存档": "存档",
    "秘境": "秘境",
    "悬赏令": "悬赏",
    "日常": "日常",
    "宗门": "宗门",
}


def _link(label: str, command: str) -> str:
    return build_md_command_link(label, command)


def _cat_list_cmd(category: str | None, page: int = 1) -> str:
    if category:
        return f"皮肤列表 {CATEGORY_SHORT.get(category, category)} {page}" if page > 1 else f"皮肤列表 {CATEGORY_SHORT.get(category, category)}"
    return "皮肤列表" if page <= 1 else f"皮肤列表 {page}"


def _category_nav(category: str | None) -> tuple[str, str]:
    parts_md: list[str] = []
    parts_plain: list[str] = []
    all_cmd = "皮肤列表"
    if category is None:
        parts_md.append("**全部**")
    else:
        parts_md.append(_link("全部", all_cmd))
    parts_plain.append("全部" if category is None else "[全部]")
    for cat in CATEGORY_NAMES:
        if cat == category:
            parts_md.append(f"**{CATEGORY_SHORT[cat]}**")
        else:
            parts_md.append(_link(CATEGORY_SHORT[cat], _cat_list_cmd(cat)))
        parts_plain.append(CATEGORY_SHORT[cat] if cat == category else f"[{CATEGORY_SHORT[cat]}]")
    return " ｜ ".join(parts_md), "分类：" + " / ".join(parts_plain)


def _strip_title(md_title: str) -> str:
    return md_title.replace("**", "")


def _skin_short_tags(skin: SkinDefinition) -> str:
    if len(skin.effect_categories) == len(CATEGORY_NAMES):
        return f"{skin.kind_label}·六类全套"
    cats = "、".join(CATEGORY_SHORT[c] for c in skin.effect_categories)
    return f"{skin.kind_label}·{cats}"


def _equipped_state_lines(equipped: Mapping[str, int], catalog_by_id: Mapping[int, SkinDefinition]) -> tuple[list[str], list[str]]:
    md_lines: list[str] = []
    plain_lines: list[str] = []
    for category in CATEGORY_NAMES:
        skin_id = equipped.get(category)
        skin = catalog_by_id.get(skin_id) if skin_id is not None else None
        label = CATEGORY_LABELS[category]
        if skin is None:
            md_lines.append(f"> {label}：默认")
            plain_lines.append(f"  {label}：默认")
        else:
            reset_link = _link("恢复默认", f"使用默认皮肤 {CATEGORY_SHORT[category]}")
            md_lines.append(f"> {label}：{skin.name} ｜ {reset_link}")
            plain_lines.append(f"  {label}：{skin.name}（恢复默认：发送「使用默认皮肤 {CATEGORY_SHORT[category]}」）")
    return md_lines, plain_lines


def render_bag(
    state: Mapping[str, Any],
    catalog: Iterable[SkinDefinition],
    *,
    page: int = 1,
    page_size: int = 8,
) -> tuple[str, str]:
    skins = tuple(catalog)
    catalog_by_id = {skin.id: skin for skin in skins}
    owned_set = set(int(item) for item in state.get("owned", ()))
    equipped = dict(state.get("equipped") or {})

    owned_skins = [skin for skin in skins if skin.id in owned_set]
    total_pages = max(1, (len(owned_skins) + page_size - 1) // page_size)
    try:
        current = int(page)
    except (TypeError, ValueError):
        current = 1
    current = max(1, min(current, total_pages))
    start = (current - 1) * page_size
    page_owned = owned_skins[start : start + page_size]

    header_md = "**🧥 皮肤背包**"
    header_plain = "【皮肤背包】"
    eq_md, eq_plain = _equipped_state_lines(equipped, catalog_by_id)

    md_lines = [header_md, "---", f"收集进度：**{len(owned_skins)} / {len(skins)}**"]
    plain_lines = [header_plain, f"收集进度：{len(owned_skins)} / {len(skins)}"]

    if state.get("schema_missing"):
        msg = "⚠️ 皮肤数据尚未完成升级，请联系管理员处理。"
        md_lines.append(msg)
        plain_lines.append(msg)

    granted = [catalog_by_id[i].name for i in state.get("title_granted", ()) if i in catalog_by_id]
    if granted:
        grant_text = "🎁 本次自动解锁：" + "、".join(granted)
        md_lines.append(grant_text)
        plain_lines.append(grant_text)

    md_lines.extend(["", "**▎当前装备**（点右侧蓝字可恢复对应类别）", *eq_md])
    plain_lines.extend(["", "【当前装备】", *eq_plain])

    md_lines.extend(["", "**▎我的皮肤**（点「使用」直接装备）"])
    plain_lines.extend(["", "【已拥有皮肤】"])
    if not owned_skins:
        md_lines.append("> 暂未拥有皮肤，可从下方进入列表查看获取方式。")
        plain_lines.append("  暂未拥有皮肤，发送「皮肤列表」查看获取方式。")
    else:
        for skin in page_owned:
            tags = _skin_short_tags(skin)
            active = all(equipped.get(cat) == skin.id for cat in skin.effect_categories)
            badge = "（使用中）" if active else ""
            use_link = _link("使用", f"使用皮肤 {skin.name}")
            md_lines.append(f"- **{skin.name}**{badge}（{tags}） — {use_link}")
            plain_lines.append(f"  · {skin.name}{badge}（{tags}） — 使用皮肤 {skin.name}")

    # Pagination + footer nav
    if total_pages > 1:
        nav_md_parts: list[str] = []
        nav_plain_parts: list[str] = []
        if current > 1:
            prev_cmd = "皮肤背包" if current - 1 == 1 else f"皮肤背包 {current - 1}"
            nav_md_parts.append(_link("上一页", prev_cmd))
            nav_plain_parts.append(prev_cmd)
        nav_md_parts.append(f"第 {current}/{total_pages} 页")
        nav_plain_parts.append(f"第 {current}/{total_pages} 页")
        if current < total_pages:
            nav_md_parts.append(_link("下一页", f"皮肤背包 {current + 1}"))
            nav_plain_parts.append(f"皮肤背包 {current + 1}")
        md_lines.extend(["", " ｜ ".join(nav_md_parts)])
        plain_lines.extend(["", " ｜ ".join(nav_plain_parts)])

    footer_md = " ｜ ".join([
        _link("皮肤列表", "皮肤列表"),
        _link("皮肤兑换", "皮肤兑换"),
        _link("全部恢复默认", "使用默认皮肤"),
        _link("皮肤帮助", "皮肤帮助"),
    ])
    md_lines.extend(["", "---", footer_md])
    plain_lines.extend(["", "更多：皮肤列表 / 皮肤兑换 / 使用默认皮肤（全部恢复）"])
    return "\n".join(md_lines), "\n".join(plain_lines)


def _skin_reset_arg(skin: SkinDefinition) -> str:
    """For '使用中' clicking resets the skin's covered categories (use single-cat when single)."""
    if len(skin.effect_categories) == 1:
        return CATEGORY_SHORT[skin.effect_categories[0]]
    return ""


def _catalog_entry(
    skin: SkinDefinition,
    owned: set[int],
    equipped: Mapping[str, int],
) -> tuple[list[str], list[str]]:
    equipped_cats = [cat for cat in skin.effect_categories if equipped.get(cat) == skin.id]
    if equipped_cats and len(equipped_cats) == len(skin.effect_categories):
        state_text = "使用中"
    elif skin.id in owned:
        state_text = "已拥有"
    else:
        state_text = "未拥有"

    md_lines = [
        f"**{skin.name}**  ·  {state_text}",
        f"> {_skin_short_tags(skin)}",
    ]
    plain_lines = [
        f"◆ {skin.name}（{state_text}）",
        f"  {_skin_short_tags(skin)}",
    ]
    if skin.source:
        md_lines.append(f"> 来源：{skin.source}")
        plain_lines.append(f"  来源：{skin.source}")

    # Action row
    actions_md: list[str] = []
    actions_plain: list[str] = []
    if skin.id in owned:
        actions_md.append(_link("立即使用", f"使用皮肤 {skin.name}"))
        actions_plain.append(f"使用皮肤 {skin.name}")
    else:
        if skin.exchange is not None:
            actions_md.append(_link("去兑换", f"皮肤兑换 {skin.name}"))
            actions_plain.append(f"皮肤兑换 {skin.name}")
    if actions_md:
        md_lines.append("操作：" + " ｜ ".join(actions_md))
        plain_lines.append("  操作：" + " / ".join(actions_plain))
    return md_lines, plain_lines


def render_catalog(
    catalog: Iterable[SkinDefinition],
    *,
    owned: Iterable[int],
    equipped: Mapping[str, int],
    page: int = 1,
    category: str | None = None,
    page_size: int = 4,
) -> tuple[str, str]:
    catalog = tuple(catalog)
    skins = [skin for skin in catalog if category is None or category in skin.effect_categories]
    owned_set = set(int(item) for item in owned)
    pages = max(1, (len(skins) + page_size - 1) // page_size)
    try:
        current = int(page)
    except (TypeError, ValueError):
        current = 1
    current = min(max(current, 1), pages)
    start = (current - 1) * page_size
    selected = skins[start : start + page_size]

    cat_label = CATEGORY_LABELS.get(category, category) if category else "全部皮肤"
    title_md = f"**🧥 皮肤列表 · {cat_label}**"
    title_plain = f"【皮肤列表 · {cat_label}】"
    nav_md, nav_plain = _category_nav(category)

    md_lines = [title_md, "---", nav_md, ""]
    plain_lines = [title_plain, nav_plain, ""]

    if not skins:
        md_lines.append("该分类暂无皮肤。")
        plain_lines.append("该分类暂无皮肤。")
    else:
        for index, skin in enumerate(selected):
            if index:
                md_lines.append("")
                plain_lines.append("")
            mdl, pl = _catalog_entry(skin, owned_set, equipped)
            md_lines.extend(mdl)
            plain_lines.extend(pl)

    # Pagination row
    page_md_parts: list[str] = []
    page_plain_parts: list[str] = []
    if current > 1:
        page_md_parts.append(_link("上一页", _cat_list_cmd(category, current - 1)))
        page_plain_parts.append(_cat_list_cmd(category, current - 1))
    page_md_parts.append(f"第 {current}/{pages} 页（共 {len(skins)} 款）")
    page_plain_parts.append(f"第 {current}/{pages} 页，共 {len(skins)} 款")
    if current < pages:
        page_md_parts.append(_link("下一页", _cat_list_cmd(category, current + 1)))
        page_plain_parts.append(_cat_list_cmd(category, current + 1))

    md_lines.extend(["", " ｜ ".join(page_md_parts), "---",
                     " ｜ ".join([_link("皮肤背包", "皮肤背包"), _link("皮肤兑换", "皮肤兑换"), _link("皮肤帮助", "皮肤帮助")])])
    plain_lines.extend(["", " ｜ ".join(page_plain_parts), "返回：皮肤背包 / 皮肤兑换"])
    return "\n".join(md_lines), "\n".join(plain_lines)


def render_exchange_list(
    catalog: Iterable[SkinDefinition],
    owned: Iterable[int],
    *,
    page: int = 1,
    page_size: int = 10,
) -> tuple[str, str]:
    rows = [skin for skin in catalog if skin.exchange is not None]
    owned_set = set(int(item) for item in owned)
    pages = max(1, (len(rows) + page_size - 1) // page_size)
    current = max(1, min(int(page) if str(page).isdigit() else 1, pages))
    start = (current - 1) * page_size
    selected = rows[start : start + page_size]

    md_lines = ["**💱 皮肤兑换**", "---", "点击右侧「兑换」蓝字即可按标价购买（重复购买不会扣费）："]
    plain_lines = ["【皮肤兑换】", "发送「皮肤兑换 名称」购买；重复兑换不会扣费。", ""]
    for skin in selected:
        price = skin.exchange_label
        if skin.id in owned_set:
            md_lines.append(f"- **{skin.name}**（{price}） — 已拥有")
            plain_lines.append(f"  · {skin.name}（{price}） — 已拥有")
        else:
            md_lines.append(f"- **{skin.name}**（{price}） — {_link('兑换', f'皮肤兑换 {skin.name}')}")
            plain_lines.append(f"  · {skin.name}（{price}） — 发送：皮肤兑换 {skin.name}")

    if pages > 1:
        md_nav = []
        if current > 1:
            md_nav.append(_link("上一页", f"皮肤兑换 第{current - 1}页"))
        md_nav.append(f"第 {current}/{pages} 页")
        if current < pages:
            md_nav.append(_link("下一页", f"皮肤兑换 第{current + 1}页"))
        md_lines.extend(["", " ｜ ".join(md_nav)])

    md_lines.extend(["", "---", " ｜ ".join([_link("皮肤背包", "皮肤背包"), _link("皮肤列表", "皮肤列表")])])
    return "\n".join(md_lines), "\n".join(plain_lines)


def _categories_text(categories: Iterable[str]) -> str:
    return "、".join(CATEGORY_LABELS.get(str(item), str(item)) for item in categories)


def equip_result_message(result: SkinOperationResult) -> str:
    if result.status == "applied":
        categories = result.data.get("categories") or ()
        suffix = f"\n本次生效：{_categories_text(categories)}" if categories else ""
        return f"✅ 已使用皮肤【{result.skin_name}】。{suffix}"
    if result.status == "already_equipped":
        return f"【{result.skin_name}】已经在使用中。"
    if result.status == "not_owned":
        return f"你还没有获得皮肤【{result.skin_name}】，可通过【皮肤兑换】或活动奖励获得。"
    if result.status == "unknown_skin":
        return "未找到该皮肤，请发送【皮肤列表】查看皮肤名称。"
    if result.status == "schema_missing":
        return "皮肤系统尚未完成数据升级，请稍后再试。"
    if result.status == "validation_error":
        return "皮肤请求缺少必要信息，请重新发送指令。"
    if result.reason == "operation_payload_conflict":
        return "这条指令已经用于另一项皮肤操作，请重新发送新的指令。"
    return "皮肤操作未完成，请稍后再试。"


def default_skin_result_message(result: SkinOperationResult) -> str:
    if result.status == "applied":
        if result.category:
            label = CATEGORY_LABELS.get(result.category, result.category)
            return f"✅ 已取消【{label}】皮肤，恢复默认文案。"
        categories = result.data.get("categories") or ()
        if categories:
            return f"✅ 已恢复皮肤【{result.skin_name}】相关类别的默认文案：{_categories_text(categories)}。"
        return "✅ 已全部恢复默认文案。"
    if result.status == "already_default":
        return "当前没有装备任何皮肤，已是默认效果。"
    if result.status == "not_equipped":
        if result.category:
            label = CATEGORY_LABELS.get(result.category, result.category)
            return f"【{label}】当前没有装备皮肤，保持默认文案。"
        return f"皮肤【{result.skin_name}】当前没有装备。"
    if result.status == "unknown_target":
        return "未找到该类别，请发送【皮肤帮助】查看可用类别（修炼/存档/秘境/悬赏/日常/宗门）。"
    if result.status == "schema_missing":
        return "皮肤系统尚未完成数据升级，请稍后再试。"
    if result.status == "validation_error":
        return "皮肤请求缺少必要信息，请重新发送指令。"
    if result.reason == "operation_payload_conflict":
        return "这条指令已经用于另一项皮肤操作，请重新发送新的指令。"
    return "恢复默认未完成，请稍后再试。"


def exchange_result_message(result: SkinOperationResult) -> str:
    if result.status == "applied":
        currency = CURRENCY_LABELS.get(
            str(result.data.get("currency", "")), str(result.data.get("currency", ""))
        )
        return (
            f"✅ 兑换成功：使用 {currency} {result.data.get('cost', 0)} "
            f"兑换了皮肤【{result.skin_name}】，剩余积分 {result.data.get('balance', 0)}。"
        )
    if result.status == "already_owned":
        return f"你已经拥有皮肤【{result.skin_name}】，本次未扣积分。"
    if result.status == "duplicate":
        return "本次兑换请求已经处理，无需重复提交。"
    if result.status == "insufficient":
        currency = CURRENCY_LABELS.get(
            str(result.data.get("currency", "")), str(result.data.get("currency", ""))
        )
        if result.reason == "integral_account_missing":
            return f"积分不足：兑换【{result.skin_name}】需要 {currency} {result.data.get('cost', 0)}，当前没有可用积分。"
        return (
            f"积分不足：兑换【{result.skin_name}】需要 {currency} {result.data.get('cost', 0)}，"
            f"当前拥有 {result.data.get('balance', 0)}。"
        )
    if result.status == "not_exchangeable":
        return f"皮肤【{result.skin_name}】不支持积分兑换，可通过称号奖励或活动奖励获得。"
    if result.status == "unknown_skin":
        return "未找到该皮肤，请发送【皮肤列表】查看皮肤名称。"
    if result.status == "schema_missing":
        return "皮肤系统尚未完成数据升级，请稍后再试。"
    if result.status == "state_changed":
        return "积分状态刚刚发生变化，请重新查看后再兑换。"
    if result.reason == "operation_payload_conflict":
        return "这条指令已经用于另一项皮肤操作，请重新发送新的指令。"
    return "皮肤兑换未完成，本次未扣除积分，请稍后再试。"


def grant_result_message(result: SkinOperationResult, *, target_label: str) -> str:
    if result.status == "applied":
        return f"🎁 已向 {target_label} 赠送皮肤【{result.skin_name}】。"
    if result.status == "already_owned":
        return f"{target_label} 已经拥有皮肤【{result.skin_name}】。"
    if result.status == "duplicate":
        return "本次赠送请求已经处理，无需重复提交。"
    if result.status == "unknown_skin":
        return "未找到该皮肤，请发送【皮肤列表】查看皮肤名称。"
    if result.status == "schema_missing":
        return "皮肤系统尚未完成数据升级，请稍后再试。"
    if result.reason == "operation_payload_conflict":
        return "这条指令已经用于另一项皮肤操作，请重新发送新的指令。"
    return "赠送皮肤未完成，请稍后再试。"


__all__ = [
    "default_skin_result_message",
    "equip_result_message",
    "exchange_result_message",
    "grant_result_message",
    "render_bag",
    "render_catalog",
    "render_exchange_list",
]
