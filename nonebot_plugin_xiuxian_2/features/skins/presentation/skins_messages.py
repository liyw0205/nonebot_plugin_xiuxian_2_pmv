"""Player-facing skin rendering.

Action links are emitted on their own lines separated by ASCII ``|`` so that
``_extract_markdown_keyboard_buttons`` turns each line into a native keyboard
button row when ``markdown_button_status`` is enabled; otherwise they render as
clean clickable blue links.  Every renderer returns ``(markdown_text, plain_text)``
so non-Markdown environments receive tidy grouped text without ID clutter.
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


def _btn_row(*pairs: tuple[str, str]) -> str:
    """Pure-link line (ASCII '|' only) so the keyboard extractor converts it to buttons."""
    return " | ".join(_link(label, cmd) for label, cmd in pairs if label and cmd)


def _cat_list_cmd(category: str | None, page: int = 1) -> str:
    if category:
        short = CATEGORY_SHORT.get(category, category)
        return f"皮肤列表 {short} {page}" if page > 1 else f"皮肤列表 {short}"
    return "皮肤列表" if page <= 1 else f"皮肤列表 {page}"


def _category_nav_rows(category: str | None) -> list[str]:
    pairs: list[tuple[str, str]] = []
    if category is not None:
        pairs.append(("全部", "皮肤列表"))
    for cat in CATEGORY_NAMES:
        if cat != category:
            pairs.append((CATEGORY_SHORT[cat], _cat_list_cmd(cat)))
    rows = [_btn_row(*pairs[i : i + 3]) for i in range(0, len(pairs), 3)]
    return [r for r in rows if r]


def _skin_short_tags(skin: SkinDefinition) -> str:
    if skin.kind == "theme":
        return f"主题套装·{len(skin.effect_categories)}类"
    cats = "、".join(CATEGORY_SHORT[c] for c in skin.effect_categories)
    return f"单个·{cats}"


def _footer_button_rows() -> list[str]:
    return [_btn_row(("皮肤背包", "皮肤背包"), ("皮肤列表", "皮肤列表"), ("皮肤兑换", "皮肤兑换"))]


def render_bag(
    state: Mapping[str, Any],
    catalog: Iterable[SkinDefinition],
    *,
    page: int = 1,
    page_size: int = 6,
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

    md_lines = ["**🧥 皮肤背包**", "---", f"收集进度：**{len(owned_skins)} / {len(skins)}**"]
    plain_lines = ["【皮肤背包】", f"收集进度：{len(owned_skins)} / {len(skins)}"]

    if state.get("schema_missing"):
        msg = "⚠️ 皮肤数据尚未完成升级，请联系管理员处理。"
        md_lines.append(msg)
        plain_lines.append(msg)

    granted = [catalog_by_id[i].name for i in state.get("title_granted", ()) if i in catalog_by_id]
    if granted:
        g = "🎁 本次自动解锁：" + "、".join(granted)
        md_lines.append(g)
        plain_lines.append(g)

    # Current equipment overview (plain text rows; reset buttons in the button section below)
    md_lines.extend(["", "**▎当前装备**"])
    plain_lines.extend(["", "【当前装备】"])
    reset_buttons: list[tuple[str, str]] = []
    for cat in CATEGORY_NAMES:
        skin_id = equipped.get(cat)
        skin = catalog_by_id.get(skin_id) if skin_id is not None else None
        label = CATEGORY_LABELS[cat]
        if skin is None:
            md_lines.append(f"> {label}：默认")
            plain_lines.append(f"  {label}：默认")
        else:
            md_lines.append(f"> {label}：{skin.name}")
            plain_lines.append(f"  {label}：{skin.name}（恢复默认：使用默认皮肤 {CATEGORY_SHORT[cat]}）")
            reset_buttons.append((f"默认·{CATEGORY_SHORT[cat]}", f"使用默认皮肤 {CATEGORY_SHORT[cat]}"))
    if reset_buttons:
        reset_buttons.append(("全部恢复", "使用默认皮肤"))
        md_lines.append("")
        for i in range(0, len(reset_buttons), 3):
            md_lines.append(_btn_row(*reset_buttons[i : i + 3]))

    # Owned skins list + matching equip buttons at the bottom of the section
    md_lines.extend(["", "**▎我的皮肤**（点下方同名按钮即可装备）"])
    plain_lines.extend(["", "【已拥有皮肤】"])
    equip_buttons: list[tuple[str, str]] = []
    if not owned_skins:
        md_lines.append("> 暂未拥有皮肤，可发送「皮肤列表」查看获取方式。")
        plain_lines.append("  暂未拥有皮肤，发送「皮肤列表」查看获取方式。")
    else:
        for skin in page_owned:
            tags = _skin_short_tags(skin)
            active = all(equipped.get(cat) == skin.id for cat in skin.effect_categories)
            badge = "（使用中）" if active else ""
            md_lines.append(f"- **{skin.name}**{badge}｜{tags}")
            plain_lines.append(f"  · {skin.name}{badge}｜{tags}（装备：使用皮肤 {skin.name}）")
            equip_buttons.append((skin.name, f"使用皮肤 {skin.name}"))

    if equip_buttons:
        md_lines.append("")
        for i in range(0, len(equip_buttons), 3):
            md_lines.append(_btn_row(*equip_buttons[i : i + 3]))

    if total_pages > 1:
        page_md = []
        if current > 1:
            prev_cmd = "皮肤背包" if current - 1 == 1 else f"皮肤背包 {current - 1}"
            page_md.append(_btn_row(("背包上一页", prev_cmd)))
        page_md.append(f"背包第 {current}/{total_pages} 页")
        if current < total_pages:
            page_md.append(_btn_row(("背包下一页", f"皮肤背包 {current + 1}")))
        md_lines.extend(["", "\n".join(page_md)])

    md_lines.extend(["", *_footer_button_rows()])
    plain_lines.extend(["", "发送「皮肤列表」逛商店，发送「使用默认皮肤」全部恢复默认。"])
    return "\n".join(md_lines), "\n".join(plain_lines)


def _catalog_card(
    skin: SkinDefinition,
    owned: set[int],
    equipped: Mapping[str, int],
    *,
    category: str | None,
) -> tuple[list[str], list[str], list[tuple[str, str]]]:
    if category:
        is_active = equipped.get(category) == skin.id
        state_text = "本类使用中" if is_active else ("已拥有" if skin.id in owned else "未拥有")
    else:
        equipped_cats = [c for c in skin.effect_categories if equipped.get(c) == skin.id]
        if len(equipped_cats) == len(skin.effect_categories):
            state_text = "全部使用中"
        elif equipped_cats:
            state_text = "部分使用中"
        else:
            state_text = "已拥有" if skin.id in owned else "未拥有"

    tags = _skin_short_tags(skin)
    md_lines = [f"**{skin.name}** · {state_text}", f"> {tags}"]
    plain_lines = [f"◆ {skin.name}（{state_text}）", f"  {tags}"]
    if skin.source:
        md_lines.append(f"> 来源：{skin.source}")
        plain_lines.append(f"  来源：{skin.source}")

    buttons: list[tuple[str, str]] = []
    if skin.id in owned:
        if category and category in skin.effect_categories:
            # In a filtered category view: give 3 clear choices:
            # 1) 只换本类 (does not touch other categories)
            # 2) 全套装备 (equip all covered categories)
            buttons.append((f"只换{ CATEGORY_SHORT[category] }", f"使用皮肤 {skin.name} {CATEGORY_SHORT[category]}"))
            buttons.append(("全套装备", f"使用皮肤 {skin.name}"))
            # Also show restore default for this category
            if is_active:
                buttons.append((f"默认{ CATEGORY_SHORT[category] }", f"使用默认皮肤 {CATEGORY_SHORT[category]}"))
        else:
            buttons.append(("立即使用", f"使用皮肤 {skin.name}"))
            if skin.kind == "theme" and skin.effect_categories:
                first_cat = skin.effect_categories[0]
                buttons.append((f"只用{ CATEGORY_SHORT[first_cat] }", f"使用皮肤 {skin.name} {CATEGORY_SHORT[first_cat]}"))
    else:
        if skin.exchange is not None:
            buttons.append(("去兑换", f"皮肤兑换 {skin.name}"))
            plain_lines.append(f"  兑换：皮肤兑换 {skin.name}")
        else:
            plain_lines.append("  （通过上方来源获得）")

    plain_cmds = [f"{lbl}：{cmd}" for lbl, cmd in buttons]
    plain_lines.append("  操作：" + " / ".join(plain_cmds) if plain_cmds else "")
    return md_lines, plain_lines, buttons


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
    md_lines = [f"**🧥 皮肤列表 · {cat_label}**", "---"]
    plain_lines = [f"【皮肤列表 · {cat_label}】"]
    if category is not None:
        md_lines.extend(_category_nav_rows(category))
        md_lines.append("")
    plain_lines.append("分类：全部 / " + " / ".join(CATEGORY_SHORT[c] for c in CATEGORY_NAMES if c != category))
    plain_lines.append("")

    all_buttons: list[tuple[str, str]] = []
    if not skins:
        md_lines.append("该分类暂无皮肤。")
        plain_lines.append("该分类暂无皮肤。")
    else:
        for index, skin in enumerate(selected):
            if index:
                md_lines.append("")
                plain_lines.append("")
            mdl, pl, btns = _catalog_card(skin, owned_set, equipped, category=category)
            md_lines.extend(mdl)
            plain_lines.extend([x for x in pl if x])
            all_buttons.extend(btns)

    # Action buttons: chunk into rows of 3 so button labels fit nicely
    if all_buttons:
        md_lines.append("")
        for i in range(0, len(all_buttons), 3):
            md_lines.append(_btn_row(*all_buttons[i : i + 3]))

    # Pagination button row
    page_btn_pairs: list[tuple[str, str]] = []
    if current > 1:
        page_btn_pairs.append(("上一页", _cat_list_cmd(category, current - 1)))
    if current < pages:
        page_btn_pairs.append(("下一页", _cat_list_cmd(category, current + 1)))
    md_lines.append("")
    if page_btn_pairs:
        md_lines.append(_btn_row(*page_btn_pairs))
    md_lines.append(f"第 {current}/{pages} 页（共 {len(skins)} 款）")

    md_lines.extend(["", *_footer_button_rows()])
    plain_lines.extend(["", f"第 {current}/{pages} 页（共 {len(skins)} 款）"])
    return "\n".join(md_lines), "\n".join(plain_lines)


def render_exchange_list(
    catalog: Iterable[SkinDefinition],
    owned: Iterable[int],
    *,
    page: int = 1,
    page_size: int = 8,
) -> tuple[str, str]:
    rows = [skin for skin in catalog if skin.exchange is not None]
    owned_set = set(int(item) for item in owned)
    pages = max(1, (len(rows) + page_size - 1) // page_size)
    current = max(1, min(int(page) if str(page).isdigit() else 1, pages))
    start = (current - 1) * page_size
    selected = rows[start : start + page_size]

    md_lines = ["**💱 皮肤兑换**", "---", "点击下方皮肤名称按钮即可兑换，已拥有的不会重复扣费。"]
    plain_lines = ["【皮肤兑换】"]
    buy_buttons: list[tuple[str, str]] = []
    for skin in selected:
        state = "已拥有" if skin.id in owned_set else "可兑换"
        md_lines.append(f"- **{skin.name}**：{skin.exchange_label}（{state}）")
        plain_lines.append(f"  · {skin.name}：{skin.exchange_label}（{state}）")
        if skin.id not in owned_set:
            buy_buttons.append((skin.name, f"皮肤兑换 {skin.name}"))

    if buy_buttons:
        md_lines.append("")
        for i in range(0, len(buy_buttons), 3):
            md_lines.append(_btn_row(*buy_buttons[i : i + 3]))

    if pages > 1:
        page_pairs = []
        if current > 1:
            page_pairs.append(("上一页", f"皮肤兑换 第{current - 1}页"))
        if current < pages:
            page_pairs.append(("下一页", f"皮肤兑换 第{current + 1}页"))
        md_lines.extend(["", _btn_row(*page_pairs)])
    md_lines.extend(["", *_footer_button_rows()])
    return "\n".join(md_lines), "\n".join(plain_lines)


def _categories_text(categories: Iterable[str]) -> str:
    return "、".join(CATEGORY_LABELS.get(str(item), str(item)) for item in categories)


def equip_result_message(result: SkinOperationResult) -> str:
    if result.status == "applied":
        categories = result.data.get("categories") or ()
        suffix = f"\n本次生效类别：{_categories_text(categories)}" if categories else ""
        return f"✅ 已使用皮肤【{result.skin_name}】。" + suffix
    if result.status == "already_equipped":
        return f"【{result.skin_name}】已经在使用中。"
    if result.status == "invalid_category":
        return f"皮肤【{result.skin_name}】不支持指定该类别的效果。"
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
