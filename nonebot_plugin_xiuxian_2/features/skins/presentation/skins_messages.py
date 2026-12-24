"""Pure text rendering for the skin commands.

Keeping rendering here lets tests exercise the player-visible wording without
initializing NoneBot matchers or touching a live driver.
"""

from __future__ import annotations

from typing import Any, Iterable, Mapping

from ..data import (
    CATEGORY_LABELS,
    CATEGORY_NAMES,
    CURRENCY_LABELS,
    SkinDefinition,
)
from ..domain import SkinOperationResult


def _skin_name_by_id(catalog: Iterable[SkinDefinition]) -> dict[int, SkinDefinition]:
    return {skin.id: skin for skin in catalog}


def _equipped_state_text(equipped: Mapping[str, int], catalog: Iterable[SkinDefinition]) -> list[str]:
    skins = _skin_name_by_id(catalog)
    lines: list[str] = []
    for category in CATEGORY_NAMES:
        skin_id = equipped.get(category)
        skin = skins.get(skin_id) if skin_id is not None else None
        if skin is None:
            lines.append(f"> {CATEGORY_LABELS[category]}：默认")
        else:
            lines.append(f"> {CATEGORY_LABELS[category]}：{skin.name}（{skin.id}）")
    return lines


def render_bag(state: Mapping[str, Any], catalog: Iterable[SkinDefinition]) -> str:
    skins = tuple(catalog)
    owned = set(int(item) for item in state.get("owned", ()))
    equipped = dict(state.get("equipped") or {})
    lines = ["**🧥 皮肤背包**", "---"]
    lines.append(f"已拥有皮肤：{len(owned)}/{len(skins)}")
    if state.get("schema_missing"):
        lines.append("⚠️ 皮肤数据尚未完成升级，请联系管理员。")

    lines.append("当前装备：")
    lines.extend(_equipped_state_text(equipped, skins))
    lines.append("")

    if owned:
        owned_names = [
            f"{skin.name}（{skin.id}）" for skin in skins if skin.id in owned
        ]
        lines.append("已拥有：" + "、".join(owned_names))
    else:
        lines.append("已拥有：暂无")
    missing = [skin for skin in skins if skin.id not in owned]
    if missing:
        lines.append("未拥有：" + "、".join(f"{skin.name}（{skin.id}）" for skin in missing))
    else:
        lines.append("未拥有：无")

    granted = tuple(int(item) for item in state.get("title_granted", ()))
    if granted:
        names = {skin.id: skin.name for skin in skins}
        lines.append(
            "🎁 本次自动解锁奖励：" + "、".join(names.get(skin_id, str(skin_id)) for skin_id in granted)
        )
    lines.append("")
    lines.append("用【使用皮肤 名称/ID】装备，用【使用默认皮肤 类别】恢复默认；称号、活动签到与集齐系列奖励会在打开背包时自动结算。")
    return "\n".join(lines)


def _effect_summary(skin: SkinDefinition) -> str:
    parts: list[str] = []
    for category in skin.effect_categories:
        effect = skin.effects.get(category) or {}
        header = str(effect.get("header") or "").strip()
        if header:
            parts.append(f"{category}：{header}")
    return "；".join(parts)


def _catalog_entry(
    skin: SkinDefinition, owned: set[int], equipped: Mapping[str, int]
) -> str:
    equipped_categories = [
        category
        for category in skin.effect_categories
        if equipped.get(category) == skin.id
    ]
    if equipped_categories:
        state = "✅ 已拥有（已装备）"
    elif skin.id in owned:
        state = "✅ 已拥有"
    else:
        state = "🔒 未拥有"
    lines = [
        f"🆔 {skin.id}｜{skin.name}",
        f"类型：{skin.kind_label} ｜ 覆盖：{skin.display_categories}",
    ]
    if skin.source:
        lines.append(f"来源：{skin.source}")
    effect = _effect_summary(skin)
    if effect:
        lines.append(f"效果：{effect}")
    lines.append(f"状态：{state}")
    return "\n".join(lines)


def _catalog_entry_with_series(
    skin: SkinDefinition,
    owned: set[int],
    equipped: Mapping[str, int],
    catalog_by_id: Mapping[int, SkinDefinition],
) -> str:
    text = _catalog_entry(skin, owned, equipped)
    series = getattr(skin, "series", "")
    members = getattr(skin, "members", ())
    extra = []
    if series:
        extra.append(f"所属系列：{series}")
    if members:
        member_names = [
            f"{catalog_by_id[m].name}（{m}）" if m in catalog_by_id else str(m)
            for m in members
        ]
        extra.append("系列包含：" + "、".join(member_names))
        if skin.source_type == "activity" and skin.source.startswith("集齐"):
            extra.append("集齐以上部件后自动解锁本主题")
    if not extra:
        return text
    lines = text.splitlines()
    lines[2:2] = extra
    return "\n".join(lines)


def render_catalog(
    catalog: Iterable[SkinDefinition],
    *,
    owned: Iterable[int],
    equipped: Mapping[str, int],
    page: int = 1,
    category: str | None = None,
    page_size: int = 5,
) -> tuple[str, int]:
    catalog = tuple(catalog)
    skins = [
        skin
        for skin in catalog
        if category is None or category in skin.effect_categories
    ]
    owned_set = set(int(item) for item in owned)
    pages = max(1, (len(skins) + page_size - 1) // page_size)
    try:
        current = int(page)
    except (TypeError, ValueError):
        current = 1
    current = min(max(current, 1), pages)
    start = (current - 1) * page_size
    selected = skins[start : start + page_size]
    title = "**🧥 皮肤列表"
    if category:
        title += f" · {CATEGORY_LABELS.get(category, category)}"
    title += "**"
    lines = [title, "---"]
    if not skins:
        lines.append("该类别暂无皮肤。")
    else:
        catalog_by_id = {skin.id: skin for skin in catalog}
        for index, skin in enumerate(selected):
            if index:
                lines.append("")
            lines.append(_catalog_entry_with_series(skin, owned_set, equipped, catalog_by_id))
        lines.append("")
        lines.append(
            f"第 {current}/{pages} 页，共 {len(skins)} 款；用【皮肤列表 类别】筛选，"
            "或【皮肤列表 页码】翻页。"
        )
    return "\n".join(lines), pages


def render_exchange_list(
    catalog: Iterable[SkinDefinition], owned: Iterable[int]
) -> str:
    owned_set = set(int(item) for item in owned)
    rows = [
        skin for skin in catalog if skin.exchange is not None
    ]
    lines = ["**💱 皮肤兑换**", "---"]
    if not rows:
        lines.append("当前没有可用积分兑换的皮肤。")
        return "\n".join(lines)
    lines.append("可用积分兑换的皮肤：")
    for skin in rows:
        state = "已拥有" if skin.id in owned_set else "未拥有"
        lines.append(
            f"• {skin.id} {skin.name}：{skin.exchange_label}（{state}）"
        )
    lines.append("")
    lines.append("用法：【皮肤兑换 皮肤ID/名称】")
    return "\n".join(lines)


def _categories_text(categories: Iterable[str]) -> str:
    return "、".join(CATEGORY_LABELS.get(str(item), str(item)) for item in categories)


def equip_result_message(result: SkinOperationResult) -> str:
    if result.status == "applied":
        categories = result.data.get("categories") or ()
        suffix = f"\n本次生效：{_categories_text(categories)}" if categories else ""
        return f"✅ 已使用皮肤【{result.skin_name}】（ID {result.skin_id}）。{suffix}"
    if result.status == "already_equipped":
        return f"【{result.skin_name}】已经在使用中。"
    if result.status == "not_owned":
        return f"你还没有获得皮肤【{result.skin_name}】，可通过【皮肤兑换】或活动奖励获得。"
    if result.status == "unknown_skin":
        return "未找到该皮肤，请用【皮肤列表】查看可用的 ID 与名称。"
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
            return f"✅ 已取消【{label}】，恢复默认文案。"
        categories = result.data.get("categories") or ()
        if categories:
            return f"✅ 已取消皮肤【{result.skin_name}】的装备：{_categories_text(categories)}，恢复默认文案。"
        return "✅ 已取消全部皮肤，恢复默认文案。"
    if result.status == "already_default":
        return "当前没有装备任何皮肤，已是默认效果。"
    if result.status == "not_equipped":
        if result.category:
            label = CATEGORY_LABELS.get(result.category, result.category)
            return f"【{label}】当前没有装备皮肤。"
        return f"皮肤【{result.skin_name}】当前没有装备。"
    if result.status == "unknown_target":
        return "未找到该类别或皮肤，请用【皮肤帮助】查看可用类别，或用【皮肤列表】查看皮肤。"
    if result.status == "schema_missing":
        return "皮肤系统尚未完成数据升级，请稍后再试。"
    if result.status == "validation_error":
        return "皮肤请求缺少必要信息，请重新发送指令。"
    if result.reason == "operation_payload_conflict":
        return "这条指令已经用于另一项皮肤操作，请重新发送新的指令。"
    return "取消皮肤未完成，请稍后再试。"


def exchange_result_message(result: SkinOperationResult) -> str:
    if result.status == "applied":
        currency = CURRENCY_LABELS.get(
            str(result.data.get("currency", "")), str(result.data.get("currency", ""))
        )
        return (
            f"✅ 兑换成功：使用 {currency} {result.data.get('cost', 0)} "
            f"兑换了皮肤【{result.skin_name}】，剩余 {result.data.get('balance', 0)}。"
        )
    if result.status == "already_owned":
        return f"你已经拥有皮肤【{result.skin_name}】，无需重复兑换。"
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
        return "未找到该皮肤，请用【皮肤列表】查看可用的 ID 与名称。"
    if result.status == "schema_missing":
        return "皮肤系统尚未完成数据升级，请稍后再试。"
    if result.status == "state_changed":
        return "积分状态已更新，请重新查看后再兑换。"
    if result.reason == "operation_payload_conflict":
        return "这条指令已经用于另一项皮肤操作，请重新发送新的指令。"
    return "皮肤兑换未完成，本次未扣除积分，请稍后再试。"


def grant_result_message(result: SkinOperationResult, *, target_label: str) -> str:
    if result.status == "applied":
        return f"🎁 已向 {target_label} 赠送皮肤【{result.skin_name}】（ID {result.skin_id}）。"
    if result.status == "already_owned":
        return f"{target_label} 已经拥有皮肤【{result.skin_name}】。"
    if result.status == "duplicate":
        return "本次赠送请求已经处理，无需重复提交。"
    if result.status == "unknown_skin":
        return "未找到该皮肤，请用【皮肤列表】查看可用的 ID 与名称。"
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
