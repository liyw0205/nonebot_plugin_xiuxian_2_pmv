"""True attribute comparison by substituting equipment in memory only."""

from __future__ import annotations

from typing import Any, Callable

# item_type -> (BuffInfo column, display label)
ITEM_TYPE_SLOTS: dict[str, tuple[str, str]] = {
    "功法": ("main_buff", "功法"),
    "主功法": ("main_buff", "功法"),
    "辅修功法": ("sub_buff", "辅修功法"),
    "神通": ("sec_buff", "神通"),
    "身法": ("effect1_buff", "身法"),
    "瞳术": ("effect2_buff", "瞳术"),
    "法器": ("faqi_buff", "法器"),
    "防具": ("armor_buff", "防具"),
}

COMPARE_FIELDS: tuple[tuple[str, str], ...] = (
    ("max_hp", "气血上限"),
    ("max_mp", "真元上限"),
    ("attack", "攻击"),
    ("critical_rate", "会心率"),
    ("critical_damage", "会心伤害"),
    ("crit_resist", "抗暴"),
    ("crit_damage_reduction", "减会心伤害"),
    ("damage_reduction", "伤害减免"),
    ("boss_damage_bonus", "对首领增伤"),
    ("armor_penetration", "破甲"),
    ("dodge", "闪避"),
    ("speed", "速度"),
)


def _item_catalog():
    from ...infrastructure.database.game_storage import items
    return items


def _user_buff_info(user_id: str) -> dict[str, Any]:
    from ...features.buff.buff_catalog import UserBuffDate
    info = UserBuffDate(str(user_id), initialize_missing=False).BuffInfo
    return dict(info or {}) if isinstance(info, dict) else {}


def _has_profile(user_id: str) -> bool:
    from ...infrastructure.database import DatabaseUnitOfWork
    from ...paths import get_paths
    game_db = get_paths().game_db
    with DatabaseUnitOfWork(game_db, read_only=True) as uow:
        tables = {r["name"] for r in uow.query_all("SELECT name FROM sqlite_master WHERE type='table'")}
        if "user_xiuxian" not in tables:
            return False
        row = uow.query_one("SELECT user_id FROM user_xiuxian WHERE user_id=?", (str(user_id),))
        return row is not None


def _compute_panel(user_id: str, buff_snapshot: dict[str, Any]) -> dict[str, Any] | None:
    from ...infrastructure.database import DatabaseUnitOfWork
    from ...infrastructure.database.game_storage import get_final_attributes, get_base_attributes, items as catalog
    from ...paths import get_paths

    base = get_base_attributes(user_id)
    if not base:
        return None

    # Pre-read real equipped accessories read-only so set bonuses stay accurate
    # without invoking the legacy lazy-creating storage readers.
    acc_equipped: dict[str, Any] = {}
    player_db = get_paths().player_db
    if player_db.is_file():
        with DatabaseUnitOfWork(player_db, read_only=True) as uow:
            uow.execute("PRAGMA query_only=ON")
            tables = {r["name"] for r in uow.query_all("SELECT name FROM sqlite_master WHERE type='table'")}
            if "player_accessory" in tables:
                row = uow.query_one("SELECT * FROM player_accessory WHERE user_id=?", (str(user_id),))
                raw_eq = row.get("equipped") if row else None
                if raw_eq:
                    import json
                    try:
                        decoded = json.loads(raw_eq) if isinstance(raw_eq, str) else raw_eq
                    except (ValueError, TypeError):
                        decoded = {}
                    if isinstance(decoded, dict):
                        acc_equipped = decoded

    impart_info: dict[str, Any] = {}
    impart_db = get_paths().impart_db
    if impart_db.is_file():
        with DatabaseUnitOfWork(impart_db, read_only=True) as uow:
            uow.execute("PRAGMA query_only=ON")
            tables = {r["name"] for r in uow.query_all("SELECT name FROM sqlite_master WHERE type='table'")}
            if "xiuxian_impart" in tables:
                row = uow.query_one("SELECT * FROM xiuxian_impart WHERE user_id=?", (str(user_id),))
                impart_info = dict(row) if row else {}

    tianti_row: dict[str, Any] = {}
    if player_db.is_file():
        with DatabaseUnitOfWork(player_db, read_only=True) as uow:
            uow.execute("PRAGMA query_only=ON")
            tables = {r["name"] for r in uow.query_all("SELECT name FROM sqlite_master WHERE type='table'")}
            if "tianti_info" in tables:
                row = uow.query_one("SELECT * FROM tianti_info WHERE user_id=?", (str(user_id),))
                tianti_row = dict(row) if row else {}

    attr = get_final_attributes(
        user_id,
        include_current=True,
        buff_info_provider=lambda _uid, snap=buff_snapshot: dict(snap),
        item_provider=catalog.get_data_by_item_id,
        impart_provider=lambda _uid, imp=impart_info: dict(imp),
        accessory_provider=lambda _uid, eq=acc_equipped: {"equipped": dict(eq)},
        tianti_provider=lambda _uid, t=tianti_row: dict(t),
        base_provider=lambda _uid, b=base: dict(b),
    )
    if not attr:
        return None
    key_map = {
        "max_hp": "max_hp", "max_mp": "max_mp", "attack": "final_atk",
        "critical_rate": "crit_rate", "critical_damage": "crit_damage",
        "crit_resist": "crit_resist", "crit_damage_reduction": "crit_damage_reduction",
        "damage_reduction": "damage_reduction", "boss_damage_bonus": "boss_damage_bonus",
        "armor_penetration": "armor_penetration", "dodge": "dodge", "speed": "speed",
    }
    return {
        key: float(attr.get(key_map.get(key, key), 0) or 0)
        for key, _ in COMPARE_FIELDS
    }


def _fmt_num(value: float) -> str:
    if abs(value - round(value)) < 1e-6:
        return str(int(round(value)))
    return f"{value:.4f}".rstrip("0").rstrip(".")


def _fmt_pct_or_raw(key: str, value: float) -> str:
    return _fmt_num(value)


def _fmt_signed(value: float) -> str:
    return f"+{_fmt_num(value)}" if value > 0 else _fmt_num(value)


class EquipmentCompareService:
    def __init__(
        self,
        *,
        item_lookup_by_name: Callable[[str], tuple[Any, dict | None]] | None = None,
        item_lookup_by_id: Callable[[Any], dict | None] | None = None,
        buff_reader: Callable[[str], dict[str, Any]] | None = None,
        panel_calculator: Callable[[str, dict[str, Any]], dict[str, float] | None] | None = None,
        profile_checker: Callable[[str], bool] | None = None,
    ) -> None:
        catalog = _item_catalog()
        self.lookup_by_name = item_lookup_by_name or catalog.get_data_by_item_name
        self.lookup_by_id = item_lookup_by_id or catalog.get_data_by_item_id
        self.buff_reader = buff_reader or _user_buff_info
        self.panel_calculator = panel_calculator or _compute_panel
        self.profile_checker = profile_checker or _has_profile

    def _resolve_item(self, token: str) -> tuple[Any, dict[str, Any] | None]:
        text = str(token or "").strip()
        if not text:
            return None, None
        if text.isdigit():
            item_id = text
            data = self.lookup_by_id(item_id)
            return (item_id, data)
        item_id, data = self.lookup_by_name(text)
        return item_id, data

    @staticmethod
    def _slot_of(data: dict[str, Any]) -> tuple[str, str] | None:
        itype = str(data.get("item_type") or "").strip()
        return ITEM_TYPE_SLOTS.get(itype)

    def _item_name(self, item_id: Any) -> str:
        if not item_id:
            return "（空）"
        data = self.lookup_by_id(str(item_id))
        return str(data.get("name") or item_id) if data else str(item_id)

    def _current_equipped_names(self, user_id: str, buffs: dict[str, Any]) -> list[str]:
        lines = []
        for field, label in (
            ("main_buff", "功法"), ("sub_buff", "辅修功法"), ("sec_buff", "神通"),
            ("faqi_buff", "法器"), ("armor_buff", "防具"),
        ):
            cur = buffs.get(field) or 0
            lines.append(f"{label}：{self._item_name(cur)}")
        return lines

    def compare_items(self, user_id: str, item_a: str, item_b: str | None = None) -> dict[str, Any]:
        user_id = str(user_id)
        if not self.profile_checker(user_id):
            return self._reject("user_missing", "profile", "尚未找到你的修仙档案，请先发送「我要修仙」入门。")
        buffs = self.buff_reader(user_id)

        id_a, data_a = self._resolve_item(item_a)
        if not data_a:
            return self._reject("compare_item_missing", item_a, f"未找到物品「{item_a}」，请核对物品名称。")
        slot_a = self._slot_of(data_a)
        if not slot_a:
            itype = str(data_a.get("item_type") or "该类型")
            return self._reject("compare_item_type_unsupported", itype, f"「{data_a.get('name')}」属于{itype}，不属于功法、神通、身法、瞳术、法器或防具，无法进行装备面板对比。")
        field_a, label_a = slot_a
        cur_a = buffs.get(field_a) or 0

        if item_b is not None and str(item_b).strip():
            id_b, data_b = self._resolve_item(str(item_b))
            if not data_b:
                return self._reject("compare_item_missing", str(item_b), f"未找到物品「{item_b}」，请核对物品名称。")
            slot_b = self._slot_of(data_b)
            if not slot_b:
                itype = str(data_b.get("item_type") or "该类型")
                return self._reject("compare_item_type_unsupported", itype, f"「{data_b.get('name')}」属于{itype}，无法与装备或功法进行面板对比。")
            field_b, label_b = slot_b
            if field_a != field_b:
                return self._reject(
                    "compare_item_slot_mismatch", label_a,
                    f"两件物品对应槽位不同（{label_a} vs {label_b}），不能直接替换同一槽位对比。",
                )
            base = self.panel_calculator(user_id, buffs)
            panel_a = self.panel_calculator(user_id, {**buffs, field_a: id_a})
            panel_b = self.panel_calculator(user_id, {**buffs, field_b: id_b})
            name_a = str(data_a.get("name") or item_a)
            name_b = str(data_b.get("name") or item_b)
            if not base or not panel_a or not panel_b:
                return self._reject("compare_attributes_unavailable", user_id, "暂时无法计算该角色的完整战斗属性，请确认角色基础信息完整后再试。")

            rows = []
            for key, label in COMPARE_FIELDS:
                va, vb = panel_a[key], panel_b[key]
                vcur = base[key]
                rows.append({
                    "key": key, "label": label,
                    "current": vcur, "item_a": va, "item_b": vb,
                    "a_vs_current": va - vcur, "b_vs_current": vb - vcur, "delta": vb - va,
                })
            verdict = self._verdict_both(rows, name_a, name_b)
            result = {
                "ok": True, "mode": "two_items", "slot": label_a,
                "item_a": {"id": id_a, "name": name_a},
                "item_b": {"id": id_b, "name": name_b},
                "current_equipped": self._item_name(cur_a),
                "rows": rows, "verdict": verdict, "preview_only": True,
            }
            result["text"] = format_compare_text(result)
            return result

        base = self.panel_calculator(user_id, buffs)
        panel = self.panel_calculator(user_id, {**buffs, field_a: id_a})
        if not base or not panel:
            return self._reject("compare_attributes_unavailable", user_id, "暂时无法计算该角色的完整战斗属性，请确认角色基础信息完整后再试。")
        cand_name = str(data_a.get("name") or item_a)
        cur_name = self._item_name(cur_a)
        rows = []
        for key, label in COMPARE_FIELDS:
            cur_v, new_v = base[key], panel[key]
            rows.append({
                "key": key, "label": label,
                "current": cur_v, "candidate": new_v, "delta": new_v - cur_v,
            })
        verdict = self._verdict_single(rows, cur_name, cand_name, not cur_a)
        result = {
            "ok": True, "mode": "equip_compare", "slot": label_a,
            "current_item": cur_name, "candidate_item": cand_name,
            "item_a": {"id": cur_a, "name": cur_name}, "item_b": {"id": id_a, "name": cand_name},
            "rows": rows, "verdict": verdict, "preview_only": True,
        }
        result["text"] = format_compare_text(result)
        return result

    @staticmethod
    def _verdict_both(rows: list[dict[str, Any]], name_a: str, name_b: str) -> str:
        a_better = sum(1 for r in rows if r["delta"] < 0 and r["key"] in {"max_hp", "max_mp", "attack", "speed"})
        b_better = sum(1 for r in rows if r["delta"] > 0 and r["key"] in {"max_hp", "max_mp", "attack", "speed"})
        if a_better > b_better:
            return f"在气血/攻击/速度等核心维度上，「{name_a}」相对「{name_b}」略占优，具体取舍请结合会心或防御需求。"
        if b_better > a_better:
            return f"在气血/攻击/速度等核心维度上，「{name_b}」相对「{name_a}」略占优，具体取舍请结合会心或防御需求。"
        return "两件物品各有侧重，请按上方各项差值结合自身流派需求选择。"

    @staticmethod
    def _verdict_single(rows: list[dict[str, Any]], cur: str, cand: str, empty: bool) -> str:
        ups = [r["label"] for r in rows if r["delta"] > 1e-6 and r["key"] in {"max_hp", "max_mp", "attack", "speed"}]
        downs = [r["label"] for r in rows if r["delta"] < -1e-6 and r["key"] in {"max_hp", "max_mp", "attack", "speed"}]
        head = f"当前槽位未装备物品，以下为装备「{cand}」后的面板变化。" if empty else f"若将「{cur}」换为「{cand}」："
        parts = [head]
        if ups:
            parts.append("提升项：" + "、".join(ups) + "。")
        if downs:
            parts.append("下降项：" + "、".join(downs) + "，请注意取舍。")
        if not ups and not downs:
            parts.append("核心面板无明显变化（可能仅影响辅助词条）。")
        return "".join(parts)

    @staticmethod
    def _reject(reason: str, subject: str, message: str) -> dict[str, Any]:
        return {"ok": False, "reason": reason, "subject": subject, "message": message, "text": message}

    def usage(self, user_id: str) -> dict[str, Any]:
        user_id = str(user_id)
        if not self.profile_checker(user_id):
            return self._reject("user_missing", "profile", "尚未找到你的修仙档案，请先发送「我要修仙」入门。")
        buffs = self.buff_reader(user_id)
        lines = ["【装备对比 · 用法】", "· 装备对比 <物品名>：对比当前装备与候选物品的真实面板差值", "· 装备对比 <物品A> <物品B>：对比两件同槽位物品代入后的属性", "当前穿戴："] + self._current_equipped_names(user_id, buffs)
        return {"ok": True, "reason": "", "subject": "", "message": "\n".join(lines), "text": "\n".join(lines), "current": buffs}


def format_compare_text(result: dict[str, Any]) -> str:
    if not result.get("ok"):
        return str(result.get("message") or result.get("text") or "对比未能完成。")
    lines = [f"【{result.get('slot', '装备')}属性对比】（预览，不消耗资源）"]
    if result.get("mode") == "two_items":
        lines.append(f"A：{result['item_a']['name']}  |  B：{result['item_b']['name']}（当前穿戴：{result.get('current_equipped', '空')}）")
        lines.append("指标：A相对当前 / B相对当前（B减A）")
        for r in result["rows"]:
            da, db, d = r["a_vs_current"], r["b_vs_current"], r["delta"]
            lines.append(f"{r['label']}：{_fmt_signed(da)} / {_fmt_signed(db)}（B-A {_fmt_signed(d)}）")
    else:
        lines.append(f"当前：{result.get('current_item')}  →  候选：{result.get('candidate_item')}")
        for r in result["rows"]:
            d = r["delta"]
            if abs(d) < 1e-6 and r["label"] not in {"攻击", "气血上限", "会心率"}:
                continue
            sign = "+" if d > 0 else ""
            lines.append(f"{r['label']}：{_fmt_num(r['current'])} → {_fmt_num(r['candidate'])}（{sign}{_fmt_num(d)}）")
    lines.append(result.get("verdict", ""))
    text = "\n".join(lines)
    return text[:1500]


def parse_compare_args(raw_args: str) -> tuple[str, str | None]:
    text = str(raw_args or "").replace("对比", " ").replace("与", " ").replace("对", " ")
    parts = [p for p in text.split() if p]
    if not parts:
        return "", None
    if len(parts) == 1:
        return parts[0], None
    return parts[0], " ".join(parts[1:])


_DEFAULT_SERVICE: EquipmentCompareService | None = None


def compare_for_user(user_id: str, raw_args: str) -> dict[str, Any]:
    global _DEFAULT_SERVICE
    if _DEFAULT_SERVICE is None:
        _DEFAULT_SERVICE = EquipmentCompareService()
    item_a, item_b = parse_compare_args(raw_args)
    if not item_a:
        return _DEFAULT_SERVICE.usage(user_id)
    return _DEFAULT_SERVICE.compare_items(user_id, item_a, item_b)


__all__ = [
    "EquipmentCompareService", "compare_for_user", "format_compare_text",
    "parse_compare_args", "ITEM_TYPE_SLOTS", "COMPARE_FIELDS",
]
