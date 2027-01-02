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

PERCENT_FIELDS = frozenset({
    "critical_rate", "critical_damage", "crit_resist",
    "crit_damage_reduction", "damage_reduction", "boss_damage_bonus", "armor_penetration",
})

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
    from ...core.number_format import number_to

    # 面板中的大气血、攻击、真元及变化量统一使用修仙界数额读法（万/亿…），
    # 小数加成则保留细节，百分比由 _fmt_value 单独处理。
    if abs(value - round(value)) < 1e-6:
        return number_to(int(round(value)))
    if abs(value) >= 10_000:
        return number_to(value)
    return f"{value:.4f}".rstrip("0").rstrip(".")


def _fmt_pct_or_raw(key: str, value: float) -> str:
    return _fmt_num(value)


def _fmt_signed(value: float) -> str:
    return f"+{_fmt_num(value)}" if value > 0 else _fmt_num(value)


def _fmt_value(key: str, value: float) -> str:
    if key in PERCENT_FIELDS:
        return f"{value * 100:.1f}%"
    return _fmt_num(value)


def _fmt_delta(key: str, value: float) -> str:
    if abs(value) < 1e-9:
        return "相同"
    arrow = "📈" if value > 0 else "📉"
    if key in PERCENT_FIELDS:
        return f"{arrow}{value * 100:+.1f}%".replace("+", "+", 1)
    return f"{arrow}{_fmt_signed(value)}"


def _required_realm(info: dict) -> str:
    """Translate an item's numeric rank into the realm name a player knows."""
    try:
        from ...infrastructure.config.main import added_ranks, convert_rank

        raw = int(info.get("rank", -1))
        if raw < 0:
            return ""
        index = 23 if raw == -5 else raw + added_ranks()
        names = convert_rank("江湖好手")[1]
        return str(names[min(index, len(names) - 1)])
    except Exception:
        return ""


def _item_header(info: dict | None, fallback_name: str) -> str:
    if not info:
        return f"「{fallback_name}」"
    name = str(info.get("name") or fallback_name)
    parts = [f"「{name}」"]
    grade = str(info.get("level") or "").strip()
    if grade:
        parts.append(grade)
    realm = _required_realm(info)
    if realm:
        parts.append(f"需{realm}")
    return " · ".join(parts)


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
            return self._reject("user_missing", "profile", "还没在仙途上留下你的名字，先发送「我要修仙」入门吧。")
        buffs = self.buff_reader(user_id)

        id_a, data_a = self._resolve_item(item_a)
        if not data_a:
            return self._reject("compare_item_missing", item_a, f"没有找到「{item_a}」这件物品，可发送「我的背包」看看都有些什么。")
        slot_a = self._slot_of(data_a)
        if not slot_a:
            itype = str(data_a.get("item_type") or "该类型")
            return self._reject("compare_item_type_unsupported", itype, f"「{data_a.get('name')}」是{itype}，不是功法或装备，比不了穿戴效果。")
        field_a, label_a = slot_a
        cur_a = buffs.get(field_a) or 0

        if item_b is not None and str(item_b).strip():
            id_b, data_b = self._resolve_item(str(item_b))
            if not data_b:
                return self._reject("compare_item_missing", str(item_b), f"没有找到「{item_b}」这件物品，可发送「我的背包」看看都有些什么。")
            slot_b = self._slot_of(data_b)
            if not slot_b:
                itype = str(data_b.get("item_type") or "该类型")
                return self._reject("compare_item_type_unsupported", itype, f"「{data_b.get('name')}」是{itype}，不是功法或装备，比不了穿戴效果。")
            field_b, label_b = slot_b
            if field_a != field_b:
                return self._reject(
                    "compare_item_slot_mismatch", label_a,
                    f"「{data_a.get('name')}」是{label_a}，「{data_b.get('name')}」是{label_b}，戴的位置不一样，没法互相替换对比。",
                )
            base = self.panel_calculator(user_id, buffs)
            panel_a = self.panel_calculator(user_id, {**buffs, field_a: id_a})
            panel_b = self.panel_calculator(user_id, {**buffs, field_b: id_b})
            name_a = str(data_a.get("name") or item_a)
            name_b = str(data_b.get("name") or item_b)
            if not base or not panel_a or not panel_b:
                return self._reject("compare_attributes_unavailable", user_id, "暂时算不出你完整的属性，先用「我的状态」看看角色数据是否齐全。")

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
                "item_a_info": data_a, "item_b_info": data_b,
                "rows": rows, "verdict": verdict, "preview_only": True,
            }
            result["reply"] = format_compare_reply(result)
            result["text"] = result["reply"].plain
            return result

        base = self.panel_calculator(user_id, buffs)
        panel = self.panel_calculator(user_id, {**buffs, field_a: id_a})
        if not base or not panel:
            return self._reject("compare_attributes_unavailable", user_id, "暂时算不出你完整的属性，先用「我的状态」看看角色数据是否齐全。")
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
            "candidate_info": data_a,
            "current_info": self.lookup_by_id(str(cur_a)) if cur_a else None,
            "rows": rows, "verdict": verdict, "preview_only": True,
        }
        result["reply"] = format_compare_reply(result)
        result["text"] = result["reply"].plain
        return result

    @staticmethod
    def _verdict_both(rows: list[dict[str, Any]], name_a: str, name_b: str) -> str:
        a_better = sum(1 for r in rows if r["delta"] < 0 and r["key"] in {"max_hp", "max_mp", "attack", "speed"})
        b_better = sum(1 for r in rows if r["delta"] > 0 and r["key"] in {"max_hp", "max_mp", "attack", "speed"})
        if a_better > b_better:
            return f"论气血、攻击和速度，「{name_a}」比「{name_b}」更硬气些，要不要会心或减伤就看你自己的路数。"
        if b_better > a_better:
            return f"论气血、攻击和速度，「{name_b}」比「{name_a}」更硬气些，要不要会心或减伤就看你自己的路数。"
        return "两件各有长处，照上面的差值挑合你路数的就好。"

    @staticmethod
    def _verdict_single(rows: list[dict[str, Any]], cur: str, cand: str, empty: bool) -> str:
        ups = [r["label"] for r in rows if r["delta"] > 1e-6 and r["key"] in {"max_hp", "max_mp", "attack", "speed"}]
        downs = [r["label"] for r in rows if r["delta"] < -1e-6 and r["key"] in {"max_hp", "max_mp", "attack", "speed"}]
        head = f"这个位置还空着，换上「{cand}」之后会是这样：" if empty else f"把「{cur}」换成「{cand}」，会变成这样："
        parts = [head]
        if ups:
            parts.append("见长的是：" + "、".join(ups) + "。")
        if downs:
            parts.append("弱一些的是：" + "、".join(downs) + "，掂量着来。")
        if not ups and not downs:
            parts.append("主要属性几乎没变，差别只在细枝末节。")
        return "".join(parts)

    @staticmethod
    def _reject(reason: str, subject: str, message: str) -> dict[str, Any]:
        reply = _card(("【装备对比】", "---", message),
                      buttons=(("我的背包", "我的背包"), ("我的装备", "我的装备")))
        return {"ok": False, "reason": reason, "subject": subject, "message": message,
                "text": reply.plain, "reply": reply}

    def usage(self, user_id: str) -> dict[str, Any]:
        user_id = str(user_id)
        if not self.profile_checker(user_id):
            return self._reject("user_missing", "profile", "还没在仙途上留下你的名字，先发送「我要修仙」入门吧。")
        buffs = self.buff_reader(user_id)
        lines: list[Any] = ["【装备对比】", "---", "把候选装备套到你现在这身上算一算，不会动你的装备。",
                            "· 装备对比 <物品名>：跟身上同位置的装备比",
                            "· 装备对比 <物品A> <物品B>：两件同位置的物品互相比",
                            "你现在的穿戴："]
        lines.extend("· " + line for line in self._current_equipped_names(user_id, buffs))
        reply = _card(tuple(lines), buttons=(("我的装备", "我的装备"), ("我的背包", "我的背包")))
        return {"ok": True, "reason": "", "subject": "", "message": reply.plain,
                "text": reply.plain, "reply": reply, "current": buffs}



def _card(lines, *, links=(), buttons=()):
    from ...core.messaging import TextReply

    return TextReply(tuple(lines), tuple(links), tuple(buttons))


def format_compare_reply(result: dict) -> Any:
    """Render a comparison as a player-facing card: real item names, grades, blue links."""
    if not result.get("ok"):
        return _card(("【装备对比】", "---", str(result.get("message") or "这次比不了。")),
                     buttons=(("我的背包", "我的背包"),))
    slot = str(result.get("slot") or "装备")
    if result.get("mode") == "two_items":
        name_a = result["item_a"]["name"]
        name_b = result["item_b"]["name"]
        now = str(result.get("current_equipped") or "空")
        lines: list[Any] = [f"【{name_a} ↔ {name_b}】", "---",
                            f"两件都是{slot}，现在身上的是「{now}」。"]
        info_a = result.get("item_a_info") or {}
        info_b = result.get("item_b_info") or {}
        if info_a:
            lines.append("其中：" + _item_header(info_a, name_a))
        if info_b:
            lines.append("　　　" + _item_header(info_b, name_b))
        lines.append("")
        for r in result["rows"]:
            va, vb = r["item_a"], r["item_b"]
            diff = r["delta"]
            if abs(diff) < 1e-9 and r["key"] not in {"attack", "max_hp", "critical_rate"}:
                continue
            lines.append(f"· {r['label']}：{_fmt_value(r['key'], va)} ↔ {_fmt_value(r['key'], vb)}  {_fmt_delta(r['key'], diff)}")
        lines.append("")
        lines.append(result.get("verdict", ""))
        links = ((f"只比 {name_a}", f"装备对比 {name_a}"), (f"只比 {name_b}", f"装备对比 {name_b}"))
        return _card(tuple(lines), links=links, buttons=(("我的装备", "我的装备"), ("我的背包", "我的背包")))
    cur = str(result.get("current_item") or "空")
    cand = str(result.get("candidate_item") or "")
    info_c = result.get("candidate_info") or {}
    info_cur = result.get("current_info") or {}
    lines = [f"【{cur} → {cand}】", "---",
             f"换上之后会这样（{slot}，只算不换）："]
    head_bits = []
    if info_c:
        head_bits.append(_item_header(info_c, cand))
    if info_cur and cur != "（空）":
        head_bits.append("现在：" + _item_header(info_cur, cur))
    if head_bits:
        lines.append(" · ".join(head_bits))
        lines.append("")
    for r in result["rows"]:
        d = r["delta"]
        if abs(d) < 1e-9 and r["key"] not in {"attack", "max_hp", "critical_rate"}:
            continue
        lines.append(
            f"· {r['label']}：{_fmt_value(r['key'], r['current'])} → {_fmt_value(r['key'], r['candidate'])}  {_fmt_delta(r['key'], d)}"
        )
    lines.append("")
    lines.append(result.get("verdict", ""))
    buttons = (("换上它", f"使用 {cand}"), ("我的装备", "我的装备")) if cand else (("我的装备", "我的装备"),)
    return _card(tuple(lines), buttons=buttons)


def format_compare_text(result: dict[str, Any]) -> str:
    """Plain-text fallback mirroring the card (no markdown, no internal ids)."""
    reply = format_compare_reply(result)
    text = reply.plain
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
