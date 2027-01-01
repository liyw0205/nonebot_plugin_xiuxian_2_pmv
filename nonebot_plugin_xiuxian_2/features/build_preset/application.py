from __future__ import annotations

import threading
import uuid
from pathlib import Path
from typing import Any, Mapping

from ...paths import get_paths
from .domain import (
    ACCESSORY_SLOTS,
    PRESET_SLOTS,
    SLOT_LABELS,
    BuildPresetResult,
    accessory_name,
    build_content,
    coerce_content,
    compute_diff,
    describe_changes,
    validate_preset_name,
)
from .repository import BuildPresetRepository


COMMAND_NAME = "流派预设"
COMMAND_ALIASES = ("搭配预设", "BD预设", "流派搭配", "build预设")

HELP_LINES = (
    "【流派预设】把一整套穿戴存成名字，之后一条指令整套换上。",
    "---",
    "· 流派预设 保存 <名字>：把现在身上的功法、辅修、法器、防具和饰品存成这套预设",
    "· 流派预设：看看已经存了哪些预设",
    "· 流派预设 查看 <名字>：翻看这套预设里都有什么",
    "· 流派预设 对比 <名字>：先算算换上之后属性怎么变，不会动你的装备",
    "· 流派预设 切换 <名字>：按预设整套换上",
    "· 流派预设 删除 <名字>：忘掉这套预设",
    "说明：保存时没戴饰品的部位，换装时会保持原样，不会把你身上的饰品卸下来。",
)
HELP_TEXT = "\n".join(HELP_LINES)

ACTION_ALIASES = {
    "": "list",
    "列表": "list",
    "list": "list",
    "保存": "save",
    "save": "save",
    "记录": "save",
    "查看": "view",
    "view": "view",
    "详情": "view",
    "对比": "preview",
    "预览": "preview",
    "compare": "preview",
    "preview": "preview",
    "切换": "apply",
    "应用": "apply",
    "apply": "apply",
    "切换流派": "apply",
    "删除": "delete",
    "移除": "delete",
    "delete": "delete",
    "帮助": "help",
    "help": "help",
    "?": "help",
}


def parse_build_command(text: str) -> dict[str, Any]:
    """Pure parser for 流派预设 text arguments (no NoneBot dependency).

    Accepts either raw args ("保存 剑修") or the full command text
    ("流派预设 保存 剑修"). Returns {"action": ..., "name": ..., "args": ...}.
    """
    raw = str(text or "").strip()
    for prefix in (COMMAND_NAME, *COMMAND_ALIASES):
        if raw == prefix:
            raw = ""
            break
        if raw.startswith(prefix) and raw[len(prefix) : len(prefix) + 1] in (" ", "\t", "\u3000"):
            raw = raw[len(prefix) :].strip()
            break
    parts = raw.split(None, 1)
    head = parts[0] if parts else ""
    rest = parts[1].strip() if len(parts) > 1 else ""
    action = ACTION_ALIASES.get(head, ACTION_ALIASES.get(head.lower(), "unknown"))
    if action == "unknown" and not head:
        action = "list"
    # If user typed e.g. "流派预设 剑修" (just a preset name), treat as 查看 <名字>.
    if action == "unknown":
        return {"action": "view", "name": raw, "args": rest, "raw": raw}
    if action == "view" and not rest:
        # 查看 without a name lists all presets; name stays empty.
        return {"action": "list", "name": "", "args": "", "raw": raw}
    return {"action": action, "name": rest, "args": rest, "raw": raw}


def _format_preset_summary(preset: Mapping[str, Any], item_provider: Any = None) -> str:
    content = coerce_content(preset["content"])
    lines = [f"【{preset.get('name') or preset.get('preset_name')}】"]
    for slot in PRESET_SLOTS:
        item_id = content["buff_slots"][slot]
        from .domain import resolve_item_name

        lines.append(f"· {SLOT_LABELS[slot]}：{resolve_item_name(item_id, item_provider)}")
    from .domain import accessory_uid

    for slot in ACCESSORY_SLOTS:
        uid = content["accessories"][slot]
        if uid is None:
            desc = "保持不变"
        else:
            desc = f"饰品({uid})"
        lines.append(f"· {SLOT_LABELS[slot]}：{desc}")
    return "\n".join(lines)


def _call_attr_calculator(
    attr_calculator: Any,
    user_id: str,
    before_buffs: Mapping[str, int],
    after_buffs: Mapping[str, int],
    before_accessories: Mapping[str, Any],
    after_accessories: Mapping[str, Any],
) -> dict[str, Any] | None:
    if attr_calculator is None:
        return None
    attempts = (
        lambda: attr_calculator(user_id, before_buffs, before_accessories, after_buffs, after_accessories),
        lambda: attr_calculator(user_id=user_id, before_buffs=before_buffs, before_accessories=before_accessories, after_buffs=after_buffs, after_accessories=after_accessories),
        lambda: attr_calculator(user_id, after_buffs, after_accessories),
        lambda: attr_calculator(after_buffs, after_accessories),
    )
    last_exc: Exception | None = None
    for attempt in attempts:
        try:
            value = attempt()
        except TypeError as exc:
            last_exc = exc
            continue
        if isinstance(value, Mapping):
            return dict(value)
        return {"value": value} if value is not None else None
    return None


def _format_attr_delta(attr_changes: Mapping[str, Any] | None) -> str:
    if not attr_changes:
        return ""
    lines: list[str] = []
    for key, value in attr_changes.items():
        if isinstance(value, Mapping):
            before = value.get("before")
            after = value.get("after")
            delta = value.get("delta")
            if delta is None and isinstance(before, (int, float)) and isinstance(after, (int, float)):
                delta = after - before
            label = value.get("label", key)
            if isinstance(delta, (int, float)) and delta:
                sign = "+" if delta > 0 else ""
                lines.append(f"· {label}：{sign}{round(delta, 4) if isinstance(delta, float) else delta}")
            elif before is not None and after is not None and before != after:
                lines.append(f"· {label}：{before} → {after}")
        elif isinstance(value, (int, float)) and value:
            sign = "+" if value > 0 else ""
            lines.append(f"· {key}：{sign}{round(value, 4) if isinstance(value, float) else value}")
    return "\n".join(lines)



def _card(lines, *, links=(), buttons=(), reason="", subject=""):
    from ...core.messaging import TextReply

    return TextReply(tuple(lines), tuple(links), tuple(buttons), reason, subject)


def _not_found(user_id: str, name: str) -> dict[str, Any]:
    reply = _card(
        ("【流派预设】", f"没有找到叫「{name}」的预设。", "存过的预设都在「流派预设」里。"),
        buttons=(("查看预设", "流派预设"), ("保存这套", "流派预设 帮助")),
        reason="preset_not_found", subject=name,
    )
    text = reply.plain
    return {
        "ok": False, "status": "rejected", "reason": "preset_not_found", "subject": name,
        "message": text, "text": text, "reply": reply,
    }


def _preset_lines(
    preset: Mapping[str, Any], item_provider: Any = None, accessory_lookup: Mapping[str, Any] | None = None
) -> list[Any]:
    from .domain import resolve_item_name

    content = coerce_content(preset["content"])
    lookup = accessory_lookup or {}
    name = preset.get("name") or preset.get("preset_name")
    lines: list[Any] = [f"【流派预设 · {name}】", "---"]
    for slot in PRESET_SLOTS:
        lines.append(f"· {SLOT_LABELS[slot]}：{resolve_item_name(content['buff_slots'][slot], item_provider)}")
    for slot in ACCESSORY_SLOTS:
        uid = content["accessories"][slot]
        if uid is None:
            shown = "保持原样"
        else:
            found = lookup.get(uid)
            shown = accessory_name(found) if found else "一件饰品"
        lines.append(f"· {SLOT_LABELS[slot]}：{shown}")
    return lines


class BuildPresetApplication:
    """Feature application service for 流派预设 (pure Python, no NoneBot)."""

    def __init__(
        self,
        game_db: str | Path | None = None,
        player_db: str | Path | None = None,
        *,
        repository: BuildPresetRepository | None = None,
        item_provider: Any = None,
        attr_calculator: Any = None,
    ) -> None:
        if repository is not None:
            self.repository = repository
        else:
            paths = get_paths()
            self.repository = BuildPresetRepository(
                game_db or paths.game_db,
                player_db or paths.player_db,
            )
        self.item_provider = item_provider
        self.attr_calculator = attr_calculator

    # ---- Public query / command methods ----
    def list(self, user_id: str, item_provider: Any = None) -> dict[str, Any]:
        presets = self.repository.list_presets(user_id)
        provider = item_provider if item_provider is not None else self.item_provider
        from .domain import resolve_item_name

        lines: list[Any] = []
        if presets:
            lines.append(f"【流派预设】你已存下 {len(presets)} 套：")
            lines.append("---")
        else:
            lines.extend(("【流派预设】", "还没存过流派预设。把现在这身搭配存下来，以后换装只需一句话。", "---",
                          '示例：发送「流派预设 保存 剑修」'))
        links = []
        for preset in presets:
            content = preset["content"]
            buff_desc = [resolve_item_name(content["buff_slots"][slot], provider) for slot in PRESET_SLOTS]
            lines.append([f"· {preset['name']}", ("  换上", f"流派预设 切换 {preset['name']}")])
            lines.append(
                f"  功法 {buff_desc[0]} · 辅修 {buff_desc[1]} · 法器 {buff_desc[2]} · 防具 {buff_desc[3]}"
            )
            links.append((f"对比 {preset['name']}", f"流派预设 对比 {preset['name']}"))
        if presets:
            lines.append("")
            lines.append("点下面的名字可以先对比，再决定换不换。")
        reply = _card(tuple(lines), links=tuple(links[:6]),
                      buttons=(("查看预设", "流派预设"), ("操作说明", "流派预设 帮助")))
        text = reply.plain
        return {
            "ok": True,
            "status": "applied",
            "reason": "",
            "subject": "",
            "message": text,
            "text": text,
            "reply": reply,
            "presets": presets,
        }

    def save(
        self,
        user_id: str,
        name: str,
        content: Mapping[str, Any] | None = None,
        *,
        operation_id: str | None = None,
        expected_updated_at: str | None = None,
    ) -> BuildPresetResult:
        operation_id = operation_id or uuid.uuid4().hex
        if content is None:
            state = self.repository.read_state(user_id)
            content = build_content(
                buff_slots=state["buffs"],
                accessories=state["equipped_uids"],
            )
        return self.repository.save_preset(
            operation_id, str(user_id), name, content, expected_updated_at=expected_updated_at
        )

    def get_preset(self, user_id: str, name: str) -> dict[str, Any] | None:
        return self.repository.get_preset(user_id, name)

    def view(
        self, user_id: str, name: str, item_provider: Any = None
    ) -> dict[str, Any]:
        preset = self.repository.get_preset(user_id, name)
        if preset is None:
            return _not_found(user_id, name)
        provider = item_provider if item_provider is not None else self.item_provider
        state = self.repository.read_state(user_id)
        lines = _preset_lines(preset, provider, state.get("accessory_lookup") or {})
        reply = _card(
            tuple(lines),
            buttons=(("整套换上", f"流派预设 切换 {name}"), ("先对比", f"流派预设 对比 {name}")),
        )
        text = reply.plain
        return {
            "ok": True,
            "status": "applied",
            "reason": "",
            "subject": name,
            "message": text,
            "text": text,
            "reply": reply,
            "preset": preset,
        }

    def preview(
        self,
        user_id: str,
        name: str,
        item_provider: Any = None,
        attr_calculator: Any = None,
    ) -> dict[str, Any]:
        """Pure read-only preview: current vs preset names, slot diffs, attr delta."""
        user_id = str(user_id)
        preset = self.repository.get_preset(user_id, name)
        if preset is None:
            return {
                "ok": False,
                "status": "rejected",
                "reason": "preset_not_found",
                "subject": name,
                "message": f"未找到流派预设「{name}」。",
                "text": f"未找到流派预设「{name}」。",
                "changes": [],
            }
        state = self.repository.read_state(user_id)
        provider = item_provider if item_provider is not None else self.item_provider
        content = preset["content"]
        diffs = compute_diff(
            state["buffs"],
            state["accessories"],
            content,
            item_provider=provider,
            accessory_lookup=state.get("accessory_lookup") or {},
        )
        # Preview target accessory map for attribute calculator: only non-None keys change.
        after_accessories = dict(state["accessories"])
        for slot in ACCESSORY_SLOTS:
            target_uid = content["accessories"][slot]
            if target_uid is None:
                continue
            found = (state.get("accessory_lookup") or {}).get(target_uid)
            after_accessories[slot] = found if found is not None else target_uid
        changes = describe_changes(diffs)
        attr_changes = _call_attr_calculator(
            attr_calculator if attr_calculator is not None else self.attr_calculator,
            user_id,
            state["buffs"],
            content["buff_slots"],
            state["accessories"],
            after_accessories,
        )
        lines: list[Any] = [f"【流派预设 · 对比「{name}」】", "---",
                            "换上后会这样变（只是算给你看，不会动你的装备）："]
        if changes:
            lines.extend(f"· {c}" for c in changes)
        else:
            lines.append("· 身上这身已经和预设一样了，换上也不会变。")
        attr_text = _format_attr_delta(attr_changes)
        if attr_text:
            lines.append("")
            lines.append("【属性变化】")
            lines.append(attr_text)
        reply = _card(tuple(lines), buttons=(("整套换上", f"流派预设 切换 {name}"), ("查看预设", f"流派预设 查看 {name}")))
        text = reply.plain
        return {
            "ok": True,
            "status": "applied",
            "reason": "",
            "subject": name,
            "message": text,
            "text": text,
            "reply": reply,
            "changes": changes,
            "diffs": diffs,
            "attr_changes": attr_changes,
            "current": {
                "buffs": state["buffs"],
                "accessories": state["equipped_uids"],
            },
            "preset": content,
        }

    def apply(
        self,
        user_id: str,
        name: str,
        content: Mapping[str, Any] | None = None,
        *,
        operation_id: str | None = None,
        expected_buffs: Mapping[str, Any] | None = None,
        expected_equipped: Mapping[str, Any] | None = None,
        item_provider: Any = None,
    ) -> BuildPresetResult:
        operation_id = operation_id or uuid.uuid4().hex
        user_id = str(user_id)
        if content is None:
            preset = self.repository.get_preset(user_id, name)
            if preset is None:
                return BuildPresetResult(
                    False,
                    "rejected",
                    reason="preset_not_found",
                    subject=name,
                    message=f"未找到流派预设「{name}」，未切换任何装备。",
                    preset_name=name,
                )
            content = preset["content"]
        if expected_buffs is None or expected_equipped is None:
            state = self.repository.read_state(user_id)
            if expected_buffs is None:
                expected_buffs = state["buffs"]
            if expected_equipped is None:
                expected_equipped = state["accessories"]
        result = self.repository.apply_preset(
            operation_id,
            user_id,
            name,
            content,
            expected_equipped=expected_equipped,
            expected_buffs=expected_buffs,
        )
        if result.ok and item_provider is None and result.message:
            # Enrich messages with readable item names where helpful.
            pass
        return result

    def delete(
        self, user_id: str, name: str, *, operation_id: str | None = None
    ) -> BuildPresetResult:
        operation_id = operation_id or uuid.uuid4().hex
        return self.repository.delete_preset(operation_id, str(user_id), name)


_DEFAULT_LOCK = threading.Lock()
_DEFAULT_APP: BuildPresetApplication | None = None


def get_default_application() -> BuildPresetApplication:
    global _DEFAULT_APP
    if _DEFAULT_APP is None:
        with _DEFAULT_LOCK:
            if _DEFAULT_APP is None:
                _DEFAULT_APP = BuildPresetApplication()
    return _DEFAULT_APP


def _result_payload(
    ok: bool,
    status: str,
    *,
    reason: str = "",
    subject: str = "",
    message: str = "",
    text: str = "",
    buttons: tuple = (),
    **extra: Any,
) -> dict[str, Any]:
    if isinstance(message, str) and message.startswith(("【", "---")):
        card_lines = tuple(ln for ln in message.split("\n") if ln != "")
    else:
        title = "【流派预设】"
        body = text or message or ("好了，这次操作成功。" if ok else "这次操作没能完成，稍后再试试。")
        card_lines = (title, "---", body)
    reply = _card(card_lines, buttons=buttons, reason=str(reason or ""), subject=str(subject or ""))
    final_text = text or reply.plain
    assert "mqqapi://" not in final_text
    payload = {
        "ok": bool(ok),
        "status": status,
        "reason": str(reason or ""),
        "subject": str(subject or ""),
        "message": message or final_text,
        "text": final_text,
        "reply": reply,
    }
    payload.update(extra)
    return payload


def execute_build_preset(
    user_id: str, raw_args: str, operation_id: str
) -> dict[str, Any]:
    """Adapter-facing entry point: dispatch 流派预设 arguments."""
    app = get_default_application()
    parsed = parse_build_command(raw_args)
    action = parsed["action"]
    name = parsed["name"]
    operation_id = str(operation_id or "").strip() or uuid.uuid4().hex
    user_id = str(user_id)

    if action == "help":
        return _result_payload(True, "applied", message=HELP_TEXT,
                               buttons=(("查看预设", "流派预设"), ("保存这套", "流派预设 帮助")))
    if action == "list":
        return app.list(user_id)
    if action == "save":
        if not name:
            msg = '要存成哪一套？示例：「流派预设 保存 剑修」'
            return _result_payload(False, "rejected", reason="build_preset_invalid_name", subject="", message=msg)
        invalid = validate_preset_name(name)
        if invalid:
            return _result_payload(False, "rejected", reason=invalid, subject=name,
                                   message="这个名字不太合适：1～24 个字，别带空格。")
        res = app.save(user_id, name, operation_id=operation_id)
        data = res.to_dict()
        if res.ok:
            buttons = (("整套换上", f"流派预设 切换 {name}"), ("查看预设", f"流派预设 查看 {name}"))
        else:
            buttons = (("查看预设", "流派预设"), ("操作说明", "流派预设 帮助"))
        return _result_payload(res.ok, data["status"], reason=res.reason, subject=res.subject,
                               message=res.message, buttons=buttons,
                               preset_name=getattr(res, "preset_name", name))
    if action == "view":
        return app.view(user_id, name)
    if action == "preview":
        if not name:
            msg = '想对比哪一套？示例：「流派预设 对比 剑修」'
            return _result_payload(False, "rejected", reason="build_preset_invalid_name", subject="", message=msg)
        out = app.preview(user_id, name)
        payload = _result_payload(
            out["ok"], out["status"], reason=out.get("reason", ""),
            subject=out.get("subject", name), message=out["message"], text=out["text"],
            changes=out.get("changes"), attr_changes=out.get("attr_changes"),
        )
        if out.get("reply") is not None:
            payload["reply"] = out["reply"]
        return payload
    if action == "apply":
        if not name:
            msg = '想换上哪一套？示例：「流派预设 切换 剑修」'
            return _result_payload(False, "rejected", reason="build_preset_invalid_name", subject="", message=msg)
        res = app.apply(user_id, name, operation_id=operation_id)
        applied = bool(getattr(res, "ok", False))
        buttons = (("查看预设", "流派预设"), ("再对比一次", f"流派预设 对比 {name}")) if applied else \
                  (("先对比", f"流派预设 对比 {name}"), ("查看预设", "流派预设"))
        return _result_payload(
            res.ok, res.status, reason=res.reason, subject=res.subject,
            message=res.message, changes=list(res.changes), buttons=buttons,
        )
    if action == "delete":
        if not name:
            msg = '想忘掉哪一套？示例：「流派预设 删除 剑修」'
            return _result_payload(False, "rejected", reason="build_preset_invalid_name", subject="", message=msg)
        res = app.delete(user_id, name, operation_id=operation_id)
        return _result_payload(
            res.ok, res.status, reason=res.reason, subject=res.subject, message=res.message,
            buttons=(("查看预设", "流派预设"),),
        )
    return _result_payload(
        False, "rejected", reason="invalid_subcommand", subject=parsed.get("raw", ""),
        message="没看懂这条指令，可发送「流派预设 帮助」看看怎么用。",
        buttons=(("操作说明", "流派预设 帮助"),),
    )


__all__ = [
    "BuildPresetApplication",
    "COMMAND_ALIASES",
    "COMMAND_NAME",
    "HELP_TEXT",
    "execute_build_preset",
    "get_default_application",
    "parse_build_command",
]
