from __future__ import annotations

import ast
from copy import deepcopy
from pathlib import Path
from typing import Any, Callable

from ...paths import get_paths
from .schema import CONFIG_EDITABLE_FIELDS
from .themes import WEB_PANEL_THEMES, normalize_web_theme


class PluginConfigApplication:
    """Own the legacy XiuConfig panel schema and its source-file boundary."""

    def __init__(
        self,
        config_factory: Callable[[], Any] | None = None,
        config_file: str | Path | None = None,
        writer: Callable[[Path, dict, dict[str, str]], tuple[bool, str]] | None = None,
        runtime_context: Any = None,
    ) -> None:
        self._config_factory = config_factory or self._default_config_factory
        self._config_file = Path(config_file) if config_file else (
            get_paths().package_root / "infrastructure" / "config" / "main.py"
        )
        self._writer = writer
        self._source_signature = None
        self._saved_values: dict[str, Any] = {}
        self.runtime_context = runtime_context

    @staticmethod
    def _default_config_factory():
        from ...infrastructure.config.main import XiuConfig

        return XiuConfig()

    @property
    def runtime_fields(self) -> dict:
        from ..daily.manifest import FEATURE as DAILY
        from ..growth.manifest import FEATURE as GROWTH
        from ..void_realm.manifest import FEATURE as VOID_REALM
        from ..base.manifest import FEATURE as BASE
        from ..dungeon.manifest import FEATURE as DUNGEON

        return {spec.name: {"name": spec.description, "description": spec.description,
                            "type": spec.type, "category": feature.title, "default": spec.default}
                for feature in (DAILY, GROWTH, VOID_REALM, BASE, DUNGEON) for spec in feature.config
                if (feature is not BASE or spec.name.startswith("season_"))
                and (feature is not DUNGEON or spec.name.startswith("cooperative_"))}

    @property
    def editable_fields(self) -> dict:
        if self.runtime_context is None:
            return CONFIG_EDITABLE_FIELDS
        return {**CONFIG_EDITABLE_FIELDS, **self.runtime_fields}

    @property
    def config_file(self) -> Path:
        return self._config_file

    def get_values(self) -> dict[str, Any]:
        config = self._config_factory()
        values = {
            field_name: getattr(config, field_name)
            for field_name in CONFIG_EDITABLE_FIELDS
            if hasattr(config, field_name)
        }
        values.update(deepcopy(self._get_saved_values()))
        if self.runtime_context is not None:
            values.update({key: self.runtime_context.settings.get(key, meta["default"])
                           for key, meta in self.runtime_fields.items()})
        values["web_theme"] = normalize_web_theme(values.get("web_theme", "jade"))
        return values

    def _get_saved_values(self) -> dict[str, Any]:
        # Display persisted literals without executing source or reloading game settings.
        try:
            stat = self._config_file.stat()
            signature = (stat.st_mtime_ns, stat.st_ctime_ns, stat.st_size)
            if signature != self._source_signature:
                tree = ast.parse(self._config_file.read_text(encoding="utf-8"))
                saved: dict[str, Any] = {}
                for node in tree.body:
                    if not isinstance(node, ast.ClassDef) or node.name != "XiuConfig":
                        continue
                    for method in node.body:
                        if not isinstance(method, ast.FunctionDef) or method.name != "__init__":
                            continue
                        for assignment in method.body:
                            if isinstance(assignment, ast.Assign):
                                targets = assignment.targets
                            elif isinstance(assignment, ast.AnnAssign):
                                targets = [assignment.target]
                            else:
                                continue
                            for target in targets:
                                if not (
                                    isinstance(target, ast.Attribute)
                                    and isinstance(target.value, ast.Name)
                                    and target.value.id == "self"
                                    and target.attr in CONFIG_EDITABLE_FIELDS
                                ):
                                    continue
                                try:
                                    saved[target.attr] = ast.literal_eval(assignment.value)
                                except (ValueError, TypeError, SyntaxError):
                                    saved.pop(target.attr, None)
                self._saved_values = saved
                self._source_signature = signature
            return self._saved_values
        except (OSError, UnicodeError, SyntaxError):
            return {}

    def get_web_theme(self) -> str:
        saved = self._get_saved_values()
        value = saved.get("web_theme") if "web_theme" in saved else getattr(
            self._config_factory(), "web_theme", "jade"
        )
        return normalize_web_theme(value)

    def config_by_category(self) -> dict[str, list[dict[str, Any]]]:
        current_config = self.get_values()
        for field_name, value in current_config.items():
            field_type = self.editable_fields[field_name]["type"]
            if field_type in ("list[int]", "list[str]"):
                current_config[field_name] = self.format_list_value_for_display(
                    value, field_type
                )

        grouped: dict[str, list[dict[str, Any]]] = {}
        for field_name, field_info in self.editable_fields.items():
            category = field_info["category"]
            config_item = {
                "field_name": field_name,
                "name": field_info["name"],
                "description": field_info["description"],
                "type": field_info["type"],
                "value": current_config.get(field_name, ""),
            }
            if field_info["type"] == "select" and "options" in field_info:
                config_item["options"] = field_info["options"]
            grouped.setdefault(category, []).append(config_item)
        return grouped

    @staticmethod
    def format_list_value_for_display(value: Any, field_type: str) -> str:
        if not value:
            return ""

        try:
            if isinstance(value, str):
                value = ast.literal_eval(value)
            if isinstance(value, (list, tuple)):
                if field_type == "list[int]":
                    return ", ".join(str(item) for item in value)
                return ", ".join(str(item).strip("\"'") for item in value)
            return str(value)
        except (ValueError, SyntaxError):
            return (
                str(value)
                .replace("[", "")
                .replace("]", "")
                .replace('"', "")
                .replace("'", "")
            )

    def save_values(
        self, new_values: dict | None, *, include_restart_notice: bool = False
    ) -> tuple[bool, str]:
        new_values = dict(new_values or {})
        runtime_values = {key: new_values.pop(key) for key in tuple(new_values) if key.startswith(("daily_", "growth_", "void_daily_", "season_", "cooperative_"))}
        if runtime_values:
            context = self.runtime_context
            if context is None or context.config_service is None:
                return False, "修行配置尚未就绪，请在插件启动后重试。"
            try:
                for key, value in runtime_values.items():
                    if key not in self.runtime_fields:
                        raise KeyError(key)
                    definition = context.settings.definition(key)
                    runtime_values[key] = definition.converter(value)
            except (KeyError, TypeError, ValueError) as exc:
                return False, f"修行配置无效：{exc}"
        if "web_theme" in new_values and (
            not isinstance(new_values["web_theme"], str)
            or new_values["web_theme"] not in WEB_PANEL_THEMES
        ):
            return False, "无效的面板主题，请选择列表中的主题。"
        writer = self._writer
        if writer is None:
            from ...infrastructure.config.literal import write_config_values

            writer = write_config_values
        field_types = {
            name: meta.get("type", "str")
            for name, meta in CONFIG_EDITABLE_FIELDS.items()
        }
        ok, message = writer(self._config_file, new_values, field_types) if new_values else (True, "配置保存成功")
        if ok:
            self._source_signature = None
        if ok and runtime_values:
            try:
                context.settings = context.config_service.update(runtime_values)
            except (OSError, KeyError, ValueError) as exc:
                return False, f"其他配置已保存，但修行配置保存失败：{exc}" if new_values else f"修行配置保存失败：{exc}"
            message += " 修行配置已生效。"
        needs_restart = any(name != "web_theme" for name in new_values)
        if include_restart_notice and ok and needs_restart and "重启" not in message:
            message = message.rstrip("。") + "，重启机器人后生效。"
        if ok and "web_theme" in (new_values or {}):
            message += " 面板主题已生效。"
        return ok, message


__all__ = ["PluginConfigApplication"]
