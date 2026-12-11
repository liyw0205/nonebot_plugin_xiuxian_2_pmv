"""Export a static map of legacy and neutral configuration reads."""

from __future__ import annotations

import argparse
import ast
import json
from pathlib import Path
import sys
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
PACKAGE = ROOT / "nonebot_plugin_xiuxian_2"
DEFAULT_OUTPUT = ROOT / "doc" / "platform_inventory" / "config_reads.json"
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _literal(node: ast.AST | None) -> Any:
    if node is None:
        return None
    try:
        return ast.literal_eval(node)
    except (ValueError, TypeError, SyntaxError):
        return ast.unparse(node)


def _python_files(root: Path):
    return sorted(
        path for path in root.rglob("*.py")
        if "__pycache__" not in path.parts and "vendor" not in path.parts
    )


def legacy_config_fields(path: Path) -> dict[str, dict[str, Any]]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    config = next(
        (node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == "XiuConfig"),
        None,
    )
    initializer = next(
        (
            node for node in (config.body if config else ())
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == "__init__"
        ),
        None,
    )
    if initializer is None:
        return {}
    fields: dict[str, dict[str, Any]] = {}
    for node in ast.walk(initializer):
        targets = node.targets if isinstance(node, ast.Assign) else [node.target] if isinstance(node, ast.AnnAssign) else []
        value = node.value if isinstance(node, (ast.Assign, ast.AnnAssign)) else None
        for target in targets:
            if (
                isinstance(target, ast.Attribute)
                and isinstance(target.value, ast.Name)
                and target.value.id == "self"
            ):
                fields[target.attr] = {
                    "line": node.lineno,
                    "default": _literal(value),
                }
    return fields


def setting_definitions(path: Path) -> dict[str, dict[str, Any]]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    result: dict[str, dict[str, Any]] = {}
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Name):
            continue
        if node.func.id != "SettingDefinition" or not node.args:
            continue
        name = _literal(node.args[0])
        if not isinstance(name, str):
            continue
        values = {keyword.arg: _literal(keyword.value) for keyword in node.keywords if keyword.arg}
        result[name] = {
            "line": node.lineno,
            "type": _literal(node.args[1]) if len(node.args) > 1 else None,
            **values,
        }
    return result


def editable_config_fields(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    for node in tree.body:
        if not isinstance(node, ast.Assign):
            continue
        if not any(isinstance(target, ast.Name) and target.id == "CONFIG_EDITABLE_FIELDS" for target in node.targets):
            continue
        if isinstance(node.value, ast.Dict):
            return {
                str(key.value)
                for key in node.value.keys
                if isinstance(key, ast.Constant) and isinstance(key.value, str)
            }
    return set()


def config_readers(root: Path, field_names: set[str], setting_names: set[str]) -> dict[str, dict[str, list[dict[str, Any]]]]:
    legacy: dict[str, list[dict[str, Any]]] = {name: [] for name in field_names}
    neutral: dict[str, list[dict[str, Any]]] = {name: [] for name in setting_names}
    for path in _python_files(root):
        try:
            source = path.read_text(encoding="utf-8")
            tree = ast.parse(source, filename=str(path))
        except (OSError, SyntaxError):
            continue
        relative = path.relative_to(ROOT).as_posix() if path.is_relative_to(ROOT) else path.name
        config_names = {"XiuConfig"}
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom):
                for alias in node.names:
                    if alias.name == "XiuConfig":
                        config_names.add(alias.asname or alias.name)
        config_instances: set[str] = set()
        for node in ast.walk(tree):
            if not isinstance(node, (ast.Assign, ast.AnnAssign)):
                continue
            value = node.value
            if not isinstance(value, ast.Call) or not isinstance(value.func, ast.Name) or value.func.id not in config_names:
                continue
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            config_instances.update(target.id for target in targets if isinstance(target, ast.Name))

        for node in ast.walk(tree):
            if isinstance(node, ast.Attribute) and node.attr in field_names:
                is_config_read = (
                    isinstance(node.value, ast.Call)
                    and isinstance(node.value.func, ast.Name)
                    and node.value.func.id in config_names
                ) or isinstance(node.value, ast.Name) and node.value.id in config_instances
                if is_config_read:
                    legacy[node.attr].append({"file": relative, "line": node.lineno})
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id == "getattr"
                and len(node.args) >= 2
            ):
                target, key = node.args[:2]
                if isinstance(key, ast.Constant) and isinstance(key.value, str) and key.value in field_names:
                    is_config_read = (
                        isinstance(target, ast.Call)
                        and isinstance(target.func, ast.Name)
                        and target.func.id in config_names
                    ) or isinstance(target, ast.Name) and target.id in config_instances
                    if is_config_read:
                        legacy[key.value].append({"file": relative, "line": node.lineno})
            if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute):
                continue
            if node.func.attr not in {"get", "get_bool", "get_int", "get_str"} or not node.args:
                continue
            key = _literal(node.args[0])
            if isinstance(key, str) and key in setting_names:
                neutral[key].append({
                    "file": relative,
                    "line": node.lineno,
                    "accessor": node.func.attr,
                })
    for reads in (legacy, neutral):
        for locations in reads.values():
            locations.sort(key=lambda item: (item["file"], item["line"]))
    return {"legacy": legacy, "neutral": neutral}


def build_inventory(package: Path = PACKAGE) -> dict[str, Any]:
    legacy_path = package / "infrastructure/config/main.py"
    settings_path = package / "bootstrap/context.py"
    legacy = legacy_config_fields(legacy_path)
    neutral = setting_definitions(settings_path)
    editable = editable_config_fields(package / "features/plugin_config/schema.py")
    for name, definition in legacy.items():
        definition["editable_in_plugin_config"] = name in editable
    reads = config_readers(package, set(legacy), set(neutral))
    return {
        "schema": 1,
        "source": "AST of XiuConfig, SettingDefinition and Python configuration readers",
        "scope": {
            "legacy": "self assignments in XiuConfig.__init__ and accesses via XiuConfig() aliases",
            "neutral": "literal SettingDefinition calls in bootstrap/context.py and matching get/get_bool/get_int/get_str keys",
            "limitations": "dynamic keys, indirect providers, environment access and semantic precedence require manual review",
        },
        "precedence": {
            "config_service": ["environment", "deployment_provider", "JSON config file", "code default"],
            "legacy_settings_provider": ["NoneBot driver config", "persisted XiuConfig", "call-site default"],
            "note": "These are distinct read paths; matching names do not imply identical ownership or precedence.",
        },
        "counts": {
            "legacy_fields": len(legacy),
            "legacy_fields_with_literal_reads": sum(bool(locations) for locations in reads["legacy"].values()),
            "legacy_fields_editable": sum(bool(item["editable_in_plugin_config"]) for item in legacy.values()),
            "neutral_settings": len(neutral),
            "neutral_settings_with_literal_reads": sum(bool(locations) for locations in reads["neutral"].values()),
        },
        "legacy_fields": legacy,
        "neutral_settings": neutral,
        "reads": reads,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="export-config-read-inventory")
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--stdout", action="store_true")
    args = parser.parse_args(argv)
    payload = json.dumps(build_inventory(), ensure_ascii=False, sort_keys=True, indent=2) + "\n"
    if args.stdout:
        print(payload, end="")
        return 0
    output = args.output.expanduser().resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(payload, encoding="utf-8")
    print(output)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
