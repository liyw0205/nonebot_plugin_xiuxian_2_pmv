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


def _call_name(node: ast.AST) -> str | None:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        parent = _call_name(node.value)
        return f"{parent}.{node.attr}" if parent else node.attr
    return None


def _runtime_wiring(package: Path) -> dict[str, Any]:
    context_path = package / "bootstrap/context.py"
    service_path = package / "infrastructure/config/service.py"
    legacy_provider_path = package / "infrastructure/config/runtime_settings.py"
    nonebot_provider_path = package / "adapters/nonebot/settings.py"
    entrypoint_path = package / "__init__.py"
    runtime_path = package / "bootstrap/runtime.py"
    plugin_path = package / "plugin.py"

    def parse(path: Path) -> ast.Module:
        if path.is_file():
            return ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        return ast.Module(body=[], type_ignores=[])

    def source(path: Path, node: ast.AST | None = None) -> dict[str, Any]:
        result: dict[str, Any] = {
            "file": path.relative_to(package).as_posix() if path.is_relative_to(package) else path.name
        }
        if node is not None and hasattr(node, "lineno"):
            result["line"] = node.lineno
        return result

    context_tree = parse(context_path)
    builder = next(
        (node for node in ast.walk(context_tree) if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == "build_runtime_context"),
        None,
    )
    config_call = next(
        (
            node for node in ast.walk(builder) if isinstance(node, ast.Call)
            and (_call_name(node.func) or "").endswith("ConfigService")
        ),
        None,
    ) if builder else None
    config_keywords = {
        keyword.arg: ast.unparse(keyword.value)
        for keyword in (config_call.keywords if config_call else ())
        if keyword.arg
    }
    builder_arguments = (
        list(builder.args.posonlyargs) + list(builder.args.args) + list(builder.args.kwonlyargs)
        if builder else []
    )
    has_settings_parameter = any(argument.arg == "settings" for argument in builder_arguments)
    guarded_config_call = False
    if builder and config_call:
        for node in ast.walk(builder):
            if not isinstance(node, ast.If):
                continue
            guarded_none_check = any(
                isinstance(test, ast.Compare)
                and isinstance(test.left, ast.Name)
                and test.left.id == "settings"
                and len(test.ops) == 1
                and isinstance(test.ops[0], ast.Is)
                and any(isinstance(value, ast.Constant) and value.value is None for value in test.comparators)
                for test in ast.walk(node.test)
            )
            if guarded_none_check and any(child is config_call for statement in node.body for child in ast.walk(statement)):
                guarded_config_call = True
                break

    plugin_tree = parse(plugin_path)
    startup_calls: list[dict[str, Any]] = []
    for node in ast.walk(plugin_tree):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) or node.name != "on_startup":
            continue
        for call in ast.walk(node):
            if isinstance(call, ast.Call) and _call_name(call.func) == "build_runtime_context":
                startup_calls.append({
                    "line": call.lineno,
                    "arguments": {keyword.arg: ast.unparse(keyword.value) for keyword in call.keywords if keyword.arg},
                })

    deployment_injected = "deployment_provider" in config_keywords
    nonebot_provider_tree = parse(nonebot_provider_path)

    def function_source(tree: ast.Module, path: Path, name: str) -> dict[str, Any] | None:
        node = next(
            (node for node in ast.walk(tree) if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == name),
            None,
        )
        return source(path, node) if node is not None else None

    settings_bindings = []
    for path, tree in ((entrypoint_path, parse(entrypoint_path)), (plugin_path, plugin_tree)):
        for scope in ast.walk(tree):
            if not isinstance(scope, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            for call in ast.walk(scope):
                if isinstance(call, ast.Call) and _call_name(call.func) == "configure_nonebot_settings":
                    settings_bindings.append({
                        **source(path, call),
                        "caller": scope.name,
                        "arguments": [ast.unparse(argument) for argument in call.args],
                    })
    return {
        "runtime_context": {
            **source(context_path, builder),
            "settings_override_bypasses_config_service": has_settings_parameter and guarded_config_call,
            "config_service_call": {
                **source(context_path, config_call),
                "arguments": config_keywords,
                "deployment_provider_injected": deployment_injected,
            } if config_call else None,
            "effective_precedence": (
                ["environment", "deployment provider", "JSON config file", "code default"]
                if deployment_injected else ["environment", "JSON config file", "code default"]
            ),
            "environment_source": "ConfigService defaults to os.environ" if "environment" not in config_keywords else config_keywords["environment"],
            "deployment_source": (
                config_keywords.get("deployment_provider")
                if deployment_injected else "ConfigService default provider returns an empty mapping"
            ),
        },
        "nonebot_startup": {
            **source(plugin_path),
            "build_runtime_context_calls": startup_calls,
            "settings_argument_passed": any("settings" in call["arguments"] for call in startup_calls),
        },
        "legacy_settings_provider": {
            **source(legacy_provider_path),
            "precedence": ["NoneBot driver config", "persisted XiuConfig", "call-site default"],
            "source_binding": "sources injected into the existing singleton; no host reads in the provider",
            "unbound_library_precedence": ["call-site default"],
            "nonebot_binding": {
                "configure": function_source(nonebot_provider_tree, nonebot_provider_path, "configure_nonebot_settings"),
                "driver_config": function_source(nonebot_provider_tree, nonebot_provider_path, "_driver_config"),
                "persisted_config": function_source(nonebot_provider_tree, nonebot_provider_path, "_persisted_config"),
                "call_sites": settings_bindings,
            },
        },
        "bootstrap_boolean_override": {
            **source(runtime_path),
            "precedence": ["uppercased environment variable", "legacy SettingsProvider", "call-site default"],
        },
        "implementation_sources": {
            "config_service": source(service_path),
            "config_service_default_deployment_provider": "empty mapping",
        },
    }


def _is_settings_receiver(node: ast.AST, settings_names: set[str]) -> bool:
    if isinstance(node, ast.Name):
        return node.id in settings_names
    if isinstance(node, ast.Call):
        return (_call_name(node.func) or "").endswith("get_xiuxian_settings")
    if isinstance(node, ast.Attribute) and node.attr == "settings":
        return True
    return False


def _external_config_receiver(node: ast.AST) -> bool:
    expression = ast.unparse(node)
    if expression in {"DRIVER.config", "get_driver().config", "driver.config"}:
        return True
    if isinstance(node, ast.Name) and node.id.casefold() in {"qq_config", "driver_config"}:
        return True
    if isinstance(node, ast.Call) and _call_name(node.func) == "getattr" and len(node.args) > 1:
        return isinstance(node.args[1], ast.Constant) and node.args[1].value == "config"
    return False


def _scope_chain(node: ast.AST, parents: dict[ast.AST, ast.AST]) -> list[ast.AST]:
    scopes = []
    current = parents.get(node)
    while current is not None:
        if isinstance(current, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Module)):
            scopes.append(current)
        current = parents.get(current)
    return scopes


def _target_index(target: ast.AST, name: str) -> int | None:
    if not isinstance(target, (ast.Tuple, ast.List)):
        return None
    for index, item in enumerate(target.elts):
        if isinstance(item, ast.Name) and item.id == name:
            return index
    return None


def _local_callsite_candidates(
    tree: ast.Module,
    expression: ast.Name,
    parents: dict[ast.AST, ast.AST],
) -> list[str]:
    owner = next(
        (scope for scope in _scope_chain(expression, parents) if isinstance(scope, (ast.FunctionDef, ast.AsyncFunctionDef))),
        None,
    )
    if owner is None:
        return []
    owner_args = list(owner.args.posonlyargs) + list(owner.args.args) + list(owner.args.kwonlyargs)
    reader_index = next((index for index, argument in enumerate(owner_args) if argument.arg == expression.id), None)
    if reader_index is None:
        return []

    functions = [
        node for node in ast.walk(tree)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    ]
    functions_by_name: dict[str, list[ast.FunctionDef | ast.AsyncFunctionDef]] = {}
    for function in functions:
        functions_by_name.setdefault(function.name, []).append(function)
    if len(functions_by_name.get(owner.name, ())) != 1:
        return []
    key_parameters: dict[str, set[int]] = {owner.name: {reader_index}}
    changed = True
    while changed:
        changed = False
        for function in functions:
            arguments = list(function.args.posonlyargs) + list(function.args.args) + list(function.args.kwonlyargs)
            for call in ast.walk(function):
                if not isinstance(call, ast.Call) or not isinstance(call.func, ast.Name):
                    continue
                forwarded = key_parameters.get(call.func.id, set())
                for target_index in forwarded:
                    targets = functions_by_name.get(call.func.id, ())
                    if len(targets) != 1:
                        continue
                    target_function = targets[0]
                    target_arguments = list(target_function.args.posonlyargs) + list(target_function.args.args) + list(target_function.args.kwonlyargs)
                    if target_index >= len(target_arguments):
                        continue
                    target_name = target_arguments[target_index].arg
                    value = call.args[target_index] if target_index < len(call.args) else next(
                        (keyword.value for keyword in call.keywords if keyword.arg == target_name), None
                    )
                    if not isinstance(value, ast.Name):
                        continue
                    source_index = next((index for index, argument in enumerate(arguments) if argument.arg == value.id), None)
                    if source_index is None:
                        continue
                    known = key_parameters.setdefault(function.name, set())
                    if source_index not in known:
                        known.add(source_index)
                        changed = True

    values = []
    for call in ast.walk(tree):
        if not isinstance(call, ast.Call) or not isinstance(call.func, ast.Name):
            continue
        target_indices = key_parameters.get(call.func.id, set())
        targets = functions_by_name.get(call.func.id, ())
        if len(targets) != 1:
            continue
        target_function = targets[0]
        target_arguments = list(target_function.args.posonlyargs) + list(target_function.args.args) + list(target_function.args.kwonlyargs)
        for target_index in target_indices:
            if target_index >= len(target_arguments):
                continue
            target_name = target_arguments[target_index].arg
            value = call.args[target_index] if target_index < len(call.args) else next(
                (keyword.value for keyword in call.keywords if keyword.arg == target_name), None
            )
            if isinstance(value, ast.Constant) and isinstance(value.value, str):
                values.append(value.value)
    return list(dict.fromkeys(values))


def _static_key_candidates(tree: ast.Module, expression: ast.AST, line: int) -> dict[str, Any]:
    parents = {child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}
    scopes = _scope_chain(expression, parents)
    candidates: list[str] = []
    basis = None

    if isinstance(expression, ast.Name):
        current = expression
        while current in parents:
            current = parents[current]
            if not isinstance(current, (ast.For, ast.AsyncFor)):
                continue
            index = _target_index(current.target, expression.id)
            if index is None or not isinstance(current.iter, (ast.List, ast.Tuple)):
                continue
            values = []
            for item in current.iter.elts:
                if not isinstance(item, (ast.List, ast.Tuple)) or index >= len(item.elts):
                    values = []
                    break
                candidate = item.elts[index]
                if not isinstance(candidate, ast.Constant) or not isinstance(candidate.value, str):
                    values = []
                    break
                values.append(candidate.value)
            if values:
                candidates = values
                basis = f"literal loop binding for {expression.id}"
                break
        if not candidates:
            callsite_values = _local_callsite_candidates(tree, expression, parents)
            if callsite_values:
                candidates = callsite_values
                basis = "literal call sites of local forwarding functions"

    mapping_name = expression.value.id if isinstance(expression, ast.Subscript) and isinstance(expression.value, ast.Name) else None
    if not candidates and mapping_name:
        for scope in scopes:
            assignments = []
            for node in ast.walk(scope):
                if not isinstance(node, ast.Assign) or node.lineno >= line or not isinstance(node.value, ast.Dict):
                    continue
                if not any(isinstance(target, ast.Name) and target.id == mapping_name for target in node.targets):
                    continue
                if next(iter(_scope_chain(node, parents)), None) is not scope:
                    continue
                if node.value.values and all(
                    isinstance(value, ast.Constant) and isinstance(value.value, str)
                    for value in node.value.values
                ):
                    values = [value.value for value in node.value.values]
                    assignments.append((node.lineno, values))
            if assignments:
                candidates = max(assignments, key=lambda item: item[0])[1]
                basis = f"literal mapping binding for {mapping_name}"
                break

    return {
        "status": "resolved_candidates" if candidates else "not_resolved_by_local_literal_scan",
        "values": list(dict.fromkeys(candidates)),
        "basis": basis,
    }


def config_readers(root: Path, field_names: set[str], setting_names: set[str]) -> dict[str, Any]:
    legacy: dict[str, list[dict[str, Any]]] = {name: [] for name in field_names}
    neutral: dict[str, list[dict[str, Any]]] = {name: [] for name in setting_names}
    dynamic: list[dict[str, Any]] = []
    external_static_attributes: list[dict[str, Any]] = []
    static_config_attributes: list[dict[str, Any]] = []
    for path in _python_files(root):
        try:
            source = path.read_text(encoding="utf-8")
            tree = ast.parse(source, filename=str(path))
        except (OSError, SyntaxError):
            continue
        relative = path.relative_to(ROOT).as_posix() if path.is_relative_to(ROOT) else path.name
        config_names = {"XiuConfig"}
        settings_names: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom):
                for alias in node.names:
                    if alias.name == "XiuConfig":
                        config_names.add(alias.asname or alias.name)
                    if (node.module or "").endswith("runtime_services") and alias.name == "settings":
                        settings_names.add(alias.asname or alias.name)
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
            if not isinstance(node, (ast.Assign, ast.AnnAssign)) or node.value is None:
                continue
            if not _is_settings_receiver(node.value, settings_names):
                continue
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            settings_names.update(target.id for target in targets if isinstance(target, ast.Name))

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
                    elif _external_config_receiver(target):
                        external_static_attributes.append({
                            "file": relative,
                            "line": node.lineno,
                            "attribute": key.value,
                            "receiver": ast.unparse(target),
                        })
                elif isinstance(key, ast.Constant) and isinstance(key.value, str):
                    record = {
                        "file": relative,
                        "line": node.lineno,
                        "attribute": key.value,
                        "receiver": ast.unparse(target),
                    }
                    if _external_config_receiver(target):
                        external_static_attributes.append(record)
                    elif "config" in ast.unparse(target).casefold():
                        static_config_attributes.append(record)
                elif (
                    isinstance(target, ast.Name) and target.id in config_instances
                    or isinstance(target, ast.Call)
                    and isinstance(target.func, ast.Name)
                    and target.func.id in config_names
                    or "config" in ast.unparse(target).casefold()
                ):
                    dynamic.append({
                        "kind": "dynamic_config_attribute",
                        "file": relative,
                        "line": node.lineno,
                        "receiver": ast.unparse(target),
                        "key_expression": ast.unparse(key),
                    })
            if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute):
                if isinstance(node, ast.Subscript) and isinstance(node.value, (ast.Name, ast.Attribute)):
                    receiver = ast.unparse(node.value)
                    if receiver in {"os.environ", "environ"} and not isinstance(node.slice, ast.Constant):
                        dynamic.append({
                            "kind": "environment_dynamic_key",
                            "file": relative,
                            "line": node.lineno,
                            "receiver": receiver,
                            "key_expression": ast.unparse(node.slice),
                        })
                continue
            receiver = ast.unparse(node.func.value)
            if node.func.attr == "getenv" and node.args:
                if not isinstance(node.args[0], ast.Constant):
                    dynamic.append({
                        "kind": "environment_dynamic_key",
                        "file": relative,
                        "line": node.lineno,
                        "receiver": receiver,
                        "key_expression": ast.unparse(node.args[0]),
                    })
                continue
            if node.func.attr == "get" and receiver in {"os.environ", "environ"} and node.args:
                if not isinstance(node.args[0], ast.Constant):
                    dynamic.append({
                        "kind": "environment_dynamic_key",
                        "file": relative,
                        "line": node.lineno,
                        "receiver": receiver,
                        "key_expression": ast.unparse(node.args[0]),
                    })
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
            elif not isinstance(node.args[0], ast.Constant) and (
                _is_settings_receiver(node.func.value, settings_names)
                or any(token in receiver.casefold() for token in ("setting", "config", "provider"))
            ):
                record = {
                    "kind": "setting_dynamic_key" if _is_settings_receiver(node.func.value, settings_names) else "dynamic_mapping_key",
                    "file": relative,
                    "line": node.lineno,
                    "receiver": receiver,
                    "accessor": node.func.attr,
                    "key_expression": ast.unparse(node.args[0]),
                }
                if record["kind"] == "setting_dynamic_key":
                    record["candidate_resolution"] = _static_key_candidates(tree, node.args[0], node.lineno)
                dynamic.append(record)
        if relative.endswith("infrastructure/config/runtime_settings.py"):
            for node in ast.walk(tree):
                if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "getattr" and len(node.args) > 1):
                    continue
                target, key = node.args[:2]
                if ast.unparse(target) in {"self._driver_config", "self._persisted"} and not isinstance(key, ast.Constant):
                    dynamic.append({
                        "kind": "setting_dynamic_key",
                        "file": relative,
                        "line": node.lineno,
                        "receiver": ast.unparse(target),
                        "accessor": "getattr",
                        "key_expression": ast.unparse(key),
                    })
    for reads in (legacy, neutral):
        for locations in reads.values():
            locations.sort(key=lambda item: (item["file"], item["line"]))
    dynamic.sort(key=lambda item: (item["file"], item["line"], item["kind"]))
    external_static_attributes.sort(key=lambda item: (item["file"], item["line"], item["attribute"]))
    static_config_attributes.sort(key=lambda item: (item["file"], item["line"], item["attribute"]))
    return {
        "legacy": legacy,
        "neutral": neutral,
        "dynamic": dynamic,
        "external_static_attributes": external_static_attributes,
        "static_config_attributes": static_config_attributes,
    }


def build_inventory(package: Path = PACKAGE) -> dict[str, Any]:
    legacy_path = package / "infrastructure/config/main.py"
    settings_path = package / "bootstrap/context.py"
    legacy = legacy_config_fields(legacy_path)
    neutral = setting_definitions(settings_path)
    editable = editable_config_fields(package / "features/plugin_config/schema.py")
    for name, definition in legacy.items():
        definition["editable_in_plugin_config"] = name in editable
    reads = config_readers(package, set(legacy), set(neutral))
    for item in reads["dynamic"]:
        resolution = item.get("candidate_resolution")
        if not resolution or not resolution["values"]:
            continue
        item["candidate_definitions"] = [
            {
                "key": key,
                "legacy_field": legacy.get(key),
                "setting_definition": neutral.get(key),
            }
            for key in resolution["values"]
        ]
    return {
        "schema": 3,
        "source": "AST of XiuConfig, SettingDefinition and Python configuration readers",
        "scope": {
            "legacy": "self assignments in XiuConfig.__init__ and accesses via XiuConfig() aliases",
            "neutral": "literal SettingDefinition calls in bootstrap/context.py and matching get/get_bool/get_int/get_str keys",
            "limitations": "dynamic SettingsProvider keys are separated from ordinary mapping lookups; simple literal loop and mapping bindings expose candidate keys, not effective deployment values; indirect providers and semantic precedence require manual review",
        },
        "precedence": {
            "config_service": ["environment", "deployment provider", "JSON config file", "code default"],
            "legacy_settings_provider": ["NoneBot driver config", "persisted XiuConfig", "call-site default"],
            "bootstrap_runtime_boolean": ["uppercased environment variable", "legacy SettingsProvider", "call-site default"],
            "note": "ConfigService includes a deployment provider only when its composition root injects one; runtime wiring below records that distinction. These read paths are distinct; matching names do not imply identical ownership or precedence.",
        },
        "runtime_wiring": _runtime_wiring(package),
        "counts": {
            "legacy_fields": len(legacy),
            "legacy_fields_with_literal_reads": sum(bool(locations) for locations in reads["legacy"].values()),
            "legacy_fields_editable": sum(bool(item["editable_in_plugin_config"]) for item in legacy.values()),
            "neutral_settings": len(neutral),
            "neutral_settings_with_literal_reads": sum(bool(locations) for locations in reads["neutral"].values()),
            "dynamic_setting_keys": sum(item["kind"] == "setting_dynamic_key" for item in reads["dynamic"]),
            "dynamic_setting_keys_with_literal_candidates": sum(
                item["kind"] == "setting_dynamic_key"
                and bool((item.get("candidate_resolution") or {}).get("values"))
                for item in reads["dynamic"]
            ),
            "dynamic_mapping_keys": sum(item["kind"] == "dynamic_mapping_key" for item in reads["dynamic"]),
            "dynamic_environment_keys": sum(item["kind"] == "environment_dynamic_key" for item in reads["dynamic"]),
            "external_static_attributes": len(reads["external_static_attributes"]),
            "static_config_attributes": len(reads["static_config_attributes"]),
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
