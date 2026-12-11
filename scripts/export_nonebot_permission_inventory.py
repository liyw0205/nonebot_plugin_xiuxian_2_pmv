"""Export live matcher gates and statically linked command guard call sites."""

from __future__ import annotations

import argparse
import ast
import asyncio
from contextlib import redirect_stdout
import json
from io import StringIO
from pathlib import Path
import sys
from typing import Any, Iterable

ROOT = Path(__file__).resolve().parents[1]
PACKAGE = ROOT / "nonebot_plugin_xiuxian_2"
DEFAULT_OUTPUT = ROOT / "doc" / "platform_inventory" / "nonebot_permissions.json"
_SHARED_GUARD_NOTES = {
    "check_user": {
        "file": "adapters/nonebot/player_checks.py",
        "function": "check_user",
        "scope": "shared player existence and blackhouse guard; a call site is not proof that its return value is enforced",
        "reviewed_behavior": [
            "accepts GroupMessageEvent, PrivateMessageEvent, or string user IDs; other values return false with a type-error message",
            "resolves the active avatar first; an impersonation target overrides the avatar",
            "profile read errors are treated as a missing profile unless raise_profile_errors=True, when the repository raises profile_read_failed/player_profile",
            "denies if either the effective avatar/impersonation ID or original actor is blackhoused, or the legacy profile is_ban flag is set",
            "blackhouse lookup failures fail closed; success mutates profile user_id to the effective ID",
        ],
    },
}
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _call_name(node: ast.AST) -> str:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        return node.attr
    return ast.unparse(node)


def _guard_candidate(name: str) -> bool:
    lowered = name.casefold().lstrip("_")
    return (
        lowered.startswith(("check_", "require_", "verify_", "authorize_", "ensure_", "assert_"))
        or lowered.startswith(("is_admin", "is_superuser", "is_blackhouse", "is_user_blackhouse"))
        or lowered.startswith(("has_permission", "can_", "deny_"))
        or "permission" in lowered
        or "superuser" in lowered
        or "blackhouse" in lowered
        or "admin_only" in lowered
        or "command_disable" in lowered
        or "disabled" in lowered
        or "rate_limit" in lowered
    )


def _function_guards(
    path: Path,
    name: str,
    line: int | None,
    *,
    owner: tuple[str, ...] = (),
) -> list[dict[str, Any]]:
    if not path.is_file():
        return []
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    except (OSError, SyntaxError):
        return []
    matches = []

    def visit(node: ast.AST, classes: tuple[str, ...] = ()) -> None:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            if node.name == name and (line is None or node.lineno == line) and classes == owner:
                matches.append(node)
        nested = classes + (node.name,) if isinstance(node, ast.ClassDef) else classes
        for child in ast.iter_child_nodes(node):
            visit(child, nested)

    visit(tree)
    function = matches[0] if matches else None
    if function is None:
        return []
    guards = []
    for node in ast.walk(function):
        if not isinstance(node, ast.Call):
            continue
        name = _call_name(node.func)
        if not _guard_candidate(name):
            continue
        guards.append({
            "call": ast.unparse(node),
            "line": node.lineno,
            "symbol": name,
        })
    return sorted(guards, key=lambda item: (item["line"], item["symbol"]))


def _decorated_callbacks(path: Path) -> list[dict[str, Any]]:
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    except (OSError, SyntaxError):
        return []
    callbacks = []
    for node in ast.walk(tree):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        decorators = [
            _call_name(item.func) if isinstance(item, ast.Call) else _call_name(item)
            for item in node.decorator_list
        ]
        if not any(name in {"event_preprocessor", "run_postprocessor", "event_postprocessor"}
                   for name in decorators):
            continue
        callbacks.append({
            "function": node.name,
            "line": node.lineno,
            "decorators": sorted(set(decorators)),
            "guard_calls": [
                item for item in _function_guards(path, node.name, node.lineno)
            ],
        })
    return sorted(callbacks, key=lambda item: (item["line"], item["function"]))


def _global_gates() -> list[dict[str, Any]]:
    gates = [
        {
            "gate": "compatibility_router_toggle",
            "file": "nonebot_plugin_xiuxian_2/adapters/nonebot/matchers.py",
            "function": "_is_enabled",
            "config_key": "xiuxian_on_compat_gate",
            "default": True,
            "meaning": "false bypasses compatibility route narrowing and restores the original matcher list; it does not disable commands",
        },
        {
            "gate": "command_disabled",
            "file": "nonebot_plugin_xiuxian_2/adapters/nonebot/matchers.py",
            "function": "_filter_disabled_matchers",
            "meaning": "global command-control state filters registered routed matchers; admin command-control module is exempt",
        },
        {
            "gate": "blackhouse",
            "file": "nonebot_plugin_xiuxian_2/adapters/nonebot/matchers.py",
            "function": "_filter_blackhoused_matchers",
            "meaning": "persisted blackhouse state filters routed matchers except command-control administration",
        },
        {
            "gate": "route_selection_and_global_filters",
            "file": "nonebot_plugin_xiuxian_2/adapters/nonebot/matchers.py",
            "function": "XiuxianOnCompatProvider.__getitem__",
            "meaning": "per-priority route selection followed by global command-control and blackhouse filters",
            "filter_order": ["compatibility route selection", "command-control", "blackhouse"],
        },
        {
            "gate": "shared_player_profile_and_blackhouse_guard",
            "file": "nonebot_plugin_xiuxian_2/adapters/nonebot/player_checks.py",
            "function": "check_user",
            "meaning": "shared business guard; semantics are recorded separately and each caller must still be checked for rejection handling",
        },
    ]
    for gate in gates:
        path = PACKAGE / Path(*Path(gate["file"]).relative_to("nonebot_plugin_xiuxian_2").parts)
        gate["guard_calls"] = _function_guards(
            path,
            gate["function"].split(".")[-1],
            None,
            owner=tuple(gate["function"].split(".")[:-1]),
        )

    event_path = PACKAGE / "adapters/nonebot/events.py"
    callbacks = _decorated_callbacks(event_path)
    gates.append({
        "gate": "event_preprocessor_and_postprocessor_chain",
        "file": "nonebot_plugin_xiuxian_2/adapters/nonebot/events.py",
        "callbacks": callbacks,
        "meaning": "live framework event hooks; callback order is supplied by NoneBot and behavior must be reviewed at these locations",
    })
    return gates


def build_inventory(entries: Iterable[dict[str, Any]]) -> dict[str, Any]:
    from scripts.export_nonebot_command_inventory import _repository_path

    commands = []
    for entry in entries:
        permission = {
            "command": entry.get("command"),
            "aliases": list(entry.get("aliases", [])),
            "priority": entry.get("priority"),
            "block": entry.get("block"),
            "matcher_permission_mode": entry.get("permission_mode", "none"),
            "matcher_permission_checkers": list(entry.get("permission_checkers", [])),
            "matcher_rule_checkers": list(entry.get("rule_checkers", [])),
            "handler_guards": [],
        }
        for handler in entry.get("handler_sources", []):
            source = handler.get("file")
            path = Path(source).resolve() if source else None
            repository_path = _repository_path(path) if path else None
            guards = _function_guards(path, handler.get("name", ""), handler.get("line")) if path else []
            permission["handler_guards"].append({
                "handler": handler.get("name"),
                "file": repository_path,
                "line": handler.get("line"),
                "guard_calls": guards,
                "review": "candidate call sites only; inspect linked implementations and conditions before treating as authorization",
            })
        commands.append(permission)
    commands.sort(key=lambda item: (str(item.get("command")), int(item.get("priority") or 0)))
    guard_usage: dict[str, set[str]] = {}
    for command in commands:
        name = str(command.get("command") or "")
        for handler in command["handler_guards"]:
            for guard in handler["guard_calls"]:
                guard_usage.setdefault(guard["symbol"], set()).add(name)
    shared_guard_notes = {}
    for symbol, note in _SHARED_GUARD_NOTES.items():
        path = PACKAGE / note["file"]
        source = path.read_text(encoding="utf-8") if path.is_file() else ""
        try:
            tree = ast.parse(source, filename=str(path))
        except SyntaxError:
            tree = ast.Module(body=[], type_ignores=[])
        definition = next(
            (node for node in ast.walk(tree) if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == note["function"]),
            None,
        )
        shared_guard_notes[symbol] = {
            **note,
            "line": definition.lineno if definition else None,
            "candidate_command_count": len(guard_usage.get(symbol, set())),
            "review_status": "reviewed helper behavior; call-site enforcement remains per-command",
        }
    return {
        "schema": 1,
        "source": "live NoneBot matcher registry plus AST call-site mapping",
        "scope": {
            "matcher_permissions": "live Permission checker identities; NoneBot permission combines listed checkers with any semantics",
            "handler_guards": "calls with authorization/profile/state-check names in registered handler source; no claims are inferred from names alone",
            "global_gates": "global router filters and decorated event callbacks; callback order and external framework semantics remain linked source behavior",
            "limitations": "indirect helper effects, dynamic calls, values captured in closures and semantic branch outcomes require source review",
        },
        "count": len(commands),
        "commands": commands,
        "guard_usage": [
            {"symbol": symbol, "command_count": len(names), "commands": sorted(names)}
            for symbol, names in sorted(guard_usage.items())
        ],
        "shared_guard_notes": shared_guard_notes,
        "global_gates": _global_gates(),
    }


async def _load_entries():
    import tests
    from tests.command_probe import inventory, isolate_source, prepare

    isolate_source()
    with redirect_stdout(StringIO()):
        await prepare(seed=False)
    return inventory()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="export-nonebot-permission-inventory")
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--stdout", action="store_true")
    args = parser.parse_args(argv)
    payload = json.dumps(
        build_inventory(asyncio.run(_load_entries())),
        ensure_ascii=False,
        sort_keys=True,
        indent=2,
    ) + "\n"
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
