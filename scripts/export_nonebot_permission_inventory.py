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
    "check_user_type": {
        "file": "adapters/nonebot/player_checks.py",
        "function": "check_user_type",
        "scope": "shared active-player activity-state guard",
        "reviewed_behavior": [
            "resolves active avatar, then lets an impersonation target override it",
            "a missing activity row is treated as idle state 0",
            "returns true only when current activity type equals need_type; otherwise returns state-specific busy text",
            "it does not perform profile-existence or blackhouse checks",
        ],
    },
}
_REVIEWED_CALL_SITES = [
    {
        "file": "features/world_events/presentation/world_events_commands.py",
        "function": "world_event_info_",
        "guard": "check_user",
        "meaning": "public status query; profile result is optional personalization, missing users can still view event state",
    },
    {
        "file": "features/title/presentation/title_commands.py",
        "function": "title_grant_",
        "guard": "check_user",
        "meaning": "matcher SuperUser permission protects the command; check_user only supplies the default self target when no target was provided, and a missing profile produces the existing no-target reply",
    },
]
_MATCHER_PERMISSION_NOTES = {
    "nonebot.permission.SuperUser": {
        "meaning": "event user ID must match an adapter-prefixed or legacy raw value in bot.config.superusers; no persisted XiuConfig lookup is implied",
        "source_version": "requirements.lock pins nonebot2==2.5.0; requirements.txt leaves it unpinned, so deployments may differ",
    },
    "nonebot_plugin_xiuxian_2.adapters.nonebot.event_bridge._group_checker": {
        "meaning": "checks only whether the event is a group event; it does not require group owner/admin role",
        "source_version": "repository implementation",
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
            source_lines = {node.lineno, *(decorator.lineno for decorator in node.decorator_list)}
            if node.name == name and (line is None or line in source_lines) and classes == owner:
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


def _assigned_names(target: ast.AST) -> set[str]:
    if isinstance(target, ast.Name):
        return {target.id}
    if isinstance(target, (ast.Tuple, ast.List)):
        return set().union(*(_assigned_names(item) for item in target.elts))
    return set()


def _control_flow_for_guards(path: Path, name: str, line: int | None) -> dict[int, list[dict[str, Any]]]:
    if not path.is_file():
        return {}
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    except (OSError, SyntaxError):
        return {}
    function = None
    for node in ast.walk(tree):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) or node.name != name:
            continue
        source_lines = {node.lineno, *(decorator.lineno for decorator in node.decorator_list)}
        if line is None or line in source_lines:
            function = node
            break
    if function is None:
        return {}

    assignments: dict[int, set[str]] = {}
    for node in ast.walk(function):
        if not isinstance(node, (ast.Assign, ast.AnnAssign)) or node.value is None:
            continue
        value = node.value
        targets = node.targets if isinstance(node, ast.Assign) else [node.target]
        guard_calls = {
            child.lineno: _call_name(child.func) for child in ast.walk(value)
            if isinstance(child, ast.Call) and _guard_candidate(_call_name(child.func))
        }
        for call_line, symbol in guard_calls.items():
            assigned = set()
            for target in targets:
                # Tuple-returning guards conventionally expose their decision first;
                # profile/message values are data and create noisy unrelated branches.
                if isinstance(target, (ast.Tuple, ast.List)) and target.elts:
                    index = 0
                    if symbol == "check_user" and isinstance(target.elts[0], ast.Name) and target.elts[0].id == "_":
                        index = 1
                    if index < len(target.elts):
                        assigned.update(_assigned_names(target.elts[index]))
                else:
                    assigned.update(_assigned_names(target))
            assignments.setdefault(call_line, set()).update(assigned)

    result: dict[int, list[dict[str, Any]]] = {}
    for node in ast.walk(function):
        if not isinstance(node, ast.If):
            continue
        test_names = {child.id for child in ast.walk(node.test) if isinstance(child, ast.Name)}
        if not test_names:
            continue
        branches = {
            "then": node.body,
            "else": node.orelse,
        }
        for call_line, names in assignments.items():
            tested = sorted(test_names & names)
            if not tested:
                continue
            def summarize(statements: list[ast.stmt]) -> dict[str, Any]:
                rendered = [ast.unparse(statement)[:240] for statement in statements[:3]]
                descendants = [child for statement in statements for child in ast.walk(statement)]
                return {
                    "statements": rendered,
                    "contains_return": any(isinstance(item, (ast.Return, ast.Raise)) for item in descendants),
                    "contains_matcher_finish": any(
                        isinstance(item, ast.Call)
                        and isinstance(item.func, ast.Attribute)
                        and item.func.attr == "finish"
                        for item in descendants
                    ),
                }
            result.setdefault(call_line, []).append({
                "tested_names": tested,
                "condition": ast.unparse(node.test),
                "line": node.lineno,
                "then": summarize(branches["then"]),
                "else": summarize(branches["else"]),
            })
    return result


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


def _exception_guards(path: Path, name: str, line: int | None) -> list[dict[str, Any]]:
    if not path.is_file():
        return []
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    except (OSError, SyntaxError):
        return []
    for node in ast.walk(tree):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) or node.name != name:
            continue
        source_lines = {node.lineno, *(decorator.lineno for decorator in node.decorator_list)}
        if line is not None and line not in source_lines:
            continue
        return [
            {"decorator": _call_name(item.func), "expression": ast.unparse(item), "line": item.lineno}
            for item in node.decorator_list
            if isinstance(item, ast.Call) and _call_name(item.func) == "guard_command"
        ]
    return []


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
            flows = _control_flow_for_guards(path, handler.get("name", ""), handler.get("line")) if path else {}
            for guard in guards:
                guard["control_flow"] = flows.get(guard["line"], [])
            exception_guards = _exception_guards(path, handler.get("name", ""), handler.get("line")) if path else []
            permission["handler_guards"].append({
                "handler": handler.get("name"),
                "file": repository_path,
                "line": handler.get("line"),
                "guard_calls": guards,
                "exception_guards": exception_guards,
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
    reviewed_call_sites = []
    for note in _REVIEWED_CALL_SITES:
        path = PACKAGE / note["file"]
        try:
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        except (OSError, SyntaxError):
            tree = ast.Module(body=[], type_ignores=[])
        function = next(
            (node for node in ast.walk(tree) if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == note["function"]),
            None,
        )
        reviewed_call_sites.append({
            **note,
            "line": function.lineno if function else None,
            "review_status": "manually reviewed; non-enforcing helper use is intentional in this context",
        })
    checker_usage: dict[str, int] = {}
    for command in commands:
        for checker in command["matcher_permission_checkers"]:
            checker_usage[checker] = checker_usage.get(checker, 0) + 1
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
        "reviewed_call_sites": reviewed_call_sites,
        "matcher_permission_notes": {
            checker: {**_MATCHER_PERMISSION_NOTES[checker], "matcher_count": count}
            for checker, count in sorted(checker_usage.items())
            if checker in _MATCHER_PERMISSION_NOTES
        },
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
