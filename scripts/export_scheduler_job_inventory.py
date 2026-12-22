"""Export APScheduler declarations and dynamic add_job call sites."""

from __future__ import annotations

import argparse
import ast
import json
from pathlib import Path
import sys
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
PACKAGE = ROOT / "nonebot_plugin_xiuxian_2"
DEFAULT_OUTPUT = ROOT / "doc" / "platform_inventory" / "scheduler_jobs.json"
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _value(node: ast.AST) -> Any:
    try:
        return ast.literal_eval(node)
    except (ValueError, TypeError, SyntaxError):
        return {"expression": ast.unparse(node)}


def _python_files(root: Path):
    return sorted(
        path for path in root.rglob("*.py")
        if "__pycache__" not in path.parts and "vendor" not in path.parts
    )


def _call_details(call: ast.Call) -> dict[str, Any]:
    keywords = {keyword.arg: keyword.value for keyword in call.keywords if keyword.arg}
    function_node = call.args[0] if call.args else keywords.get("func")
    trigger_node = call.args[1] if len(call.args) > 1 else keywords.get("trigger")
    return {
        "callable": _value(function_node) if function_node is not None else None,
        "trigger": _value(trigger_node) if trigger_node is not None else None,
        "positional": [_value(value) for value in call.args[2:]],
        "options": {
            keyword.arg: _value(keyword.value)
            for keyword in call.keywords
            if keyword.arg is not None and keyword.arg not in {"func", "trigger"}
        },
    }


def _job_declarations(package: Path) -> list[dict[str, Any]]:
    declarations: list[dict[str, Any]] = []
    for path in _python_files(package):
        try:
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        except (OSError, SyntaxError):
            continue
        relative = path.relative_to(ROOT).as_posix() if path.is_relative_to(ROOT) else path.name
        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                for decorator in node.decorator_list:
                    if (
                        isinstance(decorator, ast.Call)
                        and isinstance(decorator.func, ast.Attribute)
                        and decorator.func.attr == "scheduled_job"
                    ):
                        owner = ast.unparse(decorator.func.value)
                        options = {
                            keyword.arg: _value(keyword.value)
                            for keyword in decorator.keywords
                            if keyword.arg is not None
                        }
                        declarations.append({
                            "kind": "scheduled_job",
                            "file": relative,
                            "line": decorator.lineno,
                            "scheduler": owner,
                            "function": node.name,
                            "id": options.get("id"),
                            "trigger": _value(decorator.args[0]) if decorator.args else None,
                            "trigger_args": options,
                            "timezone": options.get("timezone", "host_scheduler_default"),
                        })
            if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute):
                continue
            if node.func.attr not in {"add_job", "schedule"}:
                continue
            owner = ast.unparse(node.func.value)
            if node.func.attr == "schedule":
                keywords = {keyword.arg: keyword.value for keyword in node.keywords if keyword.arg}
                trigger = keywords.get("trigger")
                if trigger is None:
                    continue
                options = {
                    str(key.value): _value(value)
                    for key, value in zip(trigger.keys, trigger.values)
                    if isinstance(key, ast.Constant) and isinstance(key.value, str)
                } if isinstance(trigger, ast.Dict) else {}
                id_node = node.args[0] if node.args else keywords.get("job_id")
                callback = node.args[1] if len(node.args) > 1 else keywords.get("callback")
                job_id = _value(id_node) if id_node is not None else None
                function = _value(callback) if callback is not None else None
                trigger_kind = options.pop("type", None)
            else:
                details = _call_details(node)
                options = details["options"]
                job_id, function, trigger_kind = options.get("id"), details["callable"], details["trigger"]
            declarations.append({
                "kind": node.func.attr,
                "file": relative,
                "line": node.lineno,
                "scheduler": owner,
                "function": function,
                "id": job_id,
                "trigger": trigger_kind,
                "trigger_args": options,
                "timezone": options.get("timezone", "host_scheduler_default"),
            })
    return sorted(declarations, key=lambda item: (item["file"], item["line"], item["kind"]))


def _scheduler_imports(package: Path) -> list[dict[str, Any]]:
    imports = []
    for path in _python_files(package):
        try:
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        except (OSError, SyntaxError):
            continue
        relative = path.relative_to(ROOT).as_posix() if path.is_relative_to(ROOT) else path.name
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Name) or node.func.id != "require" or not node.args:
                continue
            if isinstance(node.args[0], ast.Constant) and node.args[0].value == "nonebot_plugin_apscheduler":
                imports.append({"file": relative, "line": node.lineno})
    return sorted(imports, key=lambda item: (item["file"], item["line"]))


def _source_anchors(package: Path) -> dict[str, list[dict[str, Any]]]:
    anchors = {
        "composition_root": (
            "plugin.py",
            (
                ("async def ensure_jobs()", "job registration phase"),
                ("context.job_scheduler = context.activate_scheduler()", "activate injected scheduler after repositories"),
                ("await context.host_lifecycle.start()", "start injected host lifecycle after job registration"),
                ("async def shutdown_jobs()", "job phase shutdown"),
                ("await context.host_lifecycle.shutdown()", "stop injected host lifecycle after removing plugin jobs"),
            ),
        ),
        "lifecycle_state_machine": (
            "bootstrap/lifecycle.py",
            (
                ("ORDER = (", "ordered startup phases"),
                ("failed_phase = self._active_phase", "failed startup phase capture"),
                ("await self._invoke(callback)", "failed phase cleanup and reverse shutdown"),
                ("for phase in reversed(self._completed)", "reverse completed-phase shutdown"),
            ),
        ),
        "legacy_callback_bridge": (
            "bootstrap/legacy.py",
            (
                ("key = (getattr(callback, \"__module__\"", "callback identity used for deduplication"),
                ("for callback in startup_callbacks()", "startup registration order"),
                ("for callback in reversed(shutdown_callbacks())", "reverse shutdown order"),
                ("await run_legacy_shutdown()", "startup failure rollback"),
            ),
        ),
        "deferred_scheduler": (
            "infrastructure/scheduler/deferred.py",
            (
                ("def activate(self) -> None:", "activation and retry boundary"),
                ("self._register(self._pending[0])", "pending head is removed only after successful registration"),
                ("if job_id and job_id in self._registered:", "same bridge job id is idempotent"),
                ("raise RuntimeError(f\"duplicate legacy scheduler job id:", "foreign scheduler id conflict is rejected"),
            ),
        ),
        "nonebot_host_wiring": (
            "adapters/nonebot/runtime.py",
            (
                ("context.activate_scheduler = activate_scheduler_bridge", "NoneBot scheduler activation injection"),
                ("context.host_lifecycle = NoneBotRuntimeLifecycle()", "NoneBot lifecycle injection"),
                ("await run_legacy_startup()", "preserve legacy startup callbacks"),
                ("await run_legacy_shutdown()", "preserve legacy shutdown callbacks"),
                ("configure_runtime_hooks(prepare_transport=", "inject QQ transport preparation and help warmup"),
            ),
        ),
    }
    result: dict[str, list[dict[str, Any]]] = {}
    for section, (relative, needles) in anchors.items():
        path = package / relative
        try:
            lines = path.read_text(encoding="utf-8").splitlines()
        except OSError:
            lines = []
        entries = []
        for needle, meaning in needles:
            matches = [index for index, line in enumerate(lines, 1) if needle in line]
            if matches:
                entries.append({
                    "file": path.relative_to(ROOT).as_posix() if path.is_relative_to(ROOT) else relative,
                    "lines": matches,
                    "meaning": meaning,
                })
            else:
                entries.append({
                    "file": path.relative_to(ROOT).as_posix() if path.is_relative_to(ROOT) else relative,
                    "lines": [],
                    "meaning": meaning,
                    "unresolved": True,
                })
        result[section] = entries
    return result


def build_inventory(package: Path = PACKAGE) -> dict[str, Any]:
    jobs = _job_declarations(package)
    id_locations: dict[str, list[dict[str, Any]]] = {}
    for job in jobs:
        if isinstance(job["id"], str):
            id_locations.setdefault(job["id"], []).append({
                "file": job["file"], "line": job["line"], "kind": job["kind"],
            })
    return {
        "schema": 1,
        "source": "AST of scheduled_job decorators, add_job/schedule calls and require declarations",
        "scope": {
            "ids": "literal IDs are reliable; null or expression values require source/runtime review",
            "trigger": "dynamic expressions remain source text; constants are expanded",
            "timezone": "host_scheduler_default means the declaration omits an explicit timezone",
            "lifecycle": "runtime_lifecycle links the composition root, lifecycle state machine, legacy callback bridge and deferred scheduler semantics",
        },
        "runtime_lifecycle": {
            "source": "composition root, lifecycle state machine, legacy callback bridge and deferred scheduler source anchors",
            "semantics": {
                "startup": "filesystem -> database -> migrations -> repositories -> jobs -> web; the injected scheduler activates in jobs, then manifest/runtime handlers register and the injected host lifecycle starts",
                "failure": "the failing phase shutdown runs first, then completed phases drain in reverse order; legacy startup failure also invokes reverse best-effort legacy shutdown",
                "duplicates": "legacy callbacks deduplicate by module/qualname; deferred scheduler registration is idempotent for IDs already registered by this bridge and rejects an ID already owned by the host scheduler",
                "retry": "failed deferred registration remains at the pending head; previously registered declarations remain registered and a later activation retries the failed item",
                "host_ownership": "this plugin removes its tracked jobs and stops its own workers; scheduler start/stop remains owned by the host (nonebot_plugin_apscheduler for NoneBot); maintenance contexts do not activate an unrelated global scheduler",
                "timezone": "job declarations without timezone inherit the host scheduler timezone; source inventory does not claim a live host configuration value",
            },
            "anchors": _source_anchors(package),
        },
        "counts": {
            "declarations": len(jobs),
            "literal_ids": sum(isinstance(job["id"], str) for job in jobs),
            "dynamic_or_missing_ids": sum(not isinstance(job["id"], str) for job in jobs),
            "apscheduler_require_sites": len(_scheduler_imports(package)),
        },
        "duplicate_ids": {
            job_id: locations
            for job_id, locations in sorted(id_locations.items())
            if len(locations) > 1
        },
        "scheduler_imports": _scheduler_imports(package),
        "jobs": jobs,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="export-scheduler-job-inventory")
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
