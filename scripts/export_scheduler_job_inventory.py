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
            if node.func.attr != "add_job":
                continue
            owner = ast.unparse(node.func.value)
            details = _call_details(node)
            options = details["options"]
            declarations.append({
                "kind": "add_job",
                "file": relative,
                "line": node.lineno,
                "scheduler": owner,
                "function": details["callable"],
                "id": options.get("id"),
                "trigger": details["trigger"],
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
        "source": "AST of scheduled_job decorators, add_job calls and require declarations",
        "scope": {
            "ids": "literal IDs are reliable; null or expression values require source/runtime review",
            "trigger": "dynamic expressions remain source text; constants are expanded",
            "timezone": "host_scheduler_default means the declaration omits an explicit timezone",
            "lifecycle": "registration inventory only; startup, retry, shutdown and duplicate behavior require lifecycle tracing",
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
