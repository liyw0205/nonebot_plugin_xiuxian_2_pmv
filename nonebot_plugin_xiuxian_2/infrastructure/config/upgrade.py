"""Preserve source configuration across directory migrations without imports."""

from __future__ import annotations

import argparse
import ast
import os
from pathlib import Path
import stat
import tempfile


def _assignments(source: str) -> dict[str, ast.expr]:
    tree = ast.parse(source)
    config = next((node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == "XiuConfig"), None)
    if config is None:
        raise ValueError("XiuConfig definition not found")
    initializer = next((node for node in config.body if isinstance(node, ast.FunctionDef) and node.name == "__init__"), None)
    if initializer is None:
        raise ValueError("XiuConfig initializer not found")
    values = {}
    for node in initializer.body:
        if not isinstance(node, ast.Assign) or len(node.targets) != 1:
            continue
        target = node.targets[0]
        if isinstance(target, ast.Attribute) and isinstance(target.value, ast.Name) and target.value.id == "self":
            values[target.attr] = node.value
    return values


def migrate_config_source(old_source: str, new_source: str) -> tuple[str, tuple[str, ...]]:
    old = _assignments(old_source)
    new = _assignments(new_source)
    lines = new_source.splitlines(keepends=True)
    offsets = [0]
    for line in lines:
        offsets.append(offsets[-1] + len(line))

    def position(line: int, column: int) -> int:
        return offsets[line - 1] + len(lines[line - 1].encode("utf-8")[:column].decode("utf-8"))

    changes = []
    for name in old.keys() & new.keys():
        node = new[name]
        changes.append((position(node.lineno, node.col_offset), position(node.end_lineno, node.end_col_offset), ast.unparse(old[name])))
    result = new_source
    for start, end, expression in sorted(changes, reverse=True):
        result = result[:start] + expression + result[end:]
    compile(result, "<migrated-config>", "exec")
    return result, tuple(sorted(old.keys() & new.keys()))


def migrate_config_file(old_path: str | Path, new_path: str | Path) -> tuple[str, ...]:
    old_path, new_path = Path(old_path), Path(new_path)
    source, fields = migrate_config_source(old_path.read_text(encoding="utf-8"), new_path.read_text(encoding="utf-8"))
    # Invalid input leaves the target untouched; neither source is imported.
    descriptor, temporary = tempfile.mkstemp(prefix=".config-upgrade-", dir=new_path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            handle.write(source)
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(temporary, stat.S_IMODE(new_path.stat().st_mode))
        os.replace(temporary, new_path)
    finally:
        Path(temporary).unlink(missing_ok=True)
    return fields


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("old_path", type=Path)
    parser.add_argument("new_path", type=Path)
    arguments = parser.parse_args()
    fields = migrate_config_file(arguments.old_path, arguments.new_path)
    print(f"preserved {len(fields)} configuration fields")


if __name__ == "__main__":
    main()
