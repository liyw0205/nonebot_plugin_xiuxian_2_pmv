"""Preserve source configuration across directory migrations without imports."""

from __future__ import annotations

import argparse
import ast
import importlib.util
import os
from pathlib import Path
import stat
import tempfile


def _initializer(source: str) -> ast.FunctionDef:
    tree = ast.parse(source)
    config = next((node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == "XiuConfig"), None)
    if config is None:
        raise ValueError("XiuConfig definition not found")
    initializer = next((node for node in config.body if isinstance(node, ast.FunctionDef) and node.name == "__init__"), None)
    if initializer is None:
        raise ValueError("XiuConfig initializer not found")
    return initializer


def _assignments(source: str) -> dict[str, ast.expr]:
    initializer = _initializer(source)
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
    # Keep deployment-specific fields, including dependencies of shared fields.
    initializer = _initializer(new_source)
    old_names = list(old)
    additions: dict[int, str] = {}
    for index, name in enumerate(old_names):
        if name in new:
            continue
        following = next((new[key] for key in old_names[index + 1:] if key in new), None)
        if following is not None:
            line = following.lineno
            while line > initializer.lineno and "self." not in lines[line - 1]:
                line -= 1
            offset = offsets[line - 1]
            indent = lines[line - 1][:len(lines[line - 1]) - len(lines[line - 1].lstrip())]
        else:
            offset = offsets[initializer.end_lineno]
            indent = " " * (initializer.col_offset + 4)
        prefix = "\n" if offset and new_source[offset - 1] != "\n" else ""
        additions[offset] = additions.get(offset, "") + f"{prefix}{indent}self.{name} = {ast.unparse(old[name])}\n"
    changes.extend((offset, offset, content) for offset, content in additions.items())
    result = new_source
    for start, end, expression in sorted(changes, reverse=True):
        result = result[:start] + expression + result[end:]
    compile(result, "<migrated-config>", "exec")
    values = _assignments(result)
    if any(ast.dump(values[name]) != ast.dump(value) for name, value in old.items()):
        raise ValueError("configuration field preservation failed")
    return result, tuple(sorted(old))


def migrate_config_file(old_path: str | Path, new_path: str | Path) -> tuple[str, ...]:
    old_path, new_path = Path(old_path), Path(new_path)
    source, fields = migrate_config_source(old_path.read_text(encoding="utf-8"), new_path.read_text(encoding="utf-8"))
    atomic_write_config(new_path, source)
    return fields


def atomic_write_config(new_path: Path, source: str) -> None:
    # Invalid input leaves the target untouched; neither source is imported.
    compile(source, "<migrated-config>", "exec")
    cache_dir = Path(importlib.util.cache_from_source(str(new_path))).parent
    if cache_dir.is_symlink():
        raise ValueError("configuration bytecode directory is a symbolic link")
    descriptor, temporary = tempfile.mkstemp(prefix=".config-upgrade-", dir=new_path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            handle.write(source)
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(temporary, stat.S_IMODE(new_path.stat().st_mode))
        os.replace(temporary, new_path)
        invalidate_config_bytecode(new_path)
    finally:
        Path(temporary).unlink(missing_ok=True)


def invalidate_config_bytecode(config_path: Path) -> None:
    # Timestamp-based pyc validation only records seconds and source size.
    # Also run on recovery after an interrupted atomic replacement.
    cache_dir = Path(importlib.util.cache_from_source(str(config_path))).parent
    if cache_dir.is_symlink():
        raise ValueError("configuration bytecode directory is a symbolic link")
    for cache in cache_dir.glob(f"{config_path.stem}.*.pyc"):
        cache.unlink()
    if cache_dir.is_dir() and os.name != "nt":
        descriptor = os.open(cache_dir, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("old_path", type=Path)
    parser.add_argument("new_path", type=Path)
    arguments = parser.parse_args()
    fields = migrate_config_file(arguments.old_path, arguments.new_path)
    print(f"preserved {len(fields)} configuration fields")


if __name__ == "__main__":
    main()
