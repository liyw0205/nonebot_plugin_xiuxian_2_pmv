"""Export live NoneBot command registrations without connecting a bot."""

from __future__ import annotations

import argparse
import asyncio
from contextlib import redirect_stdout
import json
from io import StringIO
from pathlib import Path
import sys
from typing import Any, Iterable

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_OUTPUT = ROOT / "doc" / "platform_inventory" / "nonebot_commands.json"
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def build_inventory(entries: Iterable[dict[str, Any]]) -> dict[str, Any]:
    commands = []
    for entry in entries:
        row = {key: value for key, value in entry.items() if key != "matcher"}
        for handler in row.get("handler_sources", []):
            source = handler.get("file")
            if source:
                path = Path(source).resolve()
                handler["file"] = _repository_path(path)
        commands.append(row)
    commands.sort(key=lambda item: (str(item.get("command")), str(item.get("id"))))
    return {
        "schema": 1,
        "source": "live NoneBot matcher registry",
        "scope": {
            "commands": "registered message matchers with a command, prefix, fullmatch, or regex route",
            "permission_checkers": "matcher Permission declarations only; business and global guards remain at linked source files",
            "permission_mode": "any means NoneBot Permission accepts any listed checker",
            "transport": "offline fixture; no Bot connection or API call",
        },
        "count": len(commands),
        "commands": commands,
    }


def _repository_path(path: Path) -> str | None:
    if path.is_relative_to(ROOT):
        return path.relative_to(ROOT).as_posix()
    for package_root in path.parents:
        if package_root.name != "nonebot_plugin_xiuxian_2":
            continue
        candidate = ROOT / package_root.name / path.relative_to(package_root)
        if candidate.is_file():
            return candidate.relative_to(ROOT).as_posix()
    return None


async def _load_entries():
    import tests
    from tests.command_probe import inventory, isolate_source, prepare

    # The test bootstrap points all plugin storage to a disposable fixture.
    isolate_source()
    with redirect_stdout(StringIO()):
        await prepare(seed=False)
    return inventory()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="export-nonebot-command-inventory")
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--stdout", action="store_true", help="write JSON to stdout")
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
