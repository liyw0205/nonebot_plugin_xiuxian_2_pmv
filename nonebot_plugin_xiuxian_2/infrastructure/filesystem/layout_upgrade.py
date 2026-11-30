"""Preserve source-adjacent player state while replacing the plugin package.

This module uses only the standard library so installers can run it before
importing the new runtime. The source tree is never modified.
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path
import shutil
import tempfile


STATE_PATHS = (
    ("xiuxian_buff/mentor_exp_cd.json", "buff/presentation/mentor_exp_cd.json"),
    ("xiuxian_buff/two_exp_cd.json", "buff/presentation/two_exp_cd.json"),
    ("xiuxian_boss/boss_info.json", "boss/presentation/boss_info.json"),
    ("xiuxian_rift/rift_info.json", "rift/presentation/rift_info.json"),
    ("xiuxian_impart_pk/x_world.json", "impart_pk/presentation/x_world.json"),
    ("xiuxian_impart_pk/impart_pk.json", "impart_pk/presentation/impart_pk.json"),
    ("xiuxian_dufang/unseal_sharing.json", "dufang/presentation/unseal_sharing.json"),
    ("xiuxian_base/xiangyuan_data", "base/presentation/xiangyuan_data"),
    ("xiuxian_Illusion/illusion", "illusion/presentation/illusion"),
    ("xiuxian_compensation/compensation_data", "compensation/presentation/compensation_data"),
    ("xiuxian_entertainment/mod/data", "entertainment/presentation/mod/data"),
    ("xiuxian_entertainment/media_parser/vendor", "entertainment/presentation/media_parser/vendor"),
)

RESOURCE_PATHS = (
    ("xiuxian_activity/activity_config.json", "features/activity/presentation/activity_config.json"),
    ("xiuxian_utils/按钮模板", "resources/messages/按钮模板"),
)


def _check_state_path(root: Path, path: Path) -> None:
    path.relative_to(root)
    for item in (path, *path.parents):
        if item.is_symlink():
            raise ValueError(f"state path is a symlink: {item}")
        if item == root:
            break


def preserve_package_state(
    previous: str | Path, replacement: str | Path, *, prefer_legacy: bool = False,
) -> tuple[str, ...]:
    previous, replacement = Path(previous), Path(replacement)
    copied = []
    paths = tuple((old, "features/" + new) for old, new in STATE_PATHS) + RESOURCE_PATHS
    for historical, current in paths:
        source = previous / current
        if prefer_legacy and (previous / "xiuxian" / historical).exists():
            source = previous / "xiuxian" / historical
        if not source.exists():
            source = previous / "xiuxian" / historical
        if not source.exists():
            continue
        destination = replacement / current
        _check_state_path(previous, source)
        _check_state_path(replacement, destination)
        if source.resolve() == destination.resolve():
            continue
        if source.is_symlink():
            raise ValueError(f"state path is a symlink: {source}")
        if source.is_dir():
            candidates = source.rglob("*")
        else:
            candidates = (source,)
        for item in candidates:
            if item.is_symlink():
                raise ValueError(f"state file is a symlink: {item}")
            if not item.is_file() or "__pycache__" in item.parts or item.suffix in {".pyc", ".orig"}:
                continue
            if item.suffix == ".py" and not historical.endswith("/vendor"):
                continue
            target = destination / item.relative_to(source) if source.is_dir() else destination
            _check_state_path(replacement, target)
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(item, target)
            copied.append(str(target.relative_to(replacement)))
    return tuple(copied)


def replace_package_source(source: str | Path, target: str | Path) -> None:
    """Replace source on one filesystem, restoring the old package on failure."""
    source, target = Path(source), Path(target)
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = Path(tempfile.mkdtemp(prefix=".xiuxian-source-", dir=target.parent))
    staged, previous = temporary / "new", temporary / "previous"
    cleanup = True
    try:
        shutil.copytree(source, staged)
        existed = target.exists()
        if existed:
            os.replace(target, previous)
            cleanup = False
        try:
            os.replace(staged, target)
        except BaseException:
            if existed:
                os.replace(previous, target)
            cleanup = True
            raise
        cleanup = True
    finally:
        if cleanup:
            shutil.rmtree(temporary)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("previous", type=Path)
    parser.add_argument("replacement", type=Path)
    arguments = parser.parse_args()
    files = preserve_package_state(
        arguments.previous, arguments.replacement,
        prefer_legacy=(arguments.previous / "xiuxian/xiuxian_config.py").is_file(),
    )
    print(f"preserved {len(files)} state files")


if __name__ == "__main__":
    main()
