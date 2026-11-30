"""Recover installs merged by a running updater from the previous layout."""

from __future__ import annotations

from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import shutil
import stat
import tarfile
import tempfile

from ..config.upgrade import atomic_write_config, invalidate_config_bytecode, migrate_config_source
from .layout_upgrade import preserve_package_state


def _digest(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def _no_links(path: Path) -> None:
    for part in (path, *path.parents):
        if part.is_symlink():
            raise ValueError("source-layout migration refuses symbolic links")


def _validate_tree(root: Path) -> None:
    _no_links(root)
    for directory, dirs, files in os.walk(root, followlinks=False):
        for name in dirs + files:
            path = Path(directory) / name
            mode = path.lstat().st_mode
            if not (stat.S_ISDIR(mode) or stat.S_ISREG(mode)):
                raise ValueError("source-layout migration refuses links or special files")


def _tree_digest(root: Path) -> str:
    digest = hashlib.sha256()
    for directory, dirs, files in os.walk(root, followlinks=False):
        dirs.sort()
        for name in sorted(files):
            path = Path(directory) / name
            digest.update(os.fsencode(path.relative_to(root)))
            digest.update(b"\0")
            with path.open("rb") as handle:
                while chunk := handle.read(65536):
                    digest.update(chunk)
    return digest.hexdigest()


def _sync_directory(directory: Path) -> None:
    if os.name != "nt":
        descriptor = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)


def _private_write(path: Path, content: bytes) -> None:
    descriptor, temporary = tempfile.mkstemp(prefix=".layout-", dir=path.parent)
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
        _sync_directory(path.parent)
    finally:
        Path(temporary).unlink(missing_ok=True)


@contextmanager
def _migration_lock(path: Path):
    _no_links(path)
    descriptor = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        if os.name == "nt":
            import msvcrt

            if os.fstat(descriptor).st_size == 0:
                os.write(descriptor, b"\0")
            os.lseek(descriptor, 0, os.SEEK_SET)
            msvcrt.locking(descriptor, msvcrt.LK_LOCK, 1)
        else:
            import fcntl

            fcntl.flock(descriptor, fcntl.LOCK_EX)
        try:
            yield
        finally:
            if os.name == "nt":
                os.lseek(descriptor, 0, os.SEEK_SET)
                msvcrt.locking(descriptor, msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(descriptor, fcntl.LOCK_UN)
    finally:
        os.close(descriptor)


def _archive_state(legacy: Path, destination: Path) -> None:
    # Stream unknown source-adjacent resources too; no database is opened.
    descriptor = os.open(destination, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    with os.fdopen(descriptor, "wb") as handle:
        with tarfile.open(fileobj=handle, mode="w|") as archive:
            for directory, dirs, files in os.walk(legacy, followlinks=False):
                dirs[:] = [name for name in dirs if name != "__pycache__"]
                for name in files:
                    path = Path(directory) / name
                    if path.suffix in {".py", ".pyc", ".pyo"}:
                        continue
                    archive.add(path, arcname=str(path.relative_to(legacy)), recursive=False)
        handle.flush()
        os.fsync(handle.fileno())


def recover_legacy_layout(package_root: Path, backup_root: Path) -> Path | None:
    """Run before any config/adapter import; failures must stop plugin loading.

    The durable receipt separates config commit from state migration and source
    cleanup. A retry after cleanup failure never reapplies the old config.
    """
    package_root, backup_root = Path(package_root).absolute(), Path(backup_root).absolute()
    legacy = package_root / "xiuxian"
    key = _digest(os.fsencode(package_root))[:16]
    recovery = backup_root / "source_layout" / key
    receipt_path = recovery / "receipt.json"
    if not legacy.exists() and not legacy.is_symlink() and not receipt_path.exists():
        return None
    _no_links(package_root)
    _no_links(backup_root)
    _no_links(legacy)
    if package_root != package_root.resolve() or backup_root != backup_root.resolve():
        raise ValueError("non-canonical source-layout migration boundary")
    if (legacy.exists() and not legacy.is_dir()) or backup_root.is_relative_to(legacy):
        raise ValueError("invalid source-layout migration boundary")
    _no_links(recovery)
    recovery.mkdir(parents=True, mode=0o700, exist_ok=True)
    recovery.chmod(0o700)

    with _migration_lock(recovery / "migration.lock"):
        if not legacy.exists() and not receipt_path.exists():
            return None
        current = package_root / "infrastructure/config/main.py"
        _no_links(current)
        _no_links(receipt_path)
        if receipt_path.exists():
            receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
            if receipt.get("phase") == "complete":
                if legacy.exists():
                    raise ValueError("legacy directory reappeared after migration; recovery required")
                return None
            if receipt.get("phase") not in {"prepared", "configured", "state_migrated", "cleanup_ready", "cleaning"}:
                raise ValueError("unexpected source-layout migration receipt")
            snapshot = recovery / receipt["snapshot"]
            if snapshot.parent != recovery or not snapshot.is_dir():
                raise ValueError("invalid source-layout recovery snapshot")
            _validate_tree(snapshot)
        else:
            _validate_tree(legacy)
            source_digest = _tree_digest(legacy)
            old = legacy / "xiuxian_config.py"
            old_source, new_source = old.read_bytes(), current.read_bytes()
            merged, fields = migrate_config_source(old_source.decode("utf-8"), new_source.decode("utf-8"))
            snapshot = Path(tempfile.mkdtemp(prefix="backup-", dir=recovery))
            _private_write(snapshot / "old_config.py", old_source)
            _private_write(snapshot / "original_main.py", new_source)
            _private_write(snapshot / "merged_main.py", merged.encode("utf-8"))
            _archive_state(legacy, snapshot / "legacy_resources.tar")
            if _tree_digest(legacy) != source_digest:
                raise ValueError("legacy source changed during backup; retry required")
            receipt = {
                "phase": "prepared", "snapshot": snapshot.name,
                "old_sha256": _digest(old_source), "original_sha256": _digest(new_source),
                "merged_sha256": _digest(merged.encode("utf-8")), "fields": len(fields),
                "tree_sha256": source_digest,
                "cleanup": ".xiuxian-retired-" + snapshot.name,
            }
            _private_write(receipt_path, json.dumps(receipt).encode("utf-8"))

        if receipt["phase"] == "prepared":
            if _digest((legacy / "xiuxian_config.py").read_bytes()) != receipt["old_sha256"]:
                raise ValueError("legacy config changed during migration; recovery required")
            current_digest = _digest(current.read_bytes())
            if current_digest == receipt["original_sha256"]:
                merged = (snapshot / "merged_main.py").read_bytes()
                if _digest(merged) != receipt["merged_sha256"]:
                    raise ValueError("invalid migrated config snapshot")
                atomic_write_config(current, merged.decode("utf-8"))
                _sync_directory(current.parent)
            elif current_digest != receipt["merged_sha256"]:
                raise ValueError("main config changed during migration; refusing to overwrite")
            if _digest(current.read_bytes()) != receipt["merged_sha256"]:
                raise ValueError("migrated configuration verification failed")
            invalidate_config_bytecode(current)
            receipt["phase"] = "configured"
            _private_write(receipt_path, json.dumps(receipt).encode("utf-8"))

        if receipt["phase"] == "configured":
            _validate_tree(legacy)
            if _tree_digest(legacy) != receipt["tree_sha256"]:
                raise ValueError("legacy state changed during migration; recovery required")
            preserve_package_state(package_root, package_root, prefer_legacy=True)
            receipt["phase"] = "state_migrated"
            _private_write(receipt_path, json.dumps(receipt).encode("utf-8"))

        retired = package_root / receipt["cleanup"]
        if retired.parent != package_root or not retired.name.startswith(".xiuxian-retired-backup-"):
            raise ValueError("invalid source cleanup path")
        _no_links(retired)
        if receipt["phase"] == "state_migrated":
            _validate_tree(legacy)
            if _tree_digest(legacy) != receipt["tree_sha256"]:
                raise ValueError("legacy source changed before cleanup; recovery required")
            receipt["phase"] = "cleanup_ready"
            _private_write(receipt_path, json.dumps(receipt).encode("utf-8"))
        if receipt["phase"] == "cleanup_ready":
            if legacy.exists():
                if retired.exists():
                    raise ValueError("conflicting legacy cleanup directories")
                _validate_tree(legacy)
                if _tree_digest(legacy) != receipt["tree_sha256"]:
                    raise ValueError("legacy source changed before retirement; recovery required")
                os.replace(legacy, retired)
                _sync_directory(package_root)
            receipt["phase"] = "cleaning"
            _private_write(receipt_path, json.dumps(receipt).encode("utf-8"))
        if legacy.exists():
            raise ValueError("legacy directory reappeared during cleanup; refusing to delete")
        if retired.exists():
            _validate_tree(retired)
            shutil.rmtree(retired)
        _sync_directory(package_root)
        receipt["phase"] = "complete"
        _private_write(receipt_path, json.dumps(receipt).encode("utf-8"))
        return snapshot
