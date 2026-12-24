from __future__ import annotations

import logging
import threading
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Protocol

from .creation_repository import PluginBackupCreationRepository
from .retention import finish_backup


_logger = logging.getLogger(__name__)


class PluginBackupCreationRuntime(Protocol):
    def plugin_backup_now(self) -> datetime: ...

    def plugin_backup_version(self) -> str: ...

    def plugin_backup_cloud_enabled(self) -> bool: ...

    def plugin_backup_keep_days(self) -> int: ...

    def plugin_backup_upload_cloud(self, path: Path) -> tuple[bool, str]: ...

    def plugin_backup_cleanup_cloud(self) -> tuple[bool, str]: ...


@dataclass(frozen=True, slots=True)
class PluginBackupCreationResult:
    success: bool
    result: Path | str
    cloud_uploaded: bool = False


class PluginBackupCreationApplication:
    _create_lock = threading.Lock()

    def __init__(
        self,
        repository: PluginBackupCreationRepository,
        runtime: PluginBackupCreationRuntime,
    ) -> None:
        self._repository = repository
        self._runtime = runtime

    def create_backup(self) -> tuple[bool, Path | str]:
        result = self.create_backup_with_details()
        return result.success, result.result

    def create_backup_with_details(
        self, *, defer_cloud_cleanup: bool = False
    ) -> PluginBackupCreationResult:
        if not self._create_lock.acquire(blocking=False):
            return PluginBackupCreationResult(False, "已有插件备份任务正在执行")
        try:
            return self._create_backup_with_details(
                defer_cloud_cleanup=defer_cloud_cleanup
            )
        finally:
            self._create_lock.release()

    def _create_backup_with_details(
        self, *, defer_cloud_cleanup: bool
    ) -> PluginBackupCreationResult:
        try:
            now = self._runtime.plugin_backup_now()
            path = self._repository.create_local_backup(
                now, self._runtime.plugin_backup_version()
            )
        except Exception as exc:
            _logger.exception("插件备份失败")
            return PluginBackupCreationResult(False, str(exc))

        completed, message, cloud_uploaded = finish_backup(
            path, cloud_enabled=self._runtime.plugin_backup_cloud_enabled(),
            upload=lambda: self._runtime.plugin_backup_upload_cloud(path),
            cleanup_local=lambda: self._repository.cleanup_known_local_backups(now),
            cleanup_cloud=self.cleanup_cloud_backups,
            defer_cloud_cleanup=defer_cloud_cleanup,
        )
        return PluginBackupCreationResult(completed, path if completed else message, cloud_uploaded)

    def cleanup_cloud_backups(self) -> tuple[bool, str]:
        try:
            cleaned, message = self._runtime.plugin_backup_cleanup_cloud()
            if cleaned:
                _logger.info("%s", message)
            else:
                _logger.warning("%s", message)
            return cleaned, message
        except Exception as exc:
            _logger.warning("云端旧备份清理异常: %s", exc)
            return False, str(exc)


__all__ = [
    "PluginBackupCreationApplication",
    "PluginBackupCreationResult",
    "PluginBackupCreationRuntime",
]
