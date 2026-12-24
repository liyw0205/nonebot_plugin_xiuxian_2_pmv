from __future__ import annotations

import logging
import threading
from datetime import datetime
from pathlib import Path
from typing import Any, Protocol

from ..plugin_backups.retention import finish_backup
from .repository import ConfigBackupRepository, InvalidConfigBackup


_logger = logging.getLogger(__name__)


class ConfigBackupRuntime(Protocol):
    def configuration_backup_values(self) -> dict[str, Any]: ...

    def configuration_backup_version(self) -> str: ...

    def configuration_backup_now(self) -> datetime: ...

    def configuration_backup_cloud_enabled(self) -> bool: ...

    def configuration_backup_keep_days(self) -> int: ...

    def configuration_backup_cleanup_cloud(self) -> tuple[bool, str]: ...

    def configuration_backup_save_values(self, values: dict[str, Any]) -> tuple[bool, str]: ...


class ConfigBackupApplication:
    _create_lock = threading.Lock()

    def __init__(
        self,
        repository: ConfigBackupRepository,
        runtime: ConfigBackupRuntime,
    ) -> None:
        self._repository = repository
        self._runtime = runtime

    def export_config(
        self, selected_fields: object = None, *, export_all: bool = False
    ) -> tuple[dict[str, Any], str]:
        now = self._runtime.configuration_backup_now()
        fields = selected_fields if isinstance(selected_fields, list) else []
        config_values = self._runtime.configuration_backup_values()
        export_data = self._select_values(config_values, fields, export_all)
        export_data["_metadata"] = {
            "backup_time": now.isoformat(),
            "backup_fields": list(export_data.keys()) if export_all else fields,
            "version": self._runtime.configuration_backup_version(),
        }
        return export_data, f"xiuxian_config_export_{now.strftime('%Y%m%d_%H%M%S')}.json"

    def import_config(self, filename: object, stream: Any) -> Any:
        imported = self._repository.parse_uploaded_config(filename, stream)
        if isinstance(imported, dict):
            imported.pop("_metadata", None)
        return imported

    def create_local_backup(
        self, selected_fields: object = None, *, backup_all: bool = False
    ) -> Path:
        if not self._create_lock.acquire(blocking=False):
            raise InvalidConfigBackup("已有配置备份任务正在执行")
        try:
            now = self._runtime.configuration_backup_now()
            fields = selected_fields if isinstance(selected_fields, list) else []
            values = self._runtime.configuration_backup_values()
            backup_data = self._select_values(values, fields, backup_all)
            backup_data["_metadata"] = {
                "backup_time": now.isoformat(),
                "backup_fields": list(backup_data.keys()) if backup_all else fields,
                "version": self._runtime.configuration_backup_version(),
            }
            path = self._repository.create_local_backup(
                f"config_backup_{now.strftime('%Y%m%d_%H%M%S')}.json", backup_data
            )
            completed, message, _ = self._finish_backup(path, now)
            if not completed:
                raise InvalidConfigBackup(message)
            return path
        finally:
            self._create_lock.release()

    def backup_all_configs(self) -> tuple[bool, Path | str]:
        success, result, _cloud_uploaded = self.backup_all_configs_with_details()
        return success, result

    def backup_all_configs_with_details(
        self, *, defer_cloud_cleanup: bool = False, restore_for_update: bool = False
    ) -> tuple[bool, Path | str, bool]:
        if not self._create_lock.acquire(blocking=False):
            return False, "已有配置备份任务正在执行", False
        try:
            now = self._runtime.configuration_backup_now()
            values = self._runtime.configuration_backup_values()
            backup_data = dict(values)
            backup_data["_metadata"] = {
                "backup_time": now.isoformat(),
                "backup_fields": list(values.keys()),
                "version": self._runtime.configuration_backup_version(),
                "type": "config_backup",
                "backup_type": "full",
            }
            path = self._repository.create_local_backup(
                f"config_backup_{now.strftime('%Y%m%d_%H%M%S')}.json", backup_data
            )
            restore_path = self._repository.create_update_restore_copy(path) if restore_for_update else None
            completed, message, cloud_uploaded = self._finish_backup(
                path, now, defer_cloud_cleanup=defer_cloud_cleanup
            )
            if not completed:
                if restore_path is not None:
                    self._repository.cleanup_update_restore_copy(restore_path)
                return False, message, cloud_uploaded
            return True, restore_path or path, cloud_uploaded
        except Exception as exc:
            _logger.exception("配置备份失败")
            return False, f"配置备份失败: {exc}", False
        finally:
            self._create_lock.release()

    def backup_cloud_config(self) -> tuple[bool, object]:
        return self.backup_all_configs()

    def backup_all_configs_for_update(self) -> tuple[bool, Path | str]:
        success, result, _ = self.backup_all_configs_with_details(restore_for_update=True)
        return success, result

    def cleanup_update_config_backup(self, path: Path) -> None:
        self._repository.cleanup_update_restore_copy(path)

    def list_local_backups(self) -> list[dict[str, Any]]:
        return self._repository.list_local_backups()

    def restore_local_backup(
        self, filename: object
    ) -> tuple[bool, dict[str, Any] | str]:
        try:
            data, metadata = self._repository.read_local_backup(filename)
            return True, {"data": data, "metadata": metadata}
        except (InvalidConfigBackup, OSError, ValueError) as exc:
            return False, str(exc)

    def delete_local_backup(self, filename: object) -> tuple[bool, str]:
        try:
            self._repository.delete_local_backup(filename)
            return True, f"配置备份文件删除成功: {filename}"
        except FileNotFoundError:
            return False, f"备份文件不存在: {filename}"
        except (InvalidConfigBackup, OSError, ValueError) as exc:
            return False, str(exc)

    def list_cloud_backups(self) -> tuple[bool, list[dict[str, Any]] | str]:
        return self._repository.list_cloud_backups()

    def create_cloud_backup(self, local_path: str | Path) -> tuple[bool, str]:
        path = self._repository.local_backup_path(Path(local_path).name)
        completed, message, uploaded = self._finish_backup(path, self._runtime.configuration_backup_now())
        return completed, message or (f"配置备份已上传并删除本地: {path.name}" if uploaded else f"配置备份本地保留: {path.name}")

    def sync_cloud_backup(
        self, filename: object, *, overwrite: bool = False
    ) -> tuple[bool, object]:
        return self._repository.download_cloud_backup(filename, overwrite=overwrite)

    def restore_cloud_backup(
        self, filename: object
    ) -> tuple[bool, dict[str, Any] | str]:
        try:
            if not self._repository.local_backup_exists(filename):
                downloaded, result = self._repository.download_cloud_backup(
                    filename, overwrite=False
                )
                if not downloaded:
                    return False, f"云端下载失败: {result}"
            data, metadata = self._repository.read_local_backup(filename)
            return True, {
                "data": data,
                "metadata": metadata,
                "local_path": str(self._repository.local_backup_path(filename)),
            }
        except (InvalidConfigBackup, OSError, ValueError) as exc:
            return False, f"云恢复失败: {exc}"

    def restore_config_from_backup(self, backup_path: str | Path) -> tuple[bool, str]:
        try:
            values = self._repository.read_backup_path(backup_path)
            success, message = self._runtime.configuration_backup_save_values(values)
            if not success:
                return False, f"保存配置失败: {message}"
            return True, "配置恢复成功"
        except (InvalidConfigBackup, OSError, ValueError) as exc:
            return False, f"恢复配置失败: {exc}"

    @staticmethod
    def _select_values(
        values: dict[str, Any], fields: list[Any], select_all: bool
    ) -> dict[str, Any]:
        if select_all or not fields:
            return dict(values)
        return {field: values[field] for field in fields if isinstance(field, str) and field in values}

    def _finish_backup(self, path: Path, now: datetime, *, defer_cloud_cleanup: bool = False):
        return finish_backup(
            path, cloud_enabled=self._runtime.configuration_backup_cloud_enabled(),
            upload=lambda: self._repository.upload_cloud_backup(path.name),
            cleanup_local=lambda: self._repository.cleanup_known_local_backups(now),
            cleanup_cloud=self._runtime.configuration_backup_cleanup_cloud,
            defer_cloud_cleanup=defer_cloud_cleanup,
        )


__all__ = ["ConfigBackupApplication", "ConfigBackupRuntime"]
