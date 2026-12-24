"""隔离目录中验证真实的统一清理接口，不复制生产实现。"""
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from nonebot_plugin_xiuxian_2.features.plugin_backups.retention import cleanup_local_backups


def test_unified_cleanup_exact_seven_day_boundary_and_known_directories(tmp_path):
    now = datetime(2026, 10, 7, 12, tzinfo=timezone.utc)
    old = now - timedelta(days=7, seconds=1)
    boundary = now - timedelta(days=7)
    for folder, template in (("", "backup_{}_v1.zip"), ("db_backup", "db_backup_{}.zip"),
                             ("config_backups", "config_backup_{}.json")):
        directory = tmp_path / folder
        directory.mkdir(exist_ok=True)
        (directory / template.format(old.strftime("%Y%m%d_%H%M%S"))).write_bytes(b"old")
        (directory / template.format(boundary.strftime("%Y%m%d_%H%M%S"))).write_bytes(b"keep")
        (directory / "unrelated.zip").write_bytes(b"keep")
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "backup_20200101_000000_v1.zip").write_bytes(b"keep")
    link = tmp_path / "backup_20200101_000000_link.zip"
    link.symlink_to(outside / "backup_20200101_000000_v1.zip")

    ok, message = cleanup_local_backups(tmp_path, now)

    assert ok, message
    assert "删除3个" in message
    assert len(list(tmp_path.rglob("*keep*"))) == 0
    for folder, template in (("", "backup_{}_v1.zip"), ("db_backup", "db_backup_{}.zip"),
                             ("config_backups", "config_backup_{}.json")):
        assert not (tmp_path / folder / template.format(old.strftime("%Y%m%d_%H%M%S"))).exists()
        assert (tmp_path / folder / template.format(boundary.strftime("%Y%m%d_%H%M%S"))).exists()
        assert (tmp_path / folder / "unrelated.zip").exists()
    assert link.is_symlink()
    assert (outside / "backup_20200101_000000_v1.zip").exists()


def test_cleanup_reports_failed_deletion_and_continues_other_types(tmp_path, monkeypatch):
    blocked = tmp_path / "backup_20200101_000000_v1.zip"
    blocked.write_bytes(b"keep")
    database = tmp_path / "db_backup" / "db_backup_20200101_000000.zip"
    database.parent.mkdir()
    database.write_bytes(b"delete")
    unlink = Path.unlink
    def deny_one(path, *args, **kwargs):
        if path == blocked:
            raise PermissionError("denied")
        return unlink(path, *args, **kwargs)
    monkeypatch.setattr(Path, "unlink", deny_one)

    ok, message = cleanup_local_backups(tmp_path, datetime(2026, 10, 7))

    assert not ok
    assert "denied" in message and blocked.name in message
    assert blocked.exists() and not database.exists()
