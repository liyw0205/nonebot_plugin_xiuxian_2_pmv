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


def test_db_backup_cloud_extra_cleanup_keeps_newest_three_and_never_touches_other_files(tmp_path):
    import os
    from nonebot_plugin_xiuxian_2.features.plugin_backups.retention import cleanup_local_db_backups

    now = datetime(2026, 10, 7, 12, tzinfo=timezone.utc)
    db_dir = tmp_path / "db_backup"
    db_dir.mkdir()
    # Four expired standard zips (oldest four days) + one recent + unrelated names.
    for days_ago, hour in ((12, 8), (11, 8), (10, 8), (9, 8)):
        stamp = (now - timedelta(days=days_ago, hours=hour)).strftime("%Y%m%d_%H%M%S")
        (db_dir / f"db_backup_{stamp}.zip").write_bytes(b"old")
    recent_stamp = (now - timedelta(days=1)).strftime("%Y%m%d_%H%M%S")
    recent = db_dir / f"db_backup_{recent_stamp}.zip"
    recent.write_bytes(b"recent")
    nonstandard = db_dir / "db_backup_custom_note.zip"
    nonstandard.write_bytes(b"custom")
    link_target = tmp_path / "outside.zip"
    link_target.write_bytes(b"outside")
    link_name = "db_backup_20260901_000000.zip"
    (db_dir / link_name).symlink_to(link_target)
    # Root plugin backup lives outside db_backup/ and must not be touched.
    plugin_zip = tmp_path / "backup_20200101_000000_v1.3.31.zip"
    plugin_zip.write_bytes(b"plugin")

    ok, msg = cleanup_local_db_backups(db_dir, now)
    assert ok, msg
    from nonebot_plugin_xiuxian_2.features.plugin_backups.retention import LOCAL_KEEP_DAYS, DB_BACKUP_LOCAL_KEEP_MIN
    assert (DB_BACKUP_LOCAL_KEEP_MIN, LOCAL_KEEP_DAYS) == (3, 7)
    # Candidates (excluding symlink & nonstandard & recent? recent is within 7d):
    # 4 expired regular files -> keep newest 3 of all regular candidates (which includes recent!)
    # Total regular standard files = 5 (4 expired + 1 recent). Keep newest 3 -> 2 oldest deleted.
    remaining = sorted(x.name for x in db_dir.glob("*.zip") if not x.is_symlink())
    expected_old_1 = "db_backup_" + (now - timedelta(days=12, hours=8)).strftime("%Y%m%d_%H%M%S") + ".zip"
    expected_old_2 = "db_backup_" + (now - timedelta(days=11, hours=8)).strftime("%Y%m%d_%H%M%S") + ".zip"
    assert expected_old_1 not in remaining and expected_old_2 not in remaining
    assert len(remaining) == 4  # 3 kept standard zips + nonstandard zip
    assert recent.exists() and nonstandard.exists() and link_target.exists() and plugin_zip.exists()
    assert (db_dir / link_name).is_symlink()
