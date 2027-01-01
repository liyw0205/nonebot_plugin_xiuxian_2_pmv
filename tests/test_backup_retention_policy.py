from datetime import datetime, timezone
from pathlib import Path
import sqlite3
from datetime import timedelta
from email.utils import format_datetime
from html import escape
from unittest.mock import Mock

import pytest

from nonebot_plugin_xiuxian_2.features.plugin_backups.creation_application import PluginBackupCreationApplication
from nonebot_plugin_xiuxian_2.features.plugin_backups.creation_repository import PluginBackupCreationRepository
from nonebot_plugin_xiuxian_2.features.config_backups.application import ConfigBackupApplication
from nonebot_plugin_xiuxian_2.features.config_backups.repository import ConfigBackupRepository
from nonebot_plugin_xiuxian_2.features.database_backups.application import DatabaseBackupApplication
from nonebot_plugin_xiuxian_2.features.database_backups.repository import DatabaseBackupRepository
from nonebot_plugin_xiuxian_2.features.plugin_backups.retention import cleanup_cloud_backups, finish_backup
from nonebot_plugin_xiuxian_2.features.updater.application import UpdateApplication


class Runtime:
    def __init__(self, root, cloud=True, upload_ok=True, cleanup_ok=True):
        self.root, self.cloud, self.upload_ok, self.cleanup_ok = root, cloud, upload_ok, cleanup_ok
        self.events = []

    def plugin_backup_now(self): return datetime(2026, 10, 7, 12)
    def configuration_backup_now(self): return datetime(2026, 10, 7, 12, tzinfo=timezone.utc)
    def plugin_backup_version(self): return "v1"
    configuration_backup_version = plugin_backup_version
    def configuration_backup_values(self): return {"debug": True}
    def plugin_backup_cloud_enabled(self): return self.cloud
    configuration_backup_cloud_enabled = database_backup_cloud_enabled = plugin_backup_cloud_enabled
    def plugin_backup_keep_days(self): return 0  # old config must not disable fixed policy
    configuration_backup_keep_days = database_backup_keep_days = plugin_backup_keep_days
    def plugin_backup_upload_cloud(self, path):
        assert path.is_file()
        self.events.append("upload")
        return self.upload_ok, "offline"
    def plugin_backup_cleanup_cloud(self):
        # All current local backups must have been removed before cloud cleanup.
        assert not list(self.root.rglob("*20261007_120000*"))
        self.events.append("cloud_cleanup")
        return self.cleanup_ok, "remote denied"
    configuration_backup_cleanup_cloud = database_backup_cleanup_cloud = plugin_backup_cleanup_cloud
    def database_backup_database_names(self): return ["xiuxian.db"]
    def database_backup_database_path(self, name): return self.root.parent / name
    def database_backup_snapshot_sqlite(self, source, destination):
        with sqlite3.connect(source) as src, sqlite3.connect(destination) as dst:
            src.backup(dst)
        return True, "ok"


def application(kind, root, runtime):
    if kind == "plugin":
        repo = PluginBackupCreationRepository(root, root.parent, root.parent / "plugin", root.parent)
        return PluginBackupCreationApplication(repo, runtime).create_backup
    if kind == "config":
        repo = ConfigBackupRepository(root / "config_backups", runtime)
        repo.upload_cloud_backup = lambda name: runtime.plugin_backup_upload_cloud(root / "config_backups" / name)
        return ConfigBackupApplication(repo, runtime).backup_all_configs
    source = runtime.database_backup_database_path("xiuxian.db")
    with sqlite3.connect(source) as conn: conn.execute("CREATE TABLE sample(value TEXT)")
    repo = DatabaseBackupRepository(root / "db_backup", root.parent, runtime, now=runtime.plugin_backup_now)
    repo.upload_cloud_backup = runtime.plugin_backup_upload_cloud
    return DatabaseBackupApplication(repo, runtime).create_backup


@pytest.mark.parametrize("kind", ["plugin", "config", "database"])
@pytest.mark.parametrize("upload_ok", [True, False])
def test_creation_upload_success_deletes_only_current_and_failure_preserves(kind, upload_ok, tmp_path):
    root = tmp_path / "backups"
    root.mkdir()
    old = root / "backup_20200101_000000_v1.zip"
    old.write_bytes(b"old")
    runtime = Runtime(root, upload_ok=upload_ok)
    create = application(kind, root, runtime)

    ok, result = create()

    assert ok is upload_ok
    assert old.exists()  # cloud mode never runs local age cleanup
    current = list(root.rglob("*20261007_120000*"))
    if upload_ok:
        assert current == []
        assert runtime.events == ["upload", "cloud_cleanup"]
    else:
        assert len(current) == 1 and current[0].is_file()
        assert "部分失败" in str(result) and "offline" in str(result) and "保留" in str(result)
        assert runtime.events == ["upload"]


@pytest.mark.parametrize("kind", ["plugin", "config", "database"])
def test_each_creation_cleans_all_three_directories_when_cloud_disabled(kind, tmp_path):
    root = tmp_path / "backups"
    for folder, name in (("", "backup_20200101_000000_v1.zip"),
                         ("db_backup", "db_backup_20200101_000000.zip"),
                         ("config_backups", "config_backup_20200101_000000.json")):
        directory = root / folder
        directory.mkdir(parents=True, exist_ok=True)
        (directory / name).write_bytes(b"old")
    runtime = Runtime(root, cloud=False)
    ok, result = application(kind, root, runtime)()
    assert ok, result
    assert list(root.rglob("*20200101*")) == []
    assert len(list(root.rglob("*20261007_120000*"))) == 1
    assert runtime.events == []


@pytest.mark.parametrize("kind", ["plugin", "config", "database"])
def test_cloud_cleanup_failure_is_a_user_visible_partial_failure(kind, tmp_path):
    root = tmp_path / "backups"
    root.mkdir()
    runtime = Runtime(root, cleanup_ok=False)
    ok, result = application(kind, root, runtime)()
    assert not ok
    assert "部分失败" in str(result) and "remote denied" in str(result)
    assert not list(root.rglob("*20261007_120000*"))


@pytest.mark.parametrize("entry", ["create_local_backup", "backup_all_configs", "backup_cloud_config", "create_cloud_backup"])
@pytest.mark.parametrize("cloud", [True, False])
def test_all_public_config_creation_entries_follow_switch(entry, cloud, tmp_path):
    root = tmp_path / "backups"
    root.mkdir()
    runtime = Runtime(root, cloud=cloud)
    repo = ConfigBackupRepository(root / "config_backups", runtime)
    repo.upload_cloud_backup = lambda name: runtime.plugin_backup_upload_cloud(root / "config_backups" / name)
    app = ConfigBackupApplication(repo, runtime)
    if entry == "create_cloud_backup":
        path = repo.create_local_backup("config_backup_20261007_120000.json", {"debug": True})
        ok, message = app.create_cloud_backup(path)
        assert ok, message
    elif entry == "create_local_backup":
        path = app.create_local_backup(["debug"])
    else:
        ok, path = getattr(app, entry)()
        assert ok, path
    assert Path(path).exists() is (not cloud)
    assert runtime.events == (["upload", "cloud_cleanup"] if cloud else [])


def test_local_unlink_failure_stops_cloud_cleanup_and_reports_partial_failure(tmp_path, monkeypatch):
    path = tmp_path / "backup_20261007_120000_v1.zip"
    path.write_bytes(b"archive")
    monkeypatch.setattr(Path, "unlink", Mock(side_effect=PermissionError("denied")))
    cloud_cleanup = Mock()
    ok, message, uploaded = finish_backup(path, cloud_enabled=True, upload=lambda: (True, "ok"),
                                        cleanup_local=Mock(), cleanup_cloud=cloud_cleanup)
    assert not ok and uploaded and path.exists()
    assert "删除部分失败" in message and "denied" in message
    cloud_cleanup.assert_not_called()


def _dav_entry(href, modified, collection=False):
    resource = "<d:collection/>" if collection else ""
    return f"<d:response><d:href>{escape(href)}</d:href><d:propstat><d:status>HTTP/1.1 200 OK</d:status><d:prop><d:getlastmodified>{modified}</d:getlastmodified><d:resourcetype>{resource}</d:resourcetype></d:prop></d:propstat></d:response>"


def test_cloud_cleanup_fixed_boundary_and_same_origin_same_root_known_types_only():
    now = datetime(2026, 10, 7, 12, tzinfo=timezone.utc)
    old = format_datetime(now - timedelta(days=10, seconds=1), usegmt=True)
    boundary = format_datetime(now - timedelta(days=10), usegmt=True)
    root = "https://dav.invalid/dav/tenant/backups"
    paths = {"plugin_url": root, "db_url": root + "/db_backup", "config_url": root + "/config_backups", "auth": ("u", "p")}
    plugin = "backup_20260101_000000_v1.zip"
    database = "db_backup_20260101_000000.zip"
    config = "config_backup_20260101_000000.json"
    malicious = ["https://evil.invalid/dav/tenant/backups/" + plugin,
                 "//evil.invalid/dav/tenant/backups/" + plugin,
                 "/dav/another/backups/" + plugin,
                 "/dav/tenant/backups-other/" + plugin,
                 root + "/nested/" + plugin, root + "/" + plugin + "?delete=1",
                 root + "/%2e%2e/" + plugin, root + "/%252e%252e/" + plugin,
                 root + "/arbitrary.zip", root + "/db_backup/" + database]
    payloads = {
        root: _dav_entry(root + "/" + plugin, old) + _dav_entry("backup_20260101_000001_v1.zip", boundary)
              + _dav_entry(root + "/backup_20260101_000002_v1.zip", old, True)
              + "".join(_dav_entry(href, old) for href in malicious),
        paths["db_url"]: _dav_entry("/dav/tenant/backups/db_backup/" + database, old),
        paths["config_url"]: _dav_entry(config, old),
    }
    responses = []
    def request(method, url, **kwargs):
        assert method == "PROPFIND" and kwargs["headers"] == {"Depth": "1"} and kwargs["allow_redirects"] is False
        response = Mock(status_code=207)
        response.iter_content = lambda **_: [f'<d:multistatus xmlns:d="DAV:">{payloads[url]}</d:multistatus>'.encode()]
        responses.append(response)
        return response
    delete = Mock(return_value=Mock(status_code=204))
    ok, message = cleanup_cloud_backups(paths, now, request=request, delete=delete)
    assert ok, message
    assert [call.args[0] for call in delete.call_args_list] == [root + "/" + plugin, paths["db_url"] + "/" + database, paths["config_url"] + "/" + config]
    assert all(call.kwargs["allow_redirects"] is False for call in delete.call_args_list)
    assert "删除3个" in message
    assert all(response.close.called for response in responses)


def test_cloud_cleanup_reports_redirects_and_delete_failure():
    root = "https://dav.invalid/backups"
    paths = {"plugin_url": root, "db_url": root + "/db_backup", "config_url": root + "/config_backups", "auth": ("u", "p")}
    payload = '<d:multistatus xmlns:d="DAV:">' + _dav_entry("backup_20200101_000000_v1.zip", "Wed, 01 Jan 2020 00:00:00 GMT") + '</d:multistatus>'
    def request(method, url, **kwargs):
        response = Mock(status_code=207 if url == root else 302)
        response.iter_content = lambda **_: [payload.encode()]
        return response
    delete = Mock(return_value=Mock(status_code=302))
    ok, message = cleanup_cloud_backups(paths, datetime(2026, 10, 7, tzinfo=timezone.utc), request=request, delete=delete)
    assert not ok and "部分失败" in message and "HTTP 302" in message
    assert delete.call_count == 1


@pytest.mark.parametrize("download_ok", [True, False])
def test_real_cloud_config_update_uses_restore_copy_after_current_backup_deleted(tmp_path, download_ok):
    root = tmp_path / "backups"
    root.mkdir()
    runtime = Runtime(root)
    runtime.saved = []
    runtime.configuration_backup_save_values = lambda values: runtime.saved.append(values) or (True, "saved")
    repo = ConfigBackupRepository(root / "config_backups", runtime)
    repo.upload_cloud_backup = lambda name: runtime.plugin_backup_upload_cloud(root / "config_backups" / name)
    app = ConfigBackupApplication(repo, runtime)
    asset = {"name": "project.tar.gz"}
    class Provider:
        prepare_release_asset = staticmethod(lambda _: (True, asset))
        enhanced_backup_current_version = staticmethod(lambda: (True, "plugin uploaded"))
        backup_db_files = staticmethod(lambda: (True, "db uploaded"))
        backup_all_configs_for_update = staticmethod(app.backup_all_configs_for_update)
        cleanup_update_config_backup = staticmethod(app.cleanup_update_config_backup)
        restore_config_from_backup = staticmethod(app.restore_config_from_backup)
        download_release = staticmethod(lambda *args, **kwargs: (download_ok, tmp_path / "release.tar.gz" if download_ok else "offline"))
        cleanup_download = staticmethod(lambda _: None)
        def extract_update(self, *args, **kwargs):
            assert not list(root.rglob("config_backup_*.json"))
            copies = list(root.rglob(".update-restore-*.json"))
            assert len(copies) == 1 and copies[0].is_file()
            assert copies[0].stat().st_mode & 0o777 == 0o600
            return True, "updated"
    ok, message = UpdateApplication(Provider()).perform_update_with_backup("v2")
    assert ok is download_ok, message
    assert runtime.saved == ([{"debug": True}] if download_ok else [])
    assert not list(root.rglob("*.json"))


def _backlog_paths():
    root = "https://dav.invalid/backups"
    return root, {"plugin_url": root, "db_url": root + "/db_backup", "config_url": root + "/config_backups", "auth": ("u", "p")}


def test_cloud_cleanup_drains_large_backlog_beyond_1000_item_list_limit():
    root, paths = _backlog_paths()
    now = datetime(2027, 1, 1, 12, tzinfo=timezone.utc)
    # 1695 expired files: round1 deletes 150, round2 150, round3 150, round4 150 -> 600 per invocation.
    # Deduplicate timestamps for simplicity by using sequential seconds from epoch.
    base_ts = int(datetime(2026, 1, 1, tzinfo=timezone.utc).timestamp())
    surviving = [datetime.fromtimestamp(base_ts + index * 60, tz=timezone.utc) for index in range(1695)]

    def current_xml():
        items = "".join(
            _dav_entry(f"{root}/db_backup/db_backup_{dt.strftime('%Y%m%d_%H%M%S')}.zip", format_datetime(dt, usegmt=True))
            for dt in surviving
        )
        return f'<d:multistatus xmlns:d="DAV:">{items}</d:multistatus>'.encode()

    def request(method, url, **kwargs):
        r = Mock(status_code=207 if url != root and "db_backup" in url else (207 if url == root or url.endswith("config_backups") else 404))
        if url == root:
            r.iter_content = lambda **_: [b'<d:multistatus xmlns:d="DAV:"/>']
        elif url.endswith("db_backup"):
            r.iter_content = lambda **_: [current_xml()]
        else:
            r.iter_content = lambda **_: [b'<d:multistatus xmlns:d="DAV:"/>']
        return r

    def delete(file_url, **kwargs):
        name = file_url.rsplit("/", 1)[1]
        nonlocal surviving
        surviving = [dt for dt in surviving if f"db_backup_{dt.strftime('%Y%m%d_%H%M%S')}.zip" != name]
        return Mock(status_code=204)

    ok, message = cleanup_cloud_backups(paths, now, request=request, delete=delete)
    assert ok, message
    assert "删除600个" in message, message
    assert len(surviving) == 1695 - 600
    # Second invocation drains another 600 oldest items.
    ok2, message2 = cleanup_cloud_backups(paths, now, request=request, delete=delete)
    assert ok2 and "删除600个" in message2
    assert len(surviving) == 1695 - 1200
    # All remaining 495 items are still expired, so a third invocation removes all of them.
    ok3, message3 = cleanup_cloud_backups(paths, now, request=request, delete=delete)
    assert ok3 and "删除495个" in message3
    assert surviving == []


def test_cloud_cleanup_keeps_recent_files_and_still_bounds_byte_size():
    root, paths = _backlog_paths()
    now = datetime(2027, 1, 1, 12, tzinfo=timezone.utc)
    recent = format_datetime(now - timedelta(days=2), usegmt=True)
    items = "".join(_dav_entry(f"{root}/db_backup/db_backup_20261230_120000.zip".replace("120000", f"12{i%10}00"), recent) for i in range(10))
    payload = f'<d:multistatus xmlns:d="DAV:">{items}</d:multistatus>'.encode()

    def request(method, url, **kwargs):
        r = Mock(status_code=207)
        r.iter_content = lambda **_: [payload]
        return r

    delete = Mock(return_value=Mock(status_code=204))
    ok, message = cleanup_cloud_backups(paths, now, request=request, delete=delete)
    assert ok and "删除0个" in message
    delete.assert_not_called()

    # Oversized payload is refused and never deletes anything.
    big = Mock(status_code=207)
    big.iter_content = lambda **_: [b"x" * (16 * 1024 * 1024 + 1)]
    big_close = []
    big.close = lambda: big_close.append(True)
    ok2, message2 = cleanup_cloud_backups(paths, now, request=lambda *a, **k: big, delete=delete)
    assert not ok2 and "清理列表大小限制" in message2 and big_close == [True] * 3
    delete.assert_not_called()
