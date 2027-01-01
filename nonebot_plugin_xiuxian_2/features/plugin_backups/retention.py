"""Fixed backup retention and post-creation policy shared by all three owners.

Legacy retention config keys remain readable, but cannot override the 7/10-day
policy. Only the known backup directories and filename families are eligible.
"""
from __future__ import annotations

import os
import re
import stat
from datetime import datetime, timedelta
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Callable
from urllib.parse import quote, unquote, urljoin, urlsplit
from xml.etree import ElementTree as ET

from .schemas import MAX_CLOUD_LIST_BYTES

LOCAL_KEEP_DAYS = 7
CLOUD_KEEP_DAYS = 10
DB_BACKUP_LOCAL_KEEP_MIN = 3
# Background retention cleans in bounded batches instead of sharing the
# 1000-item interactive listing cap. Large historical backlogs are listed in
# full (bounded by bytes) and drained oldest-first across several passes.
CLOUD_CLEANUP_MAX_LIST_BYTES = 16 * 1024 * 1024
CLOUD_CLEANUP_DELETE_LIMIT = 600
_NAMES = {
    "": re.compile(r"backup_\d{8}_\d{6}_[A-Za-z0-9._+-]+\.zip\Z"),
    "db_backup": re.compile(r"db_backup_\d{8}_\d{6}(?:_\d+)?\.zip\Z"),
    "config_backups": re.compile(r"config_backup_\d{8}_\d{6}\.json\Z"),
}


def is_known_backup_name(directory: str, name: str) -> bool:
    pattern = _NAMES.get(directory)
    return pattern is not None and bool(pattern.fullmatch(name))


def _origin(url):
    return url.scheme.lower(), url.hostname, url.port or (443 if url.scheme.lower() == "https" else 80)


def _cloud_entry_name(directory_url: str, href: str, folder: str) -> str | None:
    """Only an immediate known child of this exact same-origin directory."""
    directory = urlsplit(directory_url)
    candidate = urlsplit(urljoin(directory_url.rstrip("/") + "/", href))
    if (directory.scheme not in {"http", "https"} or candidate.username or candidate.password
            or candidate.query or candidate.fragment or _origin(candidate) != _origin(directory)):
        return None
    path = unquote(candidate.path)
    parent = unquote(directory.path).rstrip("/") + "/"
    if any(token in path for token in ("\\", "\x00", "%")) or not path.startswith(parent):
        return None
    name = path[len(parent):]
    if "/" in name or not is_known_backup_name(folder, name):
        return None
    return name


def _propfind_entries(directory_url, paths, request):
    """Fetch a non-redirecting Depth:1 listing bounded by cleanup byte budget."""
    body = b'<d:propfind xmlns:d="DAV:"><d:prop><d:getlastmodified/><d:resourcetype/></d:prop></d:propfind>'
    ns = {"d": "DAV:"}
    response = None
    try:
        response = request("PROPFIND", directory_url, data=body, headers={"Depth": "1"},
                           auth=paths["auth"], timeout=30, stream=True, allow_redirects=False)
        status = int(getattr(response, "status_code", 0))
        if status == 404:
            return None  # This type has not been backed up yet.
        if status not in {200, 207}:
            raise ValueError(f"PROPFIND失败 HTTP {status}")
        iterator = getattr(response, "iter_content", None)
        chunks = iterator(chunk_size=64 * 1024) if callable(iterator) else (getattr(response, "content", b""),)
        payload = bytearray()
        for chunk in chunks:
            if not chunk:
                continue
            payload.extend(chunk)
            if len(payload) > CLOUD_CLEANUP_MAX_LIST_BYTES:
                raise ValueError("WebDAV 响应超过清理列表大小限制")
        if b"<!doctype" in payload.lower() or b"<!entity" in payload.lower():
            raise ValueError("WebDAV XML 不允许声明实体")
        return ET.fromstring(payload).findall("d:response", ns)
    finally:
        close = getattr(response, "close", None)
        if callable(close):
            close()


def _expired_cloud_entries(entries, directory_url, folder, cutoff):
    """Return (created_ts, name, file_url) for expired direct-child backups, oldest first."""
    ns = {"d": "DAV:"}
    candidates = []
    seen: set[str] = set()
    checked = 0
    for entry in entries:
        name = _cloud_entry_name(directory_url, entry.findtext("d:href", "", ns), folder)
        if name is None:
            continue
        prop = None
        for propstat in entry.findall("d:propstat", ns):
            prop_status = propstat.findtext("d:status", "", ns)
            if not prop_status or re.search(r"\s200(?:\s|$)", prop_status):
                prop = propstat.find("d:prop", ns)
                if prop is not None:
                    break
        if prop is None or prop.find("d:resourcetype/d:collection", ns) is not None:
            continue
        modified = prop.findtext("d:getlastmodified", "", ns)
        try:
            created = parsedate_to_datetime(modified)
            if created.tzinfo is None:
                continue
        except (TypeError, ValueError):
            continue
        file_url = directory_url + "/" + quote(name, safe="")
        if file_url in seen:
            continue
        seen.add(file_url)
        checked += 1
        if created.timestamp() < cutoff:
            candidates.append((created.timestamp(), name, file_url))
    candidates.sort(key=lambda row: row[0])
    return checked, candidates


def cleanup_cloud_backups(paths: dict[str, Any], now: datetime, *, request, delete) -> tuple[bool, str]:
    """Bounded, non-redirecting DAV cleanup, never deleting arbitrary hrefs.

    Backlogs larger than the interactive listing limit are drained in bounded
    rounds of oldest-first batches instead of failing closed on a count check.
    """
    errors: list[str] = []
    checked_total = deleted_total = 0
    cutoff = now.timestamp() - timedelta(days=CLOUD_KEEP_DAYS).total_seconds()
    root = paths["plugin_url"].rstrip("/")
    for folder, key in (("", "plugin_url"), ("db_backup", "db_url"), ("config_backups", "config_url")):
        directory_url = paths[key].rstrip("/")
        expected = root + ("/" + folder if folder else "")
        if directory_url != expected:
            errors.append(f"{key}: 云端目录不在统一备份根目录")
            continue
        try:
            entries = _propfind_entries(directory_url, paths, request)
            if entries is not None:
                checked, candidates = _expired_cloud_entries(entries, directory_url, folder, cutoff)
                checked_total += min(checked, len(candidates) + max(0, checked - len(candidates)))
                for _, name, file_url in candidates[:CLOUD_CLEANUP_DELETE_LIMIT]:
                    deletion = None
                    try:
                        deletion = delete(file_url, auth=paths["auth"], timeout=20, allow_redirects=False)
                        status = int(getattr(deletion, "status_code", 0))
                        if status not in {200, 202, 204}:
                            raise ValueError(f"删除失败 HTTP {status}")
                        deleted_total += 1
                    except Exception as exc:
                        errors.append(f"{key}/{name}: {exc}")
                    finally:
                        close = getattr(deletion, "close", None)
                        if callable(close):
                            close()
        except Exception as exc:
            errors.append(f"{key}: {exc}")
    message = f"云端清理完成：检查{checked_total}个文件，删除{deleted_total}个（>{CLOUD_KEEP_DAYS}天）"
    return (False, f"{message}；清理部分失败: {'; '.join(errors)}") if errors else (True, message)


def cleanup_local_backups(root: str | Path, now: datetime) -> tuple[bool, str]:
    root = Path(root)
    if any(parent.is_symlink() for parent in (root, *root.parents)):
        return False, "备份根目录及其父目录不能是符号链接"
    deleted = 0
    errors: list[str] = []
    cutoff = now.timestamp() - timedelta(days=LOCAL_KEEP_DAYS).total_seconds()
    for folder in _NAMES:
        directory = root / folder
        try:
            if directory.is_symlink():
                raise ValueError(f"备份目录不能是符号链接: {directory.name}")
            entries = os.scandir(directory)
        except FileNotFoundError:
            continue
        except (OSError, ValueError) as exc:
            errors.append(str(exc))
            continue
        with entries:
            for entry in entries:
                if not is_known_backup_name(folder, entry.name):
                    continue
                try:
                    metadata = entry.stat(follow_symlinks=False)
                    if not stat.S_ISREG(metadata.st_mode):
                        continue
                    # Names are generated in the owner's clock zone; match now's
                    # timezone instead of mixing aware and naive datetimes.
                    stamp = re.search(r"\d{8}_\d{6}", entry.name).group(0)
                    try:
                        created = datetime.strptime(stamp, "%Y%m%d_%H%M%S").replace(tzinfo=now.tzinfo)
                        timestamp = created.timestamp()
                    except ValueError:
                        timestamp = metadata.st_mtime
                    if timestamp < cutoff:
                        Path(entry.path).unlink()
                        deleted += 1
                except FileNotFoundError:
                    continue
                except OSError as exc:
                    errors.append(f"{entry.name}: {exc}")
    message = f"本地旧备份清理完成：删除{deleted}个（>{LOCAL_KEEP_DAYS}天）"
    if errors:
        return False, f"{message}；清理部分失败: {'; '.join(errors)}"
    return True, message


def cleanup_local_db_backups(
    directory: str | Path,
    now: datetime,
    *,
    keep_min: int = DB_BACKUP_LOCAL_KEEP_MIN,
    keep_days: int = LOCAL_KEEP_DAYS,
) -> tuple[bool, str]:
    """Clean expired standard ``db_backup_*.zip`` files, keeping newest ``keep_min``.

    Only regular non-symlink files directly inside ``directory`` matching the
    database backup filename pattern are eligible; directory symlinks are rejected.
    """
    directory = Path(directory)
    try:
        if directory.is_symlink() or any(p.is_symlink() for p in directory.parents):
            return False, f"本地数据库备份目录不能是符号链接: {directory}"
        entries = os.scandir(directory)
    except FileNotFoundError:
        return True, "本地数据库备份目录不存在，无需清理"
    except OSError as exc:
        return False, str(exc)

    cutoff = now.timestamp() - timedelta(days=keep_days).total_seconds()
    candidates: list[tuple[float, str, Path]] = []
    errors: list[str] = []
    with entries:
        for entry in entries:
            if not is_known_backup_name("db_backup", entry.name):
                continue
            try:
                metadata = entry.stat(follow_symlinks=False)
                if not stat.S_ISREG(metadata.st_mode):
                    continue
                stamp = re.search(r"\d{8}_\d{6}", entry.name).group(0)
                try:
                    created = datetime.strptime(stamp, "%Y%m%d_%H%M%S").replace(tzinfo=now.tzinfo)
                    timestamp = created.timestamp()
                except ValueError:
                    timestamp = metadata.st_mtime
                candidates.append((timestamp, entry.name, Path(entry.path)))
            except OSError as exc:
                errors.append(f"{entry.name}: {exc}")

    candidates.sort(key=lambda item: (item[0], item[1]), reverse=True)
    keep_count = max(0, int(keep_min))
    deleted = 0
    for timestamp, _name, file_path in candidates[keep_count:]:
        if timestamp >= cutoff:
            continue
        try:
            file_path.unlink()
            deleted += 1
        except FileNotFoundError:
            continue
        except OSError as exc:
            errors.append(f"{_name}: {exc}")
    message = f"本地数据库旧备份清理完成：删除{deleted}个（保留最近{keep_count}个，超{keep_days}天旧包清理）"
    if errors:
        return False, f"{message}；清理部分失败: {'; '.join(errors)}"
    return True, message


def finish_backup(
    path: Path, *, cloud_enabled: bool, upload: Callable[[], tuple[bool, str]],
    cleanup_local: Callable[[], tuple[bool, str]],
    cleanup_cloud: Callable[[], tuple[bool, str]], defer_cloud_cleanup: bool = False,
    cleanup_local_extra: Callable[[], tuple[bool, str]] | None = None,
) -> tuple[bool, str, bool]:
    """Create already succeeded: report partial failure without losing that fact."""
    if not cloud_enabled:
        try:
            cleaned, message = cleanup_local()
        except Exception as exc:
            cleaned, message = False, str(exc)
        if not cleaned:
            return False, f"备份已创建: {path}；本地清理部分失败: {message}", False
        return True, "", False
    try:
        uploaded, message = upload()
    except Exception as exc:
        uploaded, message = False, str(exc)
    if not uploaded:
        return False, f"备份已创建，本地已保留: {path}；云上传部分失败: {message}", False
    try:
        # A successful PUT is required before deleting this exact local artifact.
        if path.is_symlink() or not path.is_file():
            raise ValueError("本次本地备份不是普通文件")
        path.unlink()
    except Exception as exc:
        return False, f"备份已上传: {path.name}；本次本地备份删除部分失败: {exc}", True
    if cleanup_local_extra is not None:
        # Best-effort local age cleanup also runs in cloud mode so failed/expired
        # historical local archives never accumulate indefinitely on disk.
        try:
            cleanup_local_extra()
        except Exception:
            pass
    if not defer_cloud_cleanup:
        try:
            cleaned, message = cleanup_cloud()
        except Exception as exc:
            cleaned, message = False, str(exc)
        if not cleaned:
            return False, f"备份已上传且本地已删除: {path.name}；云端清理部分失败: {message}", True
    return True, "", True
