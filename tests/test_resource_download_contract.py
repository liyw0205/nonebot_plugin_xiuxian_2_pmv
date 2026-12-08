"""Real download/extraction functions with tiny archives and no network."""

import ast
import builtins
import io
from pathlib import Path, PurePosixPath
import re
import shutil
from types import SimpleNamespace
from unittest.mock import Mock
import zipfile

import pytest

ROOT = Path(__file__).resolve().parents[1] / "nonebot_plugin_xiuxian_2"


def functions(path, names, namespace):
    tree = ast.parse(path.read_text(encoding="utf-8"))
    nodes = [node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name in names]
    assert {node.name for node in nodes} == set(names)
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(path), "exec"), namespace)


@pytest.fixture
def resources(tmp_path):
    paths = SimpleNamespace(data=tmp_path / "data", data_root=tmp_path)
    manager = Mock()
    manager.test_proxies.return_value = []
    request = Mock(side_effect=AssertionError("network must be stubbed"))
    namespace = dict(Path=Path, PurePosixPath=PurePosixPath, re=re, zipfile=zipfile,
                     shutil=shutil, logger=Mock(), get_paths=lambda: paths,
                     UpdateManager=lambda: manager, requests=SimpleNamespace(get=request))
    functions(ROOT / "infrastructure/filesystem/game_resources.py",
              ["_path_under", "_safe_archive_member_name", "_safe_extract_zip", "download_xiuxian_data"], namespace)
    real_import = builtins.__import__

    def import_resources(name, *args, **kwargs):
        if name == "infrastructure.filesystem.game_resources":
            return SimpleNamespace(download_xiuxian_data=namespace["download_xiuxian_data"])
        return real_import(name, *args, **kwargs)

    startup = {"__builtins__": dict(vars(builtins), __import__=import_resources)}
    functions(ROOT / "bootstrap/runtime.py", ["_download_resources"], startup)
    return SimpleNamespace(download=namespace["download_xiuxian_data"], startup=startup["_download_resources"],
                           paths=paths, manager=manager, request=request,
                           font=paths.data / "font/SarasaMonoSC-Bold.ttf")


def archive_bytes(member):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr(member, b"tiny font fixture")
    return buffer.getvalue()


@pytest.mark.parametrize("route", ["existing", "direct", "proxy"])
def test_startup_accepts_successful_resource_download(resources, route):
    data = archive_bytes("font/SarasaMonoSC-Bold.ttf")
    if route == "existing":
        resources.font.parent.mkdir(parents=True)
        resources.font.write_bytes(b"existing")
    elif route == "direct":
        resources.request.side_effect = None
        resources.request.return_value = Mock(headers={}, iter_content=lambda **kwargs: [data])
    else:
        resources.manager.test_proxies.return_value = [{"url": "fixture://proxy", "delay": 1}]

        def download(url, path, proxy):
            path.write_bytes(data)
            return True, "ok"

        resources.manager.download_with_proxy.side_effect = download
    resources.startup()
    assert resources.download() is True
    assert resources.font.is_file()
    assert not (resources.paths.data_root / "xiuxian_data_temp.zip").exists()
    if route != "direct":
        resources.request.assert_not_called()
    else:
        assert resources.request.call_count == 1


@pytest.mark.parametrize("member,error,reason", [
    ("unrelated.txt", RuntimeError, "缺少必要字体"),
    ("../escape", ValueError, "路径非法"),
    (None, zipfile.BadZipFile, "File is not a zip file"),
])
def test_invalid_archive_does_not_report_startup_success(resources, member, error, reason):
    data = archive_bytes(member) if member else b"not a zip"
    resources.request.side_effect = None
    resources.request.return_value = Mock(headers={}, iter_content=lambda **kwargs: [data])
    with pytest.raises(error, match=reason):
        resources.startup()
    assert not resources.font.exists()
    assert not (resources.paths.data_root / "escape").exists()


def test_directory_is_not_accepted_as_font_and_download_error_propagates(resources):
    resources.font.mkdir(parents=True)
    resources.request.side_effect = OSError("fixture offline")
    with pytest.raises(RuntimeError, match="所有下载方式均失败"):
        resources.startup()
    assert resources.request.call_count == 1
