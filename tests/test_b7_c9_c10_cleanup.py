from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import nonebot

nonebot.init()


def test_b7_trade_manager_is_lazy_on_module_import() -> None:
    root = Path(__file__).resolve().parents[1]
    script = r'''
import sys, types, tempfile
from pathlib import Path

root = Path.cwd()
package = types.ModuleType("nonebot_plugin_xiuxian_2")
package.__path__ = [str(root / "nonebot_plugin_xiuxian_2")]
sys.modules[package.__name__] = package

data_dir = tempfile.TemporaryDirectory()
from nonebot_plugin_xiuxian_2.paths import configure_paths
configure_paths(data_dir.name)

# Patch TradeDataManager class symbol before TradeDataManager is called? It is imported inside game_storage,
# so intercept via custom module loader wrapper: pre-insert a probe by wrapping TradeDataManager after import is not enough
# to check module import side effects, so check _trade_manager_instance is None and no trade.db file was opened by constructor.
from nonebot_plugin_xiuxian_2.infrastructure.database import game_storage
assert isinstance(game_storage.trade_manager, game_storage._LazyManagerProxy)
assert game_storage._trade_manager_instance is None, "trade_manager must not be constructed during module import"
# Accessing attribute resolves lazily once
assert game_storage.trade_manager.trade_db_path is not None
assert game_storage._trade_manager_instance is not None
first = game_storage._trade_manager_instance
assert game_storage.trade_manager.trade_db_path is first.trade_db_path
'''
    r = subprocess.run([sys.executable, "-c", script], cwd=root, capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, r.stdout + r.stderr


def test_c9_legacy_backups_json_guard_preserves_unauthorized_reply_and_delegates(monkeypatch) -> None:
    from nonebot_plugin_xiuxian_2.adapters.web import backups
    from flask import session
    from nonebot_plugin_xiuxian_2.adapters.web.core import app

    class FakeCloud:
        def list_cloud_backups(self):
            return True, [{"name": "demo.zip"}]

    monkeypatch.setattr(backups, "plugin_backup_cloud_application", FakeCloud(), raising=False)
    with app.test_request_context("/get_cloud_backups"):
        session.clear()
        resp = backups.get_cloud_backups()
        assert resp.get_json() == {"success": False, "error": "未登录"}
        session["admin_id"] = "admin-test"
        resp2 = backups.get_cloud_backups()
        assert resp2.get_json() == {"success": True, "backups": [{"name": "demo.zip"}]}


def test_c10_refactored_messages_route_explicitly_retained() -> None:
    bp_src = Path(
        __import__("nonebot_plugin_xiuxian_2.adapters.web.blueprints.messages", fromlist=["__file__"]).__file__
    ).read_text(encoding="utf-8")
    assert "Explicitly retained in the refactored Flask app" in bp_src
