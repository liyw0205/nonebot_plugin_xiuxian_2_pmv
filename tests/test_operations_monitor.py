from __future__ import annotations

import os
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
from flask import Flask

from nonebot_plugin_xiuxian_2.adapters.web.blueprints.operations_admin import create_blueprint
from nonebot_plugin_xiuxian_2.features.status.operations_monitor import collect_monitoring
from nonebot_plugin_xiuxian_2.infrastructure.observability import battle_metrics


def _make_context(tmp_path: Path) -> tuple[SimpleNamespace, Path]:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    backups = data_dir / "backups"
    backups.mkdir()
    paths_map = {
        "game_db": data_dir / "xiuxian.db",
        "player_db": data_dir / "player.db",
        "trade_db": data_dir / "trade.db",
        "impart_db": data_dir / "xiuxian_impart.db",
    }

    class _Catalog:
        def path(self, key: str) -> Path:
            return paths_map[key]

    context = SimpleNamespace(
        database=_Catalog(),
        paths=SimpleNamespace(backups=backups),
    )
    return context, data_dir


def _create_game_tables(db_path: Path) -> None:
    conn = sqlite3.connect(db_path)
    try:
        conn.executescript(
            """
            CREATE TABLE operation_ledger (
                operation_id TEXT NOT NULL,
                action TEXT NOT NULL,
                request_hash TEXT NOT NULL,
                status TEXT NOT NULL,
                result_json TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY(operation_id, action)
            );
            CREATE TABLE domain_outbox (
                event_id TEXT PRIMARY KEY,
                status TEXT NOT NULL DEFAULT 'pending',
                next_attempt_at TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            """
        )
        conn.commit()
    finally:
        conn.close()


@pytest.fixture
def clean_metrics(monkeypatch):
    fresh = battle_metrics.BattleMetrics(window_seconds=120)
    monkeypatch.setattr(battle_metrics, "_metrics", fresh)
    return fresh


def test_empty_data_reports_missing_without_fabricating(tmp_path, clean_metrics):
    context, _ = _make_context(tmp_path)
    result = collect_monitoring(context, now=1_700_000_000.0)

    assert isinstance(result["missing"], list)
    assert result["window_seconds"] == 120
    assert result["sampled_at"] == 1_700_000_000.0
    assert result["command"]["missing"] is True
    assert result["command"]["p50_ms"] is None
    assert result["command"]["p95_ms"] is None
    assert result["command"]["success_rate"] is None
    assert "command" in result["missing"]
    for stage in ("queue", "read", "compute", "settle", "send"):
        assert result["battle"][stage]["missing"] is True
        assert result["battle"][stage]["p95_ms"] is None
    assert result["qq_rate_limit"]["missing"] is True
    assert result["db_lock_wait"]["missing"] is True
    assert result["db_size_bytes"] == {
        "game_db": None, "player_db": None, "trade_db": None, "impart_db": None,
    }
    assert result["backup_latest_at"] is None
    assert "backup_latest_at" in result["missing"]
    assert result["pending_tasks"]["missing"] is True
    assert result["pending_tasks"]["started"] is None
    assert result["pending_tasks"]["overdue"] is None
    assert "pending_tasks" in result["missing"]
    assert result["database_backlog"]["missing"] is True
    assert "database_backlog" in result["missing"]
    # 只读采集不能创建任何数据库文件。
    assert not list(tmp_path.rglob("*.db"))


def test_stage_metrics_and_file_sizes_collected(tmp_path, clean_metrics):
    context, data_dir = _make_context(tmp_path)
    for key, size in (("game_db", 120), ("player_db", 240), ("trade_db", 360), ("impart_db", 480)):
        path = data_dir / {"game_db": "xiuxian.db", "player_db": "player.db",
                           "trade_db": "trade.db", "impart_db": "xiuxian_impart.db"}[key]
        path.write_bytes(b"x" * size)

    clean_metrics.observe("command", 0.01)
    clean_metrics.observe("command", 0.03)
    clean_metrics.observe("queue", 0.02)
    clean_metrics.observe("compute", 0.05, error="timeout")
    clean_metrics.observe("qq_rate_limit", 0.004, error="rate_limited")
    clean_metrics.observe("db_lock_wait", 0.012)

    result = collect_monitoring(context)
    assert result["command"]["missing"] is False
    assert result["command"]["count"] == 2
    assert result["command"]["success_rate"] == 1.0
    assert result["command"]["p50_ms"] == pytest.approx(10.0)
    assert result["command"]["p95_ms"] == pytest.approx(30.0)
    assert result["battle"]["compute"]["success_rate"] == 0.0
    assert result["battle"]["compute"]["failures"] == 1
    assert result["qq_rate_limit"]["count"] == 1
    assert result["db_lock_wait"]["count"] == 1
    assert result["db_size_bytes"] == {
        "game_db": 120, "player_db": 240, "trade_db": 360, "impart_db": 480,
    }
    assert not {"command", "db_size_bytes.game_db"}.intersection(result["missing"])


def test_backup_latest_at_uses_readonly_mtimes(tmp_path, clean_metrics):
    context, _ = _make_context(tmp_path)
    backups = context.paths.backups
    old = backups / "20270101T000000Z"
    old.mkdir()
    (old / "xiuxian.db").write_bytes(b"old")
    recent_file = backups / "db_backup" / "db_backup_20270102.zip"
    recent_file.parent.mkdir()
    recent_file.write_bytes(b"zip")

    os.utime(old, (1_600_000_000, 1_600_000_000))
    os.utime(recent_file, (1_700_000_500, 1_700_000_500))

    result = collect_monitoring(context, now=1_700_000_600)
    assert result["backup_latest_at"] == 1_700_000_500.0


def test_temp_db_readonly_does_not_create_tables_or_mutate(tmp_path, clean_metrics):
    context, data_dir = _make_context(tmp_path)
    game_db = data_dir / "xiuxian.db"
    _create_game_tables(game_db)
    now = datetime(2027, 1, 2, tzinfo=timezone.utc)
    fresh_ts = (now - timedelta(seconds=20)).isoformat()
    stale_ts = (now - timedelta(seconds=600)).isoformat()

    conn = sqlite3.connect(game_db)
    conn.executemany(
        "INSERT INTO operation_ledger(operation_id, action, request_hash, status, created_at, updated_at) "
        "VALUES (?, 'act', 'hash', ?, ?, ?)",
        [
            ("op1", "started", fresh_ts, fresh_ts),
            ("op2", "started", stale_ts, stale_ts),
            ("op3", "needs_reconcile", stale_ts, stale_ts),
            ("op4", "applied", fresh_ts, fresh_ts),
            ("op5", "failed", fresh_ts, fresh_ts),
        ],
    )
    conn.executemany(
        "INSERT INTO domain_outbox(event_id, status, next_attempt_at, created_at, updated_at) VALUES (?, ?, ?, ?, ?)",
        [
            ("e1", "pending", None, stale_ts, stale_ts),
            ("e2", "pending", (now + timedelta(minutes=5)).isoformat(), stale_ts, stale_ts),
            ("e3", "dead", None, stale_ts, stale_ts),
            ("e4", "sent", None, stale_ts, stale_ts),
        ],
    )
    conn.commit()
    conn.close()

    def snapshot_schema():
        c = sqlite3.connect(f"{game_db.as_uri()}?mode=ro", uri=True)
        try:
            return c.execute("SELECT type, name, sql FROM sqlite_master ORDER BY name").fetchall()
        finally:
            c.close()

    before_schema = snapshot_schema()
    before_mtime = game_db.stat().st_mtime_ns

    result = collect_monitoring(context, now=now)
    pending = result["pending_tasks"]
    assert pending["missing"] is False
    assert pending["started"] == 2
    assert pending["needs_reconcile"] == 1
    assert pending["total"] == 3
    assert pending["failed"] == 1
    assert pending["overdue"] == 2

    backlog = result["database_backlog"]
    assert backlog["missing"] is False
    assert backlog["pending"] == 2
    assert backlog["ready"] == 1
    assert backlog["dead"] == 1

    assert snapshot_schema() == before_schema
    assert game_db.stat().st_mtime_ns == before_mtime
    assert not list(tmp_path.rglob("*.db-journal"))


def test_temp_db_without_ledger_tables_does_not_create_schema(tmp_path, clean_metrics):
    context, data_dir = _make_context(tmp_path)
    game_db = data_dir / "xiuxian.db"
    conn = sqlite3.connect(game_db)
    conn.execute("CREATE TABLE other_table (id INTEGER PRIMARY KEY)")
    conn.commit()
    conn.close()

    result = collect_monitoring(context)
    assert result["pending_tasks"]["missing"] is True
    assert result["database_backlog"]["missing"] is True

    conn = sqlite3.connect(f"{game_db.as_uri()}?mode=ro", uri=True)
    try:
        tables = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")]
    finally:
        conn.close()
    assert tables == ["other_table"]


def test_permission_and_exception_safety(tmp_path, monkeypatch, clean_metrics):
    context, data_dir = _make_context(tmp_path)
    game_db = data_dir / "xiuxian.db"
    _create_game_tables(game_db)
    # 非数据库内容触发 sqlite 异常，不能向调用方抛出。
    (data_dir / "trade.db").write_bytes(b"not a sqlite file")

    def raising_stat(self, *args, **kwargs):
        raise PermissionError("denied")

    monkeypatch.setattr(Path, "stat", raising_stat)
    result = collect_monitoring(context)
    assert result["db_size_bytes"]["game_db"] is None
    assert result["backup_latest_at"] is None
    assert isinstance(result["missing"], list) and result["missing"]

    monkeypatch.undo()

    # database.path 直接抛权限异常也不能崩溃。
    class BrokenCatalog:
        def path(self, key):
            raise PermissionError("denied")

    broken = SimpleNamespace(database=BrokenCatalog(), paths=SimpleNamespace(backups=Path("/proc/denied")))
    result = collect_monitoring(broken)
    assert result["pending_tasks"]["missing"] is True
    assert result["backup_latest_at"] is None

    # context=None 完全兜底。
    empty = collect_monitoring(None)
    assert isinstance(empty["missing"], list)

    # battle_metrics.snapshot 异常时降级为未采集。
    monkeypatch.setattr(battle_metrics, "snapshot", lambda: (_ for _ in ()).throw(RuntimeError("boom")))
    result = collect_monitoring(None)
    assert result["command"]["missing"] is True
    assert result["missing"]


def test_blueprint_enforces_permission_and_returns_api_envelope(tmp_path, clean_metrics):
    context, _ = _make_context(tmp_path)

    allowed = Flask("test-monitor-allowed")
    allowed.secret_key = "test"
    allowed.register_blueprint(create_blueprint(context=context, permission=lambda required: required == "admin"))
    client = allowed.test_client()
    response = client.get("/api/v1/admin/monitor-ops")
    assert response.status_code == 200
    payload = response.get_json()
    assert payload["ok"] is True
    assert "missing" in payload["data"]
    assert payload["data"]["command"]["missing"] is True

    denied = Flask("test-monitor-denied")
    denied.secret_key = "test"
    denied.register_blueprint(create_blueprint(context=context, permission=lambda _required: False))
    response = denied.test_client().get("/api/v1/admin/monitor-ops")
    assert response.status_code == 403
    assert response.get_json()["error"]["code"] == "forbidden"


def test_partial_template_uses_ops_prefix_and_missing_text():
    template = (
        Path(__file__).resolve().parents[1]
        / "nonebot_plugin_xiuxian_2/adapters/web/panel_templates/components/ops_monitor_panel.html"
    ).read_text(encoding="utf-8")
    assert 'id="ops-monitor-panel"' in template
    assert "/api/v1/admin/monitor-ops" in template
    assert "未采集" in template
