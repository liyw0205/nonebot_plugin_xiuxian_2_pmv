from __future__ import annotations

import pytest

from nonebot_plugin_xiuxian_2.features.battle_report.application import BattleReportApplication
from nonebot_plugin_xiuxian_2.features.battle_report.migrations import MIGRATIONS
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from tests.test_battle_report_storage import battle_node, play_list


@pytest.fixture
def reports(tmp_path):
    db = tmp_path / 'reports.db'
    with DatabaseUnitOfWork(db) as uow:
        for migration in MIGRATIONS:
            migration.apply(uow)
    clock = [1770000000.0]
    return BattleReportApplication(db, clock=lambda: clock[0]), clock


def save(app, op='battle', **kwargs):
    return app.store(operation_id=op, owner_user_id='a', gameplay='tower',
                     nodes=kwargs.pop('nodes', play_list()), **kwargs)


def test_replayed_event_uses_original_time_and_preserves_identity(reports):
    app, clock = reports
    first = save(app)
    clock[0] += 30
    retry = save(app)
    assert retry.ok and retry.replayed
    assert retry.data['report_id'] == first.data['report_id']
    assert retry.data['occurred_at'] == first.data['occurred_at']
    changed = play_list()
    changed[1]['data']['uin'] = 'other'
    assert save(app, nodes=changed).reason == 'battle_report_receipt_conflict'


def test_expired_reports_are_unreadable_even_without_new_writes(reports):
    app, clock = reports
    rid = save(app).data['report_id']
    clock[0] += 168 * 3600
    assert app.list_reports('a').data['reports'] == []
    assert app.read('a', rid).reason == 'battle_report_missing'
    assert app.stats('a', rid).reason == 'battle_report_missing'
    assert app.repository.recent_for_admin() == []


def test_pagination_filters_corrupt_records_before_offset(reports):
    app, clock = reports
    ids = [save(app, str(i)).data['report_id'] for i in range(5)]
    with DatabaseUnitOfWork(app.database, immediate=True) as uow:
        uow.execute("UPDATE battle_reports SET stats_json='bad' WHERE report_id=?", (ids[3],))
    rows = app.list_reports('a', limit=2, offset=1).data['reports']
    assert [r['report_id'] for r in rows] == [ids[2], ids[1]]
    assert app.list_reports('a', gameplay='乱填').reason == 'battle_report_gameplay_invalid'


@pytest.mark.parametrize('table', ['battle_report_participants', 'battle_report_operations'])
def test_silent_rejection_rolls_back_all_rows(reports, table):
    app, _ = reports
    with DatabaseUnitOfWork(app.database, immediate=True) as uow:
        uow.execute(f'CREATE TRIGGER ignored BEFORE INSERT ON {table} BEGIN SELECT RAISE(IGNORE); END')
    assert save(app).reason == 'battle_report_write_rejected'
    assert not app.list_reports('a').data['reports']


def test_pet_summary_is_not_an_extra_attack_and_natal_name_is_preserved(reports):
    app, _ = reports
    nodes = play_list() + [battle_node('李四', '【青莲剑】道韵发动，对王五造成1.25万点真实伤害！')]
    rid = save(app, nodes=nodes).data['report_id']
    stats = app.stats('a', rid).data
    assert stats['totals'] == {'damage': 18500, 'hits': 5, 'rounds': 2, 'nodes': 10}
    assert stats['pets'] == [{'name': '灵狐', 'owner': '李四', 'amount': 600, 'hits': 2}]
    assert stats['natal_treasures'] == [{'name': '青莲剑', 'owner': '李四', 'amount': 12500, 'hits': 1}]
    assert {'name': '焚天诀', 'amount': 3600, 'hits': 2} in stats['damage_by_skill']


def test_upgrade_rejects_ignored_backfill_then_restarts_without_drift(tmp_path):
    from nonebot_plugin_xiuxian_2.infrastructure.database.migrations import MigrationRunner
    from nonebot_plugin_xiuxian_2.plugin import build_migrations, migrations_for_database

    versions = [m.version for m in MIGRATIONS]
    for key in ('player_db', 'game_db', 'trade_db', 'message_db', 'impart_db'):
        selected = migrations_for_database(build_migrations(), key)
        assert [m.version for m in selected if m.version.startswith('battle_report.')] == (versions if key == 'player_db' else [])
    db = tmp_path / 'legacy.db'
    with DatabaseUnitOfWork(db, immediate=True) as uow:
        assert MigrationRunner(MIGRATIONS[:2]).apply(uow) == versions[:2]
        uow.execute("INSERT INTO battle_reports(report_id,owner_user_id,gameplay,created_at,expires_at) VALUES('old','a','tower',1,2)")
        for rid in ('old', 'orphan'):
            uow.execute('INSERT INTO battle_report_operations VALUES(?,?,?,?)',
                        (rid, 'hash', '{"report_id":"' + rid + '","participants":["a"]}', 1))
        uow.execute('CREATE TRIGGER ignore_backfill BEFORE UPDATE ON battle_report_operations BEGIN SELECT RAISE(IGNORE); END')
    with pytest.raises(RuntimeError, match='backfill'):
        with DatabaseUnitOfWork(db, immediate=True) as uow:
            MigrationRunner(MIGRATIONS).apply(uow)
    with DatabaseUnitOfWork(db, immediate=True) as uow:
        runner = MigrationRunner(MIGRATIONS)
        assert runner.preview(uow) == versions[2:]
        uow.execute('DROP TRIGGER ignore_backfill')
        assert runner.apply(uow) == versions[2:]
        assert not runner.apply(uow)
        records = uow.query_all('SELECT report_id,result_json FROM battle_report_operations')
        assert len(records) == 1 and records[0]['report_id'] == 'old'
        assert 'participants' not in records[0]['result_json']
