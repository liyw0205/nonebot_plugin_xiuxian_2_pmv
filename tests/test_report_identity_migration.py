"""Ownership and access to stored reports must follow the character across ID changes."""

from __future__ import annotations

import pytest

from nonebot_plugin_xiuxian_2.features.admin.id_swap_repository import AdminIdSwapSqlRepository
from nonebot_plugin_xiuxian_2.features.admin.id_update_repository import AdminIdUpdateSqlRepository
from nonebot_plugin_xiuxian_2.features.battle_report.application import BattleReportApplication
from nonebot_plugin_xiuxian_2.features.battle_report.migrations import MIGRATIONS
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from tests.test_admin_id_update_repository import _databases
from tests.test_battle_report_storage import play_list


@pytest.fixture
def characters(tmp_path):
    databases = _databases(tmp_path)
    with DatabaseUnitOfWork(databases['player_db'], immediate=True) as player:
        for migration in MIGRATIONS:
            migration.apply(player)
        player.execute('CREATE TABLE unrelated(owner_user_id TEXT)')
        player.execute("INSERT INTO unrelated VALUES ('u1')")
    return databases, BattleReportApplication(databases['player_db'])


def _save(reports, owner, *participants):
    result = reports.store(operation_id=f'fight-{owner}', owner_user_id=owner, participants=participants,
                           gameplay='tower', nodes=play_list())
    assert result.ok, result.reason
    return result.data['report_id']


def _access(reports, uid):
    return {row['report_id']: row['access'] for row in reports.list_reports(uid).data['reports']}


def test_update_moves_report_ownership_and_permissions_once(tmp_path, characters):
    databases, reports = characters
    owned = _save(reports, 'u1', 'friend')
    joined = _save(reports, 'u2', 'u1')
    admin = AdminIdUpdateSqlRepository(databases, tmp_path / 'players')
    assert admin.update('rename', 'u1', 'u3').ok
    assert admin.update('rename', 'u1', 'u3').replayed
    assert _access(reports, 'u3') == {owned: 'owner', joined: 'participant'}
    assert _access(reports, 'friend') == {owned: 'participant'}
    assert _access(reports, 'u1') == {}
    assert not reports.read('u1', owned).ok
    assert not reports.read('u1', joined).ok
    with DatabaseUnitOfWork(databases['player_db'], read_only=True) as player:
        assert player.query_one('SELECT owner_user_id FROM unrelated')['owner_user_id'] == 'u1'


def test_swap_preserves_each_owners_private_reports_and_shared_roles(tmp_path, characters):
    databases, reports = characters
    first = _save(reports, 'u1')
    second = _save(reports, 'u2', 'u1')
    admin = AdminIdSwapSqlRepository(databases, tmp_path / 'players')
    assert admin.swap('swap', 'u1', 'u2').ok
    assert admin.swap('swap', 'u1', 'u2').replayed
    assert _access(reports, 'u1') == {second: 'owner'}
    assert not reports.read('u1', first).ok
    assert _access(reports, 'u2') == {first: 'owner', second: 'participant'}
    with DatabaseUnitOfWork(databases['player_db'], read_only=True) as player:
        assert player.query_one('SELECT owner_user_id FROM unrelated')['owner_user_id'] == 'u1'


@pytest.mark.parametrize('swap', [False, True])
@pytest.mark.parametrize('table', ['battle_reports', 'battle_report_participants'])
def test_ignored_identity_change_rolls_back_report_and_permissions(tmp_path, characters, swap, table):
    databases, reports = characters
    owned = _save(reports, 'u1', 'friend')
    with DatabaseUnitOfWork(databases['player_db'], immediate=True) as player:
        player.execute(f'CREATE TRIGGER ignored BEFORE UPDATE ON {table} BEGIN SELECT RAISE(IGNORE); END')
    if swap:
        change = AdminIdSwapSqlRepository(databases, tmp_path / 'players').swap
        target = 'u2'
    else:
        change = AdminIdUpdateSqlRepository(databases, tmp_path / 'players').update
        target = 'u3'
    assert change('interrupted', 'u1', target).code == 'needs_reconcile'
    assert _access(reports, 'u1') == {owned: 'owner'}
    assert not reports.read(target, owned).ok
    with DatabaseUnitOfWork(databases['player_db'], immediate=True) as player:
        player.execute('DROP TRIGGER ignored')
    assert change('interrupted', 'u1', target).ok
    assert _access(reports, target) == {owned: 'owner'}
    assert not reports.read('u1', owned).ok


@pytest.mark.parametrize('swap', [False, True])
@pytest.mark.parametrize('fault', ['ignore', 'corrupt'])
def test_step_receipt_failure_rolls_back_columns_and_retries_once(tmp_path, characters, swap, fault):
    databases, reports = characters
    owned = _save(reports, 'u1', 'friend')
    if swap:
        table = 'admin_id_swap_step_receipts'
        change = AdminIdSwapSqlRepository(databases, tmp_path / 'players').swap
        target = 'u2'
    else:
        table = 'admin_id_update_step_receipts'
        change = AdminIdUpdateSqlRepository(databases, tmp_path / 'players').update
        target = 'u3'
    with DatabaseUnitOfWork(databases['player_db'], immediate=True) as player:
        if fault == 'ignore':
            player.execute(f'CREATE TRIGGER fault BEFORE INSERT ON {table} BEGIN SELECT RAISE(IGNORE); END')
        else:
            player.execute(f'CREATE TRIGGER fault AFTER INSERT ON {table} BEGIN UPDATE {table} '
                           'SET updated_cells=-1 WHERE operation_id=NEW.operation_id; END')
    assert change('receipt-test', 'u1', target).code == 'needs_reconcile'
    with DatabaseUnitOfWork(databases['player_db'], immediate=True) as player:
        assert player.query_one(f'SELECT 1 FROM {table} WHERE operation_id=?', ('receipt-test',)) is None
        assert player.query_one('SELECT user_id FROM user_xiuxian')['user_id'] == 'u1'
        player.execute('DROP TRIGGER fault')
    assert _access(reports, 'u1') == {owned: 'owner'}
    assert not reports.read(target, owned).ok
    assert change('receipt-test', 'u1', target).ok
    assert change('receipt-test', 'u1', target).replayed
    assert _access(reports, target) == {owned: 'owner'}
    assert not reports.read('u1', owned).ok
    with DatabaseUnitOfWork(databases['player_db'], read_only=True) as player:
        assert player.query_one('SELECT user_id FROM user_xiuxian')['user_id'] == target
        assert player.query_one(f'SELECT updated_cells FROM {table} WHERE operation_id=?',
                                ('receipt-test',))['updated_cells'] > 0
