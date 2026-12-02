"""The member index changes query work, preserving live values and legacy rows."""
from nonebot_plugin_xiuxian_2.features.sect.member_repository import SectMemberSqlRepository
from nonebot_plugin_xiuxian_2.features.sect.migrations import apply_sect_member_index
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


def test_member_index_preserves_order_exact_values_and_live_membership(tmp_path):
    database = tmp_path / 'game.db'
    with DatabaseUnitOfWork(database) as db:
        db.execute('CREATE TABLE user_xiuxian(user_id TEXT,user_name TEXT,sect_id INTEGER,'
                   'sect_position INTEGER,sect_contribution TEXT,stone TEXT)')
        db.executemany('INSERT INTO user_xiuxian VALUES(?,?,?,?,?,?)', [
            ('second', 'two', 42, 2, str(10**45+2), '7'),
            ('other', 'outside', 43, 2, '9', '8'),
            ('first', 'one', 42, 1, str(10**45+1), '6'),
            ('first', 'duplicate', 42, 2, '-3', '5'),
            ('none', 'no-sect', None, 0, '0', '4'),
        ])
    repo = SectMemberSqlRepository(database)
    expected = repo.list_by_sect_id(42)
    with DatabaseUnitOfWork(database) as db:
        before = db.query_all('SELECT rowid,* FROM user_xiuxian ORDER BY rowid')
        apply_sect_member_index(db)
        apply_sect_member_index(db)
        assert db.query_all('SELECT rowid,* FROM user_xiuxian ORDER BY rowid') == before
        for sql in ('SELECT * FROM user_xiuxian WHERE sect_id=?',
                    'SELECT COUNT(*) FROM user_xiuxian WHERE sect_id=?'):
            plan = db.query_all('EXPLAIN QUERY PLAN '+sql, (42,))
            assert any('USING' in row['detail'] and 'idx_sect_member_user_sect' in row['detail'] for row in plan)
    assert repo.list_by_sect_id('42') == expected
    assert repo.count_by_sect_id(42) == 3
    assert [row['user_id'] for row in expected] == ['second', 'first', 'first']
    assert expected[0]['sect_contribution'] == 10**45+2
    with DatabaseUnitOfWork(database) as db:
        db.execute("UPDATE user_xiuxian SET sect_id=42 WHERE user_id='other'")
        db.execute("DELETE FROM user_xiuxian WHERE user_name='duplicate'")
    assert [row['user_id'] for row in repo.list_by_sect_id(42)] == ['second', 'other', 'first']
    assert repo.count_by_sect_id(42) == 3
    assert repo.list_by_sect_id(0) == []


def test_partial_schema_and_startup_migration_ownership(tmp_path):
    from nonebot_plugin_xiuxian_2.plugin import build_migrations, migrations_for_database
    with DatabaseUnitOfWork(tmp_path / 'partial.db') as db:
        apply_sect_member_index(db)
        db.execute('CREATE TABLE user_xiuxian(user_id TEXT)')
        apply_sect_member_index(db)
        assert not db.query_all("SELECT name FROM sqlite_master WHERE name='idx_sect_member_user_sect'")
        db.execute('ALTER TABLE user_xiuxian ADD COLUMN sect_id INTEGER')
        apply_sect_member_index(db)
    catalog = build_migrations()
    for scope in ('game_db', 'player_db', 'impart_db', 'trade_db'):
        present = any(item.version == 'sect.021' for item in migrations_for_database(catalog, scope))
        assert present == (scope == 'game_db')
