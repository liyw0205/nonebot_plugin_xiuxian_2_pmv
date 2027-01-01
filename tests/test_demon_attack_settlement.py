import asyncio
import json
import sqlite3
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import nonebot
import pytest
from nonebot.exception import FinishedException

nonebot.init()

from nonebot_plugin_xiuxian_2.features.world_events.attack_application import DemonAttackApplication
from nonebot_plugin_xiuxian_2.features.world_events.domain import DemonAttackSettlementResult
from nonebot_plugin_xiuxian_2.features.world_events.migrations import apply_world_events_player
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.plugin import build_migrations, migrations_for_database
from nonebot_plugin_xiuxian_2.compatibility.legacy_demon_attack_settlement import (
    DemonAttackSettlementResult as LegacyDemonAttackSettlementResult,
    DemonAttackSettlementService as LegacyDemonAttackSettlementService,
)
from nonebot_plugin_xiuxian_2.features.world_events.transaction_service import (
    DemonAttackSettlementResult as TransactionDemonAttackSettlementResult,
    DemonAttackSettlementService as TransactionDemonAttackSettlementService,
)


def create_db(path):
    boss = {
        "wave": 1,
        "boss_hp": 1000,
        "boss_max_hp": 1000,
        "battle_hp": 100,
        "battle_max_hp": 100,
        "reward_multiplier": 1.0,
    }
    with DatabaseUnitOfWork(path, immediate=True) as uow:
        apply_world_events_player(uow)
        uow.execute(
            "INSERT INTO world_event_state(user_id,status,event_id,bosses,participants,claimed) "
            "VALUES(?,?,?,?,?,?)",
            ("global", "active", "event-1", json.dumps({"练气境": boss}), "{}", "{}"),
        )
    return boss


@pytest.fixture
def attack_command(tmp_path, monkeypatch):
    from nonebot_plugin_xiuxian_2.adapters.nonebot import player_checks
    from nonebot_plugin_xiuxian_2.features.world_events.event_state import read_event_state
    from nonebot_plugin_xiuxian_2.features.world_events.presentation import world_events_commands as commands

    player, game = tmp_path / 'player.db', tmp_path / 'game.db'
    create_db(player)
    with sqlite3.connect(game) as conn:
        conn.execute('CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY, hp INTEGER, mp INTEGER)')
        conn.execute("INSERT INTO user_xiuxian VALUES ('10001', 9000, 4000)")

    def profile(user_id):
        with sqlite3.connect(game) as conn:
            hp, mp = conn.execute('SELECT hp,mp FROM user_xiuxian WHERE user_id=?', (user_id,)).fetchone()
        return dict(user_id=user_id, user_name='测试道友', hp=hp, mp=mp,
                    stone=10, atk=500, exp=20000, level='练气境')

    def attributes(user_id, *, base_provider):
        base = base_provider(user_id)
        return {'属性': {'current_hp': base['base_hp'] * 2, 'current_mp': base['base_mp'] * 2}}

    def state():
        with DatabaseUnitOfWork(player, read_only=True) as uow:
            return read_event_state(uow, 'global')

    bot = SimpleNamespace(self_id='bot')
    event = SimpleNamespace(message_id='message-1')
    sender = AsyncMock()
    app = DemonAttackApplication(player, game_database=game)
    monkeypatch.setattr(commands, 'assign_bot', AsyncMock(return_value=(bot, None)))
    monkeypatch.setattr(commands, 'check_user', lambda event: (True, profile('10001'), ''))
    monkeypatch.setattr(commands, 'check_user_type', lambda *args: (True, ''))
    monkeypatch.setattr(commands, 'update_last_check_info_time', lambda uid: None)
    monkeypatch.setattr(commands, '_ensure_daily_state', state)
    monkeypatch.setattr(commands, 'demon_attack_application', app)
    monkeypatch.setattr(commands, 'get_players_attributes', attributes)
    monkeypatch.setattr(player_checks, 'get_user_profile', profile)
    monkeypatch.setattr(commands, 'send_msg_handler', AsyncMock())
    monkeypatch.setattr(commands, 'handle_send', sender)
    monkeypatch.setattr(commands, 'log_message', lambda *args: None)

    async def attack():
        with pytest.raises(FinishedException):
            await commands.attack_demon_invasion_(bot, event)
        return sender.call_args.args[2]

    return SimpleNamespace(attack=attack, app=app, commands=commands, event=event,
                           game=game, player=player, state=state)


@pytest.mark.parametrize(('restored', 'subject'), [((9500, 4000), '气血'), ((9000, 4500), '真元')])
def test_recovery_during_demon_fight_is_preserved(attack_command, monkeypatch, restored, subject):
    command = attack_command
    from nonebot_plugin_xiuxian_2.adapters.nonebot import battle_report_delivery
    stored = []
    monkeypatch.setattr(battle_report_delivery, 'persist_only', lambda *a, **kw: stored.append(kw))

    async def run():
        started, resume = asyncio.Event(), asyncio.Event()

        async def fight(user_id, boss, **kwargs):
            started.set()
            await resume.wait()
            assert kwargs['player_data']['属性'] == {'current_hp': 18000, 'current_mp': 8000}
            status = {'team_id': 0, 'user_id': user_id, 'total_dmg': 1, 'hp': 5000, 'mp': 3000}
            return ['未结算战报'], '群友赢了', boss, [{'player': status}]

        monkeypatch.setattr(command.commands, 'Boss_fight', fight)
        task = asyncio.create_task(command.attack())
        try:
            await asyncio.wait_for(started.wait(), timeout=3)
            with sqlite3.connect(command.game) as conn:
                conn.execute('UPDATE user_xiuxian SET hp=?,mp=?', restored)
        finally:
            resume.set()
            reply = await task
        return reply

    reply = asyncio.run(run())
    with sqlite3.connect(command.game) as conn:
        assert conn.execute('SELECT hp,mp FROM user_xiuxian').fetchone() == restored
    assert command.state()['participants'] == {}
    assert command.state()['bosses']['练气境']['boss_hp'] == 1000
    with sqlite3.connect(command.player) as conn:
        assert conn.execute('SELECT COUNT(*) FROM statistics').fetchone()[0] == 0
        assert conn.execute('SELECT COUNT(*) FROM demon_attack_settlement_operations').fetchone()[0] == 0
    assert subject in reply and '未计入贡献' in reply
    assert not stored
    command.commands.send_msg_handler.assert_not_awaited()


def test_concurrent_delivery_waits_for_one_demon_fight(attack_command, monkeypatch):
    command = attack_command

    async def run():
        started, resume = asyncio.Event(), asyncio.Event()

        async def fight(user_id, boss, **kwargs):
            started.set()
            await resume.wait()
            status = {'team_id': 0, 'user_id': user_id, 'total_dmg': 1, 'hp': 5000, 'mp': 3000}
            return [], '群友赢了', boss, [{'player': status}]

        battle = AsyncMock(side_effect=fight)
        monkeypatch.setattr(command.commands, 'Boss_fight', battle)
        first = asyncio.create_task(command.attack())
        await asyncio.wait_for(started.wait(), timeout=3)
        second = asyncio.create_task(command.attack())
        asyncio.get_running_loop().call_soon(resume.set)
        replies = await asyncio.wait_for(asyncio.gather(first, second), timeout=3)
        assert sum('显示原结果' in reply for reply in replies) == 1
        battle.assert_awaited_once()

    asyncio.run(run())
    assert command.state()['participants']['练气境:1:10001']['attacks'] == 1
    with sqlite3.connect(command.player) as conn:
        assert conn.execute('SELECT COUNT(*) FROM demon_attack_settlement_operations').fetchone()[0] == 1
        assert conn.execute('SELECT "魔修入侵参与" FROM statistics').fetchone() == (1,)


def test_pursuit_replay_after_disconnect_and_event_rollover(attack_command, monkeypatch):
    from nonebot_plugin_xiuxian_2.adapters.nonebot import battle_report_delivery

    command = attack_command
    command.event.id, command.event.message_id = command.event.message_id, ' '
    bosses = command.state()['bosses']
    bosses['练气境']['boss_hp'] = 0
    with sqlite3.connect(command.player) as conn:
        conn.execute('UPDATE world_event_state SET bosses=?', (json.dumps(bosses),))
    status = {'team_id': 0, 'user_id': '10001', 'total_dmg': 1, 'hp': 200, 'mp': 400,
              'hp_multiplier': 2, 'mp_multiplier': 2}
    fight = AsyncMock(return_value=(['追击节点'], 'Boss赢了', {}, [{'player': status}]))
    monkeypatch.setattr(command.commands, 'Boss_fight', fight)
    monkeypatch.setattr(command.commands, 'DEMON_ATTACK_LIMIT', 1)
    order = []

    def store(nodes, **kwargs):
        order.append(('store', command.app.get_result(kwargs['operation_id']).status, kwargs['owner_id'], nodes))
        return 'demon123'

    async def offline(bot, event, nodes, *, max_messages):
        order.append(('detail', nodes, max_messages))
        raise ConnectionError('offline')

    monkeypatch.setattr(battle_report_delivery, 'persist_only', store)
    command.commands.handle_send.side_effect = lambda *args, **kwargs: order.append(('summary', args[2]))
    monkeypatch.setattr(command.commands, 'send_msg_handler', AsyncMock(side_effect=offline))
    summary = asyncio.run(command.attack())
    assert '追击贡献' in summary and '战报 回放 demon123' in summary
    assert order == [('store', 'duplicate', '10001', ['追击节点']), ('summary', summary), ('detail', ['追击节点'], 2)]
    with sqlite3.connect(command.game) as conn:
        assert conn.execute('SELECT hp,mp FROM user_xiuxian').fetchone() == (100, 200)
    command.event.message_id = command.event.id
    replay = asyncio.run(command.attack())
    assert '显示原结果' in replay and '追击贡献' in replay
    with sqlite3.connect(command.player) as conn:
        conn.execute("UPDATE world_event_state SET status='finished', event_id='event-2'")
    with sqlite3.connect(command.game) as conn:
        conn.execute('UPDATE user_xiuxian SET hp=9900, mp=4100')
    assert asyncio.run(command.attack()) == replay
    fight.assert_awaited_once()
    command.commands.send_msg_handler.assert_awaited_once()
    assert order[3:] == [('summary', replay), ('summary', replay)]
    assert command.state()['participants']['练气境:1:10001']['pursuit_attacks'] == 1
    with sqlite3.connect(command.game) as conn:
        assert conn.execute('SELECT hp,mp FROM user_xiuxian').fetchone() == (9900, 4100)
    with sqlite3.connect(command.player) as conn:
        assert conn.execute('SELECT COUNT(*) FROM demon_attack_settlement_operations').fetchone()[0] == 1
        assert conn.execute('SELECT "魔修入侵参与" FROM statistics').fetchone() == (1,)


@pytest.mark.parametrize('status', [[], [{'player': {'team_id': 0, 'user_id': '10001', 'hp': 150, 'total_dmg': 7}}]])
def test_missing_battle_vitals_do_not_consume_attack(attack_command, monkeypatch, status):
    command = attack_command
    monkeypatch.setattr(command.commands, 'Boss_fight', AsyncMock(return_value=([], 'Boss赢了', {}, status)))
    assert '未计入贡献' in asyncio.run(command.attack())
    assert command.state()['participants'] == {}
    with sqlite3.connect(command.game) as conn:
        assert conn.execute('SELECT hp,mp FROM user_xiuxian').fetchone() == (9000, 4000)


def settle(app, boss, operation_id="op-1", participants=None, **kwargs):
    return app.settle(
        operation_id=operation_id,
        event_key="global",
        user_id="10001",
        user_name="测试道友",
        realm="练气境",
        total_damage=1,
        expected_event={"status": "active", "event_id": "event-1"},
        expected_boss=boss,
        expected_participants=participants or {},
        attack_limit=kwargs.get("attack_limit", 3),
        real_hp_multiplier=kwargs.get("real_hp_multiplier", 100),
        max_damage_ratio=kwargs.get("max_damage_ratio", 0.2),
        max_pursuit_ratio=kwargs.get("max_pursuit_ratio", 0.1),
        final_vitals=kwargs.get("final_vitals"),
    )


@pytest.mark.parametrize(('change', 'reason', 'subject'), [
    ("status='finished'", 'demon_attack_closed', 'event'),
    ("event_id='event-2'", 'demon_attack_refreshed', 'event'),
    ('''participants='{"record":{"user_id":"10001","attacks":3}}' ''', 'demon_attack_limit', 'actor'),
    ('''claimed='{"10001":true}' ''', 'demon_reward_already_claimed', 'actor'),
])
def test_settlement_rechecks_live_event_and_limits(attack_command, change, reason, subject):
    command = attack_command
    boss = command.state()['bosses']['练气境']
    with sqlite3.connect(command.player) as conn:
        conn.execute(f'UPDATE world_event_state SET {change}')
    before = command.state()
    vitals = {'10001': {'hp': 100, 'mp': 50, 'expected_hp': 9000, 'expected_mp': 4000}}
    result = settle(command.app, boss, final_vitals=vitals)
    assert (result.reason, result.subject) == (reason, subject)
    assert command.state() == before
    assert command.app.get_result('op-1') is None
    with sqlite3.connect(command.game) as conn:
        assert conn.execute('SELECT hp,mp FROM user_xiuxian').fetchone() == (9000, 4000)


@pytest.mark.parametrize(('target', 'subject'), [
    ('UPDATE ON world_event_state', 'event'), ('INSERT ON statistics', 'statistics'),
    ('UPDATE ON user_xiuxian', 'actor'), ('INSERT ON demon_attack_settlement_operations', 'receipt'),
])
def test_silent_write_failure_rolls_back_both_databases(attack_command, target, subject):
    command = attack_command
    db = command.game if subject == 'actor' else command.player
    with sqlite3.connect(db) as conn:
        conn.execute(f'CREATE TRIGGER reject_write BEFORE {target} BEGIN SELECT RAISE(IGNORE); END')
    before = command.state()
    vitals = {'10001': {'hp': 100, 'mp': 50, 'expected_hp': 9000, 'expected_mp': 4000}}
    result = settle(command.app, before['bosses']['练气境'], final_vitals=vitals)
    assert (result.status, result.reason, result.subject) == ('write_rejected', 'demon_attack_write_rejected', subject)
    assert command.state() == before
    assert command.app.get_result('op-1') is None
    with sqlite3.connect(command.game) as conn:
        assert conn.execute('SELECT hp,mp FROM user_xiuxian').fetchone() == (9000, 4000)
    with sqlite3.connect(command.player) as conn:
        assert conn.execute('SELECT COUNT(*) FROM statistics').fetchone()[0] == 0


@pytest.mark.parametrize(('receipt', 'expected'), [
    ('{"status":"applied","real_damage":"100","unrelated":true}', ('duplicate', '', '')),
    ('{"status":"state_changed","reason":"mp_changed","subject":"actor"}', ('state_changed', 'mp_changed', 'actor')),
    ('{"status":"already_settled"}', ('already_settled', 'legacy_rejection', '')),
    ('{"status":"applied"}', ('receipt_corrupt', 'receipt_corrupt', 'receipt')),
    ('invalid', ('receipt_corrupt', 'receipt_corrupt', 'receipt')),
])
def test_historical_receipts_are_replayed_without_new_attack(attack_command, monkeypatch, receipt, expected):
    command = attack_command
    key = 'demon-attack:event-1:10001:message-1'
    payload = json.dumps(dict(realm='练气境', event_key='global', event_id='event-1', user_id='10001'))
    with sqlite3.connect(command.player) as conn:
        conn.execute('INSERT INTO demon_attack_settlement_operations VALUES(?,?,?,CURRENT_TIMESTAMP)',
                     (key, payload, receipt))
    result = command.app.get_result(key)
    assert (result.status, result.reason, result.subject) == expected
    assert settle(command.app, command.state()['bosses']['练气境'], operation_id=key) == result
    fight = AsyncMock()
    monkeypatch.setattr(command.commands, 'Boss_fight', fight)
    reply = asyncio.run(command.attack())
    fight.assert_not_awaited()
    assert ('讨伐已结算' in reply) == (result.status == 'duplicate')
    if result.status == 'duplicate':
        assert '本次贡献：100' in reply
    assert command.state()['participants'] == {}


def test_application_settlement_atomically_updates_state_stats_and_operation(tmp_path):
    db = tmp_path / "player.db"
    boss = create_db(db)
    result = settle(DemonAttackApplication(db), boss)
    assert isinstance(result, DemonAttackSettlementResult)
    assert (result.status, result.real_damage, result.boss_now_hp) == ("applied", 100, 900)

    with sqlite3.connect(db) as conn:
        bosses, participants = map(
            json.loads,
            conn.execute("SELECT bosses,participants FROM world_event_state WHERE user_id='global'").fetchone(),
        )
        assert bosses["练气境"]["boss_hp"] == 900
        assert participants["练气境:1:10001"]["damage"] == 100
        assert participants["练气境:1:10001"]["attacks"] == 1
        assert conn.execute(
            'SELECT "魔修入侵参与","魔修入侵伤害" FROM statistics WHERE user_id=?',
            ("10001",),
        ).fetchone() == (1, 100)
        assert conn.execute("SELECT COUNT(*) FROM demon_attack_settlement_operations").fetchone()[0] == 1


def test_application_replay_is_idempotent_and_returns_settlement_fields(tmp_path):
    db = tmp_path / "player.db"
    boss = create_db(db)
    app = DemonAttackApplication(db)
    first = settle(app, boss)
    replay = app.get_result("op-1")
    second = settle(app, boss)

    assert first.status == "applied"
    assert replay is not None and replay.status == "duplicate"
    assert replay.real_damage == 100
    assert second.status == "duplicate"
    assert (first.real_damage, first.boss_now_hp) == (second.real_damage, second.boss_now_hp)
    with sqlite3.connect(db) as conn:
        participants = json.loads(conn.execute("SELECT participants FROM world_event_state").fetchone()[0])
        assert participants["练气境:1:10001"]["attacks"] == 1


def test_legacy_settlement_is_isolated_and_transaction_imports_keep_identity(tmp_path):
    assert TransactionDemonAttackSettlementResult is LegacyDemonAttackSettlementResult
    assert TransactionDemonAttackSettlementService is LegacyDemonAttackSettlementService

    db = tmp_path / "legacy-player.db"
    boss = create_db(db)
    service = LegacyDemonAttackSettlementService(db)
    settle_args = (
        "legacy-op",
        "global",
        "10001",
        "测试道友",
        "练气境",
        1,
        {"status": "active", "event_id": "event-1"},
        boss,
        {},
    )
    settle_options = {
        "attack_limit": 3,
        "real_hp_multiplier": 100,
        "max_damage_ratio": 0.2,
        "max_pursuit_ratio": 0.1,
    }

    first = service.settle(*settle_args, **settle_options)
    replay = service.get_result("legacy-op")
    repeated = service.settle(*settle_args, **settle_options)

    assert first == LegacyDemonAttackSettlementResult("applied", 100, 900, 1000, False, False, 0.1, 1.0, 0.1)
    assert replay is not None and replay.status == "duplicate"
    assert replay.real_damage == 100
    assert repeated.status == "duplicate"
    with sqlite3.connect(db) as conn:
        participants = json.loads(conn.execute("SELECT participants FROM world_event_state").fetchone()[0])
        assert participants["练气境:1:10001"]["attacks"] == 1
        assert conn.execute(
            'SELECT "魔修入侵参与","魔修入侵伤害" FROM statistics WHERE user_id=?',
            ("10001",),
        ).fetchone() == (1, 100)
        assert conn.execute("SELECT COUNT(*) FROM demon_attack_settlement_operations").fetchone()[0] == 1


def test_operation_id_conflict_and_changed_snapshot_are_rejected(tmp_path):
    db = tmp_path / "player.db"
    boss = create_db(db)
    app = DemonAttackApplication(db)
    assert settle(app, boss).status == "applied"

    conflict = app.settle(
        operation_id="op-1",
        user_id="another-user",
        event_key="global",
        user_name="其他道友",
        realm="练气境",
        total_damage=1,
        expected_event={"status": "active", "event_id": "event-1"},
        expected_boss=boss,
        expected_participants={},
        attack_limit=3,
        real_hp_multiplier=100,
        max_damage_ratio=0.2,
        max_pursuit_ratio=0.1,
    )
    changed_boss = dict(boss, boss_hp=999)
    changed = settle(app, changed_boss, operation_id="op-2")
    assert conflict.status == "operation_conflict"
    assert changed.status == "state_changed"


def test_attack_limit_is_checked_inside_the_atomic_settlement(tmp_path):
    db = tmp_path / "player.db"
    boss = create_db(db)
    app = DemonAttackApplication(db)
    assert settle(app, boss, attack_limit=1).status == "applied"

    with sqlite3.connect(db) as conn:
        next_boss = json.loads(conn.execute("SELECT bosses FROM world_event_state").fetchone()[0])["练气境"]
        participants = json.loads(conn.execute("SELECT participants FROM world_event_state").fetchone()[0])
    result = settle(app, next_boss, operation_id="op-2", participants=participants, attack_limit=1)
    assert result.status == "already_settled"


@pytest.mark.parametrize(("boss_hp", "expected_killed", "expected_pursuit"), [(50, True, False), (0, False, True)])
def test_kill_and_pursuit_unlock_wave_rewards(tmp_path, boss_hp, expected_killed, expected_pursuit):
    db = tmp_path / "player.db"
    create_db(db)
    boss = {"wave": 1, "boss_hp": boss_hp, "boss_max_hp": 1000, "battle_hp": 100, "battle_max_hp": 100, "reward_multiplier": 1.0}
    with sqlite3.connect(db) as conn:
        conn.execute("UPDATE world_event_state SET bosses=? WHERE user_id='global'", (json.dumps({"练气境": boss}),))

    result = settle(DemonAttackApplication(db), boss)
    with sqlite3.connect(db) as conn:
        bosses, participants = map(
            json.loads,
            conn.execute("SELECT bosses,participants FROM world_event_state WHERE user_id='global'").fetchone(),
        )
        record = participants["练气境:1:10001"]
        assert record["reward_ready"] == 1
        assert bosses["练气境"]["boss_hp"] == result.boss_now_hp
        if expected_killed:
            assert conn.execute('SELECT "魔修入侵击退" FROM statistics WHERE user_id=?', ("10001",)).fetchone() == (1,)

    assert result.status == "applied"
    assert result.killed is expected_killed
    assert result.pursuit_mode is expected_pursuit


def test_large_damage_statistics_use_overflow_safe_sqlite_binding(tmp_path):
    db = tmp_path / "player.db"
    create_db(db)
    boss = {
        "wave": 1,
        "boss_hp": 10**30,
        "boss_max_hp": 10**30,
        "battle_hp": 100,
        "battle_max_hp": 100,
        "reward_multiplier": 1.0,
    }
    with sqlite3.connect(db) as conn:
        conn.execute(
            "UPDATE world_event_state SET bosses=? WHERE user_id='global'",
            (json.dumps({"练气境": boss}),),
        )

    result = settle(
        DemonAttackApplication(db),
        boss,
        real_hp_multiplier=10**30,
    )
    with sqlite3.connect(db) as conn:
        damage_stat = conn.execute(
            'SELECT "魔修入侵伤害" FROM statistics WHERE user_id=?',
            ("10001",),
        ).fetchone()[0]
    assert result.status == "applied"
    assert result.real_damage > 2**63 - 1
    assert float(damage_stat) > 2**63 - 1


def test_failure_rolls_back_state_stats_and_operation(tmp_path):
    db = tmp_path / "player.db"
    boss = create_db(db)
    with sqlite3.connect(db) as conn:
        conn.execute(
            "CREATE TRIGGER reject_demon_operation BEFORE INSERT ON demon_attack_settlement_operations "
            "BEGIN SELECT RAISE(ABORT, 'reject operation'); END"
        )

    with pytest.raises(sqlite3.IntegrityError, match="reject operation"):
        settle(DemonAttackApplication(db), boss)

    with sqlite3.connect(db) as conn:
        bosses, participants = conn.execute(
            "SELECT bosses,participants FROM world_event_state"
        ).fetchone()
        assert json.loads(bosses)["练气境"]["boss_hp"] == 1000
        assert participants == "{}"
        assert conn.execute("SELECT COUNT(*) FROM statistics").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM demon_attack_settlement_operations").fetchone()[0] == 0


def test_real_entry_uses_feature_owned_replay_and_settlement():
    source = Path('nonebot_plugin_xiuxian_2/features/world_events/presentation/world_events_commands.py').read_text(
        encoding="utf-8"
    )
    start = source.index("async def attack_demon_invasion_")
    handler = source[start:source.index("async def claim_demon_reward_", start)]
    assert "demon_attack_application.get_result(" in handler
    assert "demon_attack_application.settle(" in handler
    assert "_demon_attack_settlement_service" not in handler
    assert "from .transaction_service import DemonAttackSettlementService" not in source

    application = Path("nonebot_plugin_xiuxian_2/features/world_events/attack_application.py").read_text(
        encoding="utf-8"
    )
    repository = Path("nonebot_plugin_xiuxian_2/features/world_events/attack_repository.py").read_text(
        encoding="utf-8"
    )
    assert "DemonAttackSettlementSqlRepository" in application
    assert "DemonAttackSettlementService" not in application
    assert "DatabaseUnitOfWork(self.player_database, immediate=True)" in repository


def test_player_attack_migration_is_scoped_to_player_database():
    migrations = build_migrations()
    game_versions = {item.version for item in migrations_for_database(migrations, "game_db")}
    player_versions = {item.version for item in migrations_for_database(migrations, "player_db")}
    assert "world_events.001" in game_versions
    assert "world_events.002" not in game_versions
    assert "world_events.002" in player_versions


def test_player_attack_migration_adds_columns_without_replacing_legacy_state(tmp_path):
    db = tmp_path / "legacy-player.db"
    with DatabaseUnitOfWork(db, immediate=True) as uow:
        uow.execute(
            "CREATE TABLE world_event_state ("
            "user_id TEXT PRIMARY KEY,status TEXT,event_id TEXT,bosses TEXT,participants TEXT,claimed TEXT)"
        )
        uow.execute(
            "INSERT INTO world_event_state VALUES(?,?,?,?,?,?)",
            ("global", "active", "event-old", '{"realm":{}}', "{}", "{}"),
        )
        apply_world_events_player(uow)

    with sqlite3.connect(db) as conn:
        row = conn.execute(
            "SELECT status,event_id,bosses,participants,claimed FROM world_event_state WHERE user_id='global'"
        ).fetchone()
        columns = {item[1] for item in conn.execute("PRAGMA table_info(world_event_state)")}
        assert row == ("active", "event-old", '{"realm":{}}', "{}", "{}")
        assert {"active", "manual", "started_at", "last_result"} <= columns
        assert conn.execute(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='demon_attack_settlement_operations'"
        ).fetchone()[0] == 1
