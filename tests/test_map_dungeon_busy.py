import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from tests import test_map_combat_lifecycle as map_fixture
from tests import test_dungeon_explore_settlement_behavior as dungeon_fixture
from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.features.combat_settlement.application import CombatSettlementApplication
from nonebot_plugin_xiuxian_2.features.combat_settlement.migrations import apply_combat_settlement_operations
from nonebot_plugin_xiuxian_2.features.dungeon.application import DungeonApplication, DungeonExploreExecutionApplication
from nonebot_plugin_xiuxian_2.features.dungeon.migrations import apply_dungeon_explore_resolution_intent
from nonebot_plugin_xiuxian_2.features.map.application import MapApplication
from nonebot_plugin_xiuxian_2.features.map.migrations import apply_map_combat_plan
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.plugin import apply_platform_schema


QUEUE = ('battle_queue_full', 'battle_actor_busy', 'battle_wait_timeout')


def busy(reason):
    return DomainError('battle_busy', '战斗繁忙。', {'reason': reason, 'subject': 'battle'})


def queue_cancel():
    error = asyncio.CancelledError()
    error.battle_not_submitted = True
    return error


@pytest.fixture
def node(monkeypatch):
    from nonebot_plugin_xiuxian_2.adapters.nonebot import player_checks
    from nonebot_plugin_xiuxian_2.features.map.presentation import map_commands as commands

    case = map_fixture.MapCombatLifecycleTests()
    case.setUp()
    try:
        with DatabaseUnitOfWork(case.game, immediate=True) as uow:
            apply_platform_schema(uow)
            apply_combat_settlement_operations(uow)
            uow.execute('ALTER TABLE user_xiuxian ADD COLUMN hp INTEGER DEFAULT 80')
            uow.execute('ALTER TABLE user_xiuxian ADD COLUMN mp INTEGER DEFAULT 40')
        with DatabaseUnitOfWork(case.player, immediate=True) as uow:
            apply_map_combat_plan(uow)
        case.start('paid')
        actor = {'user_id': 'u', 'hp': 80, 'mp': 40}
        send = AsyncMock()
        battle = AsyncMock()
        monkeypatch.setattr(commands, 'check_user', lambda event: (True, actor, ''))
        monkeypatch.setattr(commands, 'handle_send', send)
        monkeypatch.setattr(commands, 'XiuConfig', lambda: SimpleNamespace(max_goods_num=99))
        monkeypatch.setattr(commands, 'combat_settlement_application', CombatSettlementApplication(case.game, case.player))
        monkeypatch.setattr(player_checks, 'get_user_profile', lambda uid: actor)

        def run(message='retry'):
            app = MapApplication(case.game, case.player, combat_runner=battle)
            monkeypatch.setattr(commands, 'map_application', app)
            asyncio.run(commands._process_node_combat(SimpleNamespace(self_id='bot'), SimpleNamespace(message_id=message)))
            return send.await_args.args[2]

        yield case, battle, run
    finally:
        case.tearDown()


@pytest.mark.parametrize('reason', (*QUEUE, 'battle_queue_cancelled'))
def test_node_retries_paid_task_after_queue_refusal(node, reason):
    case, battle, run = node
    before = case.state()
    cancelled = reason == 'battle_queue_cancelled'
    refusal = queue_cancel() if cancelled else busy(reason)
    battle.side_effect = [refusal, ([], 'Boss赢了', {}, [{'actor': {'user_id': 'u', 'hp': 50, 'mp': 20}}])]
    if cancelled:
        with pytest.raises(asyncio.CancelledError):
            run('busy')
    else:
        assert '不重复扣体力' in run('busy')
    assert before == case.state() and before[0] == 4
    assert '试炼台' in run()
    assert case.state() == (4, before[1], '')
    assert '已经处理' in run('busy')
    assert battle.await_count == 2
    assert battle.await_args_list[0].args == battle.await_args_list[1].args


@pytest.mark.parametrize('cancelled', [False, True])
def test_node_interrupted_compute_cannot_run_again(node, cancelled):
    case, battle, run = node
    before = case.state()
    battle.side_effect = asyncio.CancelledError() if cancelled else busy('battle_compute_timeout')
    if cancelled:
        with pytest.raises(asyncio.CancelledError):
            run()
    else:
        assert '计算超时' in run()
    reply = run('another')
    assert ('取消' if cancelled else '计算超时') in reply
    assert '节点战斗 放弃' in reply
    assert case.state() == before
    battle.assert_awaited_once()


def test_node_late_queue_refusal_cannot_overwrite_frozen_result(node):
    case, battle, run = node
    app = MapApplication(case.game, case.player)
    pending = app.combat_pending('u')
    reservation = dict(operation_id='map-combat-compute:paid', user_id='u', snapshot=pending['snapshot'])
    plan = case.task('paid', status='planned', won=True, stone=7)
    assert app.combat_reserve(**reservation) is None
    app.combat_freeze(**reservation, plan=plan)
    app.combat_interrupted(**reservation, reason='battle_queue_full')
    assert app.combat_reserve(**reservation) == plan
    battle.assert_not_awaited()


@pytest.fixture
def dungeon():
    case = dungeon_fixture.DungeonExploreSettlementBehaviorTests()
    case.setUp()
    try:
        with DatabaseUnitOfWork(case.game, immediate=True) as uow:
            apply_dungeon_explore_resolution_intent(uow)
        app = DungeonApplication(case.game, case.player)
        key = dict(operation_id='dungeon-explore:first:u', user_id='u')
        intent = {'expected_status': case.plan()['expected_status'], 'seeds': {'battle': 'fixed'}}
        app.prepare_intent(**key, intent=intent)
        build = AsyncMock()
        execution = DungeonExploreExecutionApplication(app, SimpleNamespace(build=build))

        async def resolve():
            return await execution.resolve(**key, intent=intent, max_goods_num=99)

        yield case, app, key, build, resolve
    finally:
        case.tearDown()


@pytest.mark.parametrize('reason', (*QUEUE, 'battle_queue_cancelled'))
def test_dungeon_retry_reuses_frozen_intent_even_on_new_message(dungeon, reason, monkeypatch):
    from nonebot.exception import FinishedException
    from nonebot_plugin_xiuxian_2.features.dungeon.presentation import dungeon_commands as commands

    case, app, key, build, resolve = dungeon
    before = case.state()
    cancelled = reason == 'battle_queue_cancelled'
    build.side_effect = [queue_cancel() if cancelled else busy(reason), case.plan()]
    if cancelled:
        with pytest.raises(asyncio.CancelledError):
            asyncio.run(resolve())
    else:
        assert '探索副本' in asyncio.run(resolve())['response']['message']
    stored = app.replay(**key)
    assert stored['phase'] == 'intent' and stored['result_status'] == reason
    assert stored['response']['subject'] == 'battle'
    assert case.state() == before
    bot = SimpleNamespace(self_id='bot')
    send = AsyncMock()
    execution = DungeonExploreExecutionApplication(app, SimpleNamespace(build=build))
    monkeypatch.setattr(commands, 'dungeon_application', app)
    monkeypatch.setattr(commands, '_dungeon_explore_execution_application', lambda bot: execution)
    monkeypatch.setattr(commands, 'assign_bot', AsyncMock(return_value=(bot, None)))
    monkeypatch.setattr(commands, 'check_user', lambda event: (True, {'user_id': 'u'}, ''))
    monkeypatch.setattr(commands, 'handle_send', send)
    monkeypatch.setattr(commands, 'XiuConfig', lambda: SimpleNamespace(max_goods_num=99))
    for number in ('retry', 'retry', 'first'):
        with pytest.raises(FinishedException):
            asyncio.run(commands.handle_explore_dungeon(bot, SimpleNamespace(message_id=number, get_user_id=lambda: 'u')))
        assert send.await_args.args[2] == 'done'
    assert build.await_count == 2 and build.await_args_list[0] == build.await_args_list[1]
    assert case.state() == ((55, 12, 107, 1009), (1, 1), ('exploring', 1))


@pytest.mark.parametrize('cancelled', [False, True])
def test_dungeon_interrupted_compute_is_terminal_even_on_duplicate(dungeon, cancelled):
    case, app, key, build, resolve = dungeon
    before = case.state()
    build.side_effect = asyncio.CancelledError() if cancelled else busy('battle_compute_timeout')
    if cancelled:
        with pytest.raises(asyncio.CancelledError):
            asyncio.run(resolve())
    else:
        assert '超时' in asyncio.run(resolve())['response']['message']
    replay = asyncio.run(resolve())
    assert replay['phase'] == 'completed' and replay['response'] == app.replay(**key)['response']
    assert replay['response']['reason'] == ('battle_cancelled' if cancelled else 'battle_compute_timeout')
    assert case.state() == before
    build.assert_awaited_once()


def test_dungeon_duplicate_during_computation_cannot_start_or_overwrite(dungeon):
    case, app, key, build, resolve = dungeon

    async def original(*args):
        duplicate = await resolve()
        assert duplicate['response']['reason'] == 'battle_actor_busy'
        app.prepare_resolution(**key, plan=case.plan())
        raise busy('battle_wait_timeout')

    build.side_effect = original
    asyncio.run(resolve())
    assert app.replay(**key)['plan'] == case.plan()
    build.assert_awaited_once()
