"""排队失败、取消与原消息重投只影响本次计算，不能冒充一次结算。"""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from nonebot_plugin_xiuxian_2.adapters.nonebot import player_checks
from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.core.player_reasons import reason_text
from nonebot_plugin_xiuxian_2.features.boss.presentation import boss_commands as boss
from nonebot_plugin_xiuxian_2.features.combat_settlement import engine
from nonebot_plugin_xiuxian_2.features.tower.presentation import tower_battle, tower_commands
from tests.test_boss_pvp_report_delivery import scene
from tests.test_demon_attack_settlement import attack_command
from tests.test_tower_battle_flow import harness


def _busy(reason):
    return DomainError('battle_busy', 'internal', {'reason': reason, 'subject': 'battle'})


def test_training_receipt_lookup_is_read_only_and_validates_operation(scene):
    key = 'boss-scarecrow:actor:m'
    assert player_checks.get_player_stamina_receipt('actor', 1, operation_id=key) is None
    assert scene.stamina() == 10
    assert player_checks.consume_player_stamina('actor', 1, operation_id=key)['status'] == 'applied'
    assert player_checks.get_player_stamina_receipt('actor', 1, operation_id=key) == {
        'status': 'duplicate', 'stamina': 9,
    }
    assert player_checks.get_player_stamina_receipt('actor', 2, operation_id=key)['status'] == 'operation_conflict'
    assert scene.stamina() == 9


@pytest.mark.parametrize('handler', [boss.challenge_scarecrow_, boss.challenge_training_puppet_])
@pytest.mark.parametrize('reason', ['battle_actor_busy', 'battle_queue_full', 'battle_wait_timeout', 'battle_compute_timeout', None])
def test_training_interrupted_before_charge_can_retry_and_replay(scene, monkeypatch, handler, reason):
    error = _busy(reason) if reason else asyncio.CancelledError()
    fight = AsyncMock(side_effect=[error, (scene.nodes, '群友赢了', {'气血': 0})])
    monkeypatch.setattr(boss, 'Boss_fight', fight)
    if reason:
        asyncio.run(scene.invoke(handler))
        assert reason_text(reason) and reason_text(reason) in boss.handle_send.await_args.args[2]
    else:
        asyncio.run(scene.invoke(handler, asyncio.CancelledError))
    assert scene.stamina() == 10
    boss.update_last_check_info_time.assert_not_called()
    assert scene.reports.list_reports('actor').data['reports'] == []
    asyncio.run(scene.invoke(handler))
    asyncio.run(scene.invoke(handler))
    assert fight.await_count == 2
    assert scene.stamina() == 9
    assert '战报 回放' in boss.handle_send.await_args.args[2]


def test_training_spent_while_waiting_does_not_publish_win(scene, monkeypatch):
    async def fight(*a, **kw):
        assert player_checks.consume_player_stamina('actor', 10, operation_id='elsewhere')['status'] == 'applied'
        return scene.nodes, '群友赢了', {'气血': 0}

    monkeypatch.setattr(boss, 'Boss_fight', fight)
    asyncio.run(scene.invoke(boss.challenge_scarecrow_))
    assert scene.stamina() == 0
    assert '没有足够的体力' in boss.handle_send.await_args.args[2]
    assert scene.reports.list_reports('actor').data['reports'] == []
    boss.send_msg_handler.assert_not_awaited()


@pytest.fixture
def world(scene, monkeypatch):
    target = {'name': '首领', 'jj': '练气境', '气血': 800, '总血量': 1000, 'stone': 100}
    cache = {boss.GLOBAL_BOSS_KEY: [target]}
    monkeypatch.setattr(boss, 'group_boss', {})
    monkeypatch.setattr(boss, 'battle_flag', {})
    monkeypatch.setattr(boss, 'old_boss_info', SimpleNamespace(data={}, read_boss_info=lambda: cache))
    monkeypatch.setattr(boss, 'check_user_type', lambda *args: (True, ''))
    monkeypatch.setattr(boss, 'UserBuffDate', lambda uid: SimpleNamespace(get_user_sub_buff_data=lambda: None))
    monkeypatch.setattr(boss, 'config', {'讨伐世界Boss体力消耗': 1})
    monkeypatch.setattr(boss, 'convert_rank', lambda level: (10, []))
    app = Mock()
    app.daily_limit_snapshot.return_value = SimpleNamespace(battle_count=0, integral=0, stone=0)
    app.full_refresh_snapshot.return_value = ([target], None)
    app.settlement_result_compat.return_value = None
    monkeypatch.setattr(boss, 'boss_application', app)
    monkeypatch.setattr(boss, 'boss_integral_application', Mock())
    return app


def test_world_boss_busy_does_not_clear_another_fight_and_cancellation_releases_flag(world, scene, monkeypatch):
    async def run():
        started = asyncio.Event()

        async def fight(uid, target, **kwargs):
            if started.is_set():
                raise _busy('battle_queue_full')
            started.set()
            await asyncio.Event().wait()

        monkeypatch.setattr(boss, 'Boss_fight', fight)
        task = asyncio.create_task(scene.invoke(boss.battle_, asyncio.CancelledError))
        try:
            await asyncio.wait_for(started.wait(), 2)
            scene.event.message_id = 'another'
            await scene.invoke(boss.battle_)
            assert reason_text('battle_queue_full') in boss.handle_send.await_args.args[2]
            assert boss.battle_flag[boss.GLOBAL_BOSS_KEY] is True
        finally:
            task.cancel()
            await task

    asyncio.run(run())
    assert boss.battle_flag[boss.GLOBAL_BOSS_KEY] is False
    world.settle_compat.assert_not_called()
    assert scene.sequence == ['summary']


def test_world_boss_receipt_written_while_queued_wins_over_timeout(world, scene, monkeypatch):
    world.settlement_result_compat.side_effect = [None, SimpleNamespace(stamina=9, battle_count=1, activity_lines=[])]
    monkeypatch.setattr(boss, 'Boss_fight', AsyncMock(side_effect=_busy('battle_wait_timeout')))
    asyncio.run(scene.invoke(boss.battle_))
    assert '已经处理' in boss.handle_send.await_args.args[2]
    assert boss.battle_flag[boss.GLOBAL_BOSS_KEY] is False
    world.settle_compat.assert_not_called()


def test_same_world_boss_request_waits_for_first_reply(world, scene, monkeypatch):
    async def run():
        async def fight(*a, **kw):
            await asyncio.sleep(0)
            raise _busy('battle_wait_timeout')

        monkeypatch.setattr(boss, 'Boss_fight', AsyncMock(side_effect=fight))
        await asyncio.gather(scene.invoke(boss.battle_), scene.invoke(boss.battle_))
        boss.Boss_fight.assert_awaited_once()

    asyncio.run(run())
    assert boss.battle_flag[boss.GLOBAL_BOSS_KEY] is False
    assert scene.sequence == ['summary', 'summary']
    assert all(reason_text('battle_wait_timeout') in call.args[2] for call in boss.handle_send.await_args_list)
    world.settle_compat.assert_not_called()


@pytest.mark.parametrize('continuous', [False, True])
@pytest.mark.parametrize('replayed', [False, True])
def test_tower_busy_discards_unsettled_floors_and_checks_receipt(harness, monkeypatch, continuous, replayed):
    profile = dict(user_id='u1', hp=9000, mp=4500, user_stamina=80, level='练气境初期', exp=18000)
    monkeypatch.setattr(tower_commands, 'check_user', lambda event: (True, profile, ''))
    monkeypatch.setattr(tower_commands, 'check_user_type', lambda *args: (True, ''))
    monkeypatch.setattr(tower_commands, 'tower_application', harness)
    monkeypatch.setattr(engine, 'get_players_attributes', lambda uid: {'属性': dict(exp=18000, max_hp=9000, max_mp=4500)})
    floors = []

    async def fight(uid, target, **kwargs):
        floors.append(target['floor'])
        if continuous and len(floors) == 1:
            return ['首层战报'], '群友赢了', target, [{'p': dict(user_id=uid, hp=5000, mp=2000)}]
        if replayed:
            harness.settlement_result = lambda operation_id: dict(
                status='applied', floor=4, challenge_succeeded=True, score=50, stone=100, exp=0,
            )
        raise _busy('battle_compute_timeout')

    monkeypatch.setattr(tower_battle, 'Boss_fight', fight)
    ok, msg, nodes = asyncio.run(tower_commands.challenge_floor(
        SimpleNamespace(self_id='bot'), SimpleNamespace(message_id='m'), 'u1', continuous=continuous, target_floors=3,
    ))
    assert floors == ([2, 3] if continuous else [2])
    assert harness.calls == [] and nodes is None
    assert ok is replayed
    assert ('已经处理' if replayed else reason_text('battle_compute_timeout')) in msg
    assert '挑战失败' not in msg and '定位号' not in msg


@pytest.mark.parametrize('cancel', [False, True])
def test_demon_waiter_observes_interruption_then_same_message_can_retry(attack_command, monkeypatch, cancel):
    command = attack_command

    async def run():
        started, resume = asyncio.Event(), asyncio.Event()

        async def fight(*a, **kw):
            started.set()
            await resume.wait()
            raise _busy('battle_queue_full')

        battle = AsyncMock(side_effect=fight)
        monkeypatch.setattr(command.commands, 'Boss_fight', battle)
        first = asyncio.create_task(command.attack())
        await asyncio.wait_for(started.wait(), 2)
        second = asyncio.create_task(command.attack())
        await asyncio.sleep(0)
        if cancel:
            first.cancel()
            with pytest.raises(asyncio.CancelledError):
                await first
            assert '取消' in await asyncio.wait_for(second, 2)
        else:
            resume.set()
            await asyncio.wait_for(asyncio.gather(first, second), 2)
            replies = [c.args[2] for c in command.commands.handle_send.await_args_list]
            assert len(replies) == 2 and all(reason_text('battle_queue_full') in msg for msg in replies)
        battle.assert_awaited_once()
        assert command.state()['participants'] == {}
        assert command.state()['bosses']['练气境']['boss_hp'] == 1000
        status = dict(team_id=0, user_id='10001', total_dmg=1, hp=5000, mp=3000)
        monkeypatch.setattr(command.commands, 'Boss_fight', AsyncMock(return_value=([], '群友赢了', {}, [{'p': status}])))
        await command.attack()
        assert '显示原结果' in await command.attack()
        command.commands.Boss_fight.assert_awaited_once()

    asyncio.run(run())
    assert command.state()['participants']['练气境:1:10001']['attacks'] == 1
