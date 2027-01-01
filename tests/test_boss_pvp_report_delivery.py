"""世界 BOSS、训练与切磋的真实战报回执及消息顺序。"""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from nonebot.exception import FinishedException, PausedException

from nonebot_plugin_xiuxian_2.adapters.nonebot import battle_report_delivery as delivery, player_checks
from nonebot_plugin_xiuxian_2.features.activity import activity_boss
from nonebot_plugin_xiuxian_2.features.base.migrations import apply_base_stamina_operations
from nonebot_plugin_xiuxian_2.features.base.stamina_application import PlayerStaminaApplication
from nonebot_plugin_xiuxian_2.features.battle_report.application import BattleReportApplication
from nonebot_plugin_xiuxian_2.features.battle_report.migrations import apply_battle_report_receipts, apply_battle_reports
from nonebot_plugin_xiuxian_2.features.boss.presentation import boss_commands as boss
from nonebot_plugin_xiuxian_2.features.buff.application import BuffApplication
from nonebot_plugin_xiuxian_2.features.buff.migrations import apply_normal_pvp_operations, apply_normal_pvp_player_statistics
from nonebot_plugin_xiuxian_2.features.buff.presentation import buff_commands as buff
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger


@pytest.fixture
def scene(tmp_path, monkeypatch):
    game, player = tmp_path / 'game.db', tmp_path / 'player.db'
    with DatabaseUnitOfWork(game) as uow:
        uow.execute('CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,hp INTEGER,mp INTEGER,user_stamina INTEGER,exp INTEGER)')
        for uid in ('actor', 'opponent'):
            uow.execute('INSERT INTO user_xiuxian VALUES(?,100,80,10,200)', (uid,))
        apply_base_stamina_operations(uow)
        apply_normal_pvp_operations(uow)
        OperationLedger().ensure_schema(uow)
    with DatabaseUnitOfWork(player) as uow:
        apply_battle_reports(uow)
        apply_battle_report_receipts(uow)
        apply_normal_pvp_player_statistics(uow)
    reports = BattleReportApplication(player)
    monkeypatch.setattr(delivery, '_report_application', reports)
    monkeypatch.setattr(player_checks, '_player_stamina_application', PlayerStaminaApplication(game))
    monkeypatch.setattr(boss, 'ADMIN_IDS', set())
    monkeypatch.setattr(boss, '_recent_free_training', [])
    profile = dict(user_id='actor', hp=100, mp=80, user_stamina=10, exp=200, stone=100, level='练气境初期', root='凡人')
    bot = SimpleNamespace(self_id='bot')
    event = SimpleNamespace(message_id='m', get_user_id=lambda: 'sender')
    args = SimpleNamespace(extract_plain_text=lambda: '1')
    nodes = [f'战斗节点{i}' for i in range(80)]
    sequence = []
    store = reports.store

    def persist(**kwargs):
        result = store(**kwargs)
        sequence.append('store')
        return result

    monkeypatch.setattr(reports, 'store', persist)
    for module in (boss, buff):
        monkeypatch.setattr(module, 'assign_bot', AsyncMock(return_value=(bot, None)))
        monkeypatch.setattr(module, 'check_user', lambda event: (True, profile, ''))
        monkeypatch.setattr(module, 'handle_send', AsyncMock(side_effect=lambda *a, **kw: sequence.append('summary')))
        monkeypatch.setattr(module, 'send_msg_handler', AsyncMock(side_effect=lambda *a, **kw: sequence.append('detail')))
    monkeypatch.setattr(boss, 'log_message', Mock())
    monkeypatch.setattr(boss, 'update_last_check_info_time', Mock())
    monkeypatch.setattr(boss, 'createboss_jj', Mock(return_value={}))
    monkeypatch.setattr(boss, 'leave_harm_time', lambda uid: 5)
    monkeypatch.setattr(boss, 'jsondata', SimpleNamespace(level_data=lambda: {'至高': {'power': 1}}))
    monkeypatch.setattr(boss, '_sql_message', lambda: SimpleNamespace(get_player_data=lambda uid: {'攻击': 10, '真元': 60, '气血': 100}))
    monkeypatch.setattr(buff, '_sql_message', lambda: SimpleNamespace(get_user_info_with_id=lambda uid: dict(profile, user_id=uid)))
    monkeypatch.setattr(buff, 'get_at_user_id', lambda args: 'opponent')
    monkeypatch.setattr(buff, 'buff_application', BuffApplication(game, player))
    monkeypatch.setattr(buff, 'calculate_battle', AsyncMock(return_value=(
        nodes, 'actor', '道友甲', {'actor': (1, 20), 'opponent': (60, 30)},
    )))

    async def invoke(handler, error=FinishedException):
        extra = () if handler is boss.challenge_scarecrow_ else (args,)
        with pytest.raises(error):
            await handler(bot, event, *extra)

    def stamina():
        with DatabaseUnitOfWork(game, read_only=True) as uow:
            return uow.query_one("SELECT user_stamina FROM user_xiuxian WHERE user_id='actor'")['user_stamina']

    return SimpleNamespace(reports=reports, profile=profile, sequence=sequence, nodes=nodes, stamina=stamina,
                           invoke=invoke, game=game, event=event)


@pytest.mark.parametrize('victor,hp,outcome,word', [
    ('Boss赢了', 1000, '败北', '不敌'),
    ('群友赢了', 1000, '战胜化身', '气机未绝'),
    ('群友赢了', 100, '击败世界BOSS', '恭喜道友击败'),
])
def test_world_boss_report_matches_settled_damage_and_replays_once(scene, monkeypatch, victor, hp, outcome, word):
    target = {'name': '首领', 'jj': '练气境', '气血': hp, '总血量': 1000, 'stone': 100}
    cache = {boss.GLOBAL_BOSS_KEY: [target]}
    monkeypatch.setattr(boss, 'group_boss', {})
    monkeypatch.setattr(boss, 'battle_flag', {})
    monkeypatch.setattr(boss, 'old_boss_info', SimpleNamespace(data={}, read_boss_info=lambda: cache))
    monkeypatch.setattr(boss, 'check_user_type', lambda *args: (True, ''))
    monkeypatch.setattr(boss, 'UserBuffDate', lambda uid: SimpleNamespace(get_user_sub_buff_data=lambda: None))
    monkeypatch.setattr(boss, 'config', {'讨伐世界Boss体力消耗': 1})
    monkeypatch.setattr(boss, 'convert_rank', lambda level: (10, []))
    monkeypatch.setattr(boss, 'boss_exp_reward', lambda **kw: 0)
    monkeypatch.setattr(boss, 'boss_drops', lambda *args: (None, None))
    monkeypatch.setattr(boss, 'check_and_unlock_titles', Mock())
    monkeypatch.setattr(activity_boss, '_runtime_gate', lambda *args: (False, '', 1))
    app = Mock()
    app.daily_limit_snapshot.return_value = SimpleNamespace(battle_count=0, integral=0, stone=0)
    app.full_refresh_snapshot.return_value = ([target], None)
    receipt = SimpleNamespace(status='applied', succeeded=True, battle_count=1, stamina=9, activity_lines=['活动贡献'])
    app.settlement_result_compat.side_effect = [None, receipt]

    def settle(**kwargs):
        scene.sequence.append('settle')
        return receipt

    app.settle_compat.side_effect = settle
    monkeypatch.setattr(boss, 'boss_application', app)
    integral = Mock()
    integral.get_integral.return_value = SimpleNamespace(status='ok', integral=0)
    monkeypatch.setattr(boss, 'boss_integral_application', integral)
    stats = [{'actor': dict(user_id='actor', team_id=0, total_dmg=350)}]
    monkeypatch.setattr(boss, 'Boss_fight', AsyncMock(return_value=(scene.nodes, victor, dict(target), stats)))
    asyncio.run(scene.invoke(boss.battle_))
    assert scene.sequence == ['settle', 'store', 'summary', 'detail']
    report, = scene.reports.list_reports('actor').data['reports']
    assert report['outcome'] == outcome
    op = app.settle_compat.call_args.kwargs['operation_id']
    assert delivery.lookup_report_id(operation_id=op, owner_id='actor', gameplay='world_boss') == report['report_id']
    assert word in boss.handle_send.await_args.args[2]
    assert boss.handle_send.await_args.kwargs['v1'] == '讨伐世界BOSS1'
    assert boss.send_msg_handler.await_args.kwargs['max_messages'] == 2
    asyncio.run(scene.invoke(boss.battle_))
    assert scene.sequence[-2:] == ['detail', 'summary']
    for call in boss.handle_send.await_args_list:
        assert f"战报 回放 {report['report_id']}" in call.args[2]
        assert '活动贡献' in call.args[2]
    app.settle_compat.assert_called_once()
    boss.Boss_fight.assert_awaited_once()


def test_pvp_duplicate_replays_only_receipt_even_if_injured(scene):
    asyncio.run(scene.invoke(buff.qc_))
    scene.profile['hp'] = 1
    asyncio.run(scene.invoke(buff.qc_))
    assert scene.sequence == ['store', 'summary', 'detail', 'summary', 'detail']
    report, = scene.reports.list_reports('actor').data['reports']
    assert scene.reports.read('opponent', report['report_id']).ok
    assert not scene.reports.read('sender', report['report_id']).ok
    assert scene.stamina() == 9
    buff.calculate_battle.assert_awaited_once()
    for summary, detail in zip(buff.handle_send.await_args_list, buff.send_msg_handler.await_args_list):
        assert f"战报 回放 {report['report_id']}" in summary.args[2]
        assert '获胜的是道友甲' in summary.args[2]
        assert detail.args[2] == scene.nodes and detail.kwargs['max_messages'] == 2
    assert '无需重复提交' in buff.handle_send.await_args.args[2]


def test_pvp_never_recreates_missing_report(scene, monkeypatch):
    with monkeypatch.context() as m:
        m.setattr(scene.reports, 'store', Mock(side_effect=OSError()))
        asyncio.run(scene.invoke(buff.qc_))
        assert '战报编号' not in buff.handle_send.await_args.args[2]
    asyncio.run(scene.invoke(buff.qc_))
    assert scene.sequence == ['summary', 'detail', 'summary']
    assert '战报编号' not in buff.handle_send.await_args.args[2]
    assert scene.reports.list_reports('opponent').data['reports'] == []
    buff.calculate_battle.assert_awaited_once()


def test_expired_pvp_report_stays_inaccessible_on_duplicate(scene):
    asyncio.run(scene.invoke(buff.qc_))
    report, = scene.reports.list_reports('opponent').data['reports']
    with DatabaseUnitOfWork(scene.reports.database) as uow:
        uow.execute('UPDATE battle_reports SET expires_at=0 WHERE report_id=?', (report['report_id'],))
    asyncio.run(scene.invoke(buff.qc_))
    assert scene.sequence == ['store', 'summary', 'detail', 'summary']
    assert '无需重复提交' in buff.handle_send.await_args.args[2]
    assert '战报编号' not in buff.handle_send.await_args.args[2]
    assert not scene.reports.read('opponent', report['report_id']).ok
    assert scene.reports.list_reports('opponent').data['reports'] == []
    buff.calculate_battle.assert_awaited_once()


def test_pvp_duplicate_propagates_control_flow(scene):
    asyncio.run(scene.invoke(buff.qc_))
    buff.send_msg_handler.side_effect = PausedException()
    asyncio.run(scene.invoke(buff.qc_, PausedException))
    assert '战报编号' in buff.handle_send.await_args.args[2]
    assert scene.sequence == ['store', 'summary', 'detail', 'summary']
    buff.calculate_battle.assert_awaited_once()


@pytest.mark.parametrize('handler,prefix', [
    (boss.challenge_training_puppet_, 'boss-training-puppet'),
    (boss.challenge_scarecrow_, 'boss-scarecrow'),
])
@pytest.mark.parametrize('admin', [False, True])
def test_training_concurrent_replay_reuses_operation_and_charge(scene, monkeypatch, handler, prefix, admin):
    if admin:
        monkeypatch.setattr(boss, 'ADMIN_IDS', {'sender'})

    async def fight(uid, target, **kwargs):
        await asyncio.sleep(0)
        return scene.nodes, 'Boss赢了', {'气血': target['气血'] - 7}

    async def run():
        await asyncio.gather(scene.invoke(handler), scene.invoke(handler))
        await scene.invoke(handler)

    monkeypatch.setattr(boss, 'Boss_fight', AsyncMock(side_effect=fight))
    asyncio.run(run())
    boss.Boss_fight.assert_awaited_once()
    assert scene.stamina() == (10 if admin else 9)
    assert scene.sequence == ['store', 'summary', 'detail', 'summary', 'summary']
    assert boss.send_msg_handler.await_args.kwargs['max_messages'] == 2
    operation_id = f'{prefix}:actor:m'
    with DatabaseUnitOfWork(scene.game, read_only=True) as uow:
        keys = [r['operation_id'] for r in uow.query_all('SELECT operation_id FROM player_stamina_operations')]
    assert keys == ([] if admin else [operation_id])
    rid = delivery.lookup_report_id(operation_id=operation_id, owner_id='actor', gameplay='world_boss')
    assert rid and all(f'战报 回放 {rid}' in call.args[2] for call in boss.handle_send.await_args_list)
    assert '7 伤害' in boss.handle_send.await_args_list[0].args[2]


@pytest.mark.parametrize('handler', [boss.challenge_training_puppet_, boss.challenge_scarecrow_])
def test_injured_training_neither_charges_nor_refunds(scene, monkeypatch, handler):
    scene.profile['hp'] = 1
    monkeypatch.setattr(boss, 'Boss_fight', AsyncMock())
    asyncio.run(scene.invoke(handler))
    assert scene.stamina() == 10
    assert '重伤未愈' in boss.handle_send.await_args.args[2]
    boss.update_last_check_info_time.assert_not_called()
    boss.Boss_fight.assert_not_awaited()


@pytest.mark.parametrize('admin', [False, True])
def test_training_prevents_recalculation_after_report_failure(scene, monkeypatch, admin):
    if admin:
        monkeypatch.setattr(boss, 'ADMIN_IDS', {'sender'})
    monkeypatch.setattr(scene.reports, 'store', Mock(side_effect=OSError()))
    monkeypatch.setattr(boss, 'Boss_fight', AsyncMock(return_value=(scene.nodes, '群友赢了', {'气血': 0})))
    for _ in range(2):
        asyncio.run(scene.invoke(boss.challenge_scarecrow_))
        assert '战报编号' not in boss.handle_send.await_args.args[2]
    assert scene.stamina() == (10 if admin else 9)
    assert '暂无可回放' in boss.handle_send.await_args.args[2]
    boss.Boss_fight.assert_awaited_once()
