"""通过已注册的爬塔指令验证结算、战报入库、首条摘要和详情的顺序。"""

import asyncio
import inspect
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from nonebot.exception import FinishedException, PausedException

from nonebot_plugin_xiuxian_2.adapters.nonebot import battle_report_delivery, player_checks
from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.core.player_reasons import reason_text
from nonebot_plugin_xiuxian_2.features.battle_report.application import BattleReportApplication
from nonebot_plugin_xiuxian_2.features.battle_report.migrations import MIGRATIONS
from nonebot_plugin_xiuxian_2.features.combat_settlement import engine
from nonebot_plugin_xiuxian_2.features.tower.presentation import tower_battle as battle
from nonebot_plugin_xiuxian_2.features.tower.presentation import tower_commands as commands
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


@pytest.fixture
def tower(tmp_path, monkeypatch):
    db = tmp_path / 'reports.db'
    with DatabaseUnitOfWork(db) as uow:
        for migration in MIGRATIONS:
            migration.apply(uow)
    reports = BattleReportApplication(db)
    monkeypatch.setattr(battle_report_delivery, '_report_application', reports)
    profile = dict(user_id='actor', hp=100, mp=80, exp=200, user_stamina=100, level='练气境初期')
    bot = SimpleNamespace(self_id='bot')
    event = SimpleNamespace(message_id='m', get_user_id=lambda: 'sender')
    sequence = []
    app = Mock()
    app.settlement_result.return_value = None

    def settle(**kwargs):
        sequence.append('settle')
        return SimpleNamespace(ok=True, data=dict(kwargs, status='applied'))

    app.settle.side_effect = settle
    monkeypatch.setattr(battle, 'tower_application', app)
    monkeypatch.setattr(commands, 'tower_application', app)
    monkeypatch.setattr(commands, 'assign_bot', AsyncMock(return_value=(bot, None)))
    monkeypatch.setattr(commands, 'check_user', lambda event: (True, profile, ''))
    monkeypatch.setattr(commands, 'check_user_type', lambda *args: (True, ''))
    monkeypatch.setattr(commands, 'check_and_unlock_titles', Mock())
    monkeypatch.setattr(commands, 'log_message', Mock())
    monkeypatch.setattr(battle, 'update_statistics_value', Mock())
    monkeypatch.setattr(battle, '_sql_message', lambda: SimpleNamespace(get_user_info_with_id=lambda uid: profile))
    monkeypatch.setattr(battle, 'UserBuffDate', lambda uid: SimpleNamespace(get_user_sub_buff_data=lambda: {}))
    monkeypatch.setattr(player_checks, 'get_user_profile', lambda uid: profile)
    monkeypatch.setattr(battle.tower_limit, 'get_user_tower_info', lambda uid: dict(current_floor=0, max_floor=0, score=0))
    monkeypatch.setattr(battle.tower_battle, 'generate_tower_boss', lambda floor: dict(floor=floor, name='九寒'))
    monkeypatch.setattr(engine, 'get_players_attributes', lambda uid: {
        '属性': dict(current_hp=100, current_mp=80, max_hp=100, max_mp=200, exp=200),
    })

    async def fight(uid, boss, **kwargs):
        floor = boss['floor']
        nodes = [f'第{floor}层·战斗节点{i}' for i in range(80)]
        return nodes, '群友赢了' if floor == 1 else 'Boss赢了', boss, [{uid: dict(user_id=uid, hp=40, mp=35)}]

    monkeypatch.setattr(battle, 'Boss_fight', AsyncMock(side_effect=fight))
    monkeypatch.setattr(commands, 'handle_send', AsyncMock(side_effect=lambda *a, **kw: sequence.append('summary')))
    monkeypatch.setattr(commands, 'send_msg_handler', AsyncMock(side_effect=lambda *a, **kw: sequence.append('detail')))
    store = reports.store

    def persist(**kwargs):
        sequence.append('store')
        return store(**kwargs)

    monkeypatch.setattr(reports, 'store', persist)

    def invoke(continuous=False, expected=FinishedException):
        matcher = commands.tower_continuous if continuous else commands.tower_challenge
        args = (SimpleNamespace(extract_plain_text=lambda: '2'),) if continuous else ()
        with pytest.raises(expected):
            asyncio.run(inspect.unwrap(matcher.handlers[0].call)(bot, event, *args))

    return SimpleNamespace(invoke=invoke, app=app, sequence=sequence, reports=reports)


@pytest.mark.parametrize('continuous', [False, True])
def test_registered_tower_summary_precedes_bounded_last_floor(tower, continuous):
    tower.invoke(continuous)
    assert tower.sequence == ['settle', 'store', 'summary', 'detail']
    summary = commands.handle_send.await_args
    assert summary.kwargs['v1'] == ('速通通天塔' if continuous else '挑战通天塔')
    assert ('第2层挑战失败' if continuous else '成功通关通天塔第1层') in summary.args[2]
    detail = commands.send_msg_handler.await_args
    assert detail.kwargs['max_messages'] == 2
    assert len(detail.args[2]) == 80
    assert detail.args[2][0] == ('第2层·战斗节点0' if continuous else '第1层·战斗节点0')
    report, = tower.reports.list_reports('actor').data['reports']
    assert report['outcome'] == ('败北' if continuous else '胜利')
    assert f"战报 回放 {report['report_id']}" in summary.args[2]
    assert tower.reports.read('actor', report['report_id']).data['nodes'][0]['content'] == detail.args[2][0]
    assert not tower.reports.read('sender', report['report_id']).ok
    assert battle.Boss_fight.await_count == (2 if continuous else 1)


def test_rejected_tower_never_persists_or_sends_details(tower):
    tower.app.settle.side_effect = None
    tower.app.settle.return_value = SimpleNamespace(ok=False, data={'status': 'inventory_full'})
    tower.invoke()
    assert tower.sequence == ['summary']
    assert '背包容量不足' in commands.handle_send.await_args.args[2]
    assert tower.reports.list_reports('actor').data['reports'] == []


@pytest.mark.parametrize('continuous', [False, True])
@pytest.mark.parametrize(('subject', 'label'), [('actor', '本人'), ('receipt', '挑战记录'), ('item:42', '背包物品')])
def test_tower_settlement_write_rejection_preserves_reason_and_subject(tower, continuous, subject, label):
    reason = 'tower_settlement_write_rejected'
    tower.app.settle.side_effect = DomainError(reason, 'private SQL error', {'reason': reason, 'subject': subject})
    tower.invoke(continuous)
    tower.app.settle.assert_called_once()
    assert tower.sequence == ['summary']
    msg = commands.handle_send.await_args.args[2]
    assert label in msg and reason_text(reason) in msg
    assert 'private SQL' not in msg and '定位号' not in msg
    assert tower.reports.list_reports('actor').data['reports'] == []


def test_failed_report_store_does_not_claim_an_id_or_retry_settlement(tower):
    tower.reports.store = Mock(side_effect=OSError('disk full'))
    tower.invoke()
    assert tower.sequence == ['settle', 'summary', 'detail']
    assert '战报编号' not in commands.handle_send.await_args.args[2]
    assert '成功通关' in commands.handle_send.await_args.args[2]
    tower.app.settle.assert_called_once()


def test_tower_detail_preserves_framework_control_flow(tower):
    commands.send_msg_handler.side_effect = PausedException()
    tower.invoke(expected=PausedException)
    assert tower.sequence == ['settle', 'store', 'summary']
    commands.send_msg_handler.assert_awaited_once()
