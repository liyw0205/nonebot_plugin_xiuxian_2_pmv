import asyncio
import threading
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from nonebot.exception import FinishedException

from nonebot_plugin_xiuxian_2.features.arena.presentation import arena_commands as arena
from nonebot_plugin_xiuxian_2.features.combat_settlement.scheduling import configure_battle_scheduler
from tests.test_arena_command_ingress import _context, _battle_state


@pytest.mark.parametrize('timeout', [False, True])
def test_arena_keeps_database_on_caller_and_discards_late_results(tmp_path, monkeypatch, timeout):
    context = _context(tmp_path, opponent=True)
    context.opponents.set_cache('u', [{'user_id': 'v', 'score': 1100}])
    before = _battle_state(context)
    main = threading.get_ident()
    reads, workers, writes = [], [], []
    block = threading.Event()
    bot = SimpleNamespace(self_id='999')
    event = SimpleNamespace(message_id='message')
    send = AsyncMock()
    monkeypatch.setattr(arena, 'arena_application', context.application)
    monkeypatch.setattr(arena, 'arena_opponent_application', context.opponents)
    monkeypatch.setattr(arena, 'arena_profile_application', context.profiles)
    monkeypatch.setattr(arena, 'runtime_clock', context.clock)
    monkeypatch.setattr(arena, 'assign_bot', AsyncMock(return_value=(bot, None)))
    monkeypatch.setattr(arena, 'handle_send', send)
    monkeypatch.setattr(arena, 'send_msg_handler', AsyncMock())
    monkeypatch.setattr(arena, 'persist_only', Mock(return_value=None))
    monkeypatch.setattr(arena, 'check_user', lambda _: (True, {'user_id': 'u'}, ''))
    monkeypatch.setattr(arena, 'arena_limit', SimpleNamespace(daily_challenges=10, win_points=20, lose_points=10, no_match_points=10))
    original = context.application.settle

    def settle(**kwargs):
        writes.append(threading.get_ident())
        return original(**kwargs)

    def read(uid):
        reads.append((uid, threading.get_ident()))
        return {'属性': dict(user_id=uid, nickname=uid, max_hp=100, current_hp=50,
                          max_mp=80, current_mp=40, attack=20, exp=200, start_skills=[])}

    def fight(self):
        workers.append(threading.get_ident())
        if timeout:
            assert block.wait(3)
        return [], 0, [{uid: dict(user_id=uid, hp=10, mp=10)} for uid in ('u', 'v')]

    monkeypatch.setattr(arena, 'get_players_attributes', read)
    monkeypatch.setattr(arena.BattleSystem, 'run_battle', fight)
    monkeypatch.setattr(context.application, 'settle', settle)

    async def invoke():
        try:
            await arena.arena_challenge_(bot, event, SimpleNamespace(extract_plain_text=lambda: '1'))
        except FinishedException:
            pass
        finally:
            block.set()

    configure_battle_scheduler(max_concurrent=1, max_queue=0, wait_timeout=1, compute_timeout=0.1 if timeout else 5)
    try:
        asyncio.run(invoke())
    finally:
        configure_battle_scheduler(max_concurrent=2, max_queue=16, wait_timeout=5, compute_timeout=30)
    assert reads == [('u', main), ('v', main)]
    assert len(workers) == 1 and workers[0] != main
    if timeout:
        assert '超时' in send.await_args.args[2]
        assert writes == [] and _battle_state(context) == before
    else:
        assert writes == [main]
        assert '挑战胜利' in send.await_args.args[2]
