from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from nonebot_plugin_xiuxian_2.features.tower.presentation import tower_battle as tb
from nonebot_plugin_xiuxian_2.features.tower.presentation import tower_commands as commands
from nonebot_plugin_xiuxian_2.features.tower.tower_data import DEFAULT_CONFIG


class _Outcome:
    def __init__(self, status="applied", data=None, ok=True):
        self.data = data if data is not None else {"status": status, "score": 100, "stone": 1000, "floor": 5, "challenge_succeeded": True}
        self.ok = ok


class _App:
    def __init__(self, status="applied"):
        self.status = status
        self.calls = []
        self.events = []

    def settlement_result(self, operation_id):
        return None

    def settle(self, **kwargs):
        self.events.append("settle")
        self.calls.append(kwargs)
        data = {
            "status": self.status,
            "score": kwargs["score"],
            "stone": kwargs["stone"],
            "exp": kwargs["exp"],
            "floor": kwargs["floor"],
            "challenge_succeeded": kwargs.get("challenge_succeeded", True),
        }
        return _Outcome(self.status, data, ok=self.status in {"applied", "duplicate"})


def _user_info():
    return {"user_id": "u1", "hp": 10000, "mp": 5000, "user_stamina": 100, "level": "练气境初期", "exp": 1000}


@pytest.fixture
def harness(monkeypatch):
    app = _App()
    monkeypatch.setattr(commands, 'handle_send', AsyncMock())
    monkeypatch.setattr('nonebot_plugin_xiuxian_2.adapters.nonebot.battle_report_delivery._report_application', None)
    monkeypatch.setattr(tb, "tower_application", app)
    monkeypatch.setattr(tb.tower_limit, "get_user_tower_info", lambda uid: {"current_floor": 1, "max_floor": 4, "score": 0})
    monkeypatch.setattr(tb, "_sql_message", lambda: SimpleNamespace(get_user_info_with_id=lambda uid: {"hp": 9000, "mp": 4500, "user_stamina": 80}))
    monkeypatch.setattr("nonebot_plugin_xiuxian_2.adapters.nonebot.player_checks.get_user_profile", lambda uid: {"hp": 9000, "mp": 4500, "user_stamina": 80})
    monkeypatch.setattr(tb, "UserBuffDate", lambda uid: SimpleNamespace(get_user_sub_buff_data=lambda: {}))
    monkeypatch.setattr(tb, "update_statistics_value", lambda *a, **kw: None)
    monkeypatch.setattr(tb.TowerBattle, "_select_random_item", lambda self, level, rng: (None, "无"))
    return app


async def _challenge(message_id, *, floors=None):
    bot, event = SimpleNamespace(self_id='bot'), SimpleNamespace(message_id=message_id)
    battle = tb.TowerBattle()
    if floors is None:
        result = await battle._single_challenge(bot, event, _user_info(), {'name': '九寒', 'floor': 5})
    else:
        result = await battle._continuous_challenge(bot, event, _user_info(), 1, floors)
    return await commands._send_challenge_result(bot, event, result, continuous=floors is not None)


def test_single_challenge_settles_before_sending_and_tolerates_send_error(harness, monkeypatch):
    order = harness.events

    async def fake_boss_fight(*args, **kwargs):
        return ["node"], "群友赢了", args[1], [{"u1": {"user_id": "u1", "hp": 8000, "mp": 3000, "hp_multiplier": 1, "mp_multiplier": 1}}]

    async def fail_send(*args, **kwargs):
        order.append("send")
        raise RuntimeError("风控")

    monkeypatch.setattr(tb, "Boss_fight", fake_boss_fight)
    monkeypatch.setattr(commands, "send_msg_handler", fail_send)

    ok, msg = asyncio.run(_challenge('m1'))
    assert ok is True
    assert "成功通关" in msg
    assert order == ["settle", "send"]
    commands.handle_send.assert_awaited_once()
    assert commands.handle_send.await_args.args[2] == msg
    assert harness.calls[0]["expected_player"] == {"hp": 9000, "mp": 4500, "user_stamina": 80}
    assert harness.calls[0]["final_hp"] == 8000


def test_single_challenge_rejection_sends_no_victory_report(harness, monkeypatch):
    harness.status = "inventory_full"
    sent = []

    async def fake_boss_fight(*args, **kwargs):
        return ["node"], "群友赢了", args[1], [{"u1": {"user_id": "u1", "hp": 8000, "mp": 3000, "hp_multiplier": 1, "mp_multiplier": 1}}]

    async def fake_send(*args, **kwargs):
        sent.append(args)

    monkeypatch.setattr(tb, "Boss_fight", fake_boss_fight)
    monkeypatch.setattr(commands, "send_msg_handler", fake_send)

    ok, msg = asyncio.run(_challenge('m2'))
    assert ok is False
    assert "背包容量不足" in msg
    assert sent == []


def test_continuous_challenge_caps_100_floors_and_settles_once(harness, monkeypatch):
    attr_template = {"属性": {"user_id": "u1", "exp": 18000, "max_hp": 9000, "max_mp": 10000, "current_hp": 9000, "current_mp": 5000}}
    monkeypatch.setattr(
        "nonebot_plugin_xiuxian_2.features.combat_settlement.engine.get_players_attributes",
        lambda uid: attr_template,
    )
    boss_calls = []

    async def fake_boss_fight(uid, boss, **kwargs):
        boss_calls.append((boss["floor"], kwargs.get("type_in"), kwargs["player_data"]["属性"]["current_hp"]))
        cur_hp = max(1, kwargs["player_data"]["属性"]["current_hp"] - 100)
        return [f"floor-{boss['floor']}"], "群友赢了", boss, [{"u1": {"user_id": "u1", "hp": cur_hp, "mp": 4000, "hp_multiplier": 1, "mp_multiplier": 1}}]

    sent = []

    async def fake_send(*args, **kwargs):
        sent.append(args)

    monkeypatch.setattr(tb, "Boss_fight", fake_boss_fight)
    monkeypatch.setattr(commands, "send_msg_handler", fake_send)

    ok, msg = asyncio.run(_challenge('m100', floors=200))
    assert ok is True
    assert len(boss_calls) == 100
    assert boss_calls[0] == (1, 0, 9000)
    assert boss_calls[1] == (2, 0, 8900)
    assert len(harness.calls) == 1
    call = harness.calls[0]
    assert call["final_hp"] == 1
    assert call["stamina_cost"] == DEFAULT_CONFIG['体力消耗']['连续爬塔']
    assert call['operation_id'] == 'tower-continuous:m100:u1:100'
    assert call["expected_player"]["user_stamina"] == 80
    assert "已分" not in msg  # 无多余提示破坏文本
    assert sent[0][2] == ["floor-100"]


def test_continuous_challenge_inventory_full_keeps_hp_untouched(harness, monkeypatch):
    harness.status = "inventory_full"
    attr_template = {"属性": {"user_id": "u1", "exp": 18000, "max_hp": 9000, "max_mp": 10000, "current_hp": 9000, "current_mp": 5000}}
    monkeypatch.setattr(
        "nonebot_plugin_xiuxian_2.features.combat_settlement.engine.get_players_attributes",
        lambda uid: attr_template,
    )
    sent = []

    async def fake_boss_fight(uid, boss, **kwargs):
        return [f"floor-{boss['floor']}"], "群友赢了", boss, [{"u1": {"user_id": "u1", "hp": 100, "mp": 2000, "hp_multiplier": 1, "mp_multiplier": 1}}]

    async def fake_send(*args, **kwargs):
        sent.append(args)

    monkeypatch.setattr(tb, "Boss_fight", fake_boss_fight)
    monkeypatch.setattr(commands, "send_msg_handler", fake_send)

    ok, msg = asyncio.run(_challenge('mfull', floors=5))
    assert ok is False
    assert "背包容量不足" in msg
    assert len(harness.calls) == 1
    assert harness.calls[0]["expected_player"]["hp"] == 9000
    assert sent == []


def test_buffed_floor_transition_preserves_first_snapshot_and_reloads_in_stages(harness, monkeypatch):
    template = {'属性': {'exp': 1000, 'max_hp': 1000, 'max_mp': 1150, 'current_hp': 289, 'current_mp': 459},
                'vitality_factors': (1.5, 1.15, 1.2, 100)}
    monkeypatch.setattr('nonebot_plugin_xiuxian_2.features.combat_settlement.engine.get_players_attributes', lambda uid: template)
    starts = []

    async def fight(uid, boss, **kwargs):
        attr = kwargs['player_data']['属性']
        starts.append((attr['current_hp'], attr['current_mp']))
        # 存档为 103 和 100。读档气血 154.5 → 154 → 184.8 → 184，再加 100 炼体。
        return [], '群友赢了', boss, [{uid: {'user_id': uid, 'hp': 207, 'mp': 115, 'hp_multiplier': 2, 'mp_multiplier': 1.15}}]

    monkeypatch.setattr(tb, 'Boss_fight', fight)
    asyncio.run(tb.TowerBattle()._continuous_challenge(SimpleNamespace(self_id='bot'), SimpleNamespace(id='fx'), _user_info(), 1, 2))
    assert starts == [(289, 459), (284, 115)]
    assert harness.calls[0]['final_hp'] == 103
    assert harness.calls[0]['final_mp'] == 100


def test_continuous_admin_exemption_and_insufficient_stamina(harness, monkeypatch):
    monkeypatch.setattr(tb, 'ADMIN_IDS', {'admin'})
    monkeypatch.setattr('nonebot_plugin_xiuxian_2.adapters.nonebot.player_checks.get_user_profile',
                        lambda uid: {'hp': 9000, 'mp': 4500, 'user_stamina': 0})
    monkeypatch.setattr('nonebot_plugin_xiuxian_2.features.combat_settlement.engine.get_players_attributes',
                        lambda uid: {'属性': {'current_hp': 9000, 'current_mp': 4500}})

    async def fight(uid, boss, **kwargs):
        return [], 'Boss赢了', boss, [{uid: {'user_id': uid, 'hp': 1, 'mp': 10}}]

    monkeypatch.setattr(tb, 'Boss_fight', fight)
    battle = tb.TowerBattle()
    bot = SimpleNamespace(self_id='bot')
    regular = SimpleNamespace(id='no', get_user_id=lambda: 'regular')
    admin = SimpleNamespace(id='yes', get_user_id=lambda: 'admin')
    ok, text, nodes = asyncio.run(battle._continuous_challenge(bot, regular, _user_info(), 1, 1))
    assert nodes is None
    assert not ok and '体力' in text and not harness.calls
    ok, text, nodes = asyncio.run(battle._continuous_challenge(bot, admin, _user_info(), 1, 1))
    assert nodes == []
    assert not ok and '第1层挑战失败' in text
    assert harness.calls[0]['stamina_cost'] == 0
