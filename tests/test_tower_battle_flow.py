from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from nonebot_plugin_xiuxian_2.features.tower.presentation import tower_battle as tb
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
    monkeypatch.setattr(tb, "tower_application", app)
    monkeypatch.setattr(tb.tower_limit, "get_user_tower_info", lambda uid: {"current_floor": 1, "max_floor": 4, "score": 0})
    monkeypatch.setattr(tb, "_sql_message", lambda: SimpleNamespace(get_user_info_with_id=lambda uid: {"hp": 9000, "mp": 4500, "user_stamina": 80}))
    monkeypatch.setattr(tb, "UserBuffDate", lambda uid: SimpleNamespace(get_user_sub_buff_data=lambda: {}))
    monkeypatch.setattr(tb, "update_statistics_value", lambda *a, **kw: None)
    monkeypatch.setattr(tb.TowerBattle, "_select_random_item", lambda self, level, rng: (None, "无"))
    return app


def test_single_challenge_settles_before_sending_and_tolerates_send_error(harness, monkeypatch):
    order = harness.events

    async def fake_boss_fight(*args, **kwargs):
        return ["node"], "群友赢了", args[1], [{"u1": {"user_id": "u1", "hp": 8000, "mp": 3000, "hp_multiplier": 1, "mp_multiplier": 1}}]

    async def fail_send(*args, **kwargs):
        order.append("send")
        raise RuntimeError("风控")

    monkeypatch.setattr(tb, "Boss_fight", fake_boss_fight)
    monkeypatch.setattr(tb, "send_msg_handler", fail_send)

    ok, msg = asyncio.run(tb.TowerBattle()._single_challenge(SimpleNamespace(self_id="bot"), SimpleNamespace(message_id="m1"), _user_info(), {"name": "九寒", "floor": 5}))
    assert ok is True
    assert "成功通关" in msg
    assert order == ["settle", "send"]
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
    monkeypatch.setattr(tb, "send_msg_handler", fake_send)

    ok, msg = asyncio.run(tb.TowerBattle()._single_challenge(SimpleNamespace(self_id="bot"), SimpleNamespace(message_id="m2"), _user_info(), {"name": "九寒", "floor": 5}))
    assert ok is False
    assert "inventory_full" in msg
    assert sent == []
