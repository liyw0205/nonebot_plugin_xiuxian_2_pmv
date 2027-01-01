from __future__ import annotations

import pytest

from nonebot_plugin_xiuxian_2.features.lunhui.repository import LunhuiRepository


class FakeService:
    def __init__(self):
        self.calls = []

    def settle(self, *, operation_id, user_id, expected_level, root_key, **kwargs):
        self.calls.append({"operation_id": operation_id, "user_id": user_id,
                           "expected_level": expected_level, "root_key": root_key, **kwargs})
        return {"status": "applied"}

    def reset(self, *, operation_id, user_id, expected_level, expected_exp):
        self.calls.append({"op": operation_id, "user_id": user_id})
        return {"status": "applied"}

    def recall(self, *, operation_id, user_id, skill_type, expected_skill_id):
        self.calls.append({"op": operation_id, "user_id": user_id})
        return {"status": "applied"}


def _repo(tmp_path):
    repo = LunhuiRepository(tmp_path / "game.db", tmp_path / "player.db", tmp_path / "impart.db")
    fake = FakeService()
    repo._reset_service = repo._recall_service = repo._settle_service = fake
    return repo, fake


def test_settle_accepts_application_injected_user_id(tmp_path):
    repo, fake = _repo(tmp_path)
    # 应用层 execute 会把 user_id 注入 request 再传给仓储（_migrated_application.py）
    repo.execute("op-1", "U1", "settle", {
        "user_id": "U1", "expected_level": "江湖好手", "root_key": "1", "user_name": "小明",
    })
    assert fake.calls == [{"operation_id": "op-1", "user_id": "U1",
                           "expected_level": "江湖好手", "root_key": "1", "user_name": "小明"}]


def test_reset_and_recall_same_path(tmp_path):
    repo, fake = _repo(tmp_path)
    repo.execute("op-2", "U2", "reset", {"user_id": "U2", "expected_level": "江湖好手", "expected_exp": 1})
    repo.execute("op-3", "U3", "recall", {"user_id": "U3", "skill_type": "攻", "expected_skill_id": 5})
    assert [c["user_id"] for c in fake.calls] == ["U2", "U3"]


def test_payload_user_id_mismatch_is_overridden_by_argument(tmp_path):
    repo, fake = _repo(tmp_path)
    repo.execute("op-4", "REAL", "reset", {
        "user_id": "SPOOF", "expected_level": "江湖好手", "expected_exp": 0,
    })
    assert fake.calls[-1]["user_id"] == "REAL"
