"""副本战报随已结算的探索冻结身份和参与者。"""

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from nonebot.exception import FinishedException

from nonebot_plugin_xiuxian_2.adapters.nonebot import battle_report_delivery, player_checks
from nonebot_plugin_xiuxian_2.features.battle_report.application import BattleReportApplication
from nonebot_plugin_xiuxian_2.features.battle_report.migrations import MIGRATIONS
from nonebot_plugin_xiuxian_2.features.dungeon.presentation import dungeon_commands as commands
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from tests.test_dungeon_explore_writes import exploration, snapshot


@pytest.fixture
def dungeon(exploration, monkeypatch):
    with DatabaseUnitOfWork(exploration.player) as uow:
        for migration in MIGRATIONS:
            migration.apply(uow)
        uow.execute("INSERT INTO teams VALUES('party','u','[\"u\",\"v\"]',1)")
    plan = exploration.plan
    plan["team"] = {"team_id": "party", "leader": "u", "members": ["u", "v"], "version": 1}
    plan["members"].append({"user_id": "v", "expected": {"hp": 60, "mp": 20, "stone": 200, "exp": 800, "cd_type": 0}})
    plan["response"] = {"message": "战斗结算", "battle_messages": ["队员出剑"]}
    reports = BattleReportApplication(exploration.player)
    monkeypatch.setattr(battle_report_delivery, "_report_application", reports)
    monkeypatch.setattr(commands, "dungeon_application", exploration.app)
    bot = SimpleNamespace(self_id="bot")
    monkeypatch.setattr(commands, "assign_bot", AsyncMock(return_value=(bot, None)))
    monkeypatch.setattr(commands, "send_msg_handler", AsyncMock())
    summary = AsyncMock()
    monkeypatch.setattr(commands, "handle_send", summary)

    def invoke(**ids):
        event = SimpleNamespace(user_id="platform", get_user_id=lambda: "platform", **ids)
        check = Mock(side_effect=[(True, {"user_id": "u"}, ""), (True, {"user_id": "switched"}, "")])
        monkeypatch.setattr(commands, "check_user", check)
        monkeypatch.setattr(player_checks, "check_user", check)
        summary.reset_mock()
        with pytest.raises(FinishedException):
            asyncio.run(commands.handle_explore_dungeon(bot, event))
        summary.assert_awaited_once()
        return summary.await_args.args[2]

    return SimpleNamespace(**vars(exploration), reports=reports, invoke=invoke)


def _prepare_report(dungeon):
    op = "dungeon-explore:qq-42:u"
    app = dungeon.app
    assert app.prepare_intent(operation_id=op, user_id="u", intent={"seed": "fixed"})["phase"] == "intent"
    assert app.prepare_resolution(operation_id=op, user_id="u", plan=dungeon.plan)["phase"] == "prepared"
    summary = dungeon.invoke(message_id=" \t", id="qq-42")
    assert app.replay(operation_id=op, user_id="u")["result_status"] == "applied"
    return summary


def test_prepared_and_replayed_reports_keep_settled_identity_and_team(dungeon):
    summary = _prepare_report(dungeon)
    report, = dungeon.reports.list_reports("u", gameplay="dungeon").data["reports"]
    rid = report["report_id"]
    assert report["owner_user_id"] == "u" and rid in summary
    assert dungeon.reports.read("v", rid).data["nodes"][0]["content"] == "队员出剑"
    with DatabaseUnitOfWork(dungeon.player, immediate=True) as uow:
        uow.execute("UPDATE teams SET members='[\"u\",\"newcomer\"]', version=2")
    before = snapshot(dungeon)
    commands.send_msg_handler.reset_mock()
    assert dungeon.invoke(message_id="qq-42", id="different") == summary
    assert snapshot(dungeon) == before
    commands.send_msg_handler.assert_awaited_once()
    assert commands.send_msg_handler.await_args.args[2] == ["队员出剑"]
    assert dungeon.reports.list_reports("u").data["count"] == 1
    assert dungeon.reports.read("v", rid).ok
    for outsider in ("platform", "switched", "newcomer"):
        assert dungeon.reports.read(outsider, rid).reason == "battle_report_forbidden"
    with DatabaseUnitOfWork(dungeon.player, read_only=True) as uow:
        assert uow.query_all("SELECT operation_id FROM battle_report_operations") == [
            {"operation_id": "battle-report:dungeon:u:dungeon-explore:qq-42:u"}
        ]


def test_prepared_receipt_only_grants_access_to_settled_team_members(dungeon):
    dungeon.plan["members"] = dungeon.plan["members"][:1]
    dungeon.plan["response"]["participants"] = ["v"]
    summary = _prepare_report(dungeon)
    rid = dungeon.reports.read("u", "最新").data["report_id"]
    assert rid in summary
    assert dungeon.reports.read("v", rid).reason == "battle_report_forbidden"


@pytest.mark.parametrize("pruned", [False, True])
def test_replay_cannot_restore_expired_or_pruned_reports(dungeon, pruned):
    _prepare_report(dungeon)
    with DatabaseUnitOfWork(dungeon.player, immediate=True) as uow:
        uow.execute("UPDATE battle_reports SET expires_at=0")
    if pruned:
        assert dungeon.reports.prune().data["deleted"] == 1
    before = snapshot(dungeon)
    commands.send_msg_handler.reset_mock()
    assert dungeon.invoke(message_id="qq-42") == "战斗结算"
    commands.send_msg_handler.assert_not_awaited()
    assert snapshot(dungeon) == before
    for viewer in ("u", "v"):
        assert dungeon.reports.list_reports(viewer).data["count"] == 0


def test_legacy_receipt_does_not_grant_access_from_live_team_or_message(dungeon):
    response = {"message": "历史摘要", "battle_messages": ["历史战报"], "participants": ["v"]}
    with DatabaseUnitOfWork(dungeon.game, immediate=True) as uow:
        uow.execute(
            "INSERT INTO dungeon_explore_operations(operation_id,request_identity,phase,prepared_json,"
            "result_status,result_json,current_layer,dungeon_status,created_at,updated_at) "
            "VALUES(?,?,'completed',?,'applied',?,1,'exploring','2026-11-20','2026-11-20')",
            ("dungeon-explore:legacy:u", json.dumps({"action": "explore", "user_id": "u"}),
             "{}", json.dumps(response)),
        )
    assert dungeon.invoke(message_id="legacy") == "历史摘要"
    commands.send_msg_handler.assert_not_awaited()
    for viewer in ("u", "v"):
        assert dungeon.reports.list_reports(viewer).data["count"] == 0


def test_missing_message_ids_use_unique_settlement_operation_for_each_report(dungeon, monkeypatch):
    ids = ("generated-a", "generated-b")
    monkeypatch.setattr(commands, "dungeon_ids", SimpleNamespace(new_id=Mock(side_effect=ids)))
    encounter = {"type": "monster", "monster_data": [{"name": "妖兽"}], "description": "遭遇妖兽"}
    monkeypatch.setattr(commands, "_dungeon_manager", lambda: SimpleNamespace(trigger_event=lambda *a, **kw: encounter))
    monkeypatch.setattr(commands, "pve_fight", AsyncMock(return_value=(["妖兽来袭"], 1, [])))
    members = dungeon.plan["members"]
    for member in members:
        member.update(level="练气境初期", items=[], stone_delta=0, exp_delta=0)
    players = {uid: {"attributes": {"属性": {"气血": 60}}} for uid in ("u", "v")}
    intent = {
        "seed_version": commands.DUNGEON_EXPLORE_RNG_VERSION,
        "seeds": {"encounter": "e", "battle": "b", "reward": "r"},
        "expected_status": dungeon.plan["expected_status"], "dungeon": {},
        "team": dungeon.plan["team"], "members": members, "battle_inputs": {"players": players},
        "level_ratios": {}, "attack_buffs": {}, "inventory": {"u": {}, "v": {}},
    }
    for index, key in enumerate(ids):
        op = f"dungeon-explore:{key}:u"
        intent["expected_status"].update(current_layer=index, dungeon_status="exploring" if index else "not_started")
        assert dungeon.app.prepare_intent(operation_id=op, user_id="u", intent=intent)["phase"] == "intent"
        summary = dungeon.invoke(message_id="", id=" ") if index else dungeon.invoke()
        assert dungeon.app.replay(operation_id=op, user_id="u")["result_status"] == "applied"
        assert dungeon.reports.read("v", "最新").data["report_id"] in summary
    assert dungeon.reports.list_reports("u").data["count"] == 2
