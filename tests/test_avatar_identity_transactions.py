import asyncio
from datetime import datetime
import json
import sqlite3
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest

from nonebot_plugin_xiuxian_2.features.info.avatar_application import PlayerAvatarApplication
from nonebot_plugin_xiuxian_2.features.info.migrations import (
    apply_avatar_identity_player, apply_avatar_initialization_player,
)
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, request_hash
from tests.test_avatar_identity_service import context


@pytest.fixture
def identity(tmp_path, monkeypatch):
    import nonebot

    try:
        nonebot.get_driver()
    except ValueError:
        nonebot.init()
    from nonebot_plugin_xiuxian_2.adapters.nonebot import avatar_identity as adapter
    from nonebot_plugin_xiuxian_2.features.info.presentation import avatar as legacy

    database = tmp_path / "player.db"
    with DatabaseUnitOfWork(database) as uow:
        apply_avatar_identity_player(uow)
        apply_avatar_initialization_player(uow)
    application = PlayerAvatarApplication(database)
    monkeypatch.setattr(legacy, "_player_avatar_application_instance", application)
    monkeypatch.setattr(legacy, "get_user_profile", lambda user_id: {"user_id": "real"} if user_id == "real" else None)
    monkeypatch.setattr(legacy, "runtime_random", Mock(randint=Mock(return_value=10000001)))
    monkeypatch.setattr(legacy, "runtime_clock", Mock(now=Mock(return_value=datetime(2026, 12, 12))))
    return database, application, adapter.identity_service(), adapter


def rows(database, table):
    with DatabaseUnitOfWork(database, read_only=True) as uow:
        return uow.query_all(f"SELECT * FROM {table}")


def test_real_switch_restore_replay_and_unregistered_avatar(identity):
    database, application, service, _ = identity
    first = service.switch(context())
    assert "化身角色尚未创建" in first.content.plain
    assert application.get_active_user_id("real") == "10000001"
    assert service.switch(context()).content.plain == first.content.plain
    assert len(rows(database, "avatar_operation_receipts")) == 2
    assert "已切回本体" in service.switch(context(message_id="restore"), "返回").content.plain
    assert application.get_active_user_id("real") == "real"
    assert service.switch(context()).content.plain == first.content.plain
    assert application.get_active_user_id("real") == "real"
    assert rows(database, "avatar_initialization_plans") == []


@pytest.mark.parametrize("target,sql,reason,subject", [
    ("plan", "BEFORE INSERT ON avatar_initialization_plans", "avatar_plan_write_rejected", "avatar_initialization_plan"),
    ("identity", "BEFORE INSERT ON avatar", "avatar_identity_write_rejected", "avatar"),
    ("init_receipt", "BEFORE INSERT ON avatar_operation_receipts", "avatar_receipt_write_rejected", "receipt"),
    ("cleanup", "BEFORE DELETE ON avatar_initialization_plans", "avatar_plan_cleanup_rejected", "avatar_initialization_plan"),
    ("toggle_active", "BEFORE UPDATE OF active_id ON avatar", "avatar_active_write_rejected", "avatar"),
    ("toggle_receipt", "BEFORE INSERT ON avatar_operation_receipts", "avatar_receipt_write_rejected", "receipt"),
    ("restore_active", "BEFORE UPDATE OF active_id ON avatar", "avatar_active_write_rejected", "avatar"),
    ("restore_receipt", "BEFORE INSERT ON avatar_operation_receipts", "avatar_receipt_write_rejected", "receipt"),
])
@pytest.mark.parametrize("refusal", ["IGNORE", "ABORT"])
def test_refused_writes_roll_back_current_transaction_and_can_retry(identity, target, sql, reason, subject, refusal):
    database, application, service, _ = identity
    established = target.startswith(("toggle_", "restore_"))
    restoring = target.startswith("restore_")
    if established:
        service.switch(context(message_id="first"))
        if not restoring:
            service.switch(context(message_id="back"), "本体")
    before_active = application.get_active_user_id("real")
    before_receipts = rows(database, "avatar_operation_receipts")
    statement = "SELECT RAISE(IGNORE)" if refusal == "IGNORE" else "SELECT RAISE(ABORT, 'fixture refusal')"
    with DatabaseUnitOfWork(database) as uow:
        uow.execute(f"CREATE TRIGGER reject_write {sql} BEGIN {statement}; END")
    text = "本体" if restoring else ""
    if refusal == "ABORT":
        with pytest.raises(sqlite3.IntegrityError, match="fixture refusal"):
            service.switch(context(), text)
    else:
        result = service.switch(context(), text)
        assert (result.content.reason, result.content.subject) == (reason, subject)
    assert application.get_active_user_id("real") == before_active
    assert rows(database, "avatar_operation_receipts") == before_receipts
    if not established:
        assert rows(database, "avatar") == []
        plans = rows(database, "avatar_initialization_plans")
        assert len(plans) == (0 if target == "plan" else 1)
        if plans:
            assert (plans[0]["avatar_id"], plans[0]["create_time"]) == ("10000001", "2026-12-12 00:00:00")
    with DatabaseUnitOfWork(database) as uow:
        uow.execute("DROP TRIGGER reject_write")
    result = service.switch(context(), text)
    assert not result.content.reason
    assert application.get_active_user_id("real") == ("real" if restoring else "10000001")
    count = len(rows(database, "avatar_operation_receipts"))
    assert service.switch(context(), text).content.plain == result.content.plain
    assert len(rows(database, "avatar_operation_receipts")) == count


def test_legacy_success_and_rejection_receipts_keep_identity_and_reason(identity):
    database, application, service, _ = identity
    service.switch(context(message_id="first"))
    operation_id = "info:avatar-switch:historic:real"
    digest = request_hash({"action": "avatar_toggle", "user_id": "real"})
    with DatabaseUnitOfWork(database) as uow:
        uow.execute("INSERT INTO avatar_operation_receipts VALUES(?,?,?,?,?)", (
            operation_id, "avatar_toggle", digest,
            json.dumps({"status": "applied", "active_id": "10000001", "role": "avatar"}), "old",
        ))
    result = service.switch(context(message_id="historic"))
    assert "化身ID：10000001" in result.content.plain
    assert application.get_active_user_id("real") == "10000001"
    with DatabaseUnitOfWork(database) as uow:
        uow.execute("UPDATE avatar_operation_receipts SET result_json=? WHERE operation_id=? AND action=?", (
            json.dumps({"status": "rejected"}), operation_id, "avatar_toggle",
        ))
    result = service.switch(context(message_id="historic"))
    assert (result.content.reason, result.content.subject) == ("legacy_rejection", "receipt")
    with DatabaseUnitOfWork(database) as uow:
        uow.execute("UPDATE avatar_operation_receipts SET result_json=? WHERE operation_id=? AND action=?", (
            json.dumps({"status": "rejected", "reason": "avatar_missing", "subject": "avatar"}),
            operation_id, "avatar_toggle",
        ))
    result = service.switch(context(message_id="historic"))
    assert (result.content.reason, result.content.subject) == ("avatar_missing", "avatar")


def test_send_failure_does_not_undo_committed_switch_or_repeat_effect(identity):
    from nonebot.exception import FinishedException

    database, application, service, adapter = identity
    event = SimpleNamespace(user_id="different", message_id="message", event_id="event-real",
                            message_reference={"message_id": "reference-real"}, get_user_id=lambda: "real")
    bot = SimpleNamespace(adapter=SimpleNamespace(get_name=lambda: "fake"))
    args = SimpleNamespace(extract_plain_text=lambda: "")
    send = AsyncMock(side_effect=[RuntimeError("fixture delivery refusal"), None, None])
    with (
        patch.object(adapter, "identity_service", return_value=service),
        patch.object(adapter, "assign_bot", AsyncMock(return_value=(bot, None))),
        patch.object(adapter, "handle_send", send),
        patch("nonebot_plugin_xiuxian_2.adapters.nonebot.message_helpers.handle_send", send),
    ):
        asyncio.run(adapter.avatar_switch_cmd_(bot, event, args))
        assert application.get_active_user_id("real") == "10000001"
        assert len(rows(database, "avatar_operation_receipts")) == 2
        hint = send.await_args_list[1].args[2]
        assert "定位号" in hint and "查看当前状态" in hint
        assert "未扣费" not in hint and "未提交" not in hint
        with pytest.raises(FinishedException):
            asyncio.run(adapter.avatar_switch_cmd_(bot, event, args))
    assert application.get_active_user_id("real") == "10000001"
    assert len(rows(database, "avatar_operation_receipts")) == 2


def test_frozen_plan_survives_completion_failure_and_retry_uses_original_identity(identity):
    database, application, service, _ = identity
    repository = application.repository
    with patch.object(repository, "_record_receipt", side_effect=RuntimeError("fixture failure")):
        with pytest.raises(RuntimeError, match="fixture failure"):
            service.switch(context())
    plan = rows(database, "avatar_initialization_plans")[0]
    with patch.object(service.toggle.__globals__["runtime_random"], "randint", return_value=10000002):
        result = service.switch(context())
    assert "化身ID：10000001" in result.content.plain
    assert plan["avatar_id"] == "10000001"
    assert application.get_active_user_id("real") == "10000001"


@pytest.mark.parametrize("refusal", ["IGNORE", "ABORT"])
def test_first_toggle_failure_retains_committed_initialization_only(identity, refusal):
    database, application, service, _ = identity
    statement = "SELECT RAISE(IGNORE)" if refusal == "IGNORE" else "SELECT RAISE(ABORT, 'fixture refusal')"
    with DatabaseUnitOfWork(database) as uow:
        uow.execute("CREATE TRIGGER reject_toggle BEFORE INSERT ON avatar_operation_receipts "
                    f"WHEN NEW.action='avatar_toggle' BEGIN {statement}; END")
    if refusal == "ABORT":
        with pytest.raises(sqlite3.IntegrityError, match="fixture refusal"):
            service.switch(context())
    else:
        result = service.switch(context())
        assert (result.content.reason, result.content.subject) == ("avatar_receipt_write_rejected", "receipt")
    assert application.get_active_user_id("real") == "real"
    assert len(rows(database, "avatar")) == 1
    assert [row["action"] for row in rows(database, "avatar_operation_receipts")] == ["avatar_init"]
    assert rows(database, "avatar_initialization_plans") == []
    with DatabaseUnitOfWork(database) as uow:
        uow.execute("DROP TRIGGER reject_toggle")
    assert "化身ID：10000001" in service.switch(context()).content.plain
    assert len(rows(database, "avatar_operation_receipts")) == 2


def test_initialization_conflict_retry_is_bounded_and_keeps_subject(identity):
    _, application, service, _ = identity
    from nonebot_plugin_xiuxian_2.features.info.avatar_repository import AvatarStateResult

    with patch.object(application, "initialize", return_value=AvatarStateResult("avatar_id_conflict")) as initialize:
        result = service.switch(context())
    assert initialize.call_count == 16
    assert (result.content.reason, result.content.subject) == ("avatar_id_conflict", "avatar_id")
