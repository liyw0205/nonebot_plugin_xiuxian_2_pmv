from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
from types import SimpleNamespace
from unittest.mock import Mock
from zoneinfo import ZoneInfo

import pytest

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.compatibility.sign_in_effects import LegacySignInEffects
from nonebot_plugin_xiuxian_2.features.admin.command_control_application import AdminCommandControlApplication
from nonebot_plugin_xiuxian_2.features.admin.command_control_repository import AdminCommandControlRepository
from nonebot_plugin_xiuxian_2.features.daily.availability import DailyAvailabilityReader
from nonebot_plugin_xiuxian_2.features.daily.source_events import validate_source_event
from nonebot_plugin_xiuxian_2.features.sign_in.application import SignInApplication
from nonebot_plugin_xiuxian_2.features.sign_in.application_effects import SignInApplicationEffects
from nonebot_plugin_xiuxian_2.features.sign_in.migrations import (
    apply_sign_in, apply_sign_in_makeup_source, apply_sign_in_statistics, apply_sign_in_tasks,
)
from nonebot_plugin_xiuxian_2.features.sign_in.statistics import SignInStatisticsRepository
from nonebot_plugin_xiuxian_2.features.sign_in.task_effects import ApplicationSignInTaskEffects
from nonebot_plugin_xiuxian_2.features.sign_in.tasks import SignInTaskRepository
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.plugin import apply_platform_schema
from tests.test_daily_history_evidence import DAY, MOMENT, history_context, rows as history_rows


@pytest.fixture
def sign_context(history_context):
    context = history_context
    with DatabaseUnitOfWork(context.game, immediate=True) as uow:
        uow.execute("ALTER TABLE user_xiuxian ADD COLUMN is_sign INTEGER DEFAULT 0")
        uow.execute("ALTER TABLE user_xiuxian ADD COLUMN stone INTEGER DEFAULT 100")
        uow.execute("ALTER TABLE user_xiuxian ADD COLUMN user_name TEXT DEFAULT 'fixture'")
        for migration in (apply_platform_schema, apply_sign_in, apply_sign_in_makeup_source,
                          apply_sign_in_statistics, apply_sign_in_tasks):
            migration(uow)
    context.clock = SimpleNamespace(now=lambda: MOMENT)
    context.capture.availability_reader = lambda uow, namespace: dict(work=True, sect=True, map=True)
    context.sign = SignInApplication(
        context.game, history_capture=context.capture, clock=context.clock,
        random_source=SimpleNamespace(randint=lambda lower, upper: lower), lower_limit=10, upper_limit=10,
    )
    return context


def game_rows(context, table):
    with DatabaseUnitOfWork(context.game, read_only=True) as uow:
        return uow.query_all(f"SELECT * FROM {table}")


def test_sign_in_records_three_qualifications_without_completing_other_tasks(sign_context):
    context = sign_context
    assert context.sign.claim(user_id="u", operation_id="sign").ok
    before = history_rows(context)
    assert len(before) == 3
    assert all((row["eligibility"], row["progress"], row["claimed"]) == ("true", 0, 0)
               for row in before.values())
    assert context.sign.claim(user_id="u", operation_id="sign").replayed
    assert context.sign.claim(user_id="u", operation_id="another").code == "already_signed"
    assert history_rows(context) == before
    assert game_rows(context, "user_xiuxian")[0]["stone"] == 110
    assert game_rows(context, "domain_outbox")[0]["status"] == "sent"
    with DatabaseUnitOfWork(context.player, read_only=True) as uow:
        assert uow.query_one("SELECT daily_progress FROM xiuxian_tasks")["daily_progress"] == "{}"
        assert uow.query_one("SELECT COUNT(*) AS n FROM daily_history_projection_receipts")["n"] == 1


@pytest.mark.parametrize("defect", ["ignored", "conflict"])
def test_source_outbox_rejection_rolls_back_main_sign_in(sign_context, defect):
    context = sign_context
    with DatabaseUnitOfWork(context.game, immediate=True) as uow:
        if defect == "ignored":
            uow.execute("CREATE TRIGGER reject_source BEFORE INSERT ON domain_outbox BEGIN SELECT RAISE(IGNORE); END")
        else:
            context.sign.outbox.append(uow, event_id="sign:sign_in.claim", aggregate_type="sign_in",
                                       aggregate_id="u", event_type="sign_in.effects", payload={"conflict": True})
    before = game_rows(context, "domain_outbox")
    with pytest.raises(DomainError) as failure:
        context.sign.claim(user_id="u", operation_id="sign")
    assert failure.value.code == ("source_outbox_write_rejected" if defect == "ignored" else "source_evidence_conflict")
    assert game_rows(context, "user_xiuxian")[0]["stone"] == 100
    assert game_rows(context, "user_xiuxian")[0]["is_sign"] == 0
    assert game_rows(context, "domain_outbox") == before
    assert not game_rows(context, "sign_in_operations")
    assert not game_rows(context, "sign_in_daily")
    assert not game_rows(context, "operation_ledger")
    assert not history_rows(context)


@pytest.mark.parametrize("stage", ["history", "mark_sent"])
def test_restart_recovers_original_day_without_duplicate_assets_or_projections(sign_context, stage):
    context = sign_context
    lottery = SimpleNamespace(settle=Mock(return_value=SimpleNamespace(
        status="applied", lottery_number=None, prize_tier=None,
    )))
    context.sign.effects = SignInApplicationEffects(
        context.game, lottery=lottery, clock=context.clock,
        statistics=SignInStatisticsRepository(context.game),
        tasks=ApplicationSignInTaskEffects(SignInTaskRepository(context.game), context.clock),
    )
    database = context.player if stage == "history" else context.game
    with DatabaseUnitOfWork(database, immediate=True) as uow:
        trigger = ("BEFORE INSERT ON daily_task_history WHEN NEW.task_key='daily_sect_task_complete'"
                   if stage == "history" else "BEFORE UPDATE ON domain_outbox WHEN NEW.status='sent'")
        uow.execute(f"CREATE TRIGGER reject_projection {trigger} BEGIN SELECT RAISE(IGNORE); END")
    first = context.sign.claim(user_id="u", operation_id="sign")
    assert first.ok and "稍后补偿" in first.message
    assert game_rows(context, "user_xiuxian")[0]["stone"] == 110
    assert game_rows(context, "domain_outbox")[0]["status"] == "pending"
    if stage == "history":
        assert not history_rows(context)
        with DatabaseUnitOfWork(context.player, read_only=True) as uow:
            assert uow.query_one("SELECT COUNT(*) AS n FROM daily_history_projection_receipts")["n"] == 0
    with DatabaseUnitOfWork(database, immediate=True) as uow:
        uow.execute("DROP TRIGGER reject_projection")
    context.clock.now = lambda: MOMENT + timedelta(days=1)
    restarted = SignInApplication(context.game, history_capture=context.capture, clock=context.clock,
                                  effects=context.sign.effects, lower_limit=10, upper_limit=10)
    assert restarted.claim(user_id="u", operation_id="sign").replayed
    before = history_rows(context)
    assert len(before) == 3 and all(row["period"] == DAY for row in before.values())
    assert restarted.claim(user_id="u", operation_id="sign").replayed
    assert history_rows(context) == before
    assert game_rows(context, "user_xiuxian")[0]["stone"] == 110
    assert game_rows(context, "domain_outbox")[0]["status"] == "sent"
    assert len(game_rows(context, "sign_in_statistics_events")) == 1
    assert len(game_rows(context, "sign_in_task_events")) == 1
    assert all(call.kwargs["occurred_at"] == MOMENT for call in lottery.settle.call_args_list)


def test_effect_retry_without_daily_capture_uses_original_occurrence_time(sign_context):
    context = sign_context
    context.sign.history_capture = None
    current = [MOMENT]
    context.clock.now = lambda: current[0]
    lottery = SimpleNamespace(settle=Mock(side_effect=[
        RuntimeError("temporary lottery failure"),
        SimpleNamespace(status="applied", lottery_number=None, prize_tier=None),
        SimpleNamespace(status="applied", lottery_number=None, prize_tier=None),
    ]))
    context.sign.effects = SignInApplicationEffects(
        context.game, lottery=lottery, clock=context.clock,
        statistics=SignInStatisticsRepository(context.game),
        tasks=ApplicationSignInTaskEffects(SignInTaskRepository(context.game), context.clock),
    )

    first = context.sign.claim(user_id="u", operation_id="sign-cross-day")
    assert first.ok and "稍后补偿" in first.message
    frozen_payload = game_rows(context, "domain_outbox")[0]["payload_json"]
    current[0] = MOMENT + timedelta(days=1)
    assert context.sign.reset_daily_flags(current[0].date()).succeeded
    assert context.sign.claim(user_id="u", operation_id="sign-next-day").ok
    before_replay = game_rows(context, "user_xiuxian")
    replay = context.sign.claim(user_id="u", operation_id="sign-cross-day")

    assert replay.replayed
    original_calls = [call for call in lottery.settle.call_args_list
                      if call.kwargs["operation_id"] == "lottery:sign-cross-day"]
    assert [call.kwargs["business_date"] for call in original_calls] == [DAY, DAY]
    assert [call.kwargs["occurred_at"] for call in original_calls] == [MOMENT, MOMENT]
    statistics = {row["operation_id"]: row for row in game_rows(context, "sign_in_statistics_events")}
    events = {row["operation_id"]: row for row in game_rows(context, "sign_in_task_events")}
    assert statistics["statistics:sign-cross-day"]["created_at"] == MOMENT.isoformat()
    assert events["sign-cross-day"]["occurred_at"] == MOMENT.isoformat()
    task = game_rows(context, "sign_in_task_projection")[0]
    assert (task["daily_period"], task["daily_progress"], task["weekly_progress"]) == (
        current[0].date().isoformat(), 1, 2,
    )
    assert game_rows(context, "user_xiuxian") == before_replay
    outbox = {row["event_id"]: row for row in game_rows(context, "domain_outbox")}
    assert outbox["sign-cross-day:sign_in.claim"]["status"] == "sent"
    assert outbox["sign-cross-day:sign_in.claim"]["payload_json"] == frozen_payload


@pytest.mark.parametrize("clock_zone,capture_before,capture_after", [
    (ZoneInfo("Asia/Shanghai"), False, False),
    (timezone.utc, False, False),
    (timezone.utc, True, True),
    (timezone.utc, False, True),
])
def test_legacy_sign_receipt_replays_effects_at_original_business_time(
    sign_context, clock_zone, capture_before, capture_after,
):
    context = sign_context
    context.sign.history_capture = context.capture if capture_before else None
    now = datetime(2026, 12, 16, 12, tzinfo=clock_zone)
    context.clock.now = lambda: now
    lottery = SimpleNamespace(settle=Mock(side_effect=[
        RuntimeError("temporary lottery failure"),
        SimpleNamespace(status="applied", lottery_number=None, prize_tier=None),
        SimpleNamespace(status="duplicate", lottery_number=None, prize_tier=None),
    ]))
    effects = SignInApplicationEffects(
        context.game, lottery=lottery, clock=context.clock,
        statistics=SignInStatisticsRepository(context.game),
        tasks=ApplicationSignInTaskEffects(SignInTaskRepository(context.game), context.clock),
    )
    context.sign.effects = effects
    with DatabaseUnitOfWork(context.game, immediate=True) as uow:
        uow.execute(
            "INSERT INTO sign_in_operations(operation_id,user_id,stone,created_at) "
            "VALUES(?,?,?,?)",
            ("legacy-sign", "u", 10, "2026-12-13 16:30:00"),
        )
    before = game_rows(context, "user_xiuxian")
    receipt = game_rows(context, "sign_in_operations")

    first = context.sign.claim(user_id="u", operation_id="legacy-sign")
    assert first.replayed and "稍后补偿" in first.message
    outbox = game_rows(context, "domain_outbox")[0]
    assert outbox["status"] == "pending"
    frozen_payload = outbox["payload_json"]
    occurred_at = datetime(2026, 12, 13, 16, 30, tzinfo=timezone.utc)
    assert json.loads(frozen_payload)["occurred_at"] == occurred_at.astimezone(clock_zone).isoformat()
    assert "daily_evidence" not in json.loads(frozen_payload)
    first_moment = occurred_at.astimezone(ZoneInfo("Asia/Shanghai") if capture_before else clock_zone)
    assert lottery.settle.call_args.kwargs["business_date"] == first_moment.date().isoformat()

    context.clock.now = lambda: now + timedelta(days=1)
    restarted = SignInApplication(
        context.game, history_capture=context.capture if capture_after else None,
        clock=context.clock, effects=effects, lower_limit=10, upper_limit=10,
    )
    assert restarted.claim(user_id="u", operation_id="legacy-sign").replayed
    assert restarted.claim(user_id="u", operation_id="legacy-sign").replayed
    expected = occurred_at.astimezone(ZoneInfo("Asia/Shanghai") if capture_after else clock_zone)
    for call in lottery.settle.call_args_list[1:]:
        assert call.kwargs["business_date"] == expected.date().isoformat()
        assert call.kwargs["occurred_at"].isoformat() == expected.isoformat()
        assert call.kwargs["operation_id"] == "lottery:legacy-sign"
    assert len(game_rows(context, "sign_in_statistics_events")) == 1
    assert game_rows(context, "sign_in_statistics_events")[0]["created_at"] == expected.isoformat()
    assert len(game_rows(context, "sign_in_task_events")) == 1
    assert game_rows(context, "sign_in_task_events")[0]["occurred_at"] == expected.isoformat()
    task = game_rows(context, "sign_in_task_projection")[0]
    week = expected.isocalendar()
    assert (task["daily_period"], task["weekly_period"], task["daily_progress"], task["weekly_progress"]) == (
        expected.date().isoformat(), f"{week.year}-W{week.week:02d}", 1, 1,
    )
    outbox = game_rows(context, "domain_outbox")[0]
    assert outbox["status"] == "sent"
    assert outbox["payload_json"] == frozen_payload
    assert game_rows(context, "user_xiuxian") == before
    assert game_rows(context, "sign_in_operations") == receipt
    assert not game_rows(context, "sign_in_daily")
    with DatabaseUnitOfWork(context.player, read_only=True) as uow:
        assert not uow.query_all("SELECT * FROM daily_task_history")
        assert not uow.query_all("SELECT * FROM daily_history_projection_receipts")


def test_legacy_sign_receipt_with_unknown_owner_is_rejected(sign_context):
    context = sign_context
    with DatabaseUnitOfWork(context.game, immediate=True) as uow:
        uow.execute(
            "INSERT INTO sign_in_operations(operation_id,user_id,stone) VALUES(?,?,?)",
            ("legacy-other-owner", "u", 10),
        )

    with pytest.raises(DomainError) as failure:
        context.sign.claim(user_id="other", operation_id="legacy-other-owner")

    assert failure.value.details == {
        "reason": "operation_conflict", "subject": "operation",
    }
    assert not game_rows(context, "operation_ledger")
    assert not game_rows(context, "domain_outbox")


def test_legacy_sign_receipt_without_occurrence_time_does_not_invent_effect_date(sign_context):
    context = sign_context
    context.sign.history_capture = None
    effects = Mock()
    context.sign.effects = effects
    with DatabaseUnitOfWork(context.game, immediate=True) as uow:
        uow.execute(
            "INSERT INTO sign_in_operations(operation_id,user_id,stone,created_at) "
            "VALUES(?,?,?,NULL)",
            ("legacy-unknown-time", "u", 10),
        )

    replay = context.sign.claim(user_id="u", operation_id="legacy-unknown-time")
    repeated = context.sign.claim(user_id="u", operation_id="legacy-unknown-time")

    assert replay.replayed
    assert replay.data["effects_pending"] == {
        "reason": "sign_in_effect_time_unavailable", "subject": "legacy_receipt",
    }
    assert "缺少可核实的发生时间" in replay.message
    assert repeated.replayed
    assert "缺少可核实的发生时间" in repeated.message
    effects.on_signed.assert_not_called()
    assert not game_rows(context, "domain_outbox")


def test_daily_evidence_rejects_legacy_effects_without_replay_safe_projections(sign_context):
    context = sign_context
    lottery = SimpleNamespace(settle=Mock(return_value=SimpleNamespace(
        status="applied", lottery_number=None, prize_tier=None,
    )))
    context.sign.effects = LegacySignInEffects(
        context.game, lottery_service=lottery, clock=context.clock,
    )

    result = context.sign.claim(user_id="u", operation_id="sign-legacy-effects")

    assert result.ok and "稍后补偿" in result.message
    assert len(history_rows(context)) == 3
    assert game_rows(context, "domain_outbox")[0]["status"] == "pending"


def test_legacy_success_and_makeup_do_not_invent_new_daily_qualifications(sign_context):
    context = sign_context
    context.sign.history_capture = None
    assert context.sign.claim(user_id="u", operation_id="legacy").ok
    context.sign.history_capture = context.capture
    assert context.sign.claim(user_id="u", operation_id="legacy").replayed
    assert context.sign.makeup(user_id="u", operation_id="makeup", business_date="2026-12-07", cost=1).ok
    assert not history_rows(context)
    assert not game_rows(context, "domain_outbox")


@pytest.mark.parametrize("field,value", [
    ("event_id", "other"), ("event_type", "other"), ("aggregate_type", "player"),
    ("aggregate_id", "other"), ("user_id", "other"), ("operation_id", "other"),
    ("occurred_at", (MOMENT + timedelta(days=1)).isoformat()), ("namespace", "other"),
])
def test_source_identity_and_original_time_are_checked_before_projection(sign_context, field, value):
    context = sign_context
    context.sign.claim(user_id="u", operation_id="sign")
    record = deepcopy(game_rows(context, "domain_outbox")[0])
    record["payload"] = json.loads(record.pop("payload_json"))
    assert validate_source_event(record, namespace="server") is not None
    before = history_rows(context)
    if field == "namespace":
        record["payload"]["daily_evidence"][field] = value
    elif field in ("user_id", "operation_id", "occurred_at"):
        record["payload"][field] = value
    else:
        record[field] = value
    with pytest.raises(DomainError):
        context.sign.reconcile_outbox_event(record)
    assert history_rows(context) == before


@pytest.mark.parametrize("case,expected", [
    ("ready", True), ("disabled", False), ("flag_off", None), ("missing_feature", None),
    ("missing_service", None), ("missing_settlement", None), ("missing_entry", None),
    ("invalid_registry", None), ("wrong_namespace", None),
])
def test_availability_is_pure_read_and_distinguishes_false_from_unknown(tmp_path, history_context, case, expected):
    path = tmp_path / "command_disable.json"
    repository = AdminCommandControlRepository(path)
    control = AdminCommandControlApplication(repository)
    registry = {"悬赏令": "work", "宗门任务接取": "sect", "接取委托": "map"}
    if case == "missing_entry":
        registry.pop("悬赏令")
    control.sync_command_registry(registry)
    if case == "disabled":
        control.set_command_disabled("悬赏令", disabled=True)
    if case == "invalid_registry":
        control.read_entries = Mock(side_effect=ValueError("invalid registry"))
    features = [SimpleNamespace(key=key) for key in ("work", "sect", "map") if not (key == "work" and case == "missing_feature")]
    service = SimpleNamespace(claim=lambda: None, settlement_application=object())
    if case == "missing_settlement":
        service.settlement_application = None
    context = SimpleNamespace(
        registry=SimpleNamespace(features=features),
        settings=dict(work_claim_enabled=case != "flag_off", sect_enabled=True, map_enabled=True),
        services=dict(work=None if case == "missing_service" else service,
                      sect=SimpleNamespace(settle_task=lambda: None), map=SimpleNamespace(mission_claim=lambda: None)),
    )
    before = path.read_bytes()
    with DatabaseUnitOfWork(history_context.game, read_only=True) as uow:
        result = DailyAvailabilityReader(context, control)(uow, "other" if case == "wrong_namespace" else "server")
    assert result["work"] is expected
    assert path.read_bytes() == before


def test_missing_command_registry_is_not_created_by_availability(tmp_path, history_context):
    path = tmp_path / "absent.json"
    context = SimpleNamespace(registry=None, settings={}, services={})
    reader = DailyAvailabilityReader(context, AdminCommandControlApplication(AdminCommandControlRepository(path)))
    with DatabaseUnitOfWork(history_context.game, read_only=True) as uow:
        assert reader(uow, "server") == dict(work=None, sect=None, map=None)
    assert not path.exists()
