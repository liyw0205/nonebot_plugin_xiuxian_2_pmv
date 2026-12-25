"""One sign-in group including real lottery, statistics and makeup effects."""

from contextlib import contextmanager
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import patch


MOMENT = datetime(2026, 11, 12, 8, 30)


def load_sign_in(context):
    import nonebot
    from nonebot_plugin_xiuxian_2.adapters.nonebot.commands import register_migrated_matchers
    from nonebot_plugin_xiuxian_2.features.base.presentation import base_commands
    from nonebot_plugin_xiuxian_2.features.sign_in.application import SignInApplication
    from nonebot_plugin_xiuxian_2.features.sign_in.application_effects import SignInApplicationEffects
    from nonebot_plugin_xiuxian_2.features.sign_in.lottery_application import LotteryApplication
    from nonebot_plugin_xiuxian_2.features.sign_in.migrations import (
        apply_lottery, apply_sign_in, apply_sign_in_daily, apply_sign_in_makeup_source,
        apply_sign_in_statistics, apply_sign_in_tasks,
    )
    from nonebot_plugin_xiuxian_2.features.sign_in.statistics import SignInStatisticsRepository
    from nonebot_plugin_xiuxian_2.features.sign_in.task_effects import ApplicationSignInTaskEffects
    from nonebot_plugin_xiuxian_2.features.sign_in.tasks import SignInTaskRepository
    from nonebot_plugin_xiuxian_2.infrastructure.config.main import XiuConfig
    from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
    from nonebot_plugin_xiuxian_2.plugin import apply_platform_schema

    database = context.paths.game_db
    with DatabaseUnitOfWork(database) as uow:
        for migration in (apply_platform_schema, apply_lottery, apply_sign_in,
                          apply_sign_in_daily, apply_sign_in_makeup_source,
                          apply_sign_in_statistics, apply_sign_in_tasks):
            migration(uow)
    clock = SimpleNamespace(now=lambda: MOMENT)
    rng = SimpleNamespace(randint=lambda lower, upper: lower)
    lottery = LotteryApplication(str(database), clock=clock,
                                 random_source=SimpleNamespace(randint=lambda lower, upper: 12345))
    effects = SignInApplicationEffects(database, lottery=lottery, clock=clock,
        statistics=SignInStatisticsRepository(str(database)),
        tasks=ApplicationSignInTaskEffects(SignInTaskRepository(database), clock))
    config = XiuConfig()
    context.services = dict(context.services or {})
    context.services["sign_in"] = SignInApplication(database, clock=clock, random_source=rng,
        lower_limit=config.sign_in_lingshi_lower_limit, upper_limit=config.sign_in_lingshi_upper_limit,
        makeup_cost=config.sign_in_makeup_cost, effects=effects)
    base_commands.configure_sign_in_application(context.services["sign_in"])
    register_migrated_matchers(nonebot.get_driver(), {"context": context})


def state(probe):
    queries = (
        "SELECT user_id,stone,is_sign FROM user_xiuxian WHERE user_id IN ('900001','900002') ORDER BY user_id",
        "SELECT operation_id,user_id,stone FROM sign_in_operations ORDER BY operation_id",
        "SELECT user_id,business_date,stone,operation_id,source FROM sign_in_daily ORDER BY user_id,business_date",
        "SELECT user_id,event_key,value FROM sign_in_statistics_projection ORDER BY user_id,event_key",
        "SELECT operation_id,user_id,event_key,created_at FROM sign_in_statistics_events ORDER BY operation_id",
        "SELECT operation_id,user_id FROM sign_in_task_events ORDER BY operation_id",
        "SELECT * FROM sign_in_task_projection ORDER BY user_id",
        "SELECT state_id,pool_amount FROM lottery_pool_state ORDER BY state_id",
        "SELECT operation_id,user_id,lottery_number,prize_amount FROM lottery_settlement_operations ORDER BY operation_id",
        "SELECT business_date,user_id,operation_id FROM lottery_participants ORDER BY business_date,user_id",
        "SELECT operation_id,user_id,prize_amount FROM lottery_winner_history ORDER BY id",
        "SELECT user_id,stone_delta,trace_id FROM economy_log WHERE source='lottery' ORDER BY id",
        "SELECT event_id,status,attempts FROM domain_outbox ORDER BY event_id",
        "SELECT operation_id,action,status FROM operation_ledger WHERE action LIKE 'sign_in.%' ORDER BY operation_id,action",
    )
    return tuple(probe.rows(probe.context.paths.game_db, query) for query in queries)


@contextmanager
def settings(probe):
    from nonebot_plugin_xiuxian_2.features.base.presentation import base_commands
    from nonebot_plugin_xiuxian_2.features.sign_in.clock import reset_sign_in_clock, set_sign_in_clock

    application = probe.context.services["sign_in"]
    for uid in ("900001", "900002"):
        probe.player(uid, stone=1_000_000, is_sign=0)
    token = set_sign_in_clock(application.clock)
    try:
        with patch.object(base_commands.sign_in_statistics_application, "_clock", application.clock):
            yield application
    finally:
        reset_sign_in_clock(token)


def register(case):
    for label, command, module_name, table in (
        ("statistics", "\u6211\u7684\u7b7e\u5230\u7edf\u8ba1", "statistics_view", "sign_in_statistics_events"),
        ("lottery", "\u9e3f\u8fd0", "lottery_application", "lottery_pool_state"),
    ):
        def read_refusal(command=command, module_name=module_name, table=table):
            async def run(probe):
                import importlib
                import re
                import sqlite3

                module = importlib.import_module("nonebot_plugin_xiuxian_2.features.sign_in." + module_name)
                base = module.DatabaseUnitOfWork

                class DenyRead(base):
                    def __enter__(self):
                        result = super().__enter__()
                        self.connection.set_authorizer(lambda action, subject, *_:
                            sqlite3.SQLITE_DENY if action == sqlite3.SQLITE_READ and subject == table else sqlite3.SQLITE_OK)
                        return result

                with settings(probe):
                    before = state(probe)
                    with patch.object(module, "DatabaseUnitOfWork", DenyRead):
                        reply = await probe.command(command, allow_exception=True)
                    probe.evidence.update(refused_reply=reply)
                    assert re.search(r"\u5b9a\u4f4d\u53f7\uff1a[0-9a-f]{12}", reply), reply
                    assert "prohibited" not in reply and state(probe) == before
                    assert await probe.command(command)
                    probe.evidence.update(real_authorizer_refusal=True, business_state_unchanged=True)
            return run
        case(f"sign-group-read-{label}", command, "SQLite authorizer denies real view read",
             "registered user with migrated sign-in tables", "explicit safe failure with logged reference; no asset changes",
             group="sign-in-group", outcome="recovery")(read_refusal())

    @case("sign-group-delivery-failure-replay", "\u4fee\u4ed9\u7b7e\u5230", "claim and makeup successful reply sender raises",
          "real business transaction and effects complete", "logged safe reference, committed assets and no duplicate reward on replay",
          group="sign-in-group", outcome="recovery")
    async def delivery(probe):
        import re
        from nonebot_plugin_xiuxian_2.adapters.nonebot import command_guard

        with settings(probe):
            gateway = probe.context.message_gateway
            original_send = gateway.send
            for index, command in enumerate(("\u4fee\u4ed9\u7b7e\u5230", "\u4fee\u4ed9\u8865\u7b7e")):
                text = command if index == 0 else command + " 1"
                delivered = []
                error = RuntimeError("private sender fixture detail")

                async def fail_first(context, plan):
                    delivered.append(plan)
                    if len(delivered) == 1:
                        raise error
                    return await original_send(context, plan)

                with patch.object(gateway, "send", side_effect=fail_first), patch.object(command_guard, "logger") as log:
                    reply = await probe.command(command, text, number=999600 + index, allow_exception=True)
                reference = re.search(r"\u5b9a\u4f4d\u53f7\uff1a([0-9a-f]{12})", reply)
                assert reference and "private sender" not in reply and "\u5df2\u64a4\u9500" not in reply, reply
                assert len(delivered) == 2
                log.opt.assert_called_once_with(exception=error)
                after = state(probe)
                assert after[-1][-1][-1] == "applied"
                assert "\u5df2\u7ecf\u5904\u7406" in await probe.command(command, text, number=999600 + index)
                assert state(probe) == after
            probe.evidence.update(committed_despite_delivery_failure=True, replay_unchanged=True)

    @case("sign-group-makeup-effect-and-unknown", "\u4fee\u4ed9\u8865\u7b7e", "statistics refusal and unknown post-commit error",
          "actual funded makeup and real statistics repository", "committed charge, visible compensation reason/reference, replay repairs statistics",
          group="sign-in-group", outcome="recovery")
    async def makeup_effect(probe):
        import re
        from nonebot_plugin_xiuxian_2.features.sign_in import application as module

        with settings(probe) as application:
            database = probe.context.paths.game_db
            probe.seed(database, "CREATE TRIGGER refuse_stat BEFORE INSERT ON sign_in_statistics_projection BEGIN SELECT RAISE(IGNORE); END")
            try:
                reply = await probe.command("\u8865\u7b7e", "\u8865\u7b7e 1", number=999610)
                from nonebot_plugin_xiuxian_2.core.player_reasons import reason_text
                assert "\u7a0d\u540e\u8865\u507f" in reply and reason_text("sign_statistics_write_rejected") in reply, reply
                assert not state(probe)[4]
            finally:
                probe.seed(database, "DROP TRIGGER refuse_stat")
            assert "\u5df2\u7ecf\u5904\u7406" in await probe.command("\u8865\u7b7e", "\u8865\u7b7e 1", number=999610)
            with patch.object(application.effects.statistics, "record", side_effect=RuntimeError("private effect fixture")), \
                    patch.object(module, "logger") as log:
                reply = await probe.command("\u8865\u7b7e", "\u8865\u7b7e 2", number=999611)
            assert re.search(r"\u5b9a\u4f4d\u53f7\uff1a[0-9a-f]{12}", reply) and "private effect" not in reply, reply
            assert log.error.call_args.kwargs["exc_info"] is True
            assert "\u5df2\u7ecf\u5904\u7406" in await probe.command("\u8865\u7b7e", "\u8865\u7b7e 2", number=999611)
            assert probe.rows(database, "SELECT stone FROM user_xiuxian WHERE user_id='900001'") == [(1_000_000 - 2 * application.makeup_cost,)]
            assert len(state(probe)[4]) == 2 and not state(probe)[8]
            probe.evidence.update(charge_once_per_makeup=True, recovered_statistics=2, logged_unknown_reference=True)

    for index, (kind, table, event, reason) in enumerate((
        ("claim", "sign_in_operations", "INSERT", "sign_operation_write_rejected"),
        ("claim", "sign_in_daily", "INSERT", "sign_daily_write_rejected"),
        ("claim", "user_xiuxian", "UPDATE", "sign_reward_write_rejected"),
        ("makeup", "sign_in_daily", "INSERT", "sign_daily_write_rejected"),
        ("makeup", "user_xiuxian", "UPDATE", "sign_makeup_charge_rejected"),
    )):
        def core_refusal(index=index, kind=kind, table=table, event=event, reason=reason):
            async def run(probe):
                from nonebot_plugin_xiuxian_2.core.player_reasons import reason_text

                database = probe.context.paths.game_db
                with settings(probe):
                    command = "\u4fee\u4ed9\u7b7e\u5230" if kind == "claim" else "\u4fee\u4ed9\u8865\u7b7e"
                    text = command if kind == "claim" else command + " 1"
                    before = state(probe)
                    probe.seed(database, f"CREATE TRIGGER refuse_sign BEFORE {event} ON {table} BEGIN SELECT RAISE(IGNORE); END")
                    try:
                        reply = await probe.command(command, text, number=999400 + index, allow_exception=True)
                        probe.evidence.update(refused_reply=reply, before=before, refused_state=state(probe))
                        assert reason_text(reason) and reason_text(reason) in reply, reply
                        assert state(probe) == before
                    finally:
                        probe.seed(database, "DROP TRIGGER refuse_sign")
                    reply = await probe.command(command, text, number=999400 + index)
                    assert "\u672a\u4e2d\u5956" in reply or "\u8865\u7b7e\u6210\u529f" in reply, reply
                    after = state(probe)
                    assert "\u5df2\u7ecf\u5904\u7406" in await probe.command(command, text, number=999400 + index)
                    assert state(probe) == after
                    probe.evidence.update(full_rollback=True, original_event_recovery=True, replay_unchanged=True)
            return run
        case(f"sign-group-refusal-{kind}-{table}", "\u4fee\u4ed9\u7b7e\u5230" if kind == "claim" else "\u4fee\u4ed9\u8865\u7b7e",
             f"real {event} RAISE(IGNORE) at {table}", "actual asset/receipt transaction",
             "specific reason, full rollback, same-event recovery and replay", group="sign-in-group", outcome="recovery")(core_refusal())

    for index, (stage, table, event) in enumerate((
        ("lottery", "lottery_participants", "INSERT"),
        ("lottery", "lottery_pool_state", "UPDATE"),
        ("lottery", "lottery_winner_history", "INSERT"),
        ("lottery", "economy_log", "INSERT"),
        ("lottery", "lottery_settlement_operations", "INSERT"),
        ("statistics", "sign_in_statistics_events", "INSERT"),
        ("statistics", "sign_in_statistics_projection", "INSERT"),
        ("statistics", "sign_in_statistics_projection", "UPDATE"),
        ("tasks", "sign_in_task_events", "INSERT"),
        ("tasks", "sign_in_task_projection", "INSERT"),
        ("tasks", "sign_in_task_projection", "UPDATE"),
    )):
        def effect_refusal(index=index, stage=stage, table=table, event=event):
            async def run(probe):
                from nonebot_plugin_xiuxian_2.core.player_reasons import reason_text

                database = probe.context.paths.game_db
                with settings(probe) as application:
                    if event == "UPDATE" and stage == "statistics":
                        application.effects.statistics.record(user_id="900001", operation_id="existing-stat", event_key="\u4fee\u4ed9\u7b7e\u5230", occurred_at=MOMENT)
                    if event == "UPDATE" and stage == "tasks":
                        application.effects.tasks.record(user_id="900001", operation_id="existing-task")
                    before = state(probe)
                    probe.seed(database, f"CREATE TRIGGER refuse_sign_effect BEFORE {event} ON {table} BEGIN SELECT RAISE(IGNORE); END")
                    try:
                        with patch.object(application.effects.lottery.random_source, "randint", return_value=6):
                            reply = await probe.command("\u7b7e\u5230", number=999500 + index)
                        refused = state(probe)
                        probe.evidence.update(refused_reply=reply, before=before, refused_state=refused)
                        assert "\u7a0d\u540e\u8865\u507f" in reply and reason_text(f"sign_{stage}_write_rejected") in reply, reply
                        assert len(refused[1]) == len(refused[2]) == 1
                        assert refused[-2][0][1:] == ("pending", 1), refused[-2]
                        if stage == "lottery":
                            assert refused[7:12] == before[7:12]
                            assert refused[3:7] == before[3:7]
                            expected_stone = 1_000_000 + application.lower_limit
                        else:
                            assert len(refused[8]) == len(refused[9]) == len(refused[10]) == 1
                            expected_stone = 2_000_000 + application.lower_limit
                            if stage == "statistics":
                                assert refused[3:7] == before[3:7]
                            else:
                                assert refused[5:7] == before[5:7]
                        assert probe.rows(database, "SELECT stone FROM user_xiuxian WHERE user_id='900001'") == [(expected_stone,)]
                    finally:
                        probe.seed(database, "DROP TRIGGER refuse_sign_effect")
                    reply = await probe.command("\u7b7e\u5230", number=999500 + index)
                    assert "\u5df2\u7ecf\u5904\u7406" in reply, reply
                    recovered = state(probe)
                    assert recovered[-2][0][1:] == ("sent", 1)
                    assert probe.rows(database, "SELECT COUNT(*) FROM sign_in_statistics_events WHERE operation_id LIKE 'statistics:sign:%'") == [(1,)]
                    assert probe.rows(database, "SELECT COUNT(*) FROM sign_in_task_events WHERE operation_id LIKE 'sign:%'") == [(1,)]
                    assert "\u5df2\u7ecf\u5904\u7406" in await probe.command("\u7b7e\u5230", number=999500 + index)
                    assert state(probe) == recovered
                    probe.evidence.update(stage_atomic_rollback=True, original_event_recovery=True, replay_unchanged=True)
            return run
        case(f"sign-group-effect-{table}-{event.lower()}", "\u4fee\u4ed9\u7b7e\u5230",
             f"real post-commit {event} RAISE(IGNORE) at {table}", "real grand prize/statistics/task effects",
             "base reward stays committed, rejected stage rolls back, outbox retries once without duplicate assets",
             group="sign-in-group", outcome="recovery")(effect_refusal())

    @case("sign-group-claim-replay-private-effects", "\u4fee\u4ed9\u7b7e\u5230", "canonical/alias/replay/private/lottery/statistics/tasks",
          "eligible players, actual configured reward and complete real post-commit effects",
          "exact reward, one daily receipt/outbox/lottery/task/statistics event; alias replay is stable",
          group="sign-in-group")
    async def claim(probe):
        with settings(probe) as application:
            for index, (uid, name, event_type) in enumerate((("900001", "\u4fee\u4ed9\u7b7e\u5230", "group"),
                                                           ("900002", "\u7b7e\u5230", "private"))):
                reply = await probe.command(name, actor=uid, number=999001 + index, event_type=event_type)
                assert "\u7b7e\u5230\u672a\u4e2d\u5956" in reply and "2026-11" in reply, reply
                assert probe.rows(probe.context.paths.game_db,
                    "SELECT stone,is_sign FROM user_xiuxian WHERE user_id=?", (uid,)) == [(1_000_000 + application.lower_limit, 1)]
                after = state(probe)
                assert "\u5df2\u7ecf\u5904\u7406" in await probe.command("\u7b7e\u5230", actor=uid, number=999001 + index, event_type=event_type)
                assert state(probe) == after
                assert "\u4eca\u65e5\u5df2\u7ecf\u7b7e\u5230" in await probe.command(name, actor=uid, number=999010 + index)
                assert state(probe)[:-1] == after[:-1]
            result = state(probe)
            assert len(result[1]) == len(result[2]) == len(result[4]) == len(result[5]) == len(result[8]) == len(result[9]) == 2
            assert result[7] == [(1, 2_000_000)]
            assert all(row[1] == "sent" for row in result[-2])
            probe.evidence.update(reward=application.lower_limit, final_state=result, real_effects=True,
                                  replay_unchanged=True, private_alias=True)

    @case("sign-group-makeup-forms-private", "\u4fee\u4ed9\u8865\u7b7e", "default/yesterday/day/ISO/full-width whitespace/all aliases/private",
          "past dates in current month, funded players, actual statistics effect",
          "charge exact configured cost and tag makeup dates; no lottery or task effects; replay stable",
          group="sign-in-group")
    async def makeup(probe):
        with settings(probe) as application:
            requests = (("\u4fee\u4ed9\u8865\u7b7e", "", "900001", "2026-11-11", "group"),
                        ("\u8865\u7b7e", "1", "900001", "2026-11-01", "group"),
                        ("\u7b7e\u5230\u8865\u7b7e", "2026-11-02", "900001", "2026-11-02", "group"),
                        ("\u4fee\u4ed9\u8865\u7b7e", "\u30003", "900001", "2026-11-03", "group"),
                        ("\u8865\u7b7e", "\u6628\u65e5", "900002", "2026-11-11", "private"))
            for index, (name, argument, uid, date, event_type) in enumerate(requests):
                text = name + (" " + argument if argument else "")
                reply = await probe.command(name, text, actor=uid, number=999101 + index, event_type=event_type)
                assert "\u8865\u7b7e\u6210\u529f" in reply and date in reply, reply
                after = state(probe)
                alias = "\u7b7e\u5230\u8865\u7b7e" if name != "\u7b7e\u5230\u8865\u7b7e" else "\u4fee\u4ed9\u8865\u7b7e"
                replay = await probe.command(alias, alias + " " + date, actor=uid, number=999101 + index, event_type=event_type)
                assert "\u5df2\u7ecf\u5904\u7406" in replay and state(probe) == after, replay
            result = state(probe)
            assert result[0] == [("900001", 1_000_000 - 4 * application.makeup_cost, 0),
                                 ("900002", 1_000_000 - application.makeup_cost, 0)]
            assert len(result[2]) == len(result[4]) == 5 and all(row[-1] == "makeup" for row in result[2])
            assert not result[1] and not result[5] and not result[8] and not result[9]
            probe.evidence.update(makeup_cost=application.makeup_cost, final_state=result,
                                  no_lottery_or_task_effects=True, aliases_verified=True)

    @case("sign-group-makeup-rejections", "\u4fee\u4ed9\u8865\u7b7e", "invalid/zero/negative/out-of-month/today/future/poor/missing/conflict",
          "registered funded and poor users, fixed current business day",
          "specific rejections do not charge or create daily receipts; persisted replay is stable",
          group="sign-in-group")
    async def rejections(probe):
        name = "\u4fee\u4ed9\u8865\u7b7e"
        with settings(probe):
            for index, argument in enumerate(("0", "-1", "99", "abc", "2026-02-30", "2026-10-31", "12", "13")):
                before = state(probe)
                reply = await probe.command(name, name + " " + argument, number=999200 + index)
                assert "\u8865\u7b7e\u6210\u529f" not in reply and any(word in reply for word in ("\u65e5\u671f", "\u672c\u6708", "\u4eca\u5929", "\u672a\u6765")), reply
                assert state(probe)[:-1] == before[:-1]
            probe.player("900002", stone=0)
            before = state(probe)
            assert "\u7075\u77f3\u4e0d\u8db3" in await probe.command(name, name + " 1", actor="900002", number=999220)
            assert state(probe)[:-1] == before[:-1]
            before = state(probe)
            assert "\u89d2\u8272\u4e0d\u5b58\u5728" in await probe.command(name, name + " 1", actor="900099", number=999221)
            assert state(probe)[:-1] == before[:-1]
            assert "\u8865\u7b7e\u6210\u529f" in await probe.command(name, name + " 1", number=999230)
            after = state(probe)
            reply = await probe.command(name, name + " 2", number=999230, allow_exception=True)
            from nonebot_plugin_xiuxian_2.core.player_reasons import reason_text
            assert (reason_text("operation_conflict") in reply or "\u91cd\u590d" in reply) and state(probe) == after, reply
            probe.evidence.update(invalid_dates=8, poor_and_missing=True, changed_date_conflict=True, final_state=state(probe))

    @case("sign-group-statistics-lottery-views", "\u6211\u7684\u7b7e\u5230\u7edf\u8ba1", "real claim/makeup, lottery win, both view aliases/group/private",
          "one real sign-in and one makeup, real grand prize for another player",
          "statistics includes makeup, tasks exclude it; actual prize and pool consistent; views read only",
          group="sign-in-group")
    async def views(probe):
        with settings(probe) as application:
            await probe.command("\u4fee\u4ed9\u7b7e\u5230", number=999301)
            await probe.command("\u8865\u7b7e", "\u8865\u7b7e 1", number=999302)
            with patch.object(application.effects.lottery.random_source, "randint", return_value=6):
                reply = await probe.command("\u7b7e\u5230", actor="900002", number=999303)
            assert "\u7279\u7b49\u5956" in reply, reply
            assert probe.rows(probe.context.paths.game_db, "SELECT stone FROM user_xiuxian WHERE user_id='900002'") == [(3_000_000 + application.lower_limit,)]
            for canonical in ("\u6211\u7684\u7b7e\u5230\u7edf\u8ba1", "\u9e3f\u8fd0"):
                entry, = [entry for entry in probe.entries if entry["command"] == canonical]
                before = state(probe)
                first = await probe.command(canonical)
                for alias in entry["aliases"]:
                    assert await probe.command(alias) == first
                private = await probe.command(canonical, event_type="private")
                assert first.replace("[CQ:at,qq=900001]\r", "") == private
                assert state(probe) == before
                if canonical == "\u6211\u7684\u7b7e\u5230\u7edf\u8ba1":
                    assert "\u7d2f\u8ba1\u7b7e\u5230\uff1a2" in first and "\u672c\u6708\u7b7e\u5230\uff1a2" in first, first
                else:
                    assert "\u5956\u6c60" in first and "\u4e0a\u671f\u4e2d\u5956" in first, first
            probe.evidence.update(actual_grand_prize=True, view_aliases_private=True,
                                  view_business_state_unchanged=True, final_state=state(probe))
