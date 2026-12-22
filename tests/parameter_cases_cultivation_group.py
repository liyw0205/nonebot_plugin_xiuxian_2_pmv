"""Real ordinary cultivation and closing command paths."""

from contextlib import contextmanager
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import patch

MOMENT = datetime(2026, 11, 12, 8, 30)
TRAIN = "\u4fee\u70bc"
STONE = "\u7075\u77f3\u4fee\u70bc"
ENTER = "\u95ed\u5173"
EXIT = "\u51fa\u5173"
RESET = "\u91cd\u7f6e\u4fee\u70bc\u72b6\u6001"


class MutableClock:
    def __init__(self, moment):
        self.moment = moment

    def now(self):
        return self.moment

    def advance(self, seconds):
        self.moment += timedelta(seconds=seconds)


def load_cultivation(context):
    from nonebot_plugin_xiuxian_2.features.buff.application import BuffApplication
    from nonebot_plugin_xiuxian_2.features.buff.closing_effects_application import ClosingEffectsApplication
    from nonebot_plugin_xiuxian_2.features.buff import migrations
    from nonebot_plugin_xiuxian_2.features.buff.presentation import buff_commands
    from nonebot_plugin_xiuxian_2.features.tasks.migrations import apply_task_progress
    from nonebot_plugin_xiuxian_2.features.activity.migrations import (
        apply_activity, apply_activity_state_schema, apply_activity_event_receipts,
    )
    from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
    from nonebot_plugin_xiuxian_2.plugin import apply_platform_schema
    from tests.command_probe import ImmediateTrainingWait

    with DatabaseUnitOfWork(context.paths.game_db) as uow:
        for migration in (apply_platform_schema, migrations.apply_normal_training_game,
                          migrations.apply_stone_training_operations,
                          migrations.apply_closing_enter_game, migrations.apply_closing_settlement_game,
                          apply_activity, apply_activity_state_schema, apply_activity_event_receipts):
            migration(uow)
    with DatabaseUnitOfWork(context.paths.player_db) as uow:
        for migration in (migrations.apply_normal_training_player, migrations.apply_closing_enter_player,
                          migrations.apply_closing_effects_player, apply_task_progress):
            migration(uow)
    clock = MutableClock(MOMENT)

    class AdvancingWait(ImmediateTrainingWait):
        async def sleep(self, seconds):
            await super().sleep(seconds)
            buff_commands.runtime_clock.advance(seconds)

    application = BuffApplication(context.paths.game_db, context.paths.player_db, clock=clock,
        closing_effects=ClosingEffectsApplication(context.paths.player_db))
    context.services = dict(context.services or {}, buff=application)
    buff_commands.configure_buff_application(application)
    buff_commands.runtime_clock = clock
    buff_commands.runtime_random = SimpleNamespace(uniform=lambda lower, upper: 1.0,
                                                  randint=lambda lower, upper: lower)
    buff_commands.asyncio = AdvancingWait()
    for uid in ("900001", "900002", "900003"):
        buff_commands._sql_message().get_user_cd(uid)
    buff_commands._sql_message().initialize_user_buff_info("900001")


def clear_cooldown(probe):
    from nonebot_plugin_xiuxian_2.adapters.nonebot.cooldown import limit_all_data

    probe.clear_cooldowns()
    limit_all_data.clear()


def state(probe):
    game = probe.context.paths.game_db
    player = probe.context.paths.player_db
    return tuple(probe.rows(database, sql) for database, sql in (
        (game, "SELECT user_id,exp,stone,hp,mp,atk,power FROM user_xiuxian WHERE user_id='900001'"),
        (game, "SELECT user_id,type,create_time,scheduled_time FROM user_cd WHERE user_id='900001'"),
        (game, "SELECT operation_id,status,result_json FROM normal_training_operations ORDER BY operation_id"),
        (game, "SELECT operation_id,payload,result_json FROM closing_enter_operations ORDER BY operation_id"),
        (game, "SELECT operation_id,payload,result_json FROM closing_settlement_operations ORDER BY operation_id"),
        (game, "SELECT event_id,status,attempts FROM domain_outbox ORDER BY event_id"),
        (player, 'SELECT user_id,"\u4fee\u70bc\u6b21\u6570","\u4fee\u70bc\u4fee\u4e3a",'
                 '"\u51e1\u4eba\u6316\u77ff\u6b21\u6570","\u7075\u77f3\u83b7\u53d6",'
                 '"\u95ed\u5173\u6b21\u6570","\u95ed\u5173\u65f6\u957f","\u95ed\u5173\u4fee\u4e3a" '
                 'FROM statistics ORDER BY user_id'),
        (player, "SELECT user_id,weekly_period,weekly_progress FROM xiuxian_tasks ORDER BY user_id"),
        (player, "SELECT * FROM closing_statistics_events ORDER BY event_id,event_key"),
        (game, "SELECT operation_id,action,status,result_json FROM operation_ledger WHERE action LIKE 'buff.%' ORDER BY operation_id,action"),
        (game, "SELECT operation_id,action,status FROM operation_audit WHERE action LIKE 'buff.%' ORDER BY audit_id"),
    ))


@contextmanager
def settings(probe):
    from nonebot_plugin_xiuxian_2.infrastructure import clock_parsing

    probe.player(exp=100, stone=1_000_000, hp=1, mp=2, atk=3, power=4)
    actual = clock_parsing.elapsed_minutes_from_cd_time
    with patch.object(clock_parsing, "elapsed_minutes_from_cd_time",
                      side_effect=lambda value, **kwargs: actual(value, **dict(kwargs, now=MOMENT))):
        yield


def register(case):
    for kind in ("cultivation", "mining", "capped"):
        def training(kind=kind):
            async def run(probe):
                with settings(probe):
                    if kind == "mining":
                        probe.player(root_type="\u4f2a\u7075\u6839")
                    if kind == "capped":
                        probe.player(exp=10**12)
                    before = state(probe)
                    reply = await probe.command(TRAIN, number=996000, event_type="private" if kind == "mining" else "group")
                    after = state(probe)
                    probe.evidence.update(reply=reply, before=before, after=after)
                    assert "\u7ed3\u675f" in reply and after[1][0][1] == 0, reply
                    assert after[2][0][1] == "applied"
                    assert after[0][0][2] > before[0][0][2] if kind == "mining" else after[0][0][1] >= before[0][0][1]
                    if kind == "capped":
                        assert after[0][0][1] == before[0][0][1]
                    clear_cooldown(probe)
                    replay = await probe.command(TRAIN, number=996000)
                    probe.evidence["replay"] = replay
                    assert "\u5df2\u7ecf\u5904\u7406" in replay and state(probe) == after, replay
            return run
        case("cultivation-group-" + kind, TRAIN, kind + " then same message replay",
             "registered idle user, real lifecycle and player statistics", "one reward and replay without mutation",
             group="cultivation-group")(training())

    @case("cultivation-group-stone-parameters", STONE, "aliases, whitespace, 0/negative/mixed/huge and replay",
          "funded player below cap", "positive amount only, invalid input never charges", group="cultivation-group")
    async def stone(probe):
        with settings(probe):
            for index, value in enumerate(("-100", "0", "1.5", "abc100", "100 200", "", "1" * 5000)):
                before = state(probe)
                reply = await probe.command(STONE, STONE + " " + value, number=996100 + index, allow_exception=True)
                probe.evidence.setdefault("invalid", []).append((value[:30], reply, state(probe)))
                assert "\u6b63\u786e\u7684\u7075\u77f3\u6570\u91cf" in reply and state(probe) == before, reply
            for index, name in enumerate((STONE, "\u7075\u77f3\u4fee\u4ed9")):
                before = state(probe)[0][0]
                reply = await probe.command(name, name + "\u3000 1000 ", number=996120 + index,
                                            event_type="private" if index else "group")
                after = state(probe)
                assert "\u5171\u589e\u52a0\u4fee\u4e3a" in reply and after[0][0][1] == before[1] + 100, reply
                assert after[0][0][2] == before[2] - 1000
                assert "\u5df2\u7ecf\u5904\u7406" in await probe.command(name, name + " 1000", number=996120 + index)
                assert state(probe) == after

    @case("cultivation-group-closing", ENTER, "entry, replay, ordinary and stone exit, prefixed alias",
          "idle funded player and 60 minutes of actual closing time", "one entry and settlement plus real effects",
          group="cultivation-group")
    async def closing(probe):
        from nonebot_plugin_xiuxian_2.infrastructure.database.game_storage import OtherSet

        with settings(probe):
            probe.player(level=OtherSet().level[10])
            for index, name in enumerate((EXIT, "\u7075\u77f3\u51fa\u5173", "/\u7075\u77f3\u51fa\u5173")):
                assert "\u8fdb\u5165\u95ed\u5173\u72b6\u6001" in await probe.command(ENTER, number=996200 + index,
                    event_type="private" if index == 2 else "group")
                after_enter = state(probe)
                assert "\u5df2\u7ecf\u5904\u7406" in await probe.command(ENTER, number=996200 + index)
                assert state(probe) == after_enter
                probe.seed(probe.context.paths.game_db, "UPDATE user_cd SET create_time='2026-11-12 07:30:00' WHERE user_id='900001'")
                before = state(probe)
                spelling = EXIT if index == 0 else "\u7075\u77f3\u51fa\u5173"
                reply = await probe.command(spelling, name, number=996210 + index, event_type="private" if index == 2 else "group")
                after = state(probe)
                probe.evidence.setdefault("settlements", []).append(dict(input=name, reply=reply, before=before, after=after))
                assert "\u95ed\u517360\u5206\u949f" in reply and after[1][0][1] == 0, reply
                assert after[0][0][1] > before[0][0][1]
                assert after[0][0][2] < before[0][0][2] if index else after[0][0][2] == before[0][0][2]
                assert all(row[1] == "sent" for row in after[5]), after[5]
                assert "\u5df2\u7ecf\u5904\u7406" in await probe.command(EXIT, name, number=996210 + index)
                assert state(probe) == after

    @case("cultivation-group-reset", RESET, "matching training then repeat", "actual active type=5",
          "clear only same training session", group="cultivation-group")
    async def reset(probe):
        with settings(probe):
            probe.seed(probe.context.paths.game_db, "UPDATE user_cd SET type=5,create_time='old' WHERE user_id='900001'")
            reply = await probe.command(RESET, event_type="private")
            assert "\u5df2\u91cd\u7f6e\u4fee\u70bc\u72b6\u6001" in reply and state(probe)[1][0][1] == 0, reply

    for index, (command, database_name, table, event) in enumerate((
        (TRAIN, "game_db", "normal_training_operations", "INSERT"),
        (ENTER, "game_db", "closing_enter_operations", "INSERT"),
        (ENTER, "player_db", "statistics", "INSERT"),
        (EXIT, "game_db", "closing_settlement_operations", "INSERT"),
        (EXIT, "game_db", "domain_outbox", "INSERT"),
        (TRAIN, "game_db", "user_cd", "UPDATE"),
        (ENTER, "player_db", "statistics", "UPDATE"),
        (EXIT, "game_db", "user_xiuxian", "UPDATE"),
        (EXIT, "game_db", "user_cd", "UPDATE"),
        (RESET, "game_db", "user_cd", "UPDATE"),
    )):
        def refusal(index=index, command=command, database_name=database_name, table=table, event=event):
            async def run(probe):
                with settings(probe):
                    if command == EXIT:
                        await probe.command(ENTER)
                        probe.seed(probe.context.paths.game_db, "UPDATE user_cd SET create_time='2026-11-12 07:30:00' WHERE user_id='900001'")
                    if command == RESET:
                        probe.seed(probe.context.paths.game_db, "UPDATE user_cd SET type=5,create_time='old' WHERE user_id='900001'")
                    if command == ENTER and event == "UPDATE":
                        probe.seed(probe.context.paths.player_db, "INSERT INTO statistics(user_id) VALUES('900001')")
                    database = getattr(probe.context.paths, database_name)
                    before = state(probe)
                    probe.seed(database, f"CREATE TRIGGER refuse_cultivation BEFORE {event} ON {table} BEGIN SELECT RAISE(IGNORE); END")
                    try:
                        reply = await probe.command(command, number=996300 + index, allow_exception=True)
                        probe.evidence.update(reply=reply, before=before, refused=state(probe))
                        assert "\u4fdd\u5b58" in reply and "\u5b9a\u4f4d\u53f7" not in reply, reply
                        assert state(probe) == before
                    finally:
                        probe.seed(database, "DROP TRIGGER refuse_cultivation")
                    clear_cooldown(probe)
                    reply = await probe.command(command, number=996300 + index)
                    assert "\u7ed3\u675f" in reply or "\u8fdb\u5165\u95ed\u5173\u72b6\u6001" in reply or "\u5df2\u91cd\u7f6e" in reply, reply
                    probe.evidence["original_event_recovery"] = True
            return run
        case(f"cultivation-group-refusal-{index}-{table}", command, f"real {event} RAISE(IGNORE) {database_name}.{table}",
             "actual application and transaction", "specific rejection, full rollback and original-message recovery",
             group="cultivation-group", outcome="recovery")(refusal())

    for index, (path, table, event, populated) in enumerate((
        ("game_db", "user_xiuxian", "UPDATE", False),
        ("game_db", "user_cd", "UPDATE", False),
        ("game_db", "normal_training_operations", "UPDATE", False),
        ("player_db", "statistics", "INSERT", False),
        ("player_db", "statistics", "UPDATE", True),
        ("player_db", "xiuxian_tasks", "INSERT", False),
        ("player_db", "xiuxian_tasks", "UPDATE", True),
    )):
        def completion(index=index, path=path, table=table, event=event, populated=populated):
            async def run(probe):
                from nonebot_plugin_xiuxian_2.features.buff.presentation import buff_commands
                from tests.command_probe import ImmediateTrainingWait

                with settings(probe):
                    database = getattr(probe.context.paths, path)
                    if populated:
                        probe.seed(database, f"INSERT INTO {table}(user_id) VALUES('900001')")
                    before_complete = []

                    class RefuseAfterStart(ImmediateTrainingWait):
                        async def sleep(self, seconds):
                            before_complete.append(state(probe))
                            probe.seed(database, f"CREATE TRIGGER refuse_completion BEFORE {event} ON {table} BEGIN SELECT RAISE(IGNORE); END")
                            buff_commands.runtime_clock.advance(seconds)

                    try:
                        with patch.object(buff_commands, "asyncio", RefuseAfterStart()):
                            reply = await probe.command(TRAIN, number=996400 + index, allow_exception=True)
                        probe.evidence.update(reply=reply, before=before_complete, refused=state(probe))
                        assert "\u4fdd\u5b58" in reply and state(probe) == before_complete[0], reply
                    finally:
                        probe.seed(database, "DROP TRIGGER IF EXISTS refuse_completion")
                    clear_cooldown(probe)
                    recovered = await probe.command(TRAIN, number=996400 + index)
                    assert "\u5df2\u7ecf\u5904\u7406" in recovered and state(probe)[1][0][1] == 0, recovered
                    after = state(probe)
                    clear_cooldown(probe)
                    await probe.command(TRAIN, number=996400 + index)
                    assert state(probe) == after
                    probe.evidence.update(full_completion_rollback=True, same_message_resume=True)
            return run
        case(f"cultivation-group-completion-{table}-{event}", TRAIN, f"RAISE(IGNORE) after real start at {path}.{table} {event}",
             "accepted pending training with saved reward", "failed completion rolls back both databases and original message resumes",
             group="cultivation-group", outcome="recovery")(completion())

    for index, (path, table, event, populated) in enumerate((
        ("player_db", "closing_statistics_events", "INSERT", False),
        ("player_db", "statistics", "INSERT", False),
        ("player_db", "statistics", "UPDATE", False),
        ("player_db", "xiuxian_tasks", "INSERT", False),
        ("player_db", "xiuxian_tasks", "UPDATE", True),
        ("player_db", "task_progress_event_operations", "INSERT", False),
        ("game_db", "domain_outbox", "UPDATE", False),
    )):
        def effects(index=index, path=path, table=table, event=event, populated=populated):
            async def run(probe):
                with settings(probe):
                    await probe.command(ENTER)
                    probe.seed(probe.context.paths.game_db, "UPDATE user_cd SET create_time='2026-11-12 07:30:00' WHERE user_id='900001'")
                    database = getattr(probe.context.paths, path)
                    if populated:
                        probe.seed(database, "INSERT INTO xiuxian_tasks(user_id) VALUES('900001')")
                    condition = " WHEN NEW.status='sent'" if table == "domain_outbox" else ""
                    probe.seed(database, f"CREATE TRIGGER refuse_effect BEFORE {event} ON {table}{condition} BEGIN SELECT RAISE(IGNORE); END")
                    try:
                        reply = await probe.command(EXIT, number=996500 + index, allow_exception=True)
                        after = state(probe)
                        probe.evidence.update(reply=reply, committed=after)
                        assert "\u8865\u507f" in reply and "\u4fdd\u5b58" in reply, reply
                        assert after[1][0][1] == 0 and after[5][0][1:] == ("pending", 1)
                        if index < 3:
                            assert not after[8]
                    finally:
                        probe.seed(database, "DROP TRIGGER refuse_effect")
                    reply = await probe.command(EXIT, number=996500 + index)
                    after_retry = state(probe)
                    assert "\u5df2\u7ecf\u5904\u7406" in reply and after_retry[0] == after[0]
                    assert after_retry[5][0][1:] == ("sent", 1) and len(after_retry[8]) == 3
                    await probe.command(EXIT, number=996500 + index)
                    assert state(probe) == after_retry
            return run
        case(f"cultivation-group-effects-{table}-{event}", EXIT, f"post-commit real {event} ignored at {table}",
             "core settlement commits before projections", "visible compensation, pending outbox and idempotent repair",
             group="cultivation-group", outcome="recovery")(effects())

    @case("cultivation-group-delivery-failure", ENTER, "first start reply sender raises for training and closing",
          "real committed accepted operation", "safe reference and original message resumes without duplicate rewards",
          group="cultivation-group", outcome="recovery")
    async def delivery(probe):
        import re
        from nonebot_plugin_xiuxian_2.adapters.nonebot import command_guard
        from nonebot_plugin_xiuxian_2.features.buff.presentation import buff_commands

        with settings(probe):
            original = buff_commands.handle_send
            for index, name in enumerate((TRAIN, ENTER)):
                calls = []

                async def fail_first(*args, **kwargs):
                    calls.append(1)
                    if len(calls) == 1:
                        raise RuntimeError("private delivery fixture")
                    return await original(*args, **kwargs)

                with patch.object(buff_commands, "handle_send", fail_first), patch.object(command_guard, "logger"):
                    reply = await probe.command(name, number=996600 + index, allow_exception=True)
                assert re.search(r"\u5b9a\u4f4d\u53f7\uff1a[0-9a-f]{12}", reply) and "private delivery" not in reply, reply
                clear_cooldown(probe)
                reply = await probe.command(name, number=996600 + index)
                assert "\u5df2\u7ecf\u5904\u7406" in reply, reply
                after = state(probe)
                clear_cooldown(probe)
                await probe.command(name, number=996600 + index)
                assert state(probe) == after

    @case("cultivation-group-aware-clock", ENTER, "UTC runtime clock and local naive cooldown storage",
          "production clock timezone contract", "no artificial eight-hour reward and resumable pending training",
          group="cultivation-group")
    async def aware_clock(probe):
        from datetime import timezone
        from nonebot_plugin_xiuxian_2.features.buff.presentation import buff_commands

        with settings(probe):
            aware = MutableClock(MOMENT.astimezone(timezone.utc))
            application = probe.context.services["buff"]
            with patch.object(buff_commands, "runtime_clock", aware), patch.object(application, "clock", aware):
                await probe.command(ENTER)
                assert state(probe)[1][0][2] == MOMENT.strftime("%Y-%m-%d %H:%M:%S.%f")
                before = state(probe)[0]
                reply = await probe.command(EXIT)
                assert state(probe)[0][0][1] == before[0][1], reply
                application.training_start(operation_id="training:996800:normal:900001", user_id="900001",
                    kind="cultivation", expected_exp=100, expected_stone=1_000_000, reward=10,
                    exp_cap=1000, power_multiplier=1)
                assert "\u5df2\u7ecf\u5904\u7406" in await probe.command(TRAIN, number=996800)
                assert state(probe)[0][0][1] == 110

    @case("cultivation-group-unknown-effect", EXIT, "statistics raises an unexpected post-commit exception",
          "actual committed core settlement", "logged traceback, safe reference, retained assets and repaired projections",
          group="cultivation-group", outcome="recovery")
    async def unknown_effect(probe):
        import re
        from nonebot_plugin_xiuxian_2.features.buff import application as module

        with settings(probe):
            await probe.command(ENTER)
            probe.seed(probe.context.paths.game_db, "UPDATE user_cd SET create_time='2026-11-12 07:30:00' WHERE user_id='900001'")
            application = probe.context.services["buff"]
            with patch.object(application.closing_effects.statistics, "record", side_effect=RuntimeError("private effect fixture")), \
                    patch.object(module, "logger") as logger:
                reply = await probe.command(EXIT, number=996810, allow_exception=True)
            assert re.search(r"\u5b9a\u4f4d\u53f7\uff1a[0-9a-f]{12}", reply) and "private effect" not in reply, reply
            assert logger.error.call_args.kwargs["exc_info"] is True
            after = state(probe)
            assert after[0][0][1] > 100 and after[1][0][1] == 0
            assert after[5][0][1:] == ("pending", 1)
            await probe.command(EXIT, number=996810)
            assert state(probe)[0] == after[0] and state(probe)[5][0][1:] == ("sent", 1)

    @case("cultivation-group-state-refusals", ENTER, "unregistered, mortal, busy, capped and poor users",
          "actual eligibility and balance checks", "specific rejection without asset mutations",
          group="cultivation-group", outcome="rejection")
    async def state_refusals(probe):
        from nonebot_plugin_xiuxian_2.core.player_reasons import reason_text

        with settings(probe):
            before = state(probe)[0]
            assert "\u4fee\u4ed9" in await probe.command(ENTER, actor="900099")
            probe.player(root_type="\u4f2a\u7075\u6839")
            assert "\u51e1\u4eba\u65e0\u6cd5\u95ed\u5173" in await probe.command(ENTER, number=996700)
            probe.player(root_type="\u5929\u7075\u6839", stone=0)
            probe.seed(probe.context.paths.game_db, "UPDATE user_cd SET type=5 WHERE user_id='900001'")
            assert reason_text("activity_type_changed") in await probe.command(ENTER, number=996704)
            probe.seed(probe.context.paths.game_db, "UPDATE user_cd SET type=0 WHERE user_id='900001'")
            assert "\u7075\u77f3\u8fd8\u4e0d\u591f" in await probe.command(STONE, STONE + " 1000", number=996701)
            probe.player(exp=10**12)
            assert "\u5df2\u5230\u8fbe\u4e0a\u9650" in await probe.command(STONE, STONE + " 1000", number=996702)
            probe.player(exp=100)
            assert "10\u679a\u7075\u77f3" in await probe.command(STONE, STONE + " 9", number=996703)
            assert not state(probe)[3] and state(probe)[0][0][1] == before[0][1]
