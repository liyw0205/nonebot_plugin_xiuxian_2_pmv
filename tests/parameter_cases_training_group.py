"""Live training events and their shared personal/public views."""

from datetime import datetime, timezone
import json
import random
from types import SimpleNamespace
from unittest.mock import patch

from tests.parameter_cases_buff_display import clear_cooldown, deny_read
from tests.parameter_cases_training_shop import seed_training

MOMENT = datetime(2026, 12, 1, 10, 30, tzinfo=timezone.utc)
COMMANDS = ("开始历练", "历练状态", "我的历练记录", "历练商店", "历练兑换", "历练排行榜", "历练积分排行榜")


def load_training_group(context):
    from nonebot_plugin_xiuxian_2.features.training import migrations
    from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork

    with DatabaseUnitOfWork(context.paths.player_db) as uow:
        migrations.apply_training_event_player(uow)
        migrations.apply_training_exact_rank_indexes(uow)
        if hasattr(migrations, "apply_training_display_indexes"):
            migrations.apply_training_display_indexes(uow)
    with DatabaseUnitOfWork(context.paths.game_db) as uow:
        migrations.apply_training_event_operations(uow)
        migrations.apply_training_event_resolutions(uow)
        migrations.apply_training_purchase_operations(uow)
        if hasattr(migrations, "apply_training_history_index"):
            migrations.apply_training_history_index(uow)
    from nonebot_plugin_xiuxian_2.features.training.presentation import training_commands as module

    clock = SimpleNamespace(now=lambda: MOMENT)
    module.runtime_clock = clock
    module.training_application.clock = clock
    module.training_application.repository.clock = clock
    module.training_application.state_application.clock = clock
    module.training_event_history_application._clock = clock


class EventRandom(random.Random):
    def __init__(self, kind="nothing"):
        super().__init__(177)
        self.kind = kind

    def choices(self, population, *args, **kwargs):
        if list(population) == ["progress_plus_1", "progress_plus_2", "nothing", "progress_minus_1", "progress_minus_2"]:
            return [self.kind]
        return super().choices(population, *args, **kwargs)


def snapshot(probe):
    game, player = probe.context.paths.game_db, probe.context.paths.player_db
    return dict(
        assets=probe.rows(game, "SELECT user_id,stone,exp,hp,mp FROM user_xiuxian ORDER BY user_id"),
        training=probe.rows(player, "SELECT * FROM training ORDER BY user_id"),
        statistics=probe.rows(player, 'SELECT user_id,"历练次数" FROM statistics ORDER BY user_id'),
        inventory=probe.rows(game, "SELECT user_id,goods_id,goods_num,bind_num FROM back ORDER BY user_id,goods_id"),
        receipts=probe.rows(game, "SELECT operation_id,payload,result_json FROM training_event_operations ORDER BY operation_id"),
    )


def seed(probe, *, progress=0):
    seed_training(probe, "900001", points=10000,
                  weekly_purchases=json.dumps({"_last_reset": MOMENT.date().isoformat()}))
    probe.seed(probe.context.paths.player_db, "UPDATE training SET progress=? WHERE user_id='900001'", (progress,))
    probe.player(exp=100000, stone=10**9, hp=100000, mp=10000)


def register(case):
    for index, kind in enumerate(("progress_plus_1", "progress_plus_2", "nothing", "progress_minus_1", "progress_minus_2")):
        def event_path(kind=kind, index=index):
            async def run(probe):
                from nonebot_plugin_xiuxian_2.features.training.presentation import training_commands as module

                seed(probe, progress=5)
                with patch.object(module.training_application, "random_factory", lambda: EventRandom(kind)):
                    reply = await probe.command("开始历练", number=999000 + index)
                final = snapshot(probe)
                assert final["receipts"] and "结算失败" not in reply, reply
                assert len(final["receipts"]) == 1
                expected_progress = {"progress_plus_1": 7, "progress_plus_2": 7, "nothing": 6,
                                     "progress_minus_1": 5, "progress_minus_2": 4}[kind]
                assert final["training"][0][1] == expected_progress, final["training"]
                replay = await probe.command("开始历练", number=999000 + index)
                assert replay == reply and snapshot(probe) == final, replay
                waiting = await probe.command("开始历练", number=999100 + index)
                assert "本小时内已历练过" in waiting and snapshot(probe) == final, waiting
                probe.evidence.update(reply=reply, replay=replay, waiting=waiting, final=final)
            return run
        case("training-group-event-" + kind, "开始历练", "real selected event kind and same-message replay",
             "healthy player and current-hour live state", "frozen event applied once, new event cooldown",
             group="training-group")(event_path())

    @case("training-group-completion", "开始历练", "progress reaches 12 and all aliases/prefix/private",
          "progress 11, seeded real RNG and catalog", "one completion reward and matching history",
          group="training-group")
    async def completion(probe):
        from nonebot_plugin_xiuxian_2.features.training.presentation import training_commands as module

        entry, = [entry for entry in probe.entries if entry["command"] == "开始历练"]
        for index, spelling in enumerate(("开始历练", *entry["aliases"], "/开始历练")):
            seed(probe, progress=11)
            clear_cooldown(probe)
            with patch.object(module.training_application, "random_factory", EventRandom):
                reply = await probe.command("开始历练", spelling, number=999200 + index,
                                            event_type="private" if index % 2 else "group")
            assert "完成一个历练进程" in reply and "成就点+1000" in reply, reply
            state = module.training_application.read_state("900001")
            assert state["completed"] == 1 and state["progress"] == 0 and state["points"] >= 11000, state
        history = await probe.command("我的历练记录")
        assert "事件：3 次" in history and "近7天历练记录" in history, history
        probe.evidence.update(history=history, final=snapshot(probe))

    @case("training-group-views", "历练状态", "all view aliases, prefix/private, multiuser rank and live state",
          "valid configured catalogue and persisted training state", "status/history/shop/ranks render real data",
          group="training-group")
    async def views(probe):
        seed(probe, progress=4)
        seed_training(probe, "900002", points=20000, weekly_purchases="{}")
        probe.seed(probe.context.paths.player_db, "UPDATE training SET completed=8 WHERE user_id='900002'")
        for command in ("历练状态", "我的历练记录", "历练商店", "历练排行榜", "历练积分排行榜"):
            entry, = [entry for entry in probe.entries if entry["command"] == command]
            for index, spelling in enumerate((command, *entry["aliases"], "/" + command)):
                reply = await probe.command(command, spelling, event_type="private" if index % 2 else "group")
                assert "定位号" not in reply and "暂时无法" not in reply, reply
                if command == "历练状态":
                    assert "当前进度：4/12" in reply and "可立即" in reply, reply
                elif "排行榜" in command:
                    assert "诊断对手" in reply and ("你的名次" in reply or "你还没有" in reply), reply
                elif command == "历练商店":
                    assert "10000点" in reply and "编号：" in reply, reply
                else:
                    assert "近7天没有历练记录" in reply, reply
                probe.evidence.setdefault(command, []).append(reply)

    for index, command in enumerate(COMMANDS):
        def profile_denied(command=command):
            async def run(probe):
                from nonebot_plugin_xiuxian_2.features.info import profile_repository

                seed(probe)
                before = snapshot(probe)
                with deny_read(profile_repository, "user_xiuxian"):
                    reply = await probe.command(command, command + " 1999" if command == "历练兑换" else command,
                                                allow_exception=True)
                assert "玩家档案读取失败" in reply and "修仙界没有道友的信息" not in reply, reply
                assert snapshot(probe) == before
                probe.evidence.update(refusal=reply, state_preserved=True)
            return run
        case("training-group-profile-denied-" + str(index), command, "real SQLite profile SELECT denied",
             "registered player", "specific profile refusal with no mutation",
             group="training-group", outcome="recovery")(profile_denied())

    for table, database, trigger_type, phrase in (
        ("training", "player_db", "UPDATE", "历练"),
        ("statistics", "player_db", "INSERT", "统计"),
        ("training_event_operations", "game_db", "INSERT", "历练记录"),
    ):
        def rejected(table=table, database=database, trigger_type=trigger_type, phrase=phrase):
            async def run(probe):
                from nonebot_plugin_xiuxian_2.features.training.presentation import training_commands as module

                seed(probe, progress=11)
                before = snapshot(probe)
                probe.seed(getattr(probe.context.paths, database),
                    f'CREATE TRIGGER reject_training_group BEFORE {trigger_type} ON "{table}" BEGIN SELECT RAISE(IGNORE); END')
                with patch.object(module.training_application, "random_factory", EventRandom):
                    reply = await probe.command("开始历练", number=999400, allow_exception=True)
                after = snapshot(probe)
                probe.evidence.update(refusal=reply, before=before, after=after)
                assert "结算失败" in reply and phrase in reply and "定位号" not in reply, reply
                assert after == before
                probe.seed(getattr(probe.context.paths, database), "DROP TRIGGER reject_training_group")
                recovered = await probe.command("开始历练", number=999400)
                assert "完成一个历练进程" in recovered, recovered
                final = snapshot(probe)
                assert len(final["receipts"]) == 1
                assert await probe.command("开始历练", number=999400) == recovered
                assert snapshot(probe) == final
                probe.evidence.update(recovered=recovered, final=final)
            return run
        case("training-group-write-denied-" + table, "开始历练", "real trigger ignore then original-message recovery",
             "healthy completing event", "specific refusal, full settlement rollback and frozen recovery",
             group="training-group", outcome="recovery")(rejected())

    @case("training-group-purchase-exhausted-replay", "历练兑换", "original request after full weekly purchase or exhausted points",
          "successful purchase has a committed ledger and business receipt", "replay precedes current balances and limits; changed arguments conflict",
          group="training-group")
    async def exhausted_replay(probe):
        from nonebot_plugin_xiuxian_2.features.training.presentation import training_commands as module
        from tests.parameter_cases_training_purchase import _seed, _purchase_projection

        # 单次上限内仍按周余量结算；超大请求另在参数拒绝场景验证零写入。
        for index, (points, quantity) in enumerate(((10000, "10"), (1000, "1"), (10000, str(module.XiuConfig().max_goods_num)))):
            _seed(probe, module, points=points)
            text = "历练兑换 1999 " + quantity
            first = await probe.command("历练兑换", text, number=999500 + index)
            assert "成功兑换" in first, first
            final = _purchase_projection(probe)
            repeated = await probe.command("历练兑换", text, number=999500 + index)
            probe.evidence[str(index)] = dict(first=first, repeated=repeated, final=final)
            assert "已处理" in repeated, repeated
            assert _purchase_projection(probe) == final
            conflict = await probe.command("历练兑换", "历练兑换 1999 2", number=999500 + index, allow_exception=True)
            assert "这条指令已用于另一项内容" in conflict or "重复" in conflict, conflict
            assert _purchase_projection(probe) == final

    @case("training-group-purchase-unfinished-ledger", "历练兑换", "business committed before ledger finish; original message resumes",
          "valid purchase receipt, exhausted points and limits, incomplete ledger", "finish ledger without buying twice; damaged receipt is explicit",
          group="training-group", outcome="recovery")
    async def unfinished_purchase(probe):
        from nonebot_plugin_xiuxian_2.features.training.presentation import training_commands as module
        from tests.parameter_cases_training_purchase import _seed, _purchase_projection

        for index, damaged in enumerate((False, True)):
            _seed(probe, module, points=10000)
            number = 999510 + index
            operation = f"training-purchase:{number}:900001"
            first = await probe.command("历练兑换", "历练兑换 1999 10", number=number)
            assert "成功兑换" in first, first
            probe.seed(probe.context.paths.game_db,
                "UPDATE operation_ledger SET status='started',result_json=NULL WHERE operation_id=?", (operation,))
            probe.seed(probe.context.paths.game_db, "DELETE FROM operation_audit WHERE operation_id=?", (operation,))
            if damaged:
                probe.seed(probe.context.paths.game_db,
                    "UPDATE training_purchase_operations SET payload='[]' WHERE operation_id=?", (operation,))
            before = _purchase_projection(probe)
            reply = await probe.command("历练兑换", "历练兑换 1999 10", number=number, allow_exception=True)
            after = _purchase_projection(probe)
            assert all(after[key] == before[key] for key in ("training", "inventory", "receipts"))
            if damaged:
                assert ("记录无法读取" in reply or "记录损坏" in reply) and after == before, reply
            else:
                assert "已处理" in reply and after["ledger"][0][2] == "applied" and len(after["audit"]) == 1, (reply, after)
            probe.evidence[str(damaged)] = dict(reply=reply, business_preserved=True)

    for index, command in enumerate(("开始历练", "历练状态", "历练商店", "历练兑换", "我的历练记录", "历练排行榜", "历练积分排行榜")):
        def data_denied(command=command):
            async def run(probe):
                from nonebot_plugin_xiuxian_2.features.training import state_repository, event_history, leaderboard_repository

                seed(probe)
                owner = event_history if command == "我的历练记录" else leaderboard_repository if "排行榜" in command else state_repository
                table = "training_event_operations" if command == "我的历练记录" else "training"
                before = snapshot(probe)
                text = command + " 1999" if command == "历练兑换" else command
                with deny_read(owner, table):
                    reply = await probe.command(command, text, allow_exception=True)
                assert "定位号" in reply and "近7天没有" not in reply, reply
                assert snapshot(probe) == before
                probe.evidence.update(reply=reply, state_preserved=True)
            return run
        case("training-group-data-denied-" + str(index), command, "real feature SELECT denied",
             "registered player with existing state", "logged safe reference, no false empty state or mutation",
             group="training-group", outcome="recovery")(data_denied())

    @case("training-group-abort-and-delivery", "开始历练", "SQL ABORT and first reply delivery failure",
          "completing event with stable message id", "rollback or committed outcome distinguished; original replay does not reroll",
          group="training-group", outcome="recovery")
    async def abort_and_delivery(probe):
        from nonebot_plugin_xiuxian_2.features.training.presentation import training_commands as module
        from nonebot_plugin_xiuxian_2.adapters.nonebot import command_guard

        seed(probe, progress=11)
        before = snapshot(probe)
        probe.seed(probe.context.paths.game_db, "CREATE TRIGGER abort_event BEFORE INSERT ON training_event_operations "
                   "BEGIN SELECT RAISE(ABORT,'isolated event abort'); END")
        with patch.object(module.training_application, "random_factory", EventRandom):
            reply = await probe.command("开始历练", number=999520, allow_exception=True)
        assert "定位号" in reply and "isolated" not in reply and snapshot(probe) == before, reply
        probe.seed(probe.context.paths.game_db, "DROP TRIGGER abort_event")
        recovered = await probe.command("开始历练", number=999520)
        assert "完成一个历练进程" in recovered, recovered
        original = module.handle_send
        calls = []

        async def fail_first(*args, **kwargs):
            calls.append(1)
            if len(calls) == 1:
                raise RuntimeError("isolated delivery failure")
            return await original(*args, **kwargs)

        seed(probe, progress=11)
        with patch.object(module.training_application, "random_factory", EventRandom), \
                patch.object(module, "handle_send", fail_first), patch.object(command_guard, "logger") as logs:
            failure = await probe.command("开始历练", number=999521, allow_exception=True)
            assert "定位号" in failure and logs.opt.called, failure
        committed = snapshot(probe)
        assert len(committed["receipts"]) == 2
        replay = await probe.command("开始历练", number=999521)
        assert "完成一个历练进程" in replay and snapshot(probe) == committed, replay
        probe.evidence.update(abort=reply, recovered=recovered, delivery=failure, replay=replay)

    @case("training-group-unregistered", "历练状态", "all seven commands with absent player",
          "unknown identity", "registration hint with no business mutation", group="training-group", outcome="rejection")
    async def unregistered(probe):
        before = snapshot(probe)
        for command in COMMANDS:
            reply = await probe.command(command, command + " 1999" if command == "历练兑换" else command, actor="900009")
            assert "修仙界没有道友的信息" in reply, reply
        assert snapshot(probe) == before
        probe.player(is_ban=1)
        for command in COMMANDS:
            reply = await probe.command(command, command + " 1999" if command == "历练兑换" else command)
            assert "小黑屋" in reply, reply
        assert snapshot(probe) == before
