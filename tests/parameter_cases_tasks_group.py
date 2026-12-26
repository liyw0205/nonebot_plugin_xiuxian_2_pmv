"""Real task views, reward claims and recoverable write failures."""

from collections import Counter
from datetime import datetime
import json
from types import SimpleNamespace
from unittest.mock import patch

from tests.parameter_cases_buff_display import clear_cooldown, deny_read

MOMENT = datetime(2026, 12, 1, 18, 30)
COMMANDS = ("我的任务", "每日任务", "周常任务", "领取任务奖励")


def load_tasks(context):
    from nonebot_plugin_xiuxian_2.features.tasks import migrations
    from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger, OutboxStore

    with DatabaseUnitOfWork(context.paths.game_db) as uow:
        OperationLedger().ensure_schema(uow)
        OutboxStore().ensure_schema(uow)
        migrations.apply_task_claim(uow)
        migrations.apply_task_claim_recovery(uow)
    with DatabaseUnitOfWork(context.paths.player_db) as uow:
        migrations.apply_task_progress(uow)
        migrations.apply_task_claim_player(uow)
    from nonebot_plugin_xiuxian_2.features.tasks.presentation import tasks_commands as module

    module.task_manager._now = lambda: MOMENT
    module.task_manager.claim_application.clock = SimpleNamespace(now=lambda: MOMENT)


def seed(probe, *, cycle=None, progress=True):
    from nonebot_plugin_xiuxian_2.features.tasks.task_data import TASKS, task_manager

    states = {item_cycle: {task.key: task.target for task in TASKS
                          if task.cycle == item_cycle and progress and cycle in (None, item_cycle)}
              for item_cycle in ("daily", "weekly")}
    probe.seed(probe.context.paths.player_db,
        "INSERT OR REPLACE INTO xiuxian_tasks(user_id,daily_period,daily_progress,daily_claimed,"
        "weekly_period,weekly_progress,weekly_claimed) VALUES(?,?,?,'[]',?,?,'[]')",
        ("900001", task_manager._period_key("daily"), json.dumps(states["daily"]),
         task_manager._period_key("weekly"), json.dumps(states["weekly"])))


def snapshot(probe):
    game, player = probe.context.paths.game_db, probe.context.paths.player_db
    return dict(
        inventory=probe.rows(game, "SELECT user_id,goods_id,goods_num,bind_num FROM back ORDER BY user_id,goods_id"),
        states=probe.rows(player, "SELECT * FROM xiuxian_tasks ORDER BY user_id"),
        reservations=probe.rows(player, "SELECT * FROM task_reward_claim_reservations ORDER BY operation_id,cycle,task_key"),
        game_operations=probe.rows(game, "SELECT operation_id,status,result_status,result_json FROM task_reward_claim_operations ORDER BY operation_id"),
        player_operations=probe.rows(player, "SELECT operation_id,status,result_status,result_json FROM task_reward_claim_player_operations ORDER BY operation_id"),
    )


def expected_items(cycle=None):
    from nonebot_plugin_xiuxian_2.features.tasks.task_data import TASKS

    result = Counter()
    for task in TASKS:
        if cycle in (None, task.cycle):
            for item in task.rewards["items"]:
                result[item["id"]] += item["amount"]
    return result


def register(case):
    for index, command in enumerate(COMMANDS[:3]):
        def view(command=command, index=index):
            async def run(probe):
                seed(probe)
                before = snapshot(probe)
                entry, = [entry for entry in probe.entries if entry["command"] == command]
                for offset, spelling in enumerate((command, *entry["aliases"], "/" + command)):
                    reply = await probe.command(command, spelling, number=1001000 + index * 10 + offset,
                                                event_type="private" if offset % 2 else "group")
                    assert "可领取" in reply and "进行中" not in reply and "定位号" not in reply, reply
                    assert ("七日勤修" in reply) == (command not in ("每日任务", "我的任务")), reply
                    assert ("今日问道" in reply) == (command != "周常任务"), reply
                assert snapshot(probe) == before
                probe.evidence["read_only"] = True
            return run
        case("tasks-group-view-" + str(index), command, "all aliases, slash and private",
             "all current real tasks completed", "correct cycle and read-only live projection", group="tasks-group")(view())

    for index, cycle in enumerate((None, "daily", "weekly")):
        def claim(cycle=cycle, index=index):
            async def run(probe):
                seed(probe)
                text = "领取任务奖励" + ({"daily": " 每日", "weekly": " 周常"}.get(cycle, ""))
                number = 1001100 + index
                reply = await probe.command("领取任务奖励", text, number=number)
                assert "任务奖励领取成功" in reply, reply
                saved = snapshot(probe)
                actual = {item_id: count for _, item_id, count, bound in saved["inventory"] if count == bound}
                assert actual == expected_items(cycle), saved
                assert not saved["reservations"]
                repeated = await probe.command("领取任务奖励", text, number=number)
                assert "无需重复" in repeated and snapshot(probe) == saved, repeated
                empty = await probe.command("领取任务奖励", text, number=number + 50)
                assert "当前没有可领取" in empty, empty
                status = await probe.command({"daily": "每日任务", "weekly": "周常任务"}.get(cycle, "我的任务"))
                assert "已领取" in status and "定位号" not in status, status
                probe.evidence.update(reply=reply, duplicate=repeated, empty=empty, final=snapshot(probe))
            return run
        case("tasks-group-claim-" + str(index), "领取任务奖励", "all/daily/weekly, same-message replay and empty",
             "all current real tasks completed", "exact merged bound items and claim receipts", group="tasks-group")(claim())

    @case("tasks-group-claim-aliases", "领取任务奖励", "all reward aliases and slash",
          "fresh completed tasks per spelling", "daily and weekly aliases select expected cycle", group="tasks-group")
    async def aliases(probe):
        entry, = [entry for entry in probe.entries if entry["command"] == "领取任务奖励"]
        for index, spelling in enumerate(("领取任务奖励", *entry["aliases"], "/领取任务奖励")):
            seed(probe)
            probe.seed(probe.context.paths.game_db, "DELETE FROM back WHERE user_id='900001'")
            reply = await probe.command("领取任务奖励", spelling, number=1001200 + index,
                                        event_type="private" if index % 2 else "group")
            assert "领取成功" in reply, reply
            cycle = "daily" if "每日" in spelling else "weekly" if "周常" in spelling else None
            assert {item_id: count for _, item_id, count, _ in snapshot(probe)["inventory"]} == expected_items(cycle)

    @case("tasks-group-old-empty-malformed", "我的任务", "missing, expired and malformed projections",
          "registered player", "empty current period display without persistent normalization", group="tasks-group")
    async def periods(probe):
        for mode in ("missing", "expired", "malformed"):
            seed(probe)
            if mode == "missing":
                probe.seed(probe.context.paths.player_db, "DELETE FROM xiuxian_tasks WHERE user_id='900001'")
            elif mode == "expired":
                probe.seed(probe.context.paths.player_db, "UPDATE xiuxian_tasks SET daily_period='2000-01-01',weekly_period='2000-W01'")
            else:
                probe.seed(probe.context.paths.player_db, "UPDATE xiuxian_tasks SET daily_progress='broken',weekly_progress='[]',daily_claimed='{}',weekly_claimed='broken'")
            before = snapshot(probe)
            reply = await probe.command("我的任务")
            assert "进行中" in reply and "可领取" not in reply and "定位号" not in reply, reply
            assert snapshot(probe) == before

    for index, command in enumerate(COMMANDS):
        def denied(command=command):
            async def run(probe):
                from nonebot_plugin_xiuxian_2.features.info import profile_repository

                seed(probe)
                before = snapshot(probe)
                with deny_read(profile_repository, "user_xiuxian"):
                    reply = await probe.command(command, allow_exception=True)
                assert "玩家档案读取失败" in reply and snapshot(probe) == before, reply
                probe.evidence["reply"] = reply
            return run
        case("tasks-group-profile-denied-" + str(index), command, "real SQLite profile read denial",
             "registered player", "specific failure with unchanged task state", group="tasks-group", outcome="recovery")(denied())

    @case("tasks-group-rejected-inventory", "领取任务奖励", "inventory INSERT ignored and original message retried",
          "all tasks completed", "grant rollback and reservation recovery", group="tasks-group", outcome="recovery")
    async def rejected_inventory(probe):
        seed(probe)
        probe.seed(probe.context.paths.game_db,
            "CREATE TRIGGER refuse_task BEFORE INSERT ON back BEGIN SELECT RAISE(IGNORE); END")
        reply = await probe.command("领取任务奖励", number=1001400, allow_exception=True)
        after = snapshot(probe)
        probe.evidence.update(reply=reply, after=after)
        assert "失败" in reply and "领取成功" not in reply and not after["inventory"], reply
        assert all(row[1] == "started" for row in after["game_operations"]), after
        probe.seed(probe.context.paths.game_db, "DROP TRIGGER refuse_task")
        recovered = await probe.command("领取任务奖励", number=1001400)
        assert "领取成功" in recovered, recovered
        assert {item_id: count for _, item_id, count, _ in snapshot(probe)["inventory"]} == expected_items()
        probe.evidence["recovered"] = recovered

    @case("tasks-group-finalize-ignored", "领取任务奖励", "player confirmation ignored after durable grant",
          "all tasks completed", "no false success; original operation confirms without another grant", group="tasks-group", outcome="recovery")
    async def ignored_finalize(probe):
        seed(probe)
        probe.seed(probe.context.paths.player_db,
            "CREATE TRIGGER refuse_task BEFORE UPDATE OF daily_claimed ON xiuxian_tasks BEGIN SELECT RAISE(IGNORE); END")
        reply = await probe.command("领取任务奖励", number=1001401, allow_exception=True)
        after = snapshot(probe)
        probe.evidence.update(reply=reply, after=after)
        assert "失败" in reply and "领取成功" not in reply, reply
        assert after["game_operations"][0][1] == "granted" and after["reservations"], after
        assert json.loads(after["states"][0][3]) == []
        probe.seed(probe.context.paths.player_db, "DROP TRIGGER refuse_task")
        recovered = await probe.command("领取任务奖励", number=1001401)
        assert "领取成功" in recovered, recovered
        final = snapshot(probe)
        assert final["inventory"] == after["inventory"] and not final["reservations"]
        assert json.loads(final["states"][0][3])
        probe.evidence["recovered"] = recovered

    @case("tasks-group-unregistered-ban", "我的任务", "all commands for missing or banned users",
          "registered fixture and absent identity", "registration or ban reply without mutation", group="tasks-group", outcome="rejection")
    async def registration(probe):
        seed(probe)
        before = snapshot(probe)
        for command in COMMANDS:
            reply = await probe.command(command, actor="900009")
            assert "修仙界没有道友的信息" in reply, reply
        probe.player(is_ban=1)
        for command in COMMANDS:
            reply = await probe.command(command)
            assert "小黑屋" in reply, reply
        assert snapshot(probe) == before

    @case("tasks-group-inventory-full", "领取任务奖励", "full inventory and rejected replay",
          "completed real tasks, configured capacity one", "specific persisted item refusal without reward or claim", group="tasks-group", outcome="rejection")
    async def full_inventory(probe):
        from nonebot_plugin_xiuxian_2.features.tasks import task_data

        seed(probe)
        with patch.object(task_data, "XiuConfig", lambda: SimpleNamespace(max_goods_num=1)):
            reply = await probe.command("领取任务奖励", number=1001500)
        assert "背包容量不足" in reply, reply
        saved = snapshot(probe)
        replay = await probe.command("领取任务奖励", number=1001500)
        assert "背包容量不足" in replay and snapshot(probe) == saved and not saved["inventory"], replay
        ledger, = probe.rows(probe.context.paths.game_db,
            "SELECT result_json FROM operation_ledger WHERE operation_id='task-reward-claim:900001:1001500'")[0]
        data = json.loads(ledger)["data"]
        assert data["reason"] == "inventory_full" and data["subject"].startswith("item:"), data
        changed = await probe.command("领取任务奖励", "领取任务奖励 每日", number=1001500)
        assert "冲突" in changed and snapshot(probe) == saved, changed
        probe.evidence.update(reply=reply, replay=replay, reason=data["reason"], subject=data["subject"])

    @case("tasks-group-read-denial", "我的任务", "real projection SELECT denial",
          "current completed tasks", "logged reference without false progress", group="tasks-group", outcome="recovery")
    async def read_denial(probe):
        from nonebot_plugin_xiuxian_2.features.tasks import progress

        seed(probe)
        before = snapshot(probe)
        for command in COMMANDS[:3]:
            with deny_read(progress, "xiuxian_tasks"):
                reply = await probe.command(command, allow_exception=True)
            assert "定位号" in reply and "进行中" not in reply and snapshot(probe) == before, reply
        recovered = await probe.command("我的任务")
        assert "可领取" in recovered, recovered

    @case("tasks-group-delivery-failure", "领取任务奖励", "reply fails after grant, original request replayed",
          "completed real tasks", "committed rewards preserved and no duplicate grant", group="tasks-group", outcome="recovery")
    async def delivery(probe):
        from nonebot_plugin_xiuxian_2.features.tasks.presentation import tasks_commands as module

        seed(probe)
        original, sent = module.handle_send, []

        async def fail_first(*args, **kwargs):
            sent.append(1)
            if len(sent) == 1:
                raise RuntimeError("isolated task delivery failure")
            return await original(*args, **kwargs)

        with patch.object(module, "handle_send", fail_first):
            reply = await probe.command("领取任务奖励", number=1001501, allow_exception=True)
        assert "定位号" in reply and "isolated" not in reply, reply
        saved = snapshot(probe)
        assert saved["inventory"] and saved["game_operations"][0][1] == "applied"
        replay = await probe.command("领取任务奖励", number=1001501)
        assert "无需重复" in replay and snapshot(probe) == saved, replay
