"""Work subroutes through the real regex matcher and SQL repositories."""

from datetime import datetime
import json
import random
from types import SimpleNamespace
from unittest.mock import patch

from tests.parameter_cases_buff_display import clear_cooldown, deny_read

MOMENT = datetime(2099, 1, 1, 12)


def load_work(context):
    from nonebot_plugin_xiuxian_2.features.work import migrations
    from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger, OutboxStore

    with DatabaseUnitOfWork(context.paths.game_db) as uow:
        OperationLedger().ensure_schema(uow)
        OutboxStore().ensure_schema(uow)
        for name in migrations.__all__:
            getattr(migrations, name)(uow)
    from nonebot_plugin_xiuxian_2.features.work.presentation import work_commands as module

    module.runtime_clock = SimpleNamespace(now=lambda: MOMENT)
    module.runtime_random = random.Random(91)
    from nonebot_plugin_xiuxian_2.features.work.reminder_application import WorkReminderApplication

    def deferred_task(coroutine):
        coroutine.close()
        return SimpleNamespace(cancel=lambda: None, done=lambda: False)

    module.work_reminder_application = WorkReminderApplication(clock=module.runtime_clock, create_task=deferred_task)


def seed(probe, *, active=False, ready=False, count=3):
    probe.player(stone=10**8, exp=0, work_num=count, user_stamina=100)
    offer = dict(tasks={name: dict(rate=90, award=1000 + index, time=30, item_id=0)
                        for index, name in enumerate(("fixture-b", "fixture-a", "fixture-c"))},
                 task_order=["fixture-b", "fixture-c", "fixture-a"], status=2 if active else 1,
                 refresh_time=MOMENT.strftime("%Y-%m-%d %H:%M:%S"), user_level="练气境初期")
    started = "" if ready else MOMENT.strftime("%Y-%m-%d %H:%M:%S")
    game = probe.context.paths.game_db
    probe.seed(game, "INSERT OR REPLACE INTO user_cd(user_id,type,create_time,scheduled_time) VALUES('900001',?,?,?)",
               (2 if active else 0, started if active else "0", "fixture-c" if active else None))
    probe.seed(game, "INSERT OR REPLACE INTO work_offer_snapshots VALUES('900001',?,?)", (json.dumps(offer), "fixture"))
    if active:
        probe.seed(game, "INSERT OR REPLACE INTO work_active_snapshots VALUES('900001',?,?)",
                   (json.dumps(dict(offer, scheduled_time="fixture-c", create_time=started)), "fixture"))
    else:
        probe.seed(game, "DELETE FROM work_active_snapshots WHERE user_id='900001'")
    return offer


def snapshot(probe):
    game = probe.context.paths.game_db
    return dict(assets=probe.rows(game, "SELECT user_id,stone,exp,work_num FROM user_xiuxian ORDER BY user_id"),
        cooldown=probe.rows(game, "SELECT user_id,type,create_time,scheduled_time FROM user_cd ORDER BY user_id"),
        offers=probe.rows(game, "SELECT * FROM work_offer_snapshots ORDER BY user_id"),
        active=probe.rows(game, "SELECT * FROM work_active_snapshots ORDER BY user_id"),
        claims=probe.rows(game, "SELECT operation_id,payload,task_name FROM work_claim_operations ORDER BY operation_id"),
        refresh=probe.rows(game, "SELECT operation_id,payload,remaining_count FROM work_refresh_operations ORDER BY operation_id"),
        settlements=probe.rows(game, "SELECT operation_id,payload,exp FROM work_settlement_operations ORDER BY operation_id"))


async def command(probe, text=None, **kwargs):
    clear_cooldown(probe)
    return await probe.command("悬赏令", text, **kwargs)


def register(case):
    @case("work-group-views", "悬赏令", "bare/view/private and ordered offers", "three frozen offers",
          "live owner status with stable numbering", group="work-group")
    async def views(probe):
        seed(probe)
        for index, text in enumerate(("悬赏令", "悬赏令查看")):
            reply = await command(probe, text, event_type="private" if index else "group")
            assert "fixture-b" in reply and reply.index("fixture-c") < reply.index("fixture-a"), reply

    @case("work-group-claim-replay", "悬赏令", "claim number 2, original replay and parameter conflict",
          "ordered offer and no active work", "one canonical claim and specific replay", group="work-group")
    async def claim_replay(probe):
        seed(probe)
        reply = await command(probe, "悬赏令接取 2", number=1002001)
        assert "成功接取" in reply and "fixture-c" in reply, reply
        saved = snapshot(probe)
        repeated = await command(probe, "悬赏令接取 2", number=1002001)
        assert "无需重复" in repeated and snapshot(probe) == saved, repeated
        conflict = await command(probe, "悬赏令接取 1", number=1002001)
        assert "冲突" in conflict or "失效" in conflict, conflict
        assert snapshot(probe) == saved

    @case("work-group-claim-ignore", "悬赏令", "active snapshot INSERT ignored", "real SQL trigger",
          "whole claim rolls back and original message recovers", group="work-group")
    async def claim_ignore(probe):
        seed(probe)
        before = snapshot(probe)
        probe.seed(probe.context.paths.game_db, "CREATE TRIGGER refuse_work BEFORE INSERT ON work_active_snapshots BEGIN SELECT RAISE(IGNORE); END")
        reply = await command(probe, "悬赏令接取 1", number=1002002, allow_exception=True)
        probe.evidence.update(before=before, after=snapshot(probe), reply=reply)
        assert "悬赏活动快照保存失败" in reply, reply
        assert snapshot(probe) == before
        probe.seed(probe.context.paths.game_db, "DROP TRIGGER refuse_work")
        restored = await command(probe, "悬赏令接取 1", number=1002002)
        assert "成功接取" in restored, restored

    @case("work-group-settle-replay", "悬赏令", "ready settlement and original replay", "blank start time permits settlement",
          "frozen reward and receipt replay after cooldown clear", group="work-group")
    async def settle_replay(probe):
        seed(probe, active=True, ready=True)
        reply = await command(probe, "悬赏令结算", number=1002003)
        assert "获得修为" in reply and "未完成" not in reply, reply
        saved = snapshot(probe)
        assert saved["assets"][0][2] > 0, saved
        repeated = await command(probe, "悬赏令结算", number=1002003)
        assert "无需重复" in repeated and snapshot(probe) == saved, repeated

    @case("work-group-refresh-ignore", "悬赏令", "forced refresh snapshot INSERT ignored", "old offer and live refresh count",
          "counter and offer rollback with specific reason", group="work-group")
    async def refresh_ignore(probe):
        seed(probe)
        before = snapshot(probe)
        probe.seed(probe.context.paths.game_db, "CREATE TRIGGER refuse_work BEFORE INSERT ON work_offer_snapshots BEGIN SELECT RAISE(IGNORE); END")
        reply = await command(probe, "悬赏令确认刷新", number=1002004, allow_exception=True)
        probe.evidence.update(before=before, after=snapshot(probe), reply=reply)
        assert "悬赏刷新列表保存失败" in reply, reply
        assert snapshot(probe) == before
        probe.seed(probe.context.paths.game_db, "DROP TRIGGER refuse_work")
        restored = await command(probe, "悬赏令确认刷新", number=1002004)
        assert "剩余刷新次数：2次" in restored, restored

    @case("work-group-profile-denied", "悬赏令", "profile SELECT denied", "registered player",
          "specific read failure without gameplay mutation", group="work-group")
    async def profile_denied(probe):
        from nonebot_plugin_xiuxian_2.features.info import profile_repository

        seed(probe)
        before = snapshot(probe)
        with deny_read(profile_repository, "user_xiuxian"):
            reply = await command(probe, allow_exception=True)
        assert "玩家档案读取失败" in reply, reply
        assert snapshot(probe) == before

    @case("work-group-refresh-replay", "悬赏令", "ordinary/forced refresh and frozen replay", "one available refresh",
          "one decrement and original offer replays after exhaustion", group="work-group")
    async def refresh_replay(probe):
        from nonebot_plugin_xiuxian_2.features.work.presentation import work_commands as module
        from nonebot_plugin_xiuxian_2.features.work.reward_data_source import PLAYERSDATA

        for index, text in enumerate(("悬赏令刷新", "悬赏令确认刷新")):
            seed(probe, count=1)
            if index == 0:
                probe.seed(probe.context.paths.game_db, "DELETE FROM work_offer_snapshots WHERE user_id='900001'")
                legacy = PLAYERSDATA / "900001" / "workinfo.json"
                if legacy.exists():
                    legacy.unlink()
            reply = await command(probe, text, number=1002010 + index)
            assert "剩余刷新次数：0次" in reply, reply
            saved = snapshot(probe)
            assert module.work_reminder_application.state("900001").pending
            repeated = await command(probe, text, number=1002010 + index)
            assert "无需重复" in repeated and snapshot(probe) == saved, repeated

    @case("work-group-abort-reset", "悬赏令", "active abort, unaccepted abort, reset and replay", "live owner work",
          "capped penalty only for active abort and full cleanup", group="work-group")
    async def abort_reset(probe):
        for index, (text, active, penalty) in enumerate((("悬赏令终止", True, 4000000),
                ("悬赏令终止", False, 0), ("悬赏令重置", True, 0))):
            seed(probe, active=active)
            reply = await command(probe, text, number=1002020 + index)
            assert "已终止" in reply or "已重置" in reply, reply
            saved = snapshot(probe)
            assert saved["assets"][0][1] == 10**8 - penalty and not saved["active"] and not saved["offers"], saved
            repeated = await command(probe, text, number=1002020 + index)
            assert "定位号" not in repeated and snapshot(probe) == saved, repeated

    @case("work-group-invalid-index", "悬赏令", "missing/zero/negative/huge/text index", "available offer",
          "specific format refusal and no business writes", group="work-group")
    async def invalid_index(probe):
        seed(probe)
        before = snapshot(probe)
        for value in ("", "0", "-1", "4", "100000000000000000000", "abc"):
            reply = await command(probe, "悬赏令接取 " + value)
            assert "正确的悬赏编号" in reply and snapshot(probe) == before, reply

    @case("work-group-registration-state", "悬赏令", "missing/banned and active work", "isolated identities",
          "specific role and work state refusal", group="work-group")
    async def registration(probe):
        seed(probe)
        before = snapshot(probe)
        missing = await command(probe, actor="900009")
        assert "修仙界没有道友的信息" in missing and snapshot(probe) == before, missing
        probe.player(is_ban=1)
        banned = await command(probe)
        assert "小黑屋" in banned and snapshot(probe) == before, banned
        probe.player(is_ban=0)
        seed(probe, active=True)
        before = snapshot(probe)
        waiting = await command(probe, "悬赏令结算")
        assert "剩余时间" in waiting and snapshot(probe) == before, waiting

    @case("work-group-status-read-denial", "悬赏令", "real status SELECT denied", "persisted work offer",
          "logged location and no false empty status", group="work-group")
    async def status_denial(probe):
        from nonebot_plugin_xiuxian_2.features.work import status_repository

        seed(probe)
        before = snapshot(probe)
        with deny_read(status_repository, "work_offer_snapshots"):
            reply = await command(probe, allow_exception=True)
        assert "定位号" in reply and "没有查到" not in reply and snapshot(probe) == before, reply

    @case("work-group-delivery-failure", "悬赏令", "send fails after committed claim", "valid frozen offer",
          "original request recovers without repeat claim", group="work-group")
    async def delivery(probe):
        from nonebot_plugin_xiuxian_2.features.work.presentation import work_commands as module

        seed(probe)
        with patch.object(module, "send_work_message", side_effect=RuntimeError("isolated work delivery")):
            reply = await command(probe, "悬赏令接取 1", number=1002030, allow_exception=True)
        assert "定位号" in reply and "isolated" not in reply, reply
        saved = snapshot(probe)
        assert len(saved["claims"]) == 1
        repeated = await command(probe, "悬赏令接取 1", number=1002030)
        assert "无需重复" in repeated and snapshot(probe) == saved, repeated

    @case("work-group-expiry-and-help", "悬赏令", "expired/empty/help and zero refresh count", "real owner snapshots",
          "expiry persisted, specific empty/exhausted replies and help", group="work-group")
    async def expiry(probe):
        from nonebot_plugin_xiuxian_2.features.work.reward_data_source import PLAYERSDATA

        offer = seed(probe, count=0)
        offer["refresh_time"] = "2000-01-01 00:00:00"
        probe.seed(probe.context.paths.game_db, "UPDATE work_offer_snapshots SET snapshot=? WHERE user_id='900001'", (json.dumps(offer),))
        reply = await command(probe, "悬赏令查看")
        assert "已过期" in reply, reply
        stored = json.loads(probe.rows(probe.context.paths.game_db, "SELECT snapshot FROM work_offer_snapshots WHERE user_id='900001'")[0][0])
        assert stored["status"] == 0
        exhausted = await command(probe, "悬赏令刷新")
        assert "次数已用尽" in exhausted, exhausted
        probe.seed(probe.context.paths.game_db, "DELETE FROM work_offer_snapshots WHERE user_id='900001'")
        legacy = PLAYERSDATA / "900001" / "workinfo.json"
        if legacy.exists():
            legacy.unlink()
        empty = await command(probe)
        assert "没有查到" in empty, empty
        help_reply = await command(probe, "悬赏令帮助")
        assert "悬赏令帮助" in help_reply and "悬赏令接取" in help_reply, help_reply
