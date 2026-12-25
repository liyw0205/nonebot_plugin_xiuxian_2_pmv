"""Daily and novice rewards through real matcher, receipts and SQLite writes."""

from contextlib import contextmanager
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import patch


CREATED = datetime(2026, 11, 11)


def load_beg(context, *, claimed_index=True):
    from nonebot_plugin_xiuxian_2.features.beg.migrations import apply_beg, apply_beg_claimed_flag_index
    from nonebot_plugin_xiuxian_2.features.beg.presentation import beg_commands
    from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger

    with DatabaseUnitOfWork(context.paths.game_db) as uow:
        apply_beg(uow)
        if claimed_index:
            apply_beg_claimed_flag_index(uow)
        OperationLedger().ensure_schema(uow)
    return beg_commands


def state(probe):
    return tuple(probe.rows(probe.context.paths.game_db, query) for query in (
        "SELECT user_id,stone,is_beg,is_novice FROM user_xiuxian WHERE user_id IN ('900001','900002') ORDER BY user_id",
        "SELECT user_id,goods_id,goods_name,goods_type,goods_num,bind_num FROM back ORDER BY user_id,goods_id",
        "SELECT operation_id,payload,stone_reward,stone FROM beg_daily_reward_operations ORDER BY operation_id",
        "SELECT operation_id,payload,stone FROM novice_gift_claim_operations ORDER BY operation_id",
        "SELECT operation_id,action,status FROM operation_ledger WHERE action LIKE 'beg.%' ORDER BY operation_id,action",
    ))


@contextmanager
def settings(probe):
    from nonebot_plugin_xiuxian_2.features.beg.presentation import beg_commands as module

    application = module.beg_command_application
    level = next(iter(application.levels_provider()))
    for user in ("900001", "900002"):
        probe.player(user, create_time=str(CREATED), stone=1000, is_beg=0, is_novice=0,
                     sect_id=None, root_type="\u5929\u7075\u6839", level=level)
    clock = SimpleNamespace(now=lambda: CREATED + timedelta(days=1))
    with patch.object(application, "clock", clock), \
            patch.object(application.rng, "randint", side_effect=lambda lower, upper: lower):
        yield application


def register(case):
    @case("beg-daily-valid-replay-reset", "\u4ed9\u9014\u5947\u7f18", "daily / replay / reset / private player",
          "eligible players with a fixed clock and RNG; actual configuration and SQL",
          "exact wallet reward, one receipt and ledger; replay is stable; reset permits next claim",
          group="beg-group")
    async def daily(probe):
        command = "\u4ed9\u9014\u5947\u7f18"
        with settings(probe) as application:
            reward = application.config_provider().beg_lingshi_lower_limit
            reply = await probe.command(command, number=997001)
            assert f"{reward}" in reply and "\u4f60\u83b7\u5f97\u4e86" in reply, reply
            assert state(probe)[0] == [("900001", 1000 + reward, 1, 0), ("900002", 1000, 0, 0)]
            after = state(probe)
            assert "\u4e0d\u4f1a\u91cd\u590d\u9886\u53d6" in await probe.command(command, number=997001)
            assert state(probe) == after
            assert "\u4eca\u65e5\u673a\u7f18\u5df2\u7ecf\u9886\u53d6" in await probe.command(command, number=997002)
            assert state(probe)[0:4] == after[0:4]
            reply = await probe.command(command, number=997003, actor="900002", event_type="private")
            assert "\u4f60\u83b7\u5f97\u4e86" in reply, reply
            reset = application.application.reset_daily_claim_flag("2026-11-13")
            assert reset.status == "applied", reset
            assert "\u4f60\u83b7\u5f97\u4e86" in await probe.command(command, number=997004)
            assert state(probe)[0][0] == ("900001", 1000 + 2 * reward, 1, 0)
            probe.evidence.update(reward=reward, final_state=state(probe), replay_unchanged=True,
                                  private_second_player=True, real_daily_reset=True)

    @case("beg-novice-valid-replay-private", "\u65b0\u624b\u793c\u5305", "gift / replay / private player / bound inventory",
          "eligible players, actual gift catalog and empty inventory",
          "exact configured wallet and every bound item; event replay does not grant again",
          group="beg-group")
    async def novice(probe):
        command = "\u65b0\u624b\u793c\u5305"
        with settings(probe) as application:
            stone, rewards = application._gift()
            assert stone > 0 and rewards
            for user, number, event_type in (("900001", 997101, "group"), ("900002", 997102, "private")):
                reply = await probe.command(command, actor=user, number=number, event_type=event_type)
                assert "\u9886\u53d6\u6210\u529f" in reply, reply
                actual = probe.rows(probe.context.paths.game_db,
                    "SELECT goods_id,goods_num,bind_num FROM back WHERE user_id=? ORDER BY goods_id", (user,))
                assert actual == [(row["id"], row["amount"], row["amount"]) for row in rewards], actual
                assert probe.rows(probe.context.paths.game_db,
                    "SELECT stone,is_novice FROM user_xiuxian WHERE user_id=?", (user,)) == [(1000 + stone, 1)]
                after = state(probe)
                assert "\u4e0d\u4f1a\u91cd\u590d\u9886\u53d6" in await probe.command(command, actor=user, number=number, event_type=event_type)
                assert state(probe) == after
            before = state(probe)
            reply = await probe.command(command, number=997103)
            assert "\u5df2\u7ecf\u9886\u53d6\u8fc7" in reply, reply
            assert state(probe)[0:4] == before[0:4]
            probe.evidence.update(stone=stone, rewards=rewards, final_state=state(probe),
                                  replay_unchanged=True, private_second_player=True)

    @case("beg-daily-eligibility", "\u4ed9\u9014\u5947\u7f18", "sect / root / realm / account-age boundaries / missing player",
          "distinct valid player snapshots for each eligibility branch",
          "specific rejection leaves wallet and receipts unchanged; day-floor boundary remains eligible",
          group="beg-group")
    async def eligibility(probe):
        command = "\u4ed9\u9014\u5947\u7f18"
        with settings(probe) as application:
            maximum = application.config_provider().beg_max_level
            cases = (
                ({"sect_id": 1, "root_type": "\u4f2a\u7075\u6839"}, "\u5b97\u95e8\u5e87\u4f51"),
                ({"sect_id": None, "root_type": "\u8f6e\u56de\u9053\u679c"}, "\u8f6e\u56de\u5927\u80fd"),
                ({"root_type": "\u771f\u00b7\u8f6e\u56de\u9053\u679c"}, "\u8f6e\u56de\u5927\u80fd"),
                ({"root_type": "\u5929\u7075\u6839", "level": maximum}, "\u4fee\u4e3a\u5df2\u8d85\u8fc7"),
                ({"level": next(iter(application.levels_provider())),
                  "create_time": str(CREATED - timedelta(days=7))}, "\u8fc7\u4e86\u65b0\u624b\u671f"),
            )
            for index, (values, message) in enumerate(cases):
                probe.player(**values)
                before = state(probe)
                reply = await probe.command(command, number=997200 + index)
                assert message in reply, reply
                assert state(probe)[0:4] == before[0:4]
            before = state(probe)
            assert "\u4fee\u4ed9\u754c\u6ca1\u6709" in await probe.command(command, actor="900099")
            assert state(probe) == before
            days = application.config_provider().beg_max_days
            probe.player(create_time=str(CREATED + timedelta(days=1) - timedelta(days=days, seconds=1)))
            assert "\u4f60\u83b7\u5f97\u4e86" in await probe.command(command, number=997210)
            probe.evidence.update(eligibility_branches=len(cases), daily_floor_age_preserved=True,
                                  final_state=state(probe))

    @case("beg-novice-age-capacity", "\u65b0\u624b\u793c\u5305", "inventory limit / exact expiry / missing player",
          "actual catalog reward; one item at capacity; exact and expired account creation",
          "capacity and expired claims grant nothing; exact deadline succeeds with all items",
          group="beg-group")
    async def capacity(probe):
        command = "\u65b0\u624b\u793c\u5305"
        with settings(probe) as application:
            config = application.config_provider()
            _, rewards = application._gift()
            item = rewards[-1]
            probe.grant_item(item["id"], config.max_goods_num)
            before = state(probe)
            reply = await probe.command(command, number=997300)
            assert "\u80cc\u5305\u7a7a\u95f4\u4e0d\u8db3" in reply, reply
            assert state(probe)[0:4] == before[0:4]
            probe.seed(probe.context.paths.game_db, "DELETE FROM back WHERE user_id='900001'")
            deadline = CREATED + timedelta(days=1) - timedelta(days=config.beg_max_days)
            probe.player(create_time=str(deadline - timedelta(seconds=1)))
            before = state(probe)
            reply = await probe.command(command, number=997301)
            assert "\u4ec5\u9650\u521b\u5efa\u89d2\u8272" in reply, reply
            assert state(probe)[0:4] == before[0:4]
            probe.player(create_time=str(deadline))
            assert "\u9886\u53d6\u6210\u529f" in await probe.command(command, number=997302)
            before = state(probe)
            assert "\u4fee\u4ed9\u754c\u6ca1\u6709" in await probe.command(command, actor="900099")
            assert state(probe) == before
            probe.evidence.update(exact_deadline=True, full_inventory_unchanged=True, final_state=state(probe))

    @case("beg-write-refusal-recovery", "\u65b0\u624b\u793c\u5305", "daily/gift receipt and inventory insert/update refusal",
          "SQLite RAISE(IGNORE) after prior real writes; original event identity retained",
          "specific refusal, full rollback, original-event recovery and stable replay",
          group="beg-group", outcome="recovery")
    async def refusal(probe):
        from nonebot_plugin_xiuxian_2.core.player_reasons import reason_text

        database = probe.context.paths.game_db
        with settings(probe) as application:
            _, rewards = application._gift()
            item = rewards[-1]
            for index, (command, table, event, condition, reason) in enumerate((
                ("\u4ed9\u9014\u5947\u7f18", "beg_daily_reward_operations", "INSERT", "1", "beg_daily_receipt_write_rejected"),
                ("\u65b0\u624b\u793c\u5305", "novice_gift_claim_operations", "INSERT", "1", "novice_receipt_write_rejected"),
                ("\u65b0\u624b\u793c\u5305", "back", "INSERT", f"NEW.goods_id={item['id']}", "novice_reward_write_rejected"),
                ("\u65b0\u624b\u793c\u5305", "back", "UPDATE", f"NEW.goods_id={item['id']}", "novice_reward_write_rejected"),
            )):
                probe.player(stone=1000, is_beg=0, is_novice=0)
                probe.seed(database, "DELETE FROM back WHERE user_id='900001'")
                if event == "UPDATE":
                    probe.grant_item(item["id"], 1)
                before = state(probe)
                probe.seed(database, f"CREATE TRIGGER refuse_beg BEFORE {event} ON {table} WHEN {condition} BEGIN SELECT RAISE(IGNORE); END")
                try:
                    reply = await probe.command(command, number=997400 + index)
                    assert reason_text(reason) in reply and "\u5df2\u64a4\u9500" in reply, reply
                    assert state(probe) == before
                finally:
                    probe.seed(database, "DROP TRIGGER refuse_beg")
                reply = await probe.command(command, number=997400 + index)
                assert "\u4f60\u83b7\u5f97\u4e86" in reply or "\u9886\u53d6\u6210\u529f" in reply, reply
                after = state(probe)
                assert "\u4e0d\u4f1a\u91cd\u590d\u9886\u53d6" in await probe.command(command, number=997400 + index)
                assert state(probe) == after
            probe.evidence.update(refused_writes=4, full_rollback=True, same_event_recovery=True,
                                  replay_unchanged=True, final_state=state(probe))

    @case("beg-delivery-failure-replay", "\u4ed9\u9014\u5947\u7f18", "delivery failure after committed daily and gift rewards",
          "real transactions complete before the successful-reply sender raises",
          "safe logged reference without rollback claims; same-event replay does not grant again",
          group="beg-group", outcome="recovery")
    async def delivery(probe):
        import re
        from nonebot_plugin_xiuxian_2.adapters.nonebot import command_guard
        from nonebot_plugin_xiuxian_2.features.beg.presentation import beg_commands as module

        with settings(probe):
            for index, command in enumerate(("\u4ed9\u9014\u5947\u7f18", "\u65b0\u624b\u793c\u5305")):
                before = state(probe)
                error = RuntimeError("private delivery detail")
                with patch.object(module, "handle_send", side_effect=error), patch.object(command_guard, "logger") as log:
                    reply = await probe.command(command, number=997500 + index)
                reference = re.search(r"\u5b9a\u4f4d\u53f7\uff1a([0-9a-f]{12})", reply)
                assert reference and "private delivery" not in reply and "\u5df2\u64a4\u9500" not in reply, reply
                log.opt.assert_called_once_with(exception=error)
                assert reference.group(1) in log.opt.return_value.error.call_args.args[0]
                after = state(probe)
                assert after[0] != before[0] and len(after[-1]) == len(before[-1]) + 1
                assert after[-1][-1][-1] == "applied"
                assert "\u4e0d\u4f1a\u91cd\u590d\u9886\u53d6" in await probe.command(command, number=997500 + index)
                assert state(probe) == after
            probe.evidence.update(committed_despite_send_failure=True, replay_unchanged=True, final_state=state(probe))
