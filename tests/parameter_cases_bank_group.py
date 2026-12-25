"""Complete the real bank ingress branches beside the existing deposit cases."""

import inspect
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import patch


def state(probe):
    database = probe.context.paths.game_db
    return tuple(probe.rows(database, query) for query in (
        "SELECT user_id,stone FROM user_xiuxian ORDER BY user_id",
        "SELECT * FROM bank_accounts ORDER BY user_id",
        "SELECT * FROM bank_account_operations ORDER BY operation_id",
    ))


def register(case):
    @case("bank-help-info-upgrade-real", "灵庄", "空参数/帮助/信息/升级/全角空白/重放冲突",
          "真实注册玩家，1000000灵石，无账户", "帮助与查询不建档，首次升级扣200000且幂等，参数冲突不写",
          group="bank-group")
    async def help_upgrade(probe):
        before = state(probe)
        for text in ("灵庄", "灵庄 帮助", "灵庄信息", "灵庄 信息"):
            reply = await probe.command("灵庄", text)
            assert "灵庄" in reply and state(probe) == before, reply
        reply = await probe.command("灵庄", "灵庄\u3000升级会员", number=990100)
        assert "成功升级" in reply, reply
        database = probe.context.paths.game_db
        assert probe.rows(database, "SELECT stone FROM user_xiuxian WHERE user_id='900001'") == [(800000,)]
        assert probe.rows(database, "SELECT saved_stone,bank_level FROM bank_accounts") == [(0, "2")]
        before = state(probe)
        replay = await probe.command("灵庄", "灵庄升级会员", number=990100)
        assert "不会再次存取或扣费" in replay and state(probe) == before, replay
        for text in ("灵庄升级会员 extra", "灵庄信息 extra", "灵庄结算 extra", "灵庄 未知"):
            reply = await probe.command("灵庄", text)
            assert "正确" in reply and state(probe) == before, reply
        probe.evidence.update(first_upgrade=True, replay_unchanged=True, help_info_readonly=True)

    @case("bank-withdrawal-boundaries-real", "灵庄", "提款余额边界/非法金额/同事件改金额/多玩家",
          "真实存入1000并形成永久回执", "拒绝均不写，精确取清并重放，另一个玩家保持隔离",
          group="bank-group", outcome="recovery")
    async def withdrawal(probe):
        assert "成功" in await probe.command("灵庄", "灵庄存灵石 1000", number=990200)
        before = state(probe)
        for amount in ("", "0", "-1", "1.5", "100 extra", "9" * 350, "1001"):
            reply = await probe.command("灵庄", "灵庄取灵石 " + amount)
            assert "正确" in reply or "不足" in reply, reply
            assert state(probe) == before
        reply = await probe.command("灵庄", "灵庄取灵石 1000", number=990201)
        assert "取款成功" in reply, reply
        assert probe.rows(probe.context.paths.game_db, "SELECT saved_stone FROM bank_accounts") == [(0,)]
        after = state(probe)
        reply = await probe.command("灵庄", "灵庄取灵石 1000", number=990201)
        assert "不会再次存取或扣费" in reply and state(probe) == after, reply
        reply = await probe.command("灵庄", "灵庄取灵石 999", number=990201)
        assert "另一笔灵庄操作" in reply and state(probe) == after, reply
        reply = await probe.command("灵庄", "灵庄取灵石 1", actor="900002")
        assert "不足" in reply and state(probe) == after, reply
        reply = await probe.command("灵庄", "灵庄信息", actor="900099")
        assert "修仙界没有" in reply and state(probe) == after, reply
        probe.evidence.update(exact_withdrawal=True, replay_unchanged=True, conflict_unchanged=True,
                              invalid_amounts=6, isolated=True)

    @case("bank-interest-hours-and-limits-real", "灵庄", "跨整小时结息/重复/存储上限/最大会员",
          "真实1000存款，固定两小时时钟，原利率/会员配置", "结息4且同事件不重复，上限/最高等级拒绝不写",
          group="bank-group")
    async def interest(probe):
        from nonebot_plugin_xiuxian_2.features.bank.presentation import bank_commands as command
        clock = SimpleNamespace(now=lambda: datetime(2026, 11, 30, 12))
        with patch.object(command.bank_command_application, "clock", clock):
            await probe.command("灵庄", "灵庄存灵石 1000", number=990300)
            probe.seed(probe.context.paths.game_db,
                       "UPDATE bank_accounts SET updated_at='2026-11-30T10:00:00' WHERE user_id='900001'")
            wallet = state(probe)[0]
            reply = await probe.command("灵庄", "灵庄结算", number=990301)
            assert "结息成功" in reply and "获得灵石：4枚" in reply, reply
            assert state(probe)[0][0][1] == wallet[0][1] + 4
            after = state(probe)
            assert "不会再次存取或扣费" in await probe.command("灵庄", "灵庄结算", number=990301)
            assert state(probe) == after
            probe.player(stone=10_000_000)
            before = state(probe)
            reply = await probe.command("灵庄", "灵庄存灵石 1000000")
            assert "上限" in reply and state(probe) == before, reply
            probe.seed(probe.context.paths.game_db, "UPDATE bank_accounts SET bank_level='12' WHERE user_id='900001'")
            before = state(probe)
            reply = await probe.command("灵庄", "灵庄升级会员")
            assert "最大的会员" in reply and state(probe) == before, reply
        probe.evidence.update(interest=4, exact_hours=2, replay_unchanged=True, limits_unchanged=True)

    @case("bank-ingress-receipt-ignore-rollback", "灵庄", "存/取/升级/结息回执拒写后恢复",
          "真实账户，SQLite触发器忽略永久回执插入", "每个入口具体失败且整笔回滚，去掉触发器同事件只提交一次",
          group="bank-group", outcome="recovery")
    async def rollback(probe):
        database = probe.context.paths.game_db
        await probe.command("灵庄", "灵庄存灵石 1000", number=990400)
        for index, suffix in enumerate(("存灵石 100", "取灵石 100", "升级会员", "结算")):
            before = state(probe)
            probe.seed(database, "CREATE TRIGGER probe_bank_receipt_ignore BEFORE INSERT ON bank_account_operations "
                       "BEGIN SELECT RAISE(IGNORE); END")
            try:
                reply = await probe.command("灵庄", "灵庄" + suffix, number=990410 + index, allow_exception=True)
                assert "灵庄操作记录保存失败" in reply and "暂时无法确认操作结果" not in reply, reply
                assert state(probe) == before
            finally:
                probe.seed(database, "DROP TRIGGER probe_bank_receipt_ignore")
            reply = await probe.command("灵庄", "灵庄" + suffix, number=990410 + index)
            assert "成功" in reply, reply
            after = state(probe)
            assert "不会再次存取或扣费" in await probe.command("灵庄", "灵庄" + suffix, number=990410 + index)
            assert state(probe) == after
        probe.evidence.update(rollback_actions=4, same_event_recovery=True, replay_unchanged=True)

    @case("bank-opt-in-four-real-entries", "灵庄新存灵石", "显式启用四条件入口，真实存/取/结息/升级/重放",
          "复用实际生命周期holder，装配实际银行应用，默认生产配置不变", "四条注册matcher/DI进入真实SQLite且资产/回执一致",
          group="bank-group")
    async def optional(probe):
        import nonebot
        from tests.command_probe import inventory
        from nonebot_plugin_xiuxian_2.adapters.nonebot.commands import (
            register_bank_first_use_matcher, register_bank_first_use_extended_matchers,
        )
        from nonebot_plugin_xiuxian_2.adapters.nonebot.matchers import rebuild_on_compat_index
        from nonebot_plugin_xiuxian_2.features.bank.account_application import BankDepositApplication
        from nonebot_plugin_xiuxian_2.features.bank.account_withdrawal_application import BankWithdrawalApplication
        from nonebot_plugin_xiuxian_2.features.bank.account_interest_application import BankInterestApplication
        from nonebot_plugin_xiuxian_2.features.bank.account_upgrade_application import BankUpgradeApplication

        database = probe.context.paths.game_db
        probe.context.services.update(bank_first_use=BankDepositApplication(database),
            bank_first_use_withdrawal=BankWithdrawalApplication(database),
            bank_first_use_interest=BankInterestApplication(database), bank_first_use_upgrade=BankUpgradeApplication(database))
        driver = nonebot.get_driver()
        hook = driver._xiuxian_refactored_lifecycle_hooks[0]
        holder = inspect.getclosurevars(hook).nonlocals["holder"]
        register_bank_first_use_matcher(driver, holder, limit=1_000_000)
        register_bank_first_use_extended_matchers(driver, holder)
        rebuild_on_compat_index()
        probe.entries = inventory()
        for index, (name, args) in enumerate((("灵庄新存灵石", "1000"), ("灵庄新取灵石", "400"),
                                             ("灵庄新结息", "5"), ("灵庄新升级", "2 50"))):
            reply = await probe.command(name, f"{name} {args}", number=990500 + index)
            assert "成功" in reply, (name, reply)
            after = state(probe)
            reply = await probe.command(name, f"{name} {args}", number=990500 + index)
            assert "已经处理" in reply and state(probe) == after, reply
        assert probe.rows(database, "SELECT stone FROM user_xiuxian WHERE user_id='900001'") == [(999355,)]
        assert probe.rows(database, "SELECT saved_stone,bank_level FROM bank_accounts") == [(600, "2")]
        assert len(probe.rows(database, "SELECT * FROM bank_account_operations")) == 4
        probe.evidence.update(opt_in_commands=4, real_sqlite=True, replay_unchanged=True)
