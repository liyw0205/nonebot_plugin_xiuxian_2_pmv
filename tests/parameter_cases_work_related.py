"""Work items through the shared item matcher and real work SQL."""

from unittest.mock import patch

from tests.parameter_cases_work_group import seed, snapshot
from tests.parameter_cases_buff_display import clear_cooldown, deny_read


def load_work_related(context):
    from nonebot_plugin_xiuxian_2.features.back.presentation import back_commands  # noqa: F401


def state(probe):
    result = snapshot(probe)
    game = probe.context.paths.game_db
    result["items"] = probe.rows(game, "SELECT goods_id,goods_num,bind_num FROM back WHERE user_id='900001' ORDER BY goods_id")
    result["item_receipts"] = probe.rows(game, "SELECT operation_id,payload,action,item_remaining,result_snapshot FROM work_item_use_operations ORDER BY operation_id")
    return result


async def use(probe, item_id, *, number, quantity="1", allow_exception=False):
    from nonebot_plugin_xiuxian_2.infrastructure.config.item_catalog import Items

    name = Items().get_data_by_item_id(item_id)["name"]
    clear_cooldown(probe)
    return await probe.command("道具使用", f"道具使用 {name} {quantity}", number=number, allow_exception=allow_exception)


def register(case):
    @case("work-related-accelerate-replay", "道具使用", "real work token and same message replay", "one token and live work",
          "one token, one reward and receipt replay after exhaustion", group="work-related")
    async def accelerate(probe):
        seed(probe, active=True)
        probe.grant_item(20014, 1)
        reply = await use(probe, 20014, number=1003001)
        assert "获得修为" in reply and "未完成" not in reply, reply
        saved = state(probe)
        assert saved["assets"][0][2] > 0 and saved["items"] == [(20014, 0, 0)], saved
        repeated = await use(probe, 20014, number=1003001)
        probe.evidence.update(reply=reply, replay=repeated, committed=saved, replay_state=state(probe))
        assert "已经处理" in repeated and state(probe) == saved, repeated

    @case("work-related-capture-replay", "道具使用", "real capture token and original replay", "one token, idle player",
          "one token and frozen canonical offer replay", group="work-related")
    async def capture(probe):
        seed(probe)
        probe.grant_item(20015, 1)
        reply = await use(probe, 20015, number=1003002)
        assert "追捕令效果" in reply, reply
        saved = state(probe)
        assert saved["items"] == [(20015, 0, 0)] and len(saved["item_receipts"]) == 1, saved
        repeated = await use(probe, 20015, number=1003002)
        probe.evidence.update(reply=reply, replay=repeated, committed=saved, replay_state=state(probe))
        assert "已经处理" in repeated and state(probe) == saved, repeated

    @case("work-related-capture-snapshot-ignore", "道具使用", "offer INSERT ignored", "live token and old offer",
          "specific denial and complete inventory/offer rollback", group="work-related")
    async def capture_ignore(probe):
        seed(probe)
        probe.grant_item(20015, 2)
        before = state(probe)
        probe.seed(probe.context.paths.game_db, "CREATE TRIGGER refuse_work_item BEFORE INSERT ON work_offer_snapshots BEGIN SELECT RAISE(IGNORE); END")
        reply = await use(probe, 20015, number=1003003, allow_exception=True)
        probe.evidence.update(before=before, after=state(probe), reply=reply)
        assert "悬赏道具列表保存失败" in reply and state(probe) == before, reply
        probe.seed(probe.context.paths.game_db, "DROP TRIGGER refuse_work_item")
        restored = await use(probe, 20015, number=1003003)
        assert "追捕令效果" in restored, restored

    @case("work-related-accelerate-receipt-ignore", "道具使用", "item receipt INSERT ignored", "live token and work",
          "specific denial before any settlement or consumption", group="work-related")
    async def receipt_ignore(probe):
        seed(probe, active=True)
        probe.grant_item(20014, 2)
        before = state(probe)
        probe.seed(probe.context.paths.game_db, "CREATE TRIGGER refuse_work_item BEFORE INSERT ON work_item_use_operations BEGIN SELECT RAISE(IGNORE); END")
        reply = await use(probe, 20014, number=1003004, allow_exception=True)
        probe.evidence.update(before=before, after=state(probe), reply=reply)
        assert "操作记录保存失败" in reply and "已撤销" in reply and state(probe) == before, reply
        probe.seed(probe.context.paths.game_db, "DROP TRIGGER refuse_work_item")
        restored = await use(probe, 20014, number=1003004)
        assert "获得修为" in restored, restored

    @case("work-related-accelerate-delivery-failure", "道具使用", "delivery fails between acceleration and settlement",
          "one token and live work", "committed acceleration resumes settlement once", group="work-related")
    async def delivery(probe):
        from nonebot_plugin_xiuxian_2.features.work.presentation import work_commands as module

        seed(probe, active=True)
        probe.grant_item(20014, 1)
        with patch.object(module, "handle_send", side_effect=RuntimeError("isolated work item delivery")):
            failed = await use(probe, 20014, number=1003005, allow_exception=True)
        assert "定位号" in failed, failed
        committed = state(probe)
        assert committed["items"] == [(20014, 0, 0)] and not committed["settlements"], committed
        restored = await use(probe, 20014, number=1003005)
        assert "获得修为" in restored, restored
        saved = state(probe)
        assert saved["assets"][0][2] > 0 and len(saved["settlements"]) == 1
        await use(probe, 20014, number=1003005)
        assert state(probe) == saved

    @case("work-related-parameter-state-rejections", "道具使用", "zero/negative/huge/text/extra quantity and work states",
          "two real work tokens", "specific parameter/state refusal and no consumption", group="work-related")
    async def invalid(probe):
        seed(probe)
        probe.grant_item(20014, 2)
        probe.grant_item(20015, 2)
        before = state(probe)
        for index, quantity in enumerate(("0", "-1", "101", "abc", "1 extra")):
            reply = await use(probe, 20014, number=1003010 + index, quantity=quantity)
            assert ("数量" in reply or "格式错误" in reply) and state(probe) == before, reply
        idle = await use(probe, 20014, number=1003016)
        assert "尚未接取" in idle and state(probe) == before, idle
        seed(probe, active=True)
        before = state(probe)
        active = await use(probe, 20015, number=1003017)
        assert "悬赏" in active and state(probe) == before, active

    @case("work-related-previous-token-new-work", "道具使用", "old acceleration retried after a new work starts",
          "committed item receipt and replaced cooldown", "specific state refusal without settling the newer work", group="work-related")
    async def new_work(probe):
        from nonebot_plugin_xiuxian_2.features.work.presentation import work_commands as module

        seed(probe, active=True)
        probe.grant_item(20014, 1)
        with patch.object(module, "handle_send", side_effect=RuntimeError("isolated work item delivery")):
            await use(probe, 20014, number=1003020, allow_exception=True)
        seed(probe, active=True)
        before = state(probe)
        reply = await use(probe, 20014, number=1003020)
        assert ("work_state_changed" in reply or "悬赏状态变了" in reply) and state(probe) == before, reply

    @case("work-related-profile-denied", "道具使用", "real profile SELECT denied", "registered player with a token",
          "specific read failure instead of unregistered refusal", group="work-related")
    async def profile(probe):
        from nonebot_plugin_xiuxian_2.features.info import profile_repository

        seed(probe, active=True)
        probe.grant_item(20014, 1)
        before = state(probe)
        with deny_read(profile_repository, "user_xiuxian"):
            reply = await use(probe, 20014, number=1003021, allow_exception=True)
        assert "玩家档案读取失败" in reply and state(probe) == before, reply
