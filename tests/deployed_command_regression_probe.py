"""Finite release-bug regressions with real routing, DI, handlers and SQLite."""
import asyncio
from contextlib import AsyncExitStack
import importlib
import inspect
from pathlib import Path
import shutil
import sys
import traceback
from unittest.mock import patch

import tests
from tests.command_probe import install_boundary, isolate_source


PREFIX = "src.plugins.nonebot_plugin_xiuxian_2"
CASES = []


def mod(name):
    return importlib.import_module(PREFIX + "." + name)


def rows(database, table):
    with mod("infrastructure.database").DatabaseUnitOfWork(database, read_only=True) as uow:
        assert uow.query_one("PRAGMA integrity_check")["integrity_check"] == "ok"
        return [dict(row) for row in uow.query_all(f'SELECT * FROM "{table}" ORDER BY rowid')]


def stamina():
    return int(next(row for row in rows(tests._data_dir / "xiuxian.db", "user_xiuxian")
                    if str(row["user_id"]) == "900001")["user_stamina"])


async def invoke(matcher, text, *, private=False, message_id=None):
    import nonebot
    from nonebot.adapters.onebot.v11 import Adapter, Bot, Message, GroupMessageEvent, PrivateMessageEvent
    from nonebot.adapters.onebot.v11.bot import _check_at_me
    from nonebot.exception import StopPropagation
    from nonebot.log import logger
    from nonebot.matcher import matchers
    from nonebot.message import _check_matcher, check_and_run_matcher
    from nonebot.rule import TrieRule

    mod("adapters.nonebot.cooldown")._shutdown_cooldown_runtimes()
    fields = dict(time=1796457600, self_id=900000, post_type="message", user_id=900001,
                  message_id=message_id or 1220000 + len(CASES), message=Message(text),
                  original_message=Message(text), raw_message=text, font=0, to_me=True,
                  sender=dict(user_id=900001, nickname="fixture", role="owner"))
    if private:
        event = PrivateMessageEvent.model_validate(dict(**fields, message_type="private", sub_type="friend"))
    else:
        event = GroupMessageEvent.model_validate(dict(**fields, message_type="group", sub_type="normal", group_id=900100))
    bot = Bot(Adapter(nonebot.get_driver()), "900000")
    _check_at_me(bot, event)
    replies, errors, calls = [], [], []

    async def transport(self, api, **values):
        if api.startswith("send_"):
            replies.append(str(values.get("message", values)))
            return {"message_id": fields["message_id"]}
        if api in {"get_group_info", "get_group_member_info", "get_stranger_info"}:
            return dict(group_id=900100, user_id=900001, nickname="fixture", card="", role="owner", group_name="fixture")
        raise AssertionError(f"unimplemented transport API: {api}")

    def capture(message):
        exc = message.record["exception"]
        if exc:
            errors.append("".join(traceback.format_exception(exc.type, exc.value, exc.traceback)))

    def profile(frame, event_type, _arg):
        if event_type == "call" and frame.f_code.co_filename.startswith(str(SOURCE)):
            calls.append((frame.f_globals.get("__name__"), frame.f_code.co_name))

    routing = mod("adapters.nonebot.matchers")
    token = routing._CURRENT_EVENT.set(event)
    sink = logger.add(capture, level="ERROR")
    old_profile = sys.getprofile()
    state = {}
    try:
        TrieRule.get_value(bot, event, state)
        assert matcher in matchers[matcher.priority]
        async with AsyncExitStack() as stack:
            with patch.object(type(bot), "call_api", transport):
                assert await _check_matcher(matcher, bot, event, state, stack, {})
                sys.setprofile(profile)
                try:
                    await asyncio.wait_for(check_and_run_matcher(matcher, bot, event, state, stack, {}), 10)
                except StopPropagation:
                    pass
    finally:
        sys.setprofile(old_profile)
        routing._CURRENT_EVENT.reset(token)
        logger.remove(sink)
    assert not errors, errors
    assert replies, (text, state)
    for handler in matcher.handlers:
        assert (matcher.module_name, inspect.unwrap(handler.call).__name__) in calls, (text, calls)
    CASES.append(text)
    return "\n".join(replies), calls, str(state["_prefix"]["command_arg"])


async def main():
    import nonebot
    importlib.import_module(PREFIX)
    nonebot.init(driver="~none", command_start={"", "/"}, superusers={"900003"}, log_level="ERROR",
                 xiuxian_data_dir=str(tests._data_dir))
    # Preload apscheduler before importing feature modules whose cooldown imports
    # call require("nonebot_plugin_apscheduler"), avoiding re-entrant require.
    nonebot.load_plugin("nonebot_plugin_apscheduler")
    # Configure the same isolated package instance as the deployed matchers.
    mod("adapters.nonebot.delivery_transport").configure_default_delivery_transport()
    buff = mod("features.buff.presentation.buff_commands")
    pk = mod("features.impart_pk.presentation.impart_pk_commands")
    sect = mod("features.sect.presentation.sect_commands")
    storage = mod("infrastructure.database.game_storage")
    game, player, impart = storage.XiuxianDateManage(), storage.PlayerDataManager(), storage.XIUXIAN_IMPART_BUFF()
    context = mod("bootstrap.context").build_runtime_context(data_dir=tests._data_dir, legacy_startup=False)
    state, _, _, _ = await mod("plugin").startup(context)
    assert not state.error, state.error
    try:
        for uid in ("900001", "900002"):
            game.create_user(uid, "金", "天灵根", 1000, "2026-12-01 00:00:00", "fixture-" + uid)
        game.conn.execute("UPDATE user_xiuxian SET stone=1000000,exp=100000,hp=1000,mp=1000,atk=100,user_stamina=100")
        game.conn.commit()
        for uid in ("900001", "900002"):
            assert await pk.impart_pk_check(uid) is not None
            assert pk._daily_impart_state(uid)["pk_num"] == 7

        assert inspect.isclass(buff.IllusionData)
        assert buff.IllusionData.__module__.startswith(PREFIX)
        assert not rows(tests._data_dir / "xiuxian.db", "illusion_user_state")
        reply, _, _ = await invoke(buff.daily_info, "日常 ")
        assert "日常中心" in reply and "幻境寻心" in reply and "可参与" in reply
        illusion = rows(tests._data_dir / "xiuxian.db", "illusion_user_state")
        assert len(illusion) == 1 and 0 <= illusion[0]["question_index"] < len(buff.DEFAULT_QUESTIONS)
        with mod("infrastructure.database").DatabaseUnitOfWork(tests._data_dir / "xiuxian.db") as uow:
            uow.execute("UPDATE illusion_user_state SET today_choice='fixture-choice' WHERE user_id='900001'")
        reply, _, _ = await invoke(buff.daily_info, "日常", private=True)
        assert "日常中心" in reply and "已参与" in reply
        assert rows(tests._data_dir / "xiuxian.db", "illusion_user_state")[0]["today_choice"] == "fixture-choice"

        utils = mod("features.impart_pk.impart_pk_uitls")
        assert pk.impart_pk_uitls is utils
        assert pk.impart_pk_check is utils.impart_pk_check
        crystal = mod("features.impart.legacy_state").crystal_balance
        balance = lambda uid: crystal(impart.get_user_impart_info_with_id(uid, read_back_repairs=True))
        battle_state = pk._impart_battle_batch_service()
        pk_num = lambda uid, legacy=7: battle_state.get_pk_num(uid, legacy)
        before = balance("900001")
        # Fix only the RNG input: both real battle functions and settlement still execute.
        with patch.object(utils.random, "sample", return_value=[0]):
            reply, calls, arg = await invoke(pk.impart_pk_now, "虚神界对决1次", private=True)
            assert arg == "1次" and "对决结束" in reply
            assert (utils.__name__, "impart_pk_now_msg_to_bot") in calls
            assert balance("900001") == before + 10
            assert pk_num("900001") == 6
            assert stamina() == 97

            pk.xu_world.data = {"900002": True}
            opponent = balance("900002")
            reply, calls, arg = await invoke(pk.impart_pk_now, "[CQ:at,qq=900000] 虚神界对决 1 1次", message_id=1220100)
            assert arg == "1 1次" and "对决结束" in reply
            assert (utils.__name__, "impart_pk_now_msg") in calls
            assert balance("900001") == before + 20 and balance("900002") == opponent + 20
            assert pk_num("900001") == 5
            assert stamina() == 94
            battle_rows = rows(tests._data_dir / "xiuxian_impart.db", "impart_battle_batch_operations")
            reply, _, _ = await invoke(pk.impart_pk_now, "虚神界对决 1 1次", message_id=1220100)
            assert "无需重复提交" in reply
            assert balance("900001") == before + 20 and balance("900002") == opponent + 20
            assert rows(tests._data_dir / "xiuxian_impart.db", "impart_battle_batch_operations") == battle_rows
            assert pk_num("900001") == 5
            # Current Cooldown is a pre-handler charge without a stable receipt prefix.
            assert stamina() == 91

        game.create_sect("900001", "fixture-sect")
        sid = game.get_sect_info_by_qq("900001")["sect_id"]
        game.conn.execute("UPDATE sects SET sect_fairyland=1 WHERE sect_id=?", (sid,))
        game.conn.execute("UPDATE user_xiuxian SET sect_id=?,sect_position=0 WHERE user_id='900001'", (sid,))
        game.conn.commit()
        game._clear_read_cache()
        assert game.get_user_info_with_id("900001")["sect_id"] == sid
        assert sect._get_sect_fairyland_level(sect.sect_application.get_sect_info(sid)) == 1
        assert not (tests._data_dir / "xiuxian").exists()
        reply, _, _ = await invoke(sect.sect_fairyland_claim, "宗门淬体修行", message_id=1220200)
        assert "宗门淬体修行完成" in reply
        player_db = tests._data_dir / "player.db"
        tracked = ("tianti_info", "sect_fairyland_claim_days", "sect_fairyland_claim_operations")
        claimed = {table: rows(player_db, table) for table in tracked}
        assert all(len(value) == 1 for value in claimed.values())
        assert int(claimed["tianti_info"][0]["tianti_hp"]) > 0
        reader = mod("features.tianti_training.repository").TiantiProfileSqlReader(player_db)
        assert reader.profile.path == tests._data_dir / "炼体" / "炼体境界.json"
        assert int(reader.read("900001")["tianti_hp"]) == int(claimed["tianti_info"][0]["tianti_hp"])
        reply, _, _ = await invoke(sect.sect_fairyland_claim, "宗门炼体堂领取", private=True, message_id=1220200)
        assert "无需重复提交" in reply
        reply, _, _ = await invoke(sect.sect_fairyland_claim, "淬体修行", private=True)
        assert "今日已经完成" in reply
        reply, _, _ = await invoke(sect.sect_fairyland_info, "宗门炼体堂")
        assert "炼体堂" in reply
        assert {table: rows(player_db, table) for table in tracked} == claimed
        assert not (tests._data_dir / "xiuxian").exists()
    finally:
        mod("adapters.nonebot.cooldown")._shutdown_cooldown_runtimes()
        for name in ("LIVE_PROJECTION_READ_OWNER", "PLAYER_PROJECTION_READ_OWNER", "PLAYER_ACTIVITY_WRITE_OWNER",
                     "IMPART_PROJECTION_READ_OWNER", "STONE_TRAINING_WRITE_OWNER"):
            owner = getattr(mod("infrastructure.database.uow"), name, None)
            if owner is not None:
                owner.close()
        for manager in (game, player, impart):
            manager.close()
    assert len(CASES) == 9, CASES
    print("deployed command regressions: 9 handler paths passed")


if __name__ == "__main__":
    # Resolve local timezone before offline boundary blocks subprocess.Popen (tzlocal may call getprop).
    import tzlocal
    tzlocal.get_localzone()
    original = isolate_source()
    SOURCE = original.parent / "src/plugins/nonebot_plugin_xiuxian_2"
    SOURCE.parent.mkdir(parents=True)
    shutil.move(str(original), SOURCE)
    install_boundary(tests._data_dir)
    asyncio.run(main())
