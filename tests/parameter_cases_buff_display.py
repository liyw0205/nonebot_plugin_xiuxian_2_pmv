"""Live player status, cultivation, skills and daily summary paths."""

from contextlib import contextmanager
from datetime import datetime, timezone
import sqlite3
from types import SimpleNamespace
from unittest.mock import patch

COMMANDS = ("我的状态", "我的修为", "我的功法", "日常")
MOMENT = datetime(2026, 12, 1, 10, 30, tzinfo=timezone.utc)


def load_buff_display(context):
    from nonebot_plugin_xiuxian_2.features.buff.migrations import apply_partner_token_usage
    from nonebot_plugin_xiuxian_2.features.training.migrations import apply_training_state
    from nonebot_plugin_xiuxian_2.features.sect.migrations import apply_sect_task_state
    from nonebot_plugin_xiuxian_2.features.dungeon.migrations import apply_dungeon_explore_player_schema
    from nonebot_plugin_xiuxian_2.features.illusion.migrations import apply_illusion
    from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork

    with DatabaseUnitOfWork(context.paths.player_db) as uow:
        for migration in (apply_partner_token_usage, apply_training_state, apply_dungeon_explore_player_schema):
            migration(uow)
    with DatabaseUnitOfWork(context.paths.game_db) as uow:
        apply_sect_task_state(uow)
        apply_illusion(uow)
    from nonebot_plugin_xiuxian_2.features.buff.presentation import buff_commands as buff

    buff.runtime_clock = SimpleNamespace(now=lambda: MOMENT)
    buff.illusion_application.clock = buff.runtime_clock
    for uid in ("900001", "900002", "900003"):
        buff._sql_message().get_user_cd(uid)


def assets(probe):
    return probe.rows(probe.context.paths.game_db,
        "SELECT user_id,exp,stone,hp,mp,atk,power FROM user_xiuxian ORDER BY user_id")


def activity(probe):
    return probe.rows(probe.context.paths.game_db,
        "SELECT last_check_info_time FROM user_cd WHERE user_id='900001'")


@contextmanager
def deny_read(module, table):
    base = module.DatabaseUnitOfWork

    class DenyRead(base):
        def __enter__(self):
            result = super().__enter__()
            self.connection.set_authorizer(
                lambda action, subject, *_: sqlite3.SQLITE_DENY
                if action == sqlite3.SQLITE_READ and subject == table else sqlite3.SQLITE_OK)
            return result

    with patch.object(module, "DatabaseUnitOfWork", DenyRead):
        yield


def clear_cooldown(probe):
    from nonebot_plugin_xiuxian_2.adapters.nonebot.cooldown import limit_all_data

    probe.clear_cooldowns()
    limit_all_data.clear()


def register(case):
    for index, command in enumerate(COMMANDS):
        def normal(command=command, index=index):
            async def run(probe):
                before = assets(probe)
                entry, = [entry for entry in probe.entries if entry["command"] == command]
                replies = []
                for offset, spelling in enumerate((command, *entry["aliases"], "/" + command)):
                    clear_cooldown(probe)
                    reply = await probe.command(command, spelling, number=998000 + index * 10 + offset,
                                                event_type="private" if offset % 2 else "group")
                    assert {"日常": "日常中心"}.get(command, command) in reply, reply
                    assert "定位号" not in reply and "未开启" not in reply, reply
                    assert assets(probe) == before
                    replies.append(reply)
                probe.evidence.update(replies=replies, assets_unchanged=True)
            return run
        case("buff-display-normal-" + str(index), command, "canonical, all aliases, prefix and private",
             "real registered player and migrated related stores", "complete live view and unchanged assets",
             group="buff-display")(normal())

    @case("buff-display-equipped-refresh", "我的功法", "all slots, empty slots, next-request refresh",
          "five real catalog skill ids", "one request snapshot with live next request",
          group="buff-display")
    async def equipped(probe):
        from nonebot_plugin_xiuxian_2.infrastructure.database.game_storage import UserBuffDate

        assert UserBuffDate("900001").BuffInfo
        probe.seed(probe.context.paths.game_db,
            "UPDATE BuffInfo SET main_buff=9001,sub_buff=10001,sec_buff=8001,effect1_buff=14001,effect2_buff=14101 WHERE user_id='900001'")
        reply = await probe.command("我的功法")
        assert all(name in reply for name in ("吐纳功法", "饮血术", "灵光印", "八步赶蝉", "异瞳")), reply
        probe.seed(probe.context.paths.game_db, "UPDATE BuffInfo SET main_buff=0 WHERE user_id='900001'")
        refreshed = await probe.command("我的功法")
        assert "主功法：无" in refreshed and "饮血术" in refreshed, refreshed
        probe.evidence.update(first=reply, refreshed=refreshed)

    @case("buff-display-exp-highest", "我的修为", "highest realm and exact huge experience",
          "last real configured realm and >64-bit integer", "highest state without float overflow",
          group="buff-display")
    async def highest(probe):
        from nonebot_plugin_xiuxian_2.infrastructure.database.game_storage import OtherSet

        probe.player(level=OtherSet().level[-1], exp=10**80)
        reply = await probe.command("我的修为")
        assert "位面至高" in reply and "查询过程异常" not in reply, reply
        probe.evidence["reply"] = reply

    for index, command in enumerate(COMMANDS):
        def profile_failure(command=command):
            async def run(probe):
                from nonebot_plugin_xiuxian_2.features.info import profile_repository

                before, previous = assets(probe), activity(probe)
                with deny_read(profile_repository, "user_xiuxian"):
                    reply = await probe.command(command, allow_exception=True)
                assert "玩家档案读取失败" in reply and "修仙界没有道友的信息" not in reply, reply
                assert assets(probe) == before and activity(probe) == previous
                clear_cooldown(probe)
                recovered = await probe.command(command)
                assert {"日常": "日常中心"}.get(command, command) in recovered, recovered
                probe.evidence.update(refusal=reply, recovered=recovered, activity_preserved=True)
            return run
        case("buff-display-profile-denied-" + str(index), command, "real SQLite profile SELECT denied then restored",
             "existing player, unchanged assets/activity", "specific failure and recovery",
             group="buff-display", outcome="recovery")(profile_failure())

    for index, command in enumerate(COMMANDS[:3]):
        def buff_failure(command=command):
            async def run(probe):
                from nonebot_plugin_xiuxian_2.features.buff.presentation import buff_commands as buff
                from nonebot_plugin_xiuxian_2.core.errors import DomainError

                before, previous = assets(probe), activity(probe)
                with patch.object(buff, "UserBuffDate", side_effect=DomainError(
                    "profile_read_failed", "known projection refusal",
                    {"reason": "profile_read_failed", "subject": "player_profile"})):
                    reply = await probe.command(command, allow_exception=True)
                assert "玩家档案读取失败" in reply, reply
                assert assets(probe) == before and activity(probe) == previous
                clear_cooldown(probe)
                with patch.object(buff, "UserBuffDate", side_effect=RuntimeError("display probe internal failure")):
                    unknown = await probe.command(command, allow_exception=True)
                assert "定位号" in unknown and "display probe internal failure" not in unknown, unknown
                assert assets(probe) == before and activity(probe) == previous
                probe.evidence.update(known=reply, unknown=unknown, assets_activity_preserved=True)
            return run
        case("buff-display-guard-" + str(index), command, "known domain refusal and unknown exception",
             "registered player; projection throws", "specific reason or logged reference, activity preserved",
             group="buff-display", outcome="recovery")(buff_failure())

    @case("buff-display-dungeon-denied", "日常", "real dungeon SELECT denied then restored",
          "enabled dungeon and existing published state", "read failure cannot become disabled state",
          group="buff-display", outcome="recovery")
    async def dungeon_denied(probe):
        from nonebot_plugin_xiuxian_2.features.dungeon import reset_repository

        assert "日常中心" in await probe.command("日常")
        before = assets(probe)
        with deny_read(reset_repository, "player_dungeon_status"):
            reply = await probe.command("日常", allow_exception=True)
        assert "定位号" in reply and "未开启" not in reply, reply
        assert assets(probe) == before
        probe.evidence["refusal"] = reply

    @case("buff-display-training-window", "日常", "naive UTC history and offset-aware training timestamps",
          "current-hour training state persisted by the real repository", "same cooldown as training command",
          group="buff-display")
    async def training_window(probe):
        from nonebot_plugin_xiuxian_2.features.buff.presentation import buff_commands as buff

        buff.training_limit.get_user_training_info("900001")
        for timestamp in ("2026-12-01 10:15:00", "2026-12-01T18:15:00+08:00", "2026-12-01T09:15:00+00:00"):
            probe.seed(probe.context.paths.player_db, "UPDATE training SET last_time=? WHERE user_id='900001'", (timestamp,))
            reply = await probe.command("日常", allow_exception=True)
            expected = "可历练" if "09:15" in timestamp else "已历练(30分后)"
            assert expected in reply, reply
            probe.evidence[timestamp] = reply

    @case("buff-display-daily-used", "日常", "used quotas, active and completed dungeon, invalid and mature fields",
          "persisted related feature rows", "each line reflects current live state and preserves assets",
          group="buff-display")
    async def used(probe):
        from nonebot_plugin_xiuxian_2.features.buff.presentation import buff_commands as buff
        from nonebot_plugin_xiuxian_2.infrastructure.database.game_storage import save_player_info

        assert "日常中心" in await probe.command("日常")
        before = assets(probe)
        probe.player(is_sign=1, work_num=0)
        maximum = buff.whole_count_limit(buff.two_exp_limit,
            buff.xiuxian_impart.get_user_impart_info_with_id("900001")["impart_two_exp"], 0)
        probe.seed(probe.context.paths.player_db,
            "UPDATE partner_two_exp_usage SET used_count=? WHERE user_id='900001'", (maximum,))
        probe.managers[1].update_or_write_data("900001", "boss", "boss_battle_count", buff.DAILY_BATTLE_COUNT)
        usage = buff.impart_pk.find_user_data("900001")
        with patch.dict(usage, pk_num=0, impart_num=0):
            for status, layer in (("exploring", 2), ("completed", 5)):
                probe.seed(probe.context.paths.player_db,
                    "UPDATE player_dungeon_status SET dungeon_status=?,current_layer=?,total_layers=5 WHERE user_id='900001'",
                    (status, layer))
                for stamp, phrase in (("0", "未开启"), ("2026-11-01 00:00:00", "已成熟"),
                                      ("2026-12-01 10:00:00", "22时30分后")):
                    save_player_info("900001", {"收取时间": stamp}, "mix_elixir_info")
                    reply = await probe.command("日常")
                    assert "今日已签到" in reply and "已用尽 0/" in reply and phrase in reply, reply
                    assert (f"进行中({layer}/5)" if status == "exploring" else "已完成(5/5)") in reply, reply
                    assert assets(probe) == before
                    probe.evidence[status + stamp] = reply

    @case("buff-display-daily-sect", "日常", "sect task active/available/exhausted; elixir ready/claimed/insufficient/no room",
          "real sect, membership and task rows", "live task and elixir status without reward mutation",
          group="buff-display")
    async def sect(probe):
        from nonebot_plugin_xiuxian_2.features.buff.presentation import buff_commands as buff
        from nonebot_plugin_xiuxian_2.features.sect import sect_member_utils

        game = probe.managers[0]
        game.create_sect("900001", "隔离宗门")
        sect_id = probe.rows(probe.context.paths.game_db, "SELECT sect_id FROM sects WHERE sect_name='隔离宗门'")[0][0]
        probe.player(sect_id=sect_id, sect_contribution=10**9, sect_task=0, sect_elixir_get=0)
        probe.seed(probe.context.paths.game_db, "UPDATE sects SET elixir_room_level=1 WHERE sect_id=?", (sect_id,))
        application = sect_member_utils.sect_application
        application.accept_task("900001", sect_id, {"隔离任务": {"type": "stone", "cost": 1}})
        first = await probe.command("日常")
        assert "进行中(隔离任务)" in first and "可领取" in first, first
        application.task_state_repository.clear_task("900001", application.current_task_period())
        for fields, expected in (({"sect_elixir_get": 1}, "已领取"),
                                 ({"sect_elixir_get": 0, "sect_contribution": 0}, "贡献不足"),
                                 ({"sect_task": buff.get_config()["每日宗门任务次上限"]}, "已完成 0/")):
            probe.player(**fields)
            reply = await probe.command("日常")
            assert expected in reply, reply
            probe.evidence[expected] = reply
        probe.player(sect_task=0)
        probe.seed(probe.context.paths.game_db, "UPDATE sects SET elixir_room_level=0 WHERE sect_id=?", (sect_id,))
        last = await probe.command("日常")
        assert "无丹房" in last and "可接取" in last, last
        probe.evidence.update(first=first, no_room=last)

    @case("buff-display-daily-rift", "日常", "rift eligibility, participation, ongoing and ready settlement",
          "live global rift projection, actual cooldown and legacy entry", "correct status from each branch",
          group="buff-display")
    async def rift(probe):
        from nonebot_plugin_xiuxian_2.features.buff.presentation import buff_commands as buff
        from nonebot_plugin_xiuxian_2.features.rift.jsondata import save_rift_data
        from nonebot_plugin_xiuxian_2.infrastructure.database.game_storage import OtherSet

        world = SimpleNamespace(rank=0, l_user_id=[])
        with patch.dict(buff.group_rift, {buff.GLOBAL_RIFT_KEY: world}, clear=True):
            probe.player(level=OtherSet().level[0])
            low = await probe.command("日常")
            assert "境界不足" in low, low
            probe.player(level=OtherSet().level[-1])
            eligible = await probe.command("日常")
            assert "可探索" in eligible, eligible
            world.l_user_id.append("900001")
            used = await probe.command("日常")
            assert "已探索" in used, used
            for stamp, phrase in (("2026-12-01 18:00:00", "探索隔离秘境 30分后"),
                                  ("2026-12-01 17:00:00", "可结算")):
                probe.seed(probe.context.paths.game_db,
                    "UPDATE user_cd SET type=3,create_time=? WHERE user_id='900001'", (stamp,))
                save_rift_data("900001", {"time": 60, "name": "隔离秘境"})
                reply = await probe.command("日常")
                assert phrase in reply, reply
                probe.evidence[stamp] = reply
            probe.evidence.update(low=low, eligible=eligible, participated=used)

    @case("buff-display-daily-illusion", "日常", "SQL completed choice with stale legacy JSON",
          "current feature-owned illusion state", "completed state uses persisted current choice",
          group="buff-display")
    async def illusion(probe):
        from nonebot_plugin_xiuxian_2.features.illusion.domain import period_key

        probe.seed(probe.context.paths.game_db,
            "INSERT INTO illusion_user_state(user_id,period_key,question_index,today_choice) VALUES('900001',?,0,'已选择')",
            (period_key(MOMENT),))
        reply = await probe.command("日常")
        assert "幻境寻心\n> ✅ 已参与" in reply.replace("\r", "\n"), reply
        probe.evidence["reply"] = reply

    for table, field in (("mix_elixir_info", "收取时间"), ("boss", "boss_battle_count")):
        def player_read_failure(table=table, field=field):
            async def run(probe):
                assert "日常中心" in await probe.command("日常")
                player = probe.managers[1]
                player.update_or_write_data("900001", table, field,
                    "2026-11-01 00:00:00" if table == "mix_elixir_info" else 17)
                before = probe.rows(probe.context.paths.player_db, f'SELECT * FROM "{table}"')
                player.conn._raw.set_authorizer(lambda action, subject, column, *_:
                    sqlite3.SQLITE_DENY if action == sqlite3.SQLITE_READ and subject == table and column == field else sqlite3.SQLITE_OK)
                try:
                    reply = await probe.command("日常", allow_exception=True)
                finally:
                    player.conn._raw.set_authorizer(None)
                after = probe.rows(probe.context.paths.player_db, f'SELECT * FROM "{table}"')
                probe.evidence.update(refusal=reply, before=before, after=after)
                assert "定位号" in reply and "日常中心" not in reply, reply
                assert after == before
                assert "日常中心" in await probe.command("日常")
                probe.evidence.update(refusal=reply, projection_unchanged=True)
            return run
        case("buff-display-daily-denied-" + table, "日常", "related SQLite SELECT denied then restored",
             "existing initialized daily state", "failure cannot reset the projection or display success",
             group="buff-display", outcome="recovery")(player_read_failure())

    @case("buff-display-registration-and-ban", "我的状态", "all four commands: unknown user then blackhouse",
          "absent identity and registered banned player", "registration/ban rejection without asset mutation",
          group="buff-display")
    async def registration(probe):
        before = assets(probe)
        for command in COMMANDS:
            clear_cooldown(probe)
            assert "我要修仙" in await probe.command(command, actor="999999")
        probe.player(is_ban=1)
        for command in COMMANDS:
            clear_cooldown(probe)
            reply = await probe.command(command)
            assert "小黑屋" in reply, reply
        assert assets(probe) == before

    @case("buff-display-delivery-recovery", "我的状态", "all view deliveries fail once then original message recovers",
          "real successful view data", "explicit failure reply and no asset changes",
          group="buff-display", outcome="recovery")
    async def delivery(probe):
        from nonebot_plugin_xiuxian_2.features.buff.presentation import buff_commands as buff

        before = assets(probe)
        for index, command in enumerate(COMMANDS):
            async def failed(*args, **kwargs):
                raise RuntimeError("display private delivery fixture")

            clear_cooldown(probe)
            with patch.object(buff, "handle_send", failed):
                reply = await probe.command(command, number=998900 + index, allow_exception=True)
            assert "定位号" in reply and "private delivery" not in reply, reply
            clear_cooldown(probe)
            recovered = await probe.command(command, number=998900 + index)
            assert {"日常": "日常中心"}.get(command, command) in recovered, recovered
            assert assets(probe) == before
            probe.evidence[command] = dict(failed=reply, recovered=recovered)
