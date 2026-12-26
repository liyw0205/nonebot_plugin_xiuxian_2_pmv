"""All info entrypoints through the registered matcher and real local work."""

import hashlib
from io import BytesIO
import json
import re
import sqlite3
from unittest.mock import AsyncMock, patch

from PIL import Image


def compact_images(probe):
    for call in probe.calls:
        call["replies"] = [re.sub(r"base64://[A-Za-z0-9+/=]+", "base64://<captured-image>", reply)
                           for reply in call["replies"]]


def image_evidence(raw):
    with Image.open(BytesIO(raw)) as image:
        image.load()
        assert any(low != high for low, high in image.convert("RGB").getextrema()), "blank image"
        return {"format": image.format, "size": image.size, "sha256": hashlib.sha256(raw).hexdigest(),
                "bytes": len(raw)}


def register(case):
    @case("info-profile-existing-real-regression", "我的修仙信息", "四别名、私聊、关系/传承/法宝、隔离和读失败",
          "真实注册角色及多库，复用已有profile_info_probe", "完整展示和具体失败回复；只更新原有活动时间",
          group="info-group", outcome="recovery")
    async def profile(probe):
        from tests import profile_info_probe as existing
        original = existing.run_case

        async def observed(entry, *args, **kwargs):
            result = await original(entry, *args, **kwargs)
            probe.calls.append({"command": entry["command"], **result})
            return result

        with patch.object(existing, "isolate_source"), patch.object(existing, "install_boundary"), \
                patch.object(existing, "prepare", AsyncMock(return_value=(probe.context, probe.managers))), \
                patch.object(existing, "run_case", observed):
            await existing.main()
        probe.evidence.update(existing_regression=True, aliases=True, isolated=True, specific_failures=True)

    @case("info-context-activity-and-delivery", "我的修仙信息", "化身/伪装、私聊、发送失败、活动时间拒写",
          "真实档案与活动应用；隔离消息与三库快照", "身份、真实消息上下文及副作用顺序保留，失败不静默",
          group="info-boundary", outcome="recovery")
    async def context_and_delivery(probe):
        from tests.profile_info_probe import database_projection
        from nonebot_plugin_xiuxian_2.adapters.nonebot import user_info as adapter, player_checks
        from nonebot_plugin_xiuxian_2.features.info.presentation import user_info as legacy
        from nonebot_plugin_xiuxian_2.infrastructure.config.main import XiuConfig

        game_db, player_db, impart_db = (probe.context.paths.game_db, probe.context.paths.player_db,
                                         probe.context.paths.impart_db)
        probe.player(user_name="真实本号")
        probe.player("900002", user_name="当前化身")
        for user_id in ("900001", "900002"):
            probe.managers[0].get_user_cd(user_id)
        probe.seed(game_db, "UPDATE user_cd SET last_check_info_time='2000-01-01 00:00:00'")
        probe.seed(player_db, "INSERT INTO avatar(user_id,main_id,avatar_id,active_id,create_time) "
                   "VALUES('900001','900001','900002','900002','old') ON CONFLICT(user_id) DO UPDATE SET "
                   "main_id=excluded.main_id,avatar_id=excluded.avatar_id,active_id=excluded.active_id")
        baseline = (database_projection(game_db, ignore_activity_time=True),
                    database_projection(player_db), database_projection(impart_db))
        observed = []
        bridge = adapter._context

        def context(bot, event, user_id):
            result = bridge(bot, event, user_id)
            assert result.message_id == str(event.message_id)
            observed.append((result.user_id, result.scene, result.message_id))
            return result

        config = XiuConfig()
        originals = {name: getattr(config, name) for name in ("user_info_image", "markdown_status")}
        try:
            config.user_info_image = config.markdown_status = False
            with patch.object(legacy, "XiuConfig", return_value=config), patch.object(adapter, "_context", context):
                reply = await probe.command("我的修仙信息", number=989900)
                assert "道号: 当前化身" in reply and observed[-1][0] == "900002", reply
                assert probe.rows(game_db, "SELECT last_check_info_time FROM user_cd WHERE user_id='900002'")[0][0] != "2000-01-01 00:00:00"
                with patch.object(player_checks, "get_impersonating_target", return_value="900001"):
                    reply = await probe.command("存档", number=989901, event_type="private")
                assert "道号: 真实本号" in reply and observed[-1][:2] == ("900001", "private"), reply

                probe.seed(game_db, "UPDATE user_cd SET last_check_info_time='2000-01-01 00:00:00' WHERE user_id='900002'")
                with patch.object(adapter, "handle_send", AsyncMock(side_effect=RuntimeError("isolated delivery refusal"))):
                    reply = await probe.command("我的修仙信息", number=989902, allow_exception=True)
                assert "定位号" in reply and "查看当前状态" in reply, reply
                assert probe.rows(game_db, "SELECT last_check_info_time FROM user_cd WHERE user_id='900002'")[0][0] != "2000-01-01 00:00:00"

                probe.seed(game_db, "UPDATE user_cd SET last_check_info_time='2000-01-01 00:00:00' WHERE user_id='900002'")
                probe.seed(game_db, "CREATE TRIGGER deny_info_activity BEFORE UPDATE OF last_check_info_time ON user_cd "
                           "BEGIN SELECT RAISE(IGNORE); END")
                reply = await probe.command("我的修仙信息", number=989903)
                assert "道号: 当前化身" in reply
                assert probe.rows(game_db, "SELECT last_check_info_time FROM user_cd WHERE user_id='900002'") == [("2000-01-01 00:00:00",)]
                probe.seed(game_db, "DROP TRIGGER deny_info_activity")
        finally:
            for name, value in originals.items():
                setattr(config, name, value)
        assert baseline == (database_projection(game_db, ignore_activity_time=True),
                            database_projection(player_db), database_projection(impart_db))
        probe.evidence.update(active_avatar=True, impersonation_precedence=True, private=True,
                              real_message_ids=True, activity_survives_send_failure=True,
                              activity_refusal_remains_best_effort=True, other_state_unchanged=True)

    @case("info-avatar-and-id-real-state", "身外化身", "初次切换、重复、已建档、四个返回参数、ID别名",
          "注册本号，真实avatar状态/初始化计划/回执", "冻结化身ID和幂等回执正确；身份切换及ID显示一致",
          group="info-group")
    async def avatar(probe):
        player = probe.context.paths.player_db

        def state():
            return tuple(probe.rows(player, f"SELECT * FROM {table} ORDER BY 1") for table in
                         ("avatar", "avatar_operation_receipts", "avatar_initialization_plans"))

        first = await probe.command("身外化身", number=989100)
        assert "化身角色尚未创建" in first, first
        avatar_id, active_id = probe.rows(player, "SELECT avatar_id,active_id FROM avatar WHERE user_id='900001'")[0]
        assert active_id == avatar_id and avatar_id != "900001", (avatar_id, active_id)
        before = state()
        replay = await probe.command("身外化身", number=989100)
        assert "化身" in replay and state() == before, replay
        aliases = next(row["aliases"] for row in probe.entries if row["command"] == "我的ID")
        for spelling in ("我的ID", *aliases):
            reply = await probe.command(spelling)
            assert f"当前ID：{avatar_id}" in reply and "化身中" in reply, reply
            assert state() == before
        returned = await probe.command("身外化身", "身外化身 本体", number=989101)
        assert "已切回本体" in returned, returned
        before = state()
        await probe.command("身外化身", "身外化身 本体", number=989101)
        assert state() == before
        game = probe.managers[0]
        game.create_user(avatar_id, "金", "天灵根", 1000, "2026-11-11 00:00:00", "隔离化身")
        for index, token in enumerate(("本体", "回来", "返回", "切回")):
            switched = await probe.command("身外化身", number=989110 + 2 * index)
            assert "化身角色已创建" in switched, switched
            returned = await probe.command("身外化身", f"身外化身 {token}", number=989111 + 2 * index)
            assert "已切回本体" in returned, returned
            assert probe.rows(player, "SELECT active_id FROM avatar WHERE user_id='900001'") == [("900001",)]
        before = state()
        unregistered = await probe.command("身外化身", actor="900099")
        assert "请先使用" in unregistered and state() == before, unregistered
        probe.evidence.update(avatar_id=avatar_id, id_aliases=len(aliases), return_parameters=4,
                              replay_unchanged=True, unregistered_rejected=True)

    @case("info-image-real-render-aliases", "我的修仙信息图片版", "四别名、JPEG/WebP、文本入口图片配置、随机背景",
          "实际SQLite档案、模板、编码器；只模拟远端背景响应", "所有图片解码正确且非空，个人属性实际读取",
          group="info-group")
    async def images(probe):
        from nonebot_plugin_xiuxian_2.features.info import draw_user_info as renderer
        from nonebot_plugin_xiuxian_2.features.info.presentation import user_info
        from nonebot_plugin_xiuxian_2.infrastructure.config.main import XiuConfig

        config = XiuConfig()
        originals = {name: getattr(config, name) for name in
                     ("img_type", "user_info_image", "xiuxian_info_img", "use_network_avatar")}
        encode = renderer._encode_user_info
        decoded = []

        def observed(image):
            raw = encode(image)
            decoded.append(image_evidence(raw))
            return raw

        entry = next(row for row in probe.entries if row["command"] == "我的修仙信息图片版")
        try:
            config.use_network_avatar = False
            config.xiuxian_info_img = False
            with patch.object(renderer, "_encode_user_info", observed), \
                    patch.object(renderer, "XiuConfig", return_value=config), \
                    patch.object(user_info, "XiuConfig", return_value=config):
                for index, spelling in enumerate((entry["command"], *entry["aliases"])):
                    config.img_type = "jpeg" if index % 2 == 0 else "webp"
                    probe.clear_cooldowns()
                    reply = await probe.command(spelling, timeout=20)
                    assert "[CQ:image" in reply, reply[:300]
                    assert decoded[-1]["format"] == ("JPEG" if index % 2 == 0 else "WEBP")
                    assert decoded[-1]["size"] == (1100, 2680), decoded[-1]
                    compact_images(probe)
                config.user_info_image = True
                reply = await probe.command("我的修仙信息", timeout=20)
                assert "[CQ:image" in reply, reply[:300]
                compact_images(probe)
                config.xiuxian_info_img = True
                raw = BytesIO()
                Image.new("RGB", (1100, 2680), (60, 120, 80)).save(raw, "PNG")
                with patch.object(renderer, "get_anime_pic", AsyncMock(return_value="https://fixture.invalid/bg.png")), \
                        patch.object(renderer, "async_request", AsyncMock(return_value=raw.getvalue())):
                    probe.clear_cooldowns()
                    reply = await probe.command(entry["command"], timeout=20)
                assert "[CQ:image" in reply, reply[:300]
                compact_images(probe)
        finally:
            for name, value in originals.items():
                setattr(config, name, value)
        probe.evidence.update(images=decoded, aliases=len(entry["aliases"]),
                              external_boundary="background HTTP mocked; templates/composition/encoding real")

    @case("info-image-specific-read-failures", "我的修仙信息图片版", "玩家/传承/法宝读拒绝",
          "真实SQLite authorizer拒读，已存在本命法宝", "图片命令保留具体原因并回复，读取失败不更新活动时间",
          group="info-group", outcome="recovery")
    async def image_failures(probe):
        from nonebot_plugin_xiuxian_2.features.info import profile_repository
        from nonebot_plugin_xiuxian_2.features.impart import repository as impart_repository
        from nonebot_plugin_xiuxian_2.features.natal_treasure import natal_data

        probe.seed(probe.context.paths.player_db,
                   "CREATE TABLE IF NOT EXISTS natal_treasure(user_id TEXT PRIMARY KEY,form INTEGER,name TEXT,level INTEGER)")
        probe.seed(probe.context.paths.player_db,
                   "INSERT INTO natal_treasure(user_id,form,name,level) VALUES('900001',1,'隔离法宝',3)")
        game = probe.managers[0]
        game.get_user_cd("900001")
        for module, table, phrase in ((profile_repository, "user_xiuxian", "玩家档案读取失败"),
                                      (impart_repository, "xiuxian_impart", "玩家传承属性读取失败"),
                                      (natal_data, "natal_treasure", "本命法宝档案读取失败")):
            base = module.DatabaseUnitOfWork

            class DenyRead(base):
                def __enter__(self):
                    result = super().__enter__()
                    self.connection.set_authorizer(
                        lambda action, subject, *_: sqlite3.SQLITE_DENY
                        if action == sqlite3.SQLITE_READ and subject == table else sqlite3.SQLITE_OK)
                    return result

            prior = probe.rows(probe.context.paths.game_db,
                               "SELECT last_check_info_time FROM user_cd WHERE user_id='900001'")
            probe.clear_cooldowns()
            with patch.object(module, "DatabaseUnitOfWork", DenyRead):
                reply = await probe.command("我的修仙信息图片版", allow_exception=True)
            assert phrase in reply and "修仙界没有道友的信息" not in reply, (table, reply)
            assert any("prohibited" in error for error in probe.calls[-1]["errors"]), probe.calls[-1]
            assert probe.rows(probe.context.paths.game_db,
                              "SELECT last_check_info_time FROM user_cd WHERE user_id='900001'") == prior
        probe.evidence.update(specific_failures=3, activity_time_unchanged=True)

    @case("info-changelog-parameters-real-render", "更新日志", "页码、别名、0/负/非数字、无结果",
          "模拟GitHub返回，真实get_commits参数与Markdown图片渲染", "页码正确转发，输出非空图片，非法参数不请求HTTP",
          group="info-group")
    async def changelog(probe):
        from nonebot_plugin_xiuxian_2.features.info import draw_changelog as renderer
        from nonebot_plugin_xiuxian_2.features.info.presentation import changelog_command as command

        commits = [{"sha": "a" * 40, "commit": {"message": "# Fixture\n\n- Real rendering\n`code`",
                    "author": {"name": "Fixture", "date": "2026-11-30T12:00:00Z"}}}]
        render = command.create_changelog_image
        decoded = []

        def observed(*args, **kwargs):
            result = render(*args, **kwargs)
            decoded.append(image_evidence(result.getvalue() if isinstance(result, BytesIO) else result))
            return result

        with patch.object(renderer.http_client, "get_json", return_value=commits) as http, \
                patch.object(command, "create_changelog_image", observed):
            for spelling, page in (("更新日志", 2), ("更新记录", 1), ("更新日志", 0)):
                probe.clear_cooldowns()
                reply = await probe.command(spelling, f"{spelling} {page}", timeout=20)
                assert "[CQ:image" in reply, reply[:300]
                assert http.call_args.kwargs["params"] == {"page": max(page, 1), "per_page": 15}
                compact_images(probe)
            for token in ("-1", "abc", "1 2", "²"):
                prior = http.call_count
                probe.clear_cooldowns()
                reply = await probe.command("更新日志", f"更新日志 {token}")
                assert "页码格式错误" in reply and http.call_count == prior, reply
            http.return_value = []
            probe.clear_cooldowns()
            reply = await probe.command("更新记录", "更新记录 999")
            assert "无法获取更新日志" in reply, reply
        probe.evidence.update(images=decoded, invalid_parameters=4, page_clamped=True,
                              external_boundary="GitHub JSON mocked; HTTP argument forwarding/local rendering real")

    @case("info-changelog-public-context-and-failures", "更新日志", "未注册私聊、无结果、加载/图片发送失败",
          "公开命令；隔离三库快照与真实matcher", "无玩家前置检查，保留真实消息上下文与定位回复，不修改三库",
          group="info-changelog", outcome="recovery")
    async def changelog_boundary(probe):
        from tests.profile_info_probe import database_projection
        from nonebot_plugin_xiuxian_2.adapters.nonebot import changelog as adapter
        from nonebot_plugin_xiuxian_2.adapters.nonebot import message_helpers
        from nonebot_plugin_xiuxian_2.features.info.presentation import changelog_command as legacy

        databases = (probe.context.paths.game_db, probe.context.paths.player_db, probe.context.paths.impart_db)
        before = tuple(database_projection(database) for database in databases)
        assert probe.rows(databases[0], "SELECT user_id FROM user_xiuxian WHERE user_id='900099'") == []
        observed = []
        bridge = adapter._context

        def context(bot, event):
            value = bridge(bot, event)
            assert value.user_id == "900099" and value.message_id == str(event.message_id)
            observed.append(value)
            return value

        with patch.object(adapter, "_context", context), patch.object(legacy, "get_commits", return_value=[]) as query:
            reply = await probe.command("更新记录", actor="900099", number=989940, event_type="private")
            assert "无法获取更新日志" in reply and observed[-1].scene == "private", reply
            query.assert_called_once_with(1)

        probe.clear_cooldowns()
        with patch.object(legacy, "get_commits") as query, \
                patch.object(adapter, "handle_send", AsyncMock(side_effect=RuntimeError("isolated loading delivery"))):
            reply = await probe.command("更新日志", actor="900099", number=989941, allow_exception=True)
            assert "定位号" in reply, reply
            query.assert_not_called()

        probe.clear_cooldowns()
        original_reply = message_helpers.delivery_service.reply

        async def fail_image(bot, event, message, **kwargs):
            if getattr(message, "type", "") == "image":
                raise RuntimeError("isolated private image transport fixture")
            return await original_reply(bot, event, message, **kwargs)

        with patch.object(legacy, "get_commits", return_value=[{}]), \
                patch.object(legacy, "create_changelog_image", return_value=b"fixture-image"), \
                patch.object(message_helpers.delivery_service, "reply", fail_image):
            reply = await probe.command("更新记录", actor="900099", number=989942, event_type="private", allow_exception=True)
            assert "正在获取更新日志" in reply and "定位号" in reply, reply
            assert "isolated private image transport fixture" not in reply
        assert before == tuple(database_projection(database) for database in databases)
        probe.evidence.update(public_unregistered=True, private=True, real_message_ids=True,
                              loading_failure_stops_query=True, image_failure_has_diagnostic=True,
                              image_transport_failure_is_safe=True,
                              three_databases_unchanged=True)
