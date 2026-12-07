"""Actual late matcher registration and framework dispatch, with isolated storage."""

import json
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import tests
from nonebot_plugin_xiuxian_2.features.void_realm.repository import VoidRealmRepository
from nonebot_plugin_xiuxian_2.paths import get_paths


class ActiveCommandControlTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        import nonebot
        try:
            driver = nonebot.get_driver()
        except ValueError:
            nonebot.init(command_start={""})
            driver = nonebot.get_driver()
        command_start = patch.object(driver.config, "command_start", {""})
        command_start.start()
        self.addCleanup(command_start.stop)
        # Other focused modules can load production preprocessors before this case.
        # The fixture explicitly permits its isolated group/private messages.
        events = sys.modules.get("nonebot_plugin_xiuxian_2.adapters.nonebot.events")
        if events is not None:
            for name, value in (("shield_private", False), ("response_group", False)):
                override = patch.object(events, name, value)
                override.start()
                self.addCleanup(override.stop)

    async def test_late_registration_blocks_real_dispatch_before_any_game_write(self):
        import nonebot
        nonebot.init(command_start={""}, superusers={"999"})
        from nonebot.adapters.onebot.v11 import Adapter, Bot, PrivateMessageEvent
        from nonebot import on_command as native_on_command
        from nonebot_plugin_xiuxian_2.adapters.nonebot import matchers as routing
        from nonebot_plugin_xiuxian_2.adapters.nonebot.void_realm import register_void_realm_matchers
        from nonebot_plugin_xiuxian_2.adapters.nonebot.command_control import (
            apply_disable_targets, known_commands,
        )

        data = get_paths().data
        data.mkdir(parents=True, exist_ok=True)
        path = data / "command_disable.json"
        path.write_text(json.dumps({"commands": {
            "虚空幻境": {"disabled": True, "module": "old_folder", "retained": 7},
        }}), encoding="utf-8")
        from nonebot_plugin_xiuxian_2 import plugin
        from nonebot_plugin_xiuxian_2.bootstrap import build_runtime_context
        context = build_runtime_context(data_dir=data, legacy_startup=False)
        repo = VoidRealmRepository(data / "xiuxian.db")
        driver = nonebot.get_driver()
        routing.install_on_compat()
        from nonebot.message import handle_event
        routing.rebuild_on_compat_index()  # The legacy lifecycle refresh runs first.
        isolated_driver = SimpleNamespace(config=SimpleNamespace(xiuxian_data_dir=data),
                                          on_startup=lambda callback: None, on_shutdown=lambda callback: None)
        with patch.object(plugin, "build_runtime_context", return_value=context):
            startup, shutdown = plugin.install_driver_hooks(isolated_driver)
            self.assertEqual((startup, shutdown), plugin.install_driver_hooks(isolated_driver))
            await startup()  # Real lifecycle/migrations and production matcher-registration order.
        self.addAsyncCleanup(shutdown)
        first = isolated_driver._xiuxian_void_realm_matchers
        for matcher in first:
            self.addCleanup(matcher.destroy)
        for matcher in isolated_driver._xiuxian_migrated_matchers:
            self.addCleanup(matcher.destroy)
        self.assertIs(first, register_void_realm_matchers(isolated_driver, {}))
        self.assertIs(nonebot.on_command, native_on_command)
        self.assertEqual(len(first), 5)
        adapter = Adapter(driver)
        bot = Bot(adapter, "bot")
        delivered = AsyncMock()
        map_delivered = AsyncMock(return_value=True)
        sequence = 0

        async def dispatch(text):
            nonlocal sequence
            sequence += 1
            event = PrivateMessageEvent(time=1000, self_id=100, post_type="message", message_type="private", sub_type="friend",
                                        user_id=10001, message_id=sequence, message=text,
                                        raw_message=text, font=0, sender={"user_id": 10001, "nickname": "test"})
            with patch.object(routing, "prime_user_blackhouse_status", return_value=False), patch(
                "nonebot_plugin_xiuxian_2.infrastructure.messaging.delivery.delivery_service.reply_enhanced", delivered
            ), patch(
                "nonebot_plugin_xiuxian_2.adapters.nonebot.void_realm.deliver_route_map", map_delivered
            ):
                await handle_event(bot, event)

        await dispatch("虚空幻境 开始")
        # These assertions also catch 'successfully disabled' but still writing handlers.
        self.assertIsNone(repo.active("onebot:bot:10001"))
        self.assertEqual(delivered.await_count, 0)
        map_delivered.assert_not_awaited()
        self.assertIn("虚空幻境", known_commands())
        self.assertIn("幻境帮助", known_commands())
        self.assertIn("幻境PVP", known_commands())
        self.assertNotIn("灵庄新存灵石", known_commands())
        self.assertEqual(json.loads(path.read_text())["commands"]["虚空幻境"]["retained"], 7)
        await dispatch("幻境帮助")
        self.assertEqual(delivered.await_count, 1)
        await dispatch("幻境PVP")
        self.assertEqual(delivered.await_count, 2)
        self.assertEqual(apply_disable_targets("虚空幻境", disabled=False), (["虚空幻境"], []))
        await dispatch("虚空幻境 开始")
        self.assertIsNotNone(repo.active("onebot:bot:10001"))
        self.assertEqual(delivered.await_count, 3)
        map_delivered.assert_awaited_once()
        self.assertEqual(map_delivered.call_args.args[0].route_map["id"],
                         repo.active("onebot:bot:10001")[0].id)
        # A separate main command in the same gameplay remains independent.
        self.assertEqual(apply_disable_targets("虚空幻境", disabled=True), (["虚空幻境"], []))
        await dispatch("幻境帮助")
        self.assertEqual(delivered.await_count, 4)
        with patch.object(routing, "_is_enabled", return_value=False):
            await dispatch("虚空幻境")
        self.assertEqual(delivered.await_count, 4)

    async def test_actual_alias_routes_qq_full_at_and_external_plugin_are_isolated(self):
        import nonebot
        nonebot.init(command_start={""})
        from nonebot.adapters.qq import Adapter, Bot, GroupMessageCreateEvent, GroupAtMessageCreateEvent
        from nonebot.adapters.qq.config import BotInfo
        from nonebot.adapters.qq.models import User
        from nonebot import on_command as native_on_command
        from nonebot_plugin_xiuxian_2.adapters.nonebot import matchers as routing
        from nonebot_plugin_xiuxian_2.adapters.nonebot.command_control import apply_disable_targets
        from nonebot_plugin_xiuxian_2.adapters.nonebot.commands import register_migrated_matchers
        from nonebot_plugin_xiuxian_2.features.admin.command_control_repository import AdminCommandControlRepository

        driver = nonebot.get_driver()
        first = register_migrated_matchers(driver, {"context": None})
        self.assertIs(first, register_migrated_matchers(driver, {}))
        # Use a unique test command; native registration belongs to another plugin.
        own = routing.on_command("控制夹具", aliases={"夹具别名"}, feature="base", priority=1, block=True)
        external = native_on_command("外部夹具", priority=1, block=True)
        calls = []

        @own.handle()
        async def own_handler():
            calls.append("own")

        @external.handle()
        async def external_handler():
            calls.append("external")

        routing.rebuild_on_compat_index()
        repository = AdminCommandControlRepository(get_paths().data / "command_disable.json")
        for name in ("今日运势", "修仙签到", "修仙补签", "送灵石", "我的赠送流水", "控制夹具"):
            self.assertIn(name, repository.known_commands())
        self.assertNotIn("外部夹具", repository.known_commands())
        self.assertEqual(repository.resolve_primary_name("签到"), "修仙签到")
        self.assertEqual(repository.resolve_primary_name("夹具别名"), "控制夹具")
        from nonebot.message import handle_event
        # Adapter network setup is unnecessary for dispatch; use its actual type
        # and methods without registering HTTP/WebSocket transports.
        adapter = Adapter.__new__(Adapter)
        adapter.driver = driver
        bot = Bot(adapter, "fixture-qq", BotInfo(id="fixture-qq", token="fixture", secret="fixture"))
        bot._self_info = User(id="fixture-qq", bot=True)
        sequence = 0

        async def dispatch(event_type, text):
            nonlocal sequence
            sequence += 1
            event = event_type(id="fixture-" + str(sequence), content=text, author={"id": "user", "member_openid": "user"},
                               group_id="group", group_openid="group")
            with patch.object(routing, "prime_user_blackhouse_status", return_value=False):
                await handle_event(bot, event)

        for event_type in (GroupMessageCreateEvent, GroupAtMessageCreateEvent):
            calls.clear()
            self.assertEqual(apply_disable_targets("夹具别名", disabled=True), (["控制夹具"], []))
            await dispatch(event_type, "控制夹具 参数")
            await dispatch(event_type, "夹具别名 参数")
            self.assertEqual(calls, [])
            await dispatch(event_type, "外部夹具")
            self.assertEqual(calls, ["external"])
            self.assertEqual(apply_disable_targets("控制夹具", disabled=False), (["控制夹具"], []))
            await dispatch(event_type, "夹具别名 参数")
            self.assertEqual(calls, ["external", "own"])
        own.destroy()
        external.destroy()
        routing.rebuild_on_compat_index()
        self.assertNotIn("控制夹具", repository.known_commands())


if __name__ == "__main__":
    unittest.main()
