from __future__ import annotations

import unittest
from contextlib import ExitStack
from types import SimpleNamespace
from unittest.mock import ANY, AsyncMock, Mock, patch


def _user_info_module():
    import nonebot

    try:
        nonebot.get_driver()
    except ValueError:
        nonebot.init(command_start={"", "/"}, superusers={"900003"}, log_level="ERROR")
    from nonebot_plugin_xiuxian_2.features.info.presentation import user_info

    return user_info


class InfoProfileReuseTests(unittest.IsolatedAsyncioTestCase):
    async def test_projection_reuses_matching_checked_profile(self):
        user_info = _user_info_module()

        profile = {
            "user_id": "u-1",
            "user_name": "测试道友",
            "id": 7,
            "root_type": "命运道果",
            "root_level": 40,
            "level": "江湖好手",
            "sect_id": None,
            "sect_position": None,
            "exp": 100,
            "stone": 200,
            "root": "金",
            "atk": 30,
            "level_up_rate": 0,
            "atkpractice": 1,
            "hppractice": 2,
            "mppractice": 3,
        }
        manager = Mock()
        manager.get_exp_and_stone_ranks.return_value = (1, 2)
        manager.get_root_rate.return_value = 1
        manager.get_level_power.return_value = 1000

        levels = Mock(level=["江湖好手", "筑基"])
        buff = Mock()
        buff.get_user_main_buff_data.return_value = None
        buff.get_user_sub_buff_data.return_value = None
        buff.get_user_sec_buff_data.return_value = None
        buff.get_user_effect1_buff_data.return_value = None
        buff.get_user_effect2_buff_data.return_value = None
        buff.get_user_weapon_data.return_value = None
        buff.get_user_armor_buff_data.return_value = None

        jsondata = user_info.jsondata
        level_rate_reader = Mock(return_value={"江湖好手": 0})
        with (
            patch.object(user_info, "get_user_profile") as get_profile,
            patch.object(user_info, "_sql_message", return_value=manager),
            patch.object(
                user_info, "get_player_attributes", return_value={"final_atk": 30}
            ) as player_attributes,
            patch.object(user_info, "OtherSet", return_value=levels),
            patch.object(user_info, "UserBuffDate", return_value=buff),
            patch.object(user_info, "load_partner", return_value={}),
            patch.object(user_info, "load_mentor", return_value={"mentor_id": None, "apprentice_ids": []}),
            patch.object(user_info, "update_last_check_info_time"),
            patch.object(user_info, "NatalTreasure") as natal,
            patch.object(
                user_info, "get_equipped_title_display", return_value=""
            ) as title_display,
            patch.object(jsondata, "level_data", return_value={"江湖好手": {"spend": 1}}),
            patch.object(jsondata, "sect_config_data", return_value={}),
            patch.object(jsondata, "level_rate_data", level_rate_reader),
        ):
            natal.return_value.exists.return_value = False
            detail, text = await user_info.get_user_xiuxian_info(
                "u-1", user_info=profile, equipped_title_id="title-1"
            )

        get_profile.assert_not_called()
        manager.get_root_rate.assert_called_once_with("命运道果", "u-1", root_level=40)
        title_display.assert_called_once_with("u-1", title_id="title-1")
        level_rate_reader.assert_called_once_with()
        buff.get_user_main_buff_data.assert_called_once_with()
        player_attributes.assert_called_once_with(
            "u-1", buff_data_provider=buff, base_provider=ANY
        )
        self.assertEqual(
            {
                "user_id": "u-1",
                "nickname": "测试道友",
                "level": "江湖好手",
                "exp": 100,
                "stone": 200,
                "base_hp": 0,
                "base_mp": 0,
                "base_atk": 30,
                "atkpractice": 1,
                "hppractice": 2,
                "mppractice": 3,
            },
            player_attributes.call_args.kwargs["base_provider"]("u-1"),
        )
        self.assertEqual(detail["道号"], "测试道友")
        self.assertIn("修为排行: 第1位", text)

    async def test_projection_reads_when_profile_belongs_to_another_user(self):
        user_info = _user_info_module()

        with patch.object(user_info, "get_user_profile", return_value=None) as get_profile:
            with self.assertRaises(TypeError):
                await user_info.get_user_xiuxian_info("u-1", user_info={"user_id": "u-2"})

        get_profile.assert_called_once_with("u-1")


class InfoImageProjectionReuseTests(unittest.IsolatedAsyncioTestCase):
    def boundaries(self, stack, *, named=True, custom=False):
        from nonebot.exception import FinishedException
        from nonebot_plugin_xiuxian_2.adapters.nonebot import user_info as adapter
        from nonebot_plugin_xiuxian_2.core.ports import CommandContext

        module = _user_info_module()
        profile = {"user_id": "u-1"}
        detail = {"称号": "Live title" if named else "无", "修为排行": "第2位"}
        mocks = {}
        host_names = {"assign_bot", "check_user", "handle_pic_msg_send", "handle_pic_send"}
        for name, replacement in {
            "assign_bot": AsyncMock(return_value=("bot", "group")),
            "check_user": Mock(return_value=(True, profile, "")),
            "get_user_equipped_title": Mock(return_value="title-1"),
            "get_user_xiuxian_info": AsyncMock(return_value=(detail, "live text")),
            "XiuConfig": Mock(return_value=SimpleNamespace(user_info_image=True, xiuxian_info_img=custom)),
            "draw_user_info_img": AsyncMock(return_value=b"custom"),
            "draw_user_info_img_with_default_bg": AsyncMock(return_value=b"default"),
            "handle_pic_msg_send": AsyncMock(),
            "handle_pic_send": AsyncMock(),
        }.items():
            owner = adapter if name in host_names else module
            mocks[name] = stack.enter_context(patch.object(owner, name, replacement))
        stack.enter_context(patch.object(adapter, "_context", return_value=CommandContext(
            "fake", "group", user_id="u-1", group_id="group", message_id="fixture-message")))
        for matcher in (module.xiuxian_message, module.xiuxian_message_img):
            stack.enter_context(patch.object(matcher, "finish", side_effect=FinishedException))
        return module, mocks, profile, detail

    async def test_configured_image_uses_one_strict_live_projection(self):
        from nonebot.exception import FinishedException

        for custom in (False, True):
            with self.subTest(custom=custom), ExitStack() as stack:
                module, mocks, profile, detail = self.boundaries(stack, custom=custom)
                with self.assertRaises(FinishedException):
                    await module.xiuxian_message_("bot", "event")
                mocks["assign_bot"].assert_awaited_once()
                mocks["check_user"].assert_called_once_with("event", raise_profile_errors=True)
                mocks["get_user_equipped_title"].assert_called_once_with("u-1")
                mocks["get_user_xiuxian_info"].assert_awaited_once_with(
                    "u-1", user_info=profile, equipped_title_id="title-1",
                    impart_provider=module._profile_impart_data,
                )
                renderer = "draw_user_info_img" if custom else "draw_user_info_img_with_default_bg"
                mocks[renderer].assert_awaited_once_with("u-1", detail, label_aliases={}, section_aliases={})
                mocks["handle_pic_msg_send"].assert_awaited_once_with(
                    "bot", "event", b"custom" if custom else b"default", "称号：Live title")
                mocks["handle_pic_send"].assert_not_awaited()
                module.xiuxian_message.finish.assert_called_once_with()
                module.xiuxian_message_img.finish.assert_not_called()

    async def test_direct_image_still_loads_once_and_uses_image_finish(self):
        from nonebot.exception import FinishedException

        with ExitStack() as stack:
            module, mocks, profile, detail = self.boundaries(stack, named=False)
            with self.assertRaises(FinishedException):
                await module.xiuxian_message_img_("bot", "event")
            mocks["check_user"].assert_called_once_with("event", raise_profile_errors=True)
            mocks["get_user_xiuxian_info"].assert_awaited_once_with(
                "u-1", user_info=profile, equipped_title_id="title-1",
                impart_provider=module._profile_impart_data)
            mocks["handle_pic_msg_send"].assert_not_awaited()
            mocks["handle_pic_send"].assert_awaited_once_with("bot", "event", b"default")
            module.xiuxian_message.finish.assert_not_called()
            module.xiuxian_message_img.finish.assert_called_once_with()

    async def test_caption_delivery_failure_falls_back_without_rereading(self):
        from nonebot.exception import FinishedException

        with ExitStack() as stack:
            module, mocks, _, _ = self.boundaries(stack)
            mocks["handle_pic_msg_send"].side_effect = RuntimeError("transport failure")
            with self.assertRaises(FinishedException):
                await module.xiuxian_message_("bot", "event")
            mocks["get_user_xiuxian_info"].assert_awaited_once()
            mocks["handle_pic_send"].assert_awaited_once_with("bot", "event", b"default")

    async def test_configured_image_keeps_strict_impart_failure_and_sends_no_image(self):
        from nonebot.exception import FinishedException
        from nonebot_plugin_xiuxian_2.core.errors import DomainError
        from nonebot_plugin_xiuxian_2.adapters.nonebot import user_info as adapter

        with ExitStack() as stack:
            module, mocks, _, _ = self.boundaries(stack)
            async def projection(actor, **kwargs):
                return kwargs["impart_provider"](actor)
            mocks["get_user_xiuxian_info"].side_effect = projection
            provider = stack.enter_context(patch.object(module, "_profile_impart_data", side_effect=DomainError(
                "profile_impart_read_failed", "failed",
                {"reason": "profile_impart_read_failed", "subject": "player_impart"})))
            reply = stack.enter_context(patch.object(adapter, "handle_send", new=AsyncMock()))
            with self.assertRaises(FinishedException):
                await module.xiuxian_message_("bot", "event")
            provider.assert_called_once_with("u-1")
            reply.assert_awaited_once()
            self.assertIn("传承", reply.call_args.args[2])
            for name in ("draw_user_info_img", "draw_user_info_img_with_default_bg",
                         "handle_pic_msg_send", "handle_pic_send"):
                mocks[name].assert_not_awaited()


class BuffProjectionReuseTests(unittest.TestCase):
    def test_buff_info_is_loaded_once_per_projection_instance(self):
        from nonebot_plugin_xiuxian_2.features.buff import buff_catalog as buff_data

        handle = Mock()
        handle.get_user_buff.return_value = {
            "main_buff": 7,
            "sub_buff": 0,
            "sec_buff": 0,
            "effect1_buff": 0,
            "effect2_buff": 0,
            "faqi_buff": 0,
            "armor_buff": 0,
        }
        item = Mock()
        item.get_data_by_item_id.return_value = {"name": "主功法", "level": 1}
        with patch.object(buff_data, "_handle_module", return_value=handle), patch.object(
            handle, "items", item, create=True
        ):
            projection = buff_data.UserBuffDate("u-1")
            self.assertEqual("主功法", projection.get_user_main_buff_data()["name"])
            self.assertIsNone(projection.get_user_sub_buff_data())
            self.assertEqual("主功法", projection.get_user_main_buff_data()["name"])

        handle.get_user_buff.assert_called_once_with("u-1")

    def test_new_projection_instance_reads_latest_buff_snapshot(self):
        from nonebot_plugin_xiuxian_2.features.buff import buff_catalog as buff_data

        handle = Mock()
        handle.get_user_buff.side_effect = [
            {"main_buff": 1},
            {"main_buff": 2},
        ]
        with patch.object(buff_data, "_handle_module", return_value=handle):
            first = buff_data.UserBuffDate("u-1")
            second = buff_data.UserBuffDate("u-1")
            self.assertEqual({"main_buff": 1}, first.BuffInfo)
            self.assertEqual({"main_buff": 1}, first.BuffInfo)
            self.assertEqual({"main_buff": 2}, second.BuffInfo)

        self.assertEqual(2, handle.get_user_buff.call_count)

    def test_read_only_projection_does_not_initialize_missing_buff_row(self):
        from types import SimpleNamespace

        from nonebot_plugin_xiuxian_2.features.buff import buff_catalog as buff_data

        handle = SimpleNamespace(sql_message=Mock())
        handle.sql_message.get_user_buff_info.return_value = None
        with patch.object(buff_data, "_handle_module", return_value=handle):
            projection = buff_data.UserBuffDate("u-1", initialize_missing=False)
            self.assertEqual({}, projection.BuffInfo)
            self.assertIsNone(projection.get_user_main_buff_data())

        handle.sql_message.get_user_buff_info.assert_called_once_with("u-1")
        self.assertFalse(hasattr(handle, "get_user_buff"))


class TitleProjectionReuseTests(unittest.TestCase):
    def test_explicit_title_snapshot_skips_state_query(self):
        from nonebot_plugin_xiuxian_2.features.title import title_data

        with (
            patch.object(title_data, "get_user_equipped_title") as state_reader,
            patch.object(title_data, "get_title_by_id", return_value={"name": "快照称号"}),
        ):
            self.assertEqual(
                "快照称号",
                title_data.get_equipped_title_display("u-1", title_id="301"),
            )

        state_reader.assert_not_called()


if __name__ == "__main__":
    unittest.main()
