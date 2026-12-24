from __future__ import annotations

import unittest
import copy
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from urllib.parse import unquote

from nonebot_plugin_xiuxian_2.features.entertainment.presentation.mod import music_utils
from nonebot_plugin_xiuxian_2.adapters.nonebot import event_bridge
from nonebot_plugin_xiuxian_2.features.entertainment.music_application import MusicSelectionScope


class MusicSelectionScopeTests(unittest.TestCase):
    def test_missing_actor_identity_fails_closed_instead_of_becoming_none_string(self):
        bot = SimpleNamespace(self_id="bot", adapter=SimpleNamespace(get_name=lambda: "QQ"))
        for user_id in (None, "", " ", "bad\nidentity"):
            with self.subTest(user_id=user_id):
                event = SimpleNamespace(get_user_id=lambda: user_id)
                for scene in ("private", "group"):
                    with patch.object(music_utils, "get_chat_scene", return_value=scene), patch.object(
                            music_utils, "get_group_id", return_value="group"):
                        with self.assertRaises(ValueError):
                            music_utils.build_music_selection_scope(bot, event)

    def test_second_page_links_and_plain_fallback_target_numeric_or_opaque_owner(self):
        songs = [{"name": f"Song {i}", "artists": "Artist"} for i in range(1, 13)]
        for owner in ("123456", "Opaque_QQ-openid"):
            with self.subTest(owner=owner):
                markdown, pages = music_utils.build_song_list_page_text(
                    "QQ", songs, 2, 10, markdown=True, owner_id=owner)
                decoded = unquote(markdown)
                self.assertEqual(pages, 2)
                self.assertIn(f"选歌 {owner}:11", decoded)
                self.assertIn(f"选歌 {owner}:12", decoded)
                self.assertNotIn("input=选歌 11", decoded)
                plain, _ = music_utils.build_song_list_page_text("QQ", songs, 2, 10, owner_id=owner)
                self.assertIn(f"选歌 {owner}:11", plain)
                self.assertIn("点歌上一页", decoded)
                self.assertIn("点歌下一页", decoded)

    def test_real_qq_openids_and_channel_conversations_produce_exact_scopes(self):
        fixtures = json.loads((Path(__file__).parent / "fixtures/qq_adapter_contract_events.json").read_text())
        bot = SimpleNamespace(self_id="qq-bot", adapter=SimpleNamespace(get_name=lambda: "QQ"))
        group = event_bridge.QQGroupMessageCreateEvent(**fixtures["group"])
        private = event_bridge.QQPrivateMessageEvent(**fixtures["c2c"])
        channel = event_bridge.QQAtChannelMessageEvent(**fixtures["channel"])
        direct_data = {**fixtures["channel"], "guild_id": "private-guild"}
        direct = event_bridge.QQChannelPrivateMessageEvent(**direct_data)
        cases = [(group, MusicSelectionScope("QQ", "qq-bot", "group", "group-1")),
                 (private, MusicSelectionScope("QQ", "qq-bot", "private", "user-1", "user-1")),
                 (channel, MusicSelectionScope("QQ", "qq-bot", "channel_group", "channel-1")),
                 (direct, MusicSelectionScope("QQ", "qq-bot", "channel_private", "private-guild", "channel-user-1"))]
        for event, expected in cases:
            with self.subTest(scene=expected.scene):
                self.assertEqual(music_utils.build_music_selection_scope(bot, event), expected)
        other_data = copy.deepcopy(fixtures["c2c"])
        other_data["author"]["user_openid"] = "other-openid"
        self.assertNotEqual(music_utils.build_music_selection_scope(bot, private),
                            music_utils.build_music_selection_scope(bot, event_bridge.QQPrivateMessageEvent(**other_data)))

    def test_missing_or_invalid_transport_and_chat_identity_fails_closed(self):
        for adapter, bot_id, scene, chat_id in [(None, "bot", "group", "group"),
                ("", "bot", "group", "group"), ("QQ", None, "group", "group"),
                ("QQ", "bot", "group", None), ("QQ", "bot", "unknown", "group"),
                ("QQ", "bot", "channel_private", None)]:
            bot = SimpleNamespace(self_id=bot_id, adapter=SimpleNamespace(get_name=lambda: adapter))
            event = SimpleNamespace(get_user_id=lambda: "owner", guild_id=chat_id)
            with self.subTest(adapter=adapter, bot_id=bot_id, scene=scene, chat_id=chat_id):
                with patch.object(music_utils, "get_chat_scene", return_value=scene), patch.object(
                        music_utils, "get_group_id", return_value=chat_id):
                    with self.assertRaises(ValueError):
                        music_utils.build_music_selection_scope(bot, event)
