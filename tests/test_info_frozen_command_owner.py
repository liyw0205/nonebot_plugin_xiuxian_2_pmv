from __future__ import annotations

import ast
import unittest
from pathlib import Path

from scripts.phase2_legacy_path_gate import load_phase2_scope_report


ROOT = Path(__file__).resolve().parents[1]
OWNER_TEST = "tests/test_info_frozen_command_owner.py"


def _handler_line(source: str, handler_name: str) -> int:
    tree = ast.parse((ROOT / source).read_text(encoding="utf-8"))
    return next(
        node.lineno
        for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and node.name == handler_name
    )


class InfoFrozenCommandOwnerTests(unittest.TestCase):
    def test_frozen_commands_have_reviewed_owner_or_compatibility_edges(self) -> None:
        report = load_phase2_scope_report(include_items=True)
        items = {item["id"]: item for item in report["items"]}
        expected = {
            "command:info:更新日志": (
                'nonebot_plugin_xiuxian_2/features/info/presentation/changelog_command.py',
                "changelog_",
                "允许保留的兼容路径",
                "get_commits/create_changelog_image via asyncio.to_thread -> handle_pic_send",
            ),
        }
        self.assertEqual(
            {item_id for item_id in items if item_id in expected},
            set(expected),
        )
        for item_id, (source, handler_name, status, owner_edge) in expected.items():
            with self.subTest(item_id=item_id):
                item = items[item_id]
                self.assertEqual(item["status"], status)
                self.assertNotIn("unknown_edge", item)
                location = f"{source}:{_handler_line(source, handler_name)}"
                edges = [
                    str(edge)
                    for edge in item["call_graph"]
                    if str(edge).startswith(f"{location} {handler_name} ->")
                ]
                self.assertEqual(len(edges), 1)
                self.assertIn(owner_edge, edges[0])
                self.assertNotIn("legacy downstream effect not closed", edges[0])
                evidence = {str(value) for value in item["evidence"]}
                self.assertIn(location, evidence)
                self.assertIn(OWNER_TEST, evidence)

    def test_text_and_image_handlers_share_the_same_projection(self) -> None:
        facade = (ROOT / 'nonebot_plugin_xiuxian_2/features/info/presentation/user_info.py').read_text(encoding="utf-8")
        source = (ROOT / 'nonebot_plugin_xiuxian_2/features/info/user_info_projection.py').read_text(encoding="utf-8")
        service = (ROOT / 'nonebot_plugin_xiuxian_2/features/info/user_info_command_service.py').read_text(encoding="utf-8")
        adapter = (ROOT / 'nonebot_plugin_xiuxian_2/adapters/nonebot/user_info.py').read_text(encoding="utf-8")
        handlers = {node.name: node for node in ast.parse(adapter).body if isinstance(node, ast.AsyncFunctionDef)}
        for name in ("xiuxian_message_", "xiuxian_message_img_"):
            calls = [node for node in ast.walk(handlers[name]) if isinstance(node, ast.Call) and ast.unparse(node.func) == "execute"]
            self.assertEqual(len(calls), 1)
        self.assertIn("projection=legacy.get_user_xiuxian_info", adapter)
        self.assertIn("impart_provider=legacy._profile_impart_data", adapter)
        self.assertIn("impart_provider=self.impart_provider", service)
        self.assertIn("readers.profile(user_id)", source)
        self.assertIn("readers.storage().get_user_names_by_ids(relation_ids + apprentice_ids)", source)
        self.assertIn("readers.apprentices(user_id, mentor_data)", source)
        self.assertIn("readers.attributes(user_id, **attribute_providers)", source)
        self.assertIn("readers.record_view(user_id)", source)
        self.assertIn("readers.title_display(user_id, title_id=equipped_title_id)", source)
        self.assertIn("UserBuffDate(user_id, initialize_missing=False)", facade)
        self.assertIn("SectInfoSqlRepository(get_paths().game_db).get_name_by_id(sect_id)", facade)
        self.assertNotIn("get_user_info_with_id", facade)
        self.assertNotIn("on_command(", facade)

    def test_avatar_command_and_id_generation_use_profile_owner(self) -> None:
        source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/info/presentation/avatar.py'
        ).read_text(encoding="utf-8")
        handler = (ROOT / 'nonebot_plugin_xiuxian_2/features/info/avatar_identity_service.py').read_text(encoding="utf-8")
        adapter = (ROOT / 'nonebot_plugin_xiuxian_2/adapters/nonebot/avatar_identity.py').read_text(encoding="utf-8")
        generator = source[source.index("def _generate_unique_avatar_id("):]
        self.assertIn("self.profile_lookup(main_id)", handler)
        self.assertIn("self.profile_lookup(str(avatar_id))", handler)
        self.assertIn("profile_lookup=legacy.get_user_profile", adapter)
        self.assertIn("initialize=legacy.init_avatar_if_needed, toggle=legacy.toggle_avatar", adapter)
        self.assertIn("identity_service().switch(_context(bot, event)", adapter)
        self.assertIn("avatar_switch_cmd, avatar_switch_cmd_", source)
        self.assertIn("get_user_profile(new_id)", generator)
        self.assertNotIn("get_user_info_with_id", source)
        self.assertIn("_player_avatar_application().initialize(", source)
        self.assertIn("_player_avatar_application().toggle_active(", source)
        self.assertIn("self.application.restore_active(", handler)

    def test_changelog_handler_keeps_external_work_off_the_event_loop(self) -> None:
        source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/info/presentation/changelog_command.py'
        ).read_text(encoding="utf-8")
        handler = source[source.index("async def changelog_("):]
        self.assertIn("asyncio.to_thread(get_commits, page)", handler)
        self.assertIn("asyncio.to_thread(create_changelog_image, commits, page)", handler)
        self.assertIn("await handle_pic_send(bot, event, img_buf)", handler)
        self.assertIn("_delete_generated_image", handler)


if __name__ == "__main__":
    unittest.main()
