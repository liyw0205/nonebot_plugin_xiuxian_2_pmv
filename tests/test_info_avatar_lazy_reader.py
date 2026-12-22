from pathlib import Path
import unittest


class AvatarLazyReaderTests(unittest.TestCase):
    def test_avatar_facade_uses_profile_and_avatar_applications(self):
        source = (
            (Path(__file__).parents[1]) / 'nonebot_plugin_xiuxian_2/features/info/presentation/avatar.py'
        ).read_text(encoding="utf-8")
        self.assertIn("get_user_profile(new_id)", source)
        self.assertNotIn("XiuxianDateManage", source)
        self.assertNotIn("get_user_info_with_id", source)
        self.assertIn("_player_avatar_application().get_active_user_id(", source)
        self.assertIn("_player_avatar_application().get_avatar_info(", source)
        self.assertIn("_player_avatar_application().initialize(", source)
        self.assertNotIn("PlayerDataManager", source)
        self.assertNotIn("_run_info_action(", source)
        self.assertIn("toggle_active(", source)
        service = ((Path(__file__).parents[1]) / 'nonebot_plugin_xiuxian_2/features/info/avatar_identity_service.py').read_text(encoding="utf-8")
        self.assertIn("self.profile_lookup(main_id)", service)
        self.assertIn("self.profile_lookup(str(avatar_id))", service)
        self.assertIn("self.application.restore_active(", service)
        self.assertNotIn('_player_data_manager().update_or_write_data(main_id, "avatar", "active_id"', source)

    def test_my_id_handler_uses_avatar_application_for_identity_read(self):
        source = (
            (Path(__file__).parents[1]) / 'nonebot_plugin_xiuxian_2/features/info/avatar_identity_service.py'
        ).read_text(encoding="utf-8")
        adapter = (
            (Path(__file__).parents[1]) / 'nonebot_plugin_xiuxian_2/adapters/nonebot/avatar_identity.py'
        ).read_text(encoding="utf-8")
        self.assertIn("self.application.get_active_user_id(real_user_id)", source)
        self.assertIn("get_impersonating_target(real_user_id)", adapter)
        self.assertIn("await handle_send(bot, event, result.content.plain)", adapter)


if __name__ == "__main__":
    unittest.main()
