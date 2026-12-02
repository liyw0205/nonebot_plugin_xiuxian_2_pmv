from pathlib import Path
import unittest


class PartnerFacadeLazyReaderTests(unittest.TestCase):
    def test_partner_facade_defers_sql_manager_construction(self):
        source = (
            (Path(__file__).parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff/presentation/partner.py'
        ).read_text(encoding="utf-8")
        self.assertIn("_sql_message_instance = None", source)
        self.assertIn("def _sql_message(", source)
        self.assertIn("_sql_message().get_user_info_with_id(", source)
        self.assertIn("get_user_profile(", source)
        self.assertNotIn("_sql_message().get_user_real_info(", source)
        self.assertNotIn("sql_message = XiuxianDateManage()", source)
        self.assertIn("_player_data_manager_instance = None", source)
        self.assertIn("def _player_data_manager(", source)
        self.assertIn("player_data_manager = _LazyPlayerDataManager()", source)
        self.assertIn("_player_data_manager().get_fields(", source)
        self.assertIn("player_data = _player_data_manager()", source)
        self.assertIn("player_data.get_fields_by_ids(", source)
        self.assertIn("player_data.get_partner_affection_rank(50)", source)
        self.assertIn("bind_partner_storage(", source)


if __name__ == "__main__":
    unittest.main()
