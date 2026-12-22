from pathlib import Path
import unittest


class UserInfoLazyReaderTests(unittest.TestCase):
    def test_user_info_defers_sql_manager_construction(self):
        source = (
            (Path(__file__).parents[1]) / 'nonebot_plugin_xiuxian_2/features/info/presentation/user_info.py'
        ).read_text(encoding="utf-8")
        self.assertIn("_sql_message_instance = None", source)
        self.assertIn("def _sql_message(", source)
        self.assertIn("rank=lambda user_id: run_exact_rank_read(_sql_message(), user_id)", source)
        self.assertIn("record_view=update_last_check_info_time", source)
        self.assertIn("record_view=update_last_check_info_time", source)
        self.assertNotIn("_sql_message().update_last_check_info_time(", source)
        self.assertNotIn("sql_message = XiuxianDateManage()", source)


if __name__ == "__main__":
    unittest.main()
