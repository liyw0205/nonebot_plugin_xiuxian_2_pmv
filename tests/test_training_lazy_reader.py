from pathlib import Path
import unittest


class TrainingLazyReaderTests(unittest.TestCase):
    def test_training_facade_defers_sql_manager_construction(self):
        source = (
            (Path(__file__).parents[1]) / 'nonebot_plugin_xiuxian_2/features/training/presentation/training_commands.py'
        ).read_text(encoding="utf-8")
        self.assertIn("_sql_message_instance = None", source)
        self.assertIn("def _sql_message(", source)
        self.assertNotIn("sql_message = XiuxianDateManage()", source)
        self.assertIn("_sql_message().update_user_hp(", source)
        self.assertNotIn("get_user_info_with_id", source)
        self.assertNotIn("PlayerDataManager", source)

    def test_training_facade_defers_item_catalog_construction(self):
        source = (
            (Path(__file__).parents[1]) / 'nonebot_plugin_xiuxian_2/features/training/presentation/training_commands.py'
        ).read_text(encoding="utf-8")
        self.assertIn("_items_instance = None", source)
        self.assertIn("def _items(", source)
        self.assertNotIn("items = Items()", source)
        self.assertIn("_items().get_data_by_item_id(", source)


if __name__ == "__main__":
    unittest.main()
