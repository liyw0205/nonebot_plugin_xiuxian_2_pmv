from __future__ import annotations

import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts import export_refactor_inventory
from scripts.export_refactor_inventory import ROOT, build_inventory
from scripts import export_config_read_inventory
from scripts import export_scheduler_job_inventory


class RefactorInventoryTests(unittest.TestCase):
    @classmethod
    def _current_inventory(cls):
        if "_inventory_cache" not in cls.__dict__:
            cls._inventory_cache = build_inventory()
        return cls._inventory_cache

    def test_table_inventory_ignores_python_imports_comments_and_docstrings(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "tables.py").write_text(
                '"""Read from decoy_docs."""\n'
                'from weakref import WeakSet\n'
                '# Restore from decoy_comment.\n'
                'def query():\n'
                '    """Read from decoy_function_docs."""\n'
                '    sql = "CREATE TABLE IF NOT EXISTS actual_table (id INTEGER)"\n'
                '    error = "partner usage update did not persist exactly"\n'
                '    trigger_error = "join receipt failed"\n'
                '    qualified = "SELECT * FROM game_data.user_xiuxian AS profile JOIN player_data.partner AS partner ON 1=1"\n'
                '    update = "UPDATE player_data.actual_table SET value=1"\n'
                '    quoted_create = \'CREATE TABLE "quoted_create" (id INTEGER)\'\n'
                '    quoted_read = \'SELECT * FROM "quoted_read" WHERE id=1\'\n'
                '    quoted_insert = \'INSERT INTO main."quoted_insert" (id) VALUES(1)\'\n'
                '    quoted_update = \'UPDATE OR IGNORE main."quoted_update" SET id=1\'\n'
                '    cte = "WITH viewer AS (SELECT id FROM actual_table), counts AS (SELECT COUNT(*) FROM viewer) SELECT * FROM counts JOIN actual_table ON 1=1"\n'
                '    return f"SELECT * FROM actual_table JOIN second_table ON 1=1 WHERE id={1}"\n',
                encoding="utf-8",
            )
            with patch.object(export_refactor_inventory, "PACKAGE", root):
                self.assertEqual(
                    ["actual_table", "partner", "quoted_create", "quoted_insert", "quoted_read", "quoted_update", "second_table", "user_xiuxian"],
                    export_refactor_inventory._database_tables(),
                )

    def test_checked_in_inventory_matches_source(self) -> None:
        path = ROOT / "tests" / "fixtures" / "refactor_inventory.json"
        checked_in = json.loads(path.read_text(encoding="utf-8"))
        self.assertEqual(checked_in, self._current_inventory())

    def test_inventory_records_required_p0_surfaces(self) -> None:
        inventory = self._current_inventory()
        for section in (
            "commands",
            "routes",
            "jobs",
            "legacy_routes",
            "legacy_jobs",
            "database_tables",
            "json_files",
            "database_files",
        ):
            self.assertIn(section, inventory)
            self.assertIsInstance(inventory[section], list)
        self.assertTrue(inventory["features"])
        self.assertTrue(inventory["database_tables"])

    def test_config_inventory_maps_legacy_and_neutral_reads(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            package = Path(temporary)
            (package / "infrastructure/config").mkdir(parents=True)
            (package / "bootstrap").mkdir()
            (package / "features/sample").mkdir(parents=True)
            (package / "features/plugin_config").mkdir()
            (package / "infrastructure/config/main.py").write_text(
                "class XiuConfig:\n"
                "    def __init__(self):\n"
                "        self.legacy_value = 7\n",
                encoding="utf-8",
            )
            (package / "bootstrap/context.py").write_text(
                "SettingDefinition('neutral_value', int, default=3, reloadable=True)\n",
                encoding="utf-8",
            )
            (package / "features/plugin_config/schema.py").write_text(
                "CONFIG_EDITABLE_FIELDS = {'legacy_value': {}}\n",
                encoding="utf-8",
            )
            (package / "features/sample/reader.py").write_text(
                "from x import XiuConfig as Config\n"
                "cfg = Config()\n"
                "legacy = cfg.legacy_value\n"
                "neutral = settings.get('neutral_value', 3)\n",
                encoding="utf-8",
            )

            payload = export_config_read_inventory.build_inventory(package)
            self.assertEqual(payload["counts"]["legacy_fields"], 1)
            self.assertEqual(payload["counts"]["neutral_settings"], 1)
            self.assertTrue(payload["legacy_fields"]["legacy_value"]["editable_in_plugin_config"])
            self.assertEqual(payload["reads"]["legacy"]["legacy_value"][0]["file"], "reader.py")
            self.assertEqual(payload["reads"]["neutral"]["neutral_value"][0]["accessor"], "get")
            self.assertEqual(payload["precedence"]["config_service"][0], "environment")
            json.dumps(payload, ensure_ascii=False)

    def test_scheduler_inventory_maps_decorators_and_add_job_calls(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            package = Path(temporary)
            (package / "jobs.py").write_text(
                "@scheduler.scheduled_job('cron', hour=1, id='daily.job')\n"
                "async def daily_job(): pass\n"
                "def register():\n"
                "    scheduler.add_job(func=daily_job, trigger='interval', seconds=30, id='retry.job')\n",
                encoding="utf-8",
            )
            payload = export_scheduler_job_inventory.build_inventory(package)
            self.assertEqual(payload["counts"]["declarations"], 2)
            by_id = {job["id"]: job for job in payload["jobs"]}
            self.assertEqual(by_id["daily.job"]["trigger"], "cron")
            self.assertEqual(by_id["daily.job"]["trigger_args"]["hour"], 1)
            self.assertEqual(by_id["retry.job"]["trigger"], "interval")
            self.assertEqual(by_id["retry.job"]["trigger_args"]["seconds"], 30)


if __name__ == "__main__":
    unittest.main()
