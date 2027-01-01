"""Pet SQL reads normalize pets once without skipping document validation."""
import copy
import json
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

from nonebot_plugin_xiuxian_2.features.pet import storage
from nonebot_plugin_xiuxian_2.infrastructure.database import backend
from nonebot_plugin_xiuxian_2.infrastructure.database.player_data_manager import PlayerDataManager

ROOT = Path(__file__).resolve().parents[1]


class PetDocumentNormalizationTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.database = Path(temporary.name) / "player.db"
        self.manager = object.__new__(PlayerDataManager)
        self.manager.database_path = self.database
        self.manager.conn = backend.connect(self.database, check_same_thread=False)
        self.manager._conn_lock = threading.RLock()
        self.manager._ensured_tables = set()
        self.manager._ensured_fields = set()
        self.manager._field_list_cache = {}
        self.manager._field_list_cache_charged_bytes = 0
        self.addCleanup(self.manager.conn.close)
        for target, value in (
            ("player_data_manager", self.manager), ("_PET_STORAGE_READY", False),
            ("_PET_POOL_CACHE", None), ("_PET_SKILL_CACHE", None),
            ("PET_CONFIG_PATH", ROOT / "data/xiuxian/\u5ba0\u7269/\u5ba0\u7269.json"),
            ("PET_SKILL_CONFIG_PATH", ROOT / "data/xiuxian/\u5ba0\u7269/\u5ba0\u7269\u6280\u80fd.json"),
        ):
            context = patch.object(storage, target, value)
            context.start()
            self.addCleanup(context.stop)
        storage._ensure_pet_storage()
        self.template = storage.load_pet_pool()[min(storage.load_pet_pool())]
        self.skill = min(storage.get_available_basic_skills(dict(self.template, stars=1, form_index=0)),
                         key=lambda value: value["skill_id"])

    def seed(self, count=3):
        self.manager.conn.execute(
            "INSERT INTO player_pet(user_id,active_uid,egg_pity_count,egg_pity_no_mythic_count) VALUES(%s,%s,%s,%s)",
            ("actor", "p-0000", "-9", "99"),
        )
        self.manager.conn.executemany(
            "INSERT INTO player_pet_item(id,user_id,uid,is_active,pet_id,stars,exp,total_exp,skill_id,created_at) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            [(f"actor:p-{i:04d}", "actor", f"p-{i:04d}", int(i == 0), self.template["pet_id"],
              1, i, i, self.skill["skill_id"], i) for i in range(count)],
        )
        self.manager.conn.commit()

    def legacy_projection(self):
        meta = storage._get_pet_meta("actor")
        rows = storage._fetch_pet_rows("actor")
        return storage._normalize_pet_doc(storage._doc_from_rows(meta, rows))

    def test_capacity_read_halves_normalization_with_identical_full_document(self):
        self.seed(storage.PET_BAG_LIMIT)
        with patch.object(storage, "_normalize_pet", wraps=storage._normalize_pet) as normalize:
            expected = self.legacy_projection()
            self.assertEqual(normalize.call_count, storage.PET_BAG_LIMIT * 2)
            normalize.reset_mock()
            actual = storage.get_pet_doc("actor")
            self.assertEqual(normalize.call_count, storage.PET_BAG_LIMIT)
        self.assertEqual(actual, expected)
        self.assertEqual(actual["active"]["uid"], "p-0000")
        self.assertEqual([pet["uid"] for pet in actual["bag"]],
                         [f"p-{i:04d}" for i in range(1, storage.PET_BAG_LIMIT)])
        self.assertEqual((actual["egg_pity_count"], actual["egg_pity_no_mythic_count"]), (0, 9))

    def test_metadata_active_selection_and_travel_membership_checks_remain(self):
        self.seed()
        travel = {"pet_uid": "p-0002", "scene": "forage", "start_at": 100, "end_at": 4000,
                  "duration_hours": 1, "pet_stars": 99}
        self.manager.conn.execute("UPDATE player_pet SET active_uid=%s,travel=%s WHERE user_id=%s",
                                  ("p-0001", json.dumps(travel), "actor"))
        self.manager.conn.commit()
        actual = storage.get_pet_doc("actor")
        self.assertEqual(actual, self.legacy_projection())
        self.assertEqual(actual["active"]["uid"], "p-0000")
        self.assertEqual(actual["bag"][0]["uid"], "p-0001")
        self.assertEqual(actual["travel"]["pet_stars"], 25)
        travel["pet_uid"] = "missing"
        self.manager.conn.execute("UPDATE player_pet SET travel=%s WHERE user_id=%s", (json.dumps(travel), "actor"))
        self.manager.conn.commit()
        self.assertIsNone(storage.get_pet_doc("actor")["travel"])

    def test_dirty_legacy_row_and_missing_skill_still_normalize_and_roll_once(self):
        self.seed(1)
        for field in storage.PET_ITEM_LEGACY_FIELDS:
            self.manager.conn.execute(f'ALTER TABLE player_pet_item ADD COLUMN "{field}" TEXT')
        self.manager.conn.execute(
            "UPDATE player_pet_item SET pet_id=%s,uid=%s,stars=%s,exp=%s,skill_id=%s,forms=%s,name=%s,pet_type=%s",
            ("unknown", "", -1, -100, "", '["legacy"]', "legacy", self.template["type"]),
        )
        self.manager.conn.commit()
        with patch.object(storage, "new_pet_uid", return_value="generated"), \
             patch.object(storage, "roll_basic_pet_skill", return_value=copy.deepcopy(self.skill)) as roll:
            actual = storage.get_pet_doc("actor")
            self.assertEqual(roll.call_count, 1)
            roll.reset_mock()
            expected = self.legacy_projection()
            self.assertEqual(roll.call_count, 1)
        self.assertEqual(actual, expected)
        self.assertEqual(actual["active"]["uid"], "generated")
        self.assertEqual(actual["active"]["stars"], 1)
        self.assertEqual(actual["active"]["exp"], 0)
        self.assertEqual(actual["active"]["forms"], ["legacy"] * 5)

    def test_default_normalizer_and_public_bag_helpers_still_accept_raw_pets(self):
        raw = dict(active=None, bag=[None, dict(uid="raw", stars=-1, exp=-1, name="raw")])
        with patch.object(storage, "roll_basic_pet_skill", return_value={"type": storage.PET_SKILL_ATTACK}):
            normalized = storage._normalize_pet_doc(copy.deepcopy(raw))
            self.assertEqual(normalized["bag"][0]["stars"], 1)
            self.assertEqual(normalized["bag"][0]["exp"], 0)
            self.assertEqual(storage.get_pet_total_count(copy.deepcopy(raw)), 1)
            self.assertEqual(storage.get_pet_bag_rows(copy.deepcopy(raw))[0]["uid"], "raw")

    def test_next_sql_read_is_live_and_missing_actor_stays_empty(self):
        self.seed()
        before = storage.get_pet_doc("actor")
        statements = []
        self.manager.conn._raw.set_trace_callback(statements.append)
        try:
            self.assertEqual(storage.get_pet_doc("actor"), before)
        finally:
            self.manager.conn._raw.set_trace_callback(None)
        self.assertFalse(any(sql.lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE", "CREATE", "ALTER"))
                             for sql in statements))
        self.assertEqual(storage.get_pet_doc("missing"), storage._default_pet_doc())
        missing = self.manager.conn.execute("SELECT active_uid,bag FROM player_pet WHERE user_id=%s", ("missing",)).fetchone()
        self.assertEqual(tuple(missing), ("", "items:0"))
        self.manager.conn.execute("UPDATE player_pet_item SET exp=%s WHERE user_id=%s AND uid=%s", (1234, "actor", "p-0001"))
        self.manager.conn.commit()
        self.assertEqual(storage.get_pet_doc("actor")["bag"][0]["exp"], 1234)
        self.assertEqual(before["bag"][0]["exp"], 1)

    def test_legacy_meta_migration_is_retained(self):
        pet = dict(self.template, uid="legacy", stars=1, exp=1, skills=[dict(self.skill)])
        self.manager.conn.execute("INSERT INTO player_pet(user_id,active,bag) VALUES(%s,%s,%s)",
                                  ("actor", json.dumps(pet), "[]"))
        self.manager.conn.commit()
        actual = storage.get_pet_doc("actor")
        self.assertEqual(actual["active"]["uid"], "legacy")
        self.assertEqual(storage.get_pet_doc("actor"), actual)
        row = self.manager.conn.execute("SELECT active_uid,active,bag FROM player_pet WHERE user_id=%s", ("actor",)).fetchone()
        self.assertEqual(row[0], "legacy")
        self.assertEqual(tuple(row), ("legacy", "legacy", "items:1"))


if __name__ == "__main__":
    unittest.main()
