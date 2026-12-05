"""Capacity consumes an already normalized document but still reads live."""
import copy
import json
import unittest
from unittest.mock import patch

from nonebot_plugin_xiuxian_2.features.pet import storage
from tests import test_pet_document_normalization as fixture


class PetCapacityReadTests(unittest.TestCase):
    setUp = fixture.PetDocumentNormalizationTests.setUp
    seed = fixture.PetDocumentNormalizationTests.seed

    def test_capacity_normalizes_each_pet_once_and_preserves_full_state(self):
        self.seed(storage.PET_BAG_LIMIT)
        before = list(self.manager.conn._raw.iterdump())
        with patch.object(storage, "_normalize_pet", wraps=storage._normalize_pet) as normalize:
            self.assertEqual(storage.get_pet_count("actor"), storage.PET_BAG_LIMIT)
            self.assertEqual(normalize.call_count, storage.PET_BAG_LIMIT)
        self.assertEqual(storage.can_add_pets("actor", 1), (False, storage.PET_BAG_LIMIT, 0))
        self.assertEqual(list(self.manager.conn._raw.iterdump()), before)

    def test_capacity_reads_fresh_after_pet_is_added(self):
        self.seed(2)
        self.assertEqual(storage.can_add_pets("actor", 3), (True, 2, storage.PET_BAG_LIMIT - 2))
        self.manager.conn.execute(
            "INSERT INTO player_pet_item(id,user_id,uid,is_active,pet_id,stars,exp,total_exp,skill_id,created_at) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            ("new", "actor", "new", 0, self.template["pet_id"], 1, 0, 0, self.skill["skill_id"], 4),
        )
        self.manager.conn.commit()
        self.assertEqual(storage.can_add_pets("actor", 3), (True, 3, storage.PET_BAG_LIMIT - 3))
        self.assertEqual(storage.get_pet_remaining_capacity("actor"), storage.PET_BAG_LIMIT - 3)

    def test_duplicate_uids_multiple_active_and_missing_meta_match_full_count(self):
        self.seed()
        self.manager.conn.execute("UPDATE player_pet_item SET is_active=%s WHERE uid=%s", (1, "p-0002"))
        self.manager.conn.commit()
        self.assertEqual(storage.get_pet_count("actor"), 3)
        rows = storage._fetch_pet_rows("actor")
        rows[-1]["uid"] = rows[0]["uid"]
        with patch.object(storage, "_fetch_pet_rows", return_value=rows):
            expected = storage.get_pet_total_count(storage.get_pet_doc("actor"))
            self.assertEqual(expected, 2)
            self.assertEqual(storage.get_pet_count("actor"), expected)
            for requested in (-2, 0, 1, storage.PET_BAG_LIMIT):
                with self.subTest(requested=requested):
                    remaining = storage.PET_BAG_LIMIT - expected
                    self.assertEqual(storage.can_add_pets("actor", requested),
                                     (max(0, requested) <= remaining, expected, remaining))
        self.assertEqual(storage.get_pet_count("missing"), 0)

    def test_dirty_rows_keep_uid_generation_rng_and_count(self):
        self.seed()
        self.manager.conn.execute("UPDATE player_pet_item SET uid=%s,skill_id=%s WHERE uid=%s", ("", "", "p-0002"))
        self.manager.conn.commit()
        with patch.object(storage, "new_pet_uid", return_value="generated") as uid, \
                patch.object(storage, "roll_basic_pet_skill", side_effect=lambda pet, **kw: dict(self.skill, marker=pet["uid"])) as roll:
            expected = storage.get_pet_total_count(storage.get_pet_doc("actor"))
            expected_calls = [copy.deepcopy(call.args[0]) for call in roll.call_args_list]
            expected_uid_calls = uid.call_count
            roll.reset_mock()
            uid.reset_mock()
            self.assertEqual(storage.get_pet_count("actor"), expected)
            self.assertEqual([call.args[0] for call in roll.call_args_list], expected_calls)
            self.assertEqual(uid.call_count, expected_uid_calls)

    def test_legacy_document_migration_still_runs_before_capacity(self):
        pet = dict(self.template, uid="legacy", stars=1, exp=1, skills=[dict(self.skill)])
        self.manager.conn.execute("INSERT INTO player_pet(user_id,active,bag) VALUES(%s,%s,%s)",
                                  ("actor", json.dumps(pet), "[]"))
        self.manager.conn.commit()
        self.assertEqual(storage.get_pet_count("actor"), 1)
        self.assertEqual(storage.get_pet_doc("actor")["active"]["uid"], "legacy")
        self.assertEqual(storage.get_pet_count("actor"), 1)

    def test_public_count_still_normalizes_untrusted_documents_and_read_errors_propagate(self):
        pet = dict(self.template, uid="", stars=99, exp=-3, skills=[])
        doc = dict(active=pet, bag=["invalid"], egg_pity_count=-9)
        with patch.object(storage, "new_pet_uid", return_value="generated"), \
                patch.object(storage, "roll_basic_pet_skill", return_value=self.skill) as roll:
            self.assertEqual(storage.get_pet_total_count(doc), 1)
            roll.assert_called_once()
        self.assertEqual((pet["uid"], pet["exp"], doc["egg_pity_count"]), ("generated", 0, 0))
        with patch.object(storage, "_fetch_pet_rows", side_effect=RuntimeError("read denied")):
            with self.assertRaisesRegex(RuntimeError, "read denied"):
                storage.get_pet_count("actor")
