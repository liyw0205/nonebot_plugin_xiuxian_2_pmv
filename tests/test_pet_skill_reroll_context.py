"""Reroll preparation preserves selected-pet and seeded skill semantics."""
import copy
import random
import unittest
from unittest.mock import patch

from nonebot_plugin_xiuxian_2.features.pet import storage
from tests import test_pet_document_normalization as fixture


class PetSkillRerollContextTests(unittest.TestCase):
    setUp = fixture.PetDocumentNormalizationTests.setUp
    seed = fixture.PetDocumentNormalizationTests.seed

    def expected(self, uid=None, seed="fixed-seed"):
        doc = storage.get_pet_doc("actor")
        pet = storage.find_pet_anywhere(doc, uid)[2] if uid else doc.get("active")
        if not pet:
            return None, None, None
        skill = storage.roll_replacement_pet_skill(pet, rng=random.Random(str(seed)))
        updated = storage._normalize_pet({**pet, "skills": [skill], "skill": skill})
        return pet, updated, skill

    def test_capacity_normalizes_only_selected_pet_and_updated_result(self):
        self.seed(storage.PET_BAG_LIMIT)
        for uid in (None, "p-0000", "p-0999", " p-0999 ", "missing", " "):
            with self.subTest(uid=uid):
                expected = self.expected(uid)
                before = list(self.manager.conn._raw.iterdump())
                with patch.object(storage, "_normalize_pet", wraps=storage._normalize_pet) as normalize:
                    actual = storage.prepare_pet_skill_reroll("actor", uid, "fixed-seed")
                self.assertEqual(expected, actual)
                self.assertEqual(2 if expected[0] else 0, normalize.call_count)
                self.assertEqual(before, list(self.manager.conn._raw.iterdump()))

    def test_dirty_rows_keep_unrelated_rng_and_uid_generation(self):
        self.seed()
        self.manager.conn.execute("UPDATE player_pet_item SET uid=%s,skill_id=%s WHERE uid=%s",
                                  ("", "", "p-0000"))
        self.manager.conn.execute("UPDATE player_pet_item SET skill_id=%s WHERE uid=%s",
                                  ("missing", "p-0002"))
        self.manager.conn.commit()
        with patch.object(storage, "new_pet_uid", return_value="generated"), \
                patch.object(storage, "roll_basic_pet_skill", side_effect=lambda pet, **kwargs: dict(self.skill, marker=pet["uid"])) as roll:
            expected = self.expected("p-0001")
            calls = [copy.deepcopy(call.args[0]) for call in roll.call_args_list]
            roll.reset_mock()
            actual = storage.prepare_pet_skill_reroll("actor", "p-0001", "fixed-seed")
            self.assertEqual(expected, actual)
            self.assertEqual(calls, [call.args[0] for call in roll.call_args_list])

    def test_fresh_reads_missing_actor_and_failure_propagation(self):
        self.seed()
        first = storage.prepare_pet_skill_reroll("actor", "p-0001", "fixed-seed")
        self.manager.conn.execute("UPDATE player_pet_item SET exp=%s WHERE uid=%s", (1234, "p-0001"))
        self.manager.conn.commit()
        self.assertNotEqual(first, storage.prepare_pet_skill_reroll("actor", "p-0001", "fixed-seed"))
        self.assertEqual((None, None, None), storage.prepare_pet_skill_reroll("missing", None, "fixed-seed"))
        with patch.object(storage, "_fetch_pet_rows", side_effect=RuntimeError("read denied")):
            with self.assertRaisesRegex(RuntimeError, "read denied"):
                storage.prepare_pet_skill_reroll("actor", "p-0001", "fixed-seed")


if __name__ == "__main__":
    unittest.main()
