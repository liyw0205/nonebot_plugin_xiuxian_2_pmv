"""Travel projections preserve normalized metadata and full fallback ordering."""
import copy
import json
import unittest
from unittest.mock import patch

from nonebot_plugin_xiuxian_2.features.pet import storage
from tests import test_pet_document_normalization as fixture


class PetTravelReadContextTests(unittest.TestCase):
    setUp = fixture.PetDocumentNormalizationTests.setUp
    seed = fixture.PetDocumentNormalizationTests.seed

    def expected(self):
        doc = storage.get_pet_doc("actor")
        return doc["active"], doc["travel"]

    def test_start_and_status_normalize_only_consumed_pet(self):
        self.seed(storage.PET_BAG_LIMIT)
        travel = dict(pet_uid="p-0999", scene="forage", start_at=100, end_at=3700, duration_hours=1)
        self.manager.conn.execute("UPDATE player_pet SET travel=%s", (json.dumps(travel),))
        self.manager.conn.commit()
        expected = self.expected()
        before = list(self.manager.conn._raw.iterdump())
        with patch.object(storage, "_normalize_pet", wraps=storage._normalize_pet) as normalize:
            context = storage.get_pet_active_switch_context("actor", "", include_active=True, include_travel=True)
            self.assertEqual((context["active"], context["travel"]), expected)
            self.assertEqual(normalize.call_count, 1)
            normalize.reset_mock()
            self.assertEqual(storage.get_pet_travel_status("actor"), expected[1])
            self.assertEqual(normalize.call_count, 0)
        self.assertEqual(list(self.manager.conn._raw.iterdump()), before)

    def test_missing_or_invalid_membership_and_metadata_match_full_document(self):
        self.seed()
        for uid in ("p-0000", "p-0002", "absent", "", "null"):
            with self.subTest(uid=uid):
                travel = dict(pet_uid=uid, scene="unknown", start_at="-9", end_at=0,
                              pet_stars=99, duration_hours=0)
                self.manager.conn.execute("UPDATE player_pet SET travel=%s", (json.dumps(travel),))
                self.manager.conn.commit()
                expected = self.expected()
                context = storage.get_pet_active_switch_context("actor", "", include_active=True, include_travel=True)
                self.assertEqual((context["active"], context["travel"]), expected)
                self.assertEqual(storage.get_pet_travel_status("actor"), expected[1])

    def test_dirty_rows_preserve_unrelated_rng_and_generated_uid_membership(self):
        self.seed()
        self.manager.conn.execute("UPDATE player_pet_item SET uid=%s,skill_id=%s WHERE uid=%s", ("", "", "p-0002"))
        self.manager.conn.execute("UPDATE player_pet SET travel=%s", (json.dumps(dict(pet_uid="generated", scene="forage", start_at=100, end_at=3700)),))
        self.manager.conn.commit()
        with patch.object(storage, "new_pet_uid", return_value="generated"), \
                patch.object(storage, "roll_basic_pet_skill", side_effect=lambda pet, **kw: dict(self.skill, marker=pet["uid"])) as roll:
            expected = self.expected()
            calls = [copy.deepcopy(call.args[0]) for call in roll.call_args_list]
            roll.reset_mock()
            context = storage.get_pet_active_switch_context("actor", "", include_active=True, include_travel=True)
            self.assertEqual((context["active"], context["travel"]), expected)
            self.assertEqual([call.args[0] for call in roll.call_args_list], calls)
            self.assertEqual(context["travel"]["pet_uid"], "generated")

    def test_live_status_missing_actor_and_read_failure(self):
        self.seed()
        self.assertIsNone(storage.get_pet_travel_status("actor"))
        self.manager.conn.execute("UPDATE player_pet SET travel=%s", (json.dumps(dict(pet_uid="p-0000", scene="forage", start_at=100, end_at=3700)),))
        self.manager.conn.commit()
        self.assertEqual(storage.get_pet_travel_status("actor"), self.expected()[1])
        self.assertIsNone(storage.get_pet_travel_status("missing"))
        with patch.object(storage, "_fetch_pet_rows", side_effect=RuntimeError("read denied")):
            with self.assertRaisesRegex(RuntimeError, "read denied"):
                storage.get_pet_travel_status("actor")

    def test_legacy_metadata_migration_preserves_full_travel_context(self):
        pet = dict(self.template, uid="legacy", stars=1, exp=1, skills=[dict(self.skill)])
        travel = dict(pet_uid="legacy", scene="forage", start_at=100, end_at=3700)
        self.manager.conn.execute("INSERT INTO player_pet(user_id,active,bag,travel) VALUES(%s,%s,%s,%s)",
                                  ("actor", json.dumps(pet), "[]", json.dumps(travel)))
        self.manager.conn.commit()
        with patch.object(storage, "get_pet_doc", wraps=storage.get_pet_doc) as full_read:
            context = storage.get_pet_active_switch_context("actor", "", include_active=True, include_travel=True)
        full_read.assert_called_once_with("actor")
        self.assertEqual((context["active"], context["travel"]), self.expected())
        self.assertEqual(storage.get_pet_travel_status("actor"), context["travel"])
