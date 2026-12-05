"""Completion reads the whole travel and its pet, preserving RNG/fallbacks."""
import copy
import json
import random
import unittest
from unittest.mock import patch

from nonebot_plugin_xiuxian_2.features.pet import storage
from tests import test_pet_document_normalization as fixture


class PetTravelCompletionReadTests(unittest.TestCase):
    setUp = fixture.PetDocumentNormalizationTests.setUp
    seed = fixture.PetDocumentNormalizationTests.seed

    def travel(self, uid="p-0002", end_at=2):
        travel = dict(pet_uid=uid, scene="forage", start_at=1, end_at=end_at, duration_hours=1)
        self.manager.conn.execute("UPDATE player_pet SET travel=%s", (json.dumps(travel),))
        self.manager.conn.commit()
        return travel

    def expected(self):
        doc = storage.get_pet_doc("actor")
        return doc["travel"], storage.find_pet_anywhere(doc, doc["travel"]["pet_uid"])[2] if doc["travel"] else None

    def test_capacity_normalizes_only_travel_pet_and_reuses_requested_pet(self):
        self.seed(storage.PET_BAG_LIMIT)
        self.travel("p-0999")
        expected = self.expected()
        before = list(self.manager.conn._raw.iterdump())
        with patch.object(storage, "_normalize_pet", wraps=storage._normalize_pet) as normalize:
            context = storage.get_pet_active_switch_context("actor", "p-0999", include_travel=True, include_travel_pet=True)
            self.assertEqual((context["travel"], context["travel_pet"]), expected)
            self.assertIs(context["target"], context["travel_pet"])
            self.assertEqual(normalize.call_count, 1)
        self.assertEqual(list(self.manager.conn._raw.iterdump()), before)

    def test_active_bag_absent_and_invalid_travel_match_complete_document(self):
        self.seed()
        for uid in ("p-0000", "p-0001", "p-0002", "absent", "", "null"):
            with self.subTest(uid=uid):
                self.travel(uid)
                context = storage.get_pet_active_switch_context("actor", "", include_travel=True, include_travel_pet=True)
                self.assertEqual((context["travel"], context["travel_pet"]), self.expected())
        self.assertEqual(storage.get_pet_active_switch_context("missing", "", include_travel_pet=True)["travel_pet"], None)

    def test_dirty_nontravel_rows_preserve_full_ordered_rng_and_uid_generation(self):
        self.seed()
        self.travel("p-0000")
        self.manager.conn.execute("UPDATE player_pet_item SET uid=%s,skill_id=%s WHERE uid=%s", ("", "", "p-0002"))
        self.manager.conn.commit()
        with patch.object(storage, "new_pet_uid", return_value="generated") as uid, \
                patch.object(storage, "roll_basic_pet_skill", side_effect=lambda pet, **kw: dict(self.skill, marker=pet["uid"])) as roll:
            expected = self.expected()
            calls = [copy.deepcopy(call.args[0]) for call in roll.call_args_list]
            count = uid.call_count
            roll.reset_mock()
            uid.reset_mock()
            context = storage.get_pet_active_switch_context("actor", "", include_travel=True, include_travel_pet=True)
            self.assertEqual((context["travel"], context["travel_pet"]), expected)
            self.assertEqual([call.args[0] for call in roll.call_args_list], calls)
            self.assertEqual(uid.call_count, count)

    def test_legacy_travel_migration_and_context_keep_selected_pet(self):
        pet = dict(self.template, uid="legacy", stars=1, exp=1, skills=[dict(self.skill)])
        travel = dict(pet_uid="legacy", scene="forage", start_at=1, end_at=2)
        self.manager.conn.execute("INSERT INTO player_pet(user_id,active,bag,travel) VALUES(%s,%s,%s,%s)",
                                  ("actor", json.dumps(pet), "[]", json.dumps(travel)))
        self.manager.conn.commit()
        with patch.object(storage, "get_pet_doc", wraps=storage.get_pet_doc) as full:
            context = storage.get_pet_active_switch_context("actor", "", include_travel=True, include_travel_pet=True)
        full.assert_called_once_with("actor")
        self.assertEqual((context["travel"], context["travel_pet"]), self.expected())

    def test_whitespace_travel_uid_preserves_exact_membership_then_stripped_lookup(self):
        self.seed()
        self.manager.conn.execute("UPDATE player_pet_item SET uid=%s WHERE uid=%s", (" p-0002 ", "p-0002"))
        self.manager.conn.commit()
        self.travel(" p-0002 ")
        context = storage.get_pet_active_switch_context("actor", "", include_travel=True, include_travel_pet=True)
        self.assertEqual((context["travel"], context["travel_pet"]), self.expected())
        self.assertIsNotNone(context["travel"])
        self.assertIsNone(context["travel_pet"])
        self.assertFalse(storage.prepare_pet_travel_completion("actor")[0])
        self.manager.conn.execute(
            "INSERT INTO player_pet_item(id,user_id,uid,is_active,pet_id,stars,exp,total_exp,skill_id,created_at) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            ("trimmed", "actor", "p-0002", 0, self.template["pet_id"], 2, 0, 0, self.skill["skill_id"], 4),
        )
        self.manager.conn.commit()
        context = storage.get_pet_active_switch_context("actor", "", include_travel=True, include_travel_pet=True)
        self.assertEqual((context["travel"], context["travel_pet"]), self.expected())
        self.assertEqual(context["travel_pet"]["uid"], "p-0002")
        self.travel(" p-0001 ")
        context = storage.get_pet_active_switch_context("actor", "", include_travel=True, include_travel_pet=True)
        self.assertEqual((context["travel"], context["travel_pet"]), (None, None))

    def test_completion_retains_rewards_story_rng_and_next_request_reads_live(self):
        self.seed()
        self.travel()
        rng = random.Random(42)
        with patch.object(storage, "random", rng):
            state = rng.getstate()
            first = storage.prepare_pet_travel_completion("actor")
            after_rng = rng.getstate()
            self.assertTrue(first[0])
            self.assertEqual(first[2]["pet"]["uid"], "p-0002")
            rng.setstate(state)
            self.assertEqual(storage.prepare_pet_travel_completion("actor"), first)
            self.assertEqual(rng.getstate(), after_rng)
        self.manager.conn.execute("UPDATE player_pet_item SET stars=%s WHERE uid=%s", (2, "p-0002"))
        self.manager.conn.commit()
        self.assertEqual(storage.prepare_pet_travel_completion("actor")[2]["pet"]["stars"], 2)
        self.travel(end_at=9999999999)
        self.assertFalse(storage.prepare_pet_travel_completion("actor")[0])
        with patch.object(storage, "_fetch_pet_rows", side_effect=RuntimeError("read denied")):
            with self.assertRaisesRegex(RuntimeError, "read denied"):
                storage.prepare_pet_travel_completion("actor")
