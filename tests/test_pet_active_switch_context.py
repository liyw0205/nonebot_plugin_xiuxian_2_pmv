"""Switch pre-reads keep document semantics without expanding unrelated pets."""
import copy
import json
import unittest
from unittest.mock import patch

from nonebot_plugin_xiuxian_2.features.pet import storage
from tests import test_pet_document_normalization as fixture


class PetActiveSwitchContextTests(unittest.TestCase):
    setUp = fixture.PetDocumentNormalizationTests.setUp
    seed = fixture.PetDocumentNormalizationTests.seed

    def expected(self, uid):
        doc = storage.get_pet_doc("actor")
        target = next((pet for pet in [doc["active"], *doc["bag"]]
                       if pet and pet["uid"] == uid), None)
        return dict(active_uid=(doc["active"] or {}).get("uid", ""), target=target,
                    travel_pet_uid=(doc["travel"] or {}).get("pet_uid", ""))

    def test_capacity_normalizes_only_target_with_identical_context(self):
        self.seed(storage.PET_BAG_LIMIT)
        expected = self.expected("p-0999")
        with patch.object(storage, "_normalize_pet", wraps=storage._normalize_pet) as normalize:
            self.assertEqual(storage.get_pet_active_switch_context("actor", "p-0999"), expected)
            self.assertEqual(normalize.call_count, 1)
            normalize.reset_mock()
            self.assertIsNone(storage.get_pet_active_switch_context("actor", "absent")["target"])
            self.assertEqual(normalize.call_count, 0)

    def test_active_pet_projection_normalizes_only_active_row(self):
        self.seed(storage.PET_BAG_LIMIT)
        expected = self.expected("p-0000")["target"]
        with patch.object(storage, "_normalize_pet", wraps=storage._normalize_pet) as normalize:
            self.assertEqual(storage.get_active_pet("actor"), expected)
            self.assertEqual(normalize.call_count, 1)

    def test_battle_pet_projection_uses_only_active_pet(self):
        self.seed(storage.PET_BAG_LIMIT)
        active = self.expected("p-0000")["target"]
        expected = {
            "uid": active.get("uid", ""),
            "name": active.get("name", ""),
            "form_name": active.get("form_name", active.get("name", "")),
            "rarity": active.get("rarity", "常见"),
            "race": active.get("race", "凡兽"),
            "type": active.get("type", "攻击"),
            "stars": int(active.get("stars", 1)),
            "skills": active.get("skills", []),
            "skill": None,
        }
        expected["skill"] = storage.build_pet_battle_skill(active)
        with patch.object(storage, "_normalize_pet", wraps=storage._normalize_pet) as normalize:
            self.assertEqual(storage.get_user_pet_for_battle("actor"), expected)
            self.assertEqual([call.args[0]["uid"] for call in normalize.call_args_list], ["p-0000", "p-0000"])

    def test_active_pet_projection_preserves_legacy_and_dirty_fallback(self):
        pet = dict(self.template, uid="legacy", stars=1, exp=1, skills=[dict(self.skill)])
        self.manager.conn.execute("INSERT INTO player_pet(user_id,active,bag) VALUES(%s,%s,%s)",
                                  ("legacy-user", json.dumps(pet), "[]"))
        self.manager.conn.commit()
        active = storage.get_active_pet("legacy-user")
        self.assertEqual(active["uid"], "legacy")
        self.assertEqual(active, storage.get_pet_doc("legacy-user")["active"])
        row = self.manager.conn.execute("SELECT active_uid,bag FROM player_pet WHERE user_id=%s", ("legacy-user",)).fetchone()
        self.assertEqual(tuple(row), ("legacy", "items:1"))

        self.seed(3)
        self.manager.conn.execute("UPDATE player_pet_item SET uid=%s WHERE uid=%s", ("", "p-0002"))
        self.manager.conn.commit()
        with patch.object(storage, "new_pet_uid", return_value="generated") as new_uid, \
             patch.object(storage, "roll_basic_pet_skill", return_value=dict(self.skill)) as roll:
            active = storage.get_active_pet("actor")
            self.assertEqual(active["uid"], "p-0000")
            self.assertEqual(new_uid.call_count, 1)
            roll.assert_not_called()

    def test_active_candidate_order_and_metadata_fallback_match_document(self):
        self.seed()
        for flags, meta_uid in (((0, 0, 0), "p-0001"), ((1, 0, 1), "p-0001"),
                                ((0, 0, 0), "absent"), ((0, 2, 0), "p-0000")):
            with self.subTest(flags=flags, meta_uid=meta_uid):
                for i, flag in enumerate(flags):
                    self.manager.conn.execute("UPDATE player_pet_item SET is_active=%s WHERE uid=%s",
                                              (flag, f"p-{i:04d}"))
                self.manager.conn.execute("UPDATE player_pet SET active_uid=%s WHERE user_id=%s", (meta_uid, "actor"))
                self.manager.conn.commit()
                for uid in ("p-0000", "p-0001", "p-0002", "absent"):
                    self.assertEqual(storage.get_pet_active_switch_context("actor", uid), self.expected(uid))

    def test_travel_membership_and_dirty_metadata_match_document(self):
        self.seed()
        for uid in ("p-0002", "absent", "null", ""):
            with self.subTest(uid=uid):
                travel = dict(pet_uid=uid, scene="unknown", start_at=100, end_at=0,
                              pet_stars=99, duration_hours=0)
                self.manager.conn.execute("UPDATE player_pet SET travel=%s", (json.dumps(travel),))
                self.manager.conn.commit()
                self.assertEqual(storage.get_pet_active_switch_context("actor", "p-0002"), self.expected("p-0002"))

    def test_live_read_is_readonly_and_other_users_are_not_selected(self):
        self.seed()
        before = list(self.manager.conn._raw.iterdump())
        statements = []
        self.manager.conn._raw.set_trace_callback(statements.append)
        try:
            actual = storage.get_pet_active_switch_context("actor", "p-0001")
        finally:
            self.manager.conn._raw.set_trace_callback(None)
        self.assertFalse(any(sql.lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE", "CREATE", "ALTER"))
                             for sql in statements))
        self.assertEqual(list(self.manager.conn._raw.iterdump()), before)
        self.manager.conn.execute("UPDATE player_pet_item SET stars=%s WHERE uid=%s", (5, "p-0001"))
        self.manager.conn.commit()
        self.assertNotEqual(storage.get_pet_active_switch_context("actor", "p-0001")["target"], actual["target"])
        self.assertEqual(storage.get_pet_active_switch_context("other", "p-0001"),
                         dict(active_uid="", target=None, travel_pet_uid=""))
        self.assertIsNotNone(storage._get_pet_meta("other"))

    def test_unrelated_dirty_rows_keep_ordered_rng_and_uid_generation(self):
        self.seed()
        self.manager.conn.execute("UPDATE player_pet_item SET uid=%s,skill_id=%s WHERE uid=%s",
                                  ("", "", "p-0000"))
        self.manager.conn.execute("UPDATE player_pet_item SET skill_id=%s WHERE uid=%s", ("missing", "p-0002"))
        self.manager.conn.commit()
        with patch.object(storage, "new_pet_uid", return_value="generated"), \
             patch.object(storage, "roll_basic_pet_skill", side_effect=lambda pet: dict(self.skill, marker=pet["uid"])) as roll:
            expected = self.expected("p-0001")
            expected_calls = [copy.deepcopy(call.args[0]) for call in roll.call_args_list]
            roll.reset_mock()
            self.assertEqual(storage.get_pet_active_switch_context("actor", "p-0001"), expected)
            self.assertEqual([call.args[0] for call in roll.call_args_list], expected_calls)
            self.assertEqual(roll.call_count, 2)

    def test_unknown_template_legacy_columns_and_wrong_skill_type_fall_back(self):
        self.seed()
        for field in storage.PET_ITEM_LEGACY_FIELDS:
            self.manager.conn.execute(f'ALTER TABLE player_pet_item ADD COLUMN "{field}" TEXT')
        wrong_type = next(skill for group in storage.load_pet_skill_pool().values()
                          for skill in group.values() if skill["type"] != self.template["type"])
        for pet_id, skill_id in (("unknown", ""), (self.template["pet_id"], wrong_type["skill_id"]),
                                 (self.template["pet_id"], "fallback_attack")):
            with self.subTest(pet_id=pet_id, skill_id=skill_id):
                self.manager.conn.execute("UPDATE player_pet_item SET pet_id=%s,skill_id=%s,forms=%s,name=%s WHERE uid=%s",
                                          (pet_id, skill_id, '["legacy"]', "legacy", "p-0002"))
                self.manager.conn.commit()
                with patch.object(storage, "roll_basic_pet_skill", return_value=dict(self.skill)):
                    self.assertEqual(storage.get_pet_active_switch_context("actor", "p-0002"), self.expected("p-0002"))

    def test_legacy_metadata_migration_keeps_rows_and_compaction(self):
        pet = dict(self.template, uid="legacy", stars=1, exp=1, skills=[dict(self.skill)])
        self.manager.conn.execute("INSERT INTO player_pet(user_id,active,bag) VALUES(%s,%s,%s)",
                                  ("actor", json.dumps(pet), "[]"))
        self.manager.conn.commit()
        context = storage.get_pet_active_switch_context("actor", "legacy")
        self.assertEqual(context, self.expected("legacy"))
        row = self.manager.conn.execute("SELECT active_uid,active,bag FROM player_pet WHERE user_id=%s", ("actor",)).fetchone()
        self.assertEqual(tuple(row), ("legacy", "legacy", "items:1"))
        self.manager.conn.execute("UPDATE player_pet SET bag=%s", (json.dumps([pet]),))
        self.manager.conn.commit()
        self.assertEqual(storage.get_pet_active_switch_context("actor", "legacy"), context)
        self.assertEqual(self.manager.conn.execute("SELECT bag FROM player_pet").fetchone()[0], "items:1")

    def test_read_failure_is_not_hidden_as_missing_pet(self):
        self.seed()
        with patch.object(storage, "_fetch_pet_rows", side_effect=RuntimeError("read denied")):
            with self.assertRaisesRegex(RuntimeError, "read denied"):
                storage.get_pet_active_switch_context("actor", "p-0001")


if __name__ == "__main__":
    unittest.main()
