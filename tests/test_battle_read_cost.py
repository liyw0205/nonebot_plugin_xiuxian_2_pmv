"""Read current battle assets from isolated SQLite without materializing a whole bag."""
import sqlite3
import unittest
from contextlib import contextmanager
from unittest.mock import patch

from tests import test_pet_document_normalization as fixture
from tests import test_natal_read_stage as natal_fixture
from nonebot_plugin_xiuxian_2.features.pet import storage


@contextmanager
def observed_reads(raw):
    statements, columns = [], []
    previous = raw.row_factory

    def row_factory(cursor, row):
        columns.append(tuple(item[0] for item in cursor.description))
        return previous(cursor, row) if previous else row

    raw.set_trace_callback(statements.append)
    raw.row_factory = row_factory
    try:
        yield statements, columns
    finally:
        raw.set_trace_callback(None)
        raw.row_factory = previous


class BattlePetReadTests(unittest.TestCase):
    setUp = fixture.PetDocumentNormalizationTests.setUp
    seed = fixture.PetDocumentNormalizationTests.seed

    def test_full_bag_reads_one_item_and_sees_next_switch(self):
        self.seed(1000)
        raw = self.manager.conn._raw
        with sqlite3.connect(self.database) as other:
            for index in (0, 999):
                with self.subTest(index=index):
                    uid = f"p-{index:04d}"
                    other.execute("UPDATE player_pet_item SET is_active=(uid=?)", (uid,))
                    other.commit()
                    before = raw.total_changes
                    with observed_reads(raw) as (sql, columns):
                        pet = storage.get_user_pet_for_battle("actor")
                    self.assertEqual(pet["uid"], uid)
                    self.assertEqual(sum("uid" in fields for fields in columns), 1)
                    self.assertLessEqual(len(columns), 4)
                    self.assertLessEqual(len(sql), 3)
                    self.assertEqual(raw.total_changes, before)

    def test_active_priority_and_metadata_match_ordered_document(self):
        self.seed()
        raw = self.manager.conn._raw
        for flags, meta_uid in (((0, 0, 0), "p-0002"), ((1, 0, 1), "p-0002"),
                                ((0, 0, 0), "missing"), ((1, 2, 0), "p-0001")):
            with self.subTest(flags=flags, meta_uid=meta_uid):
                raw.executemany("UPDATE player_pet_item SET is_active=? WHERE uid=?",
                                [(flag, f"p-{i:04d}") for i, flag in enumerate(flags)])
                raw.execute("UPDATE player_pet SET active_uid=?", (meta_uid,))
                raw.commit()
                self.assertEqual(storage.get_active_pet("actor"), storage.get_pet_doc("actor")["active"])

    def test_dirty_inactive_skills_still_roll_in_original_order(self):
        self.seed()
        raw = self.manager.conn._raw
        raw.execute("UPDATE player_pet_item SET skill_id=NULL WHERE is_active=0")
        raw.commit()
        with patch.object(storage, "roll_basic_pet_skill", return_value=self.skill) as roll:
            self.assertEqual(storage.get_user_pet_for_battle("actor")["uid"], "p-0000")
            self.assertEqual([call.args[0]["uid"] for call in roll.call_args_list], ["p-0001", "p-0002"])


class BattleNatalReadTests(unittest.TestCase):
    setUp = natal_fixture.NatalReadStageTests.setUp
    _seed = natal_fixture.NatalReadStageTests._seed

    def test_missing_and_partial_treasures_each_write_one_row_and_reread(self):
        self._seed()
        raw = self.manager.conn._raw
        raw.executescript("""
            UPDATE natal_treasure SET level=NULL,exp=NULL,soul_summon_count=NULL;
            CREATE TABLE audit(action TEXT);
            CREATE TRIGGER created AFTER INSERT ON natal_treasure
            BEGIN INSERT INTO audit VALUES('created'); END;
            CREATE TRIGGER repaired AFTER UPDATE ON natal_treasure
            BEGIN INSERT INTO audit VALUES('repaired'); END;
        """)
        self.assertIsNone(self.natal.NatalTreasure("new").read_battle_data())
        treasure = self.natal.NatalTreasure("u")
        data = treasure.read_battle_data()
        self.assertEqual((data["form"], data["level"], data["exp"], data["soul_summon_count"]), (1, 0, 0, {}))
        with observed_reads(raw) as (sql, _):
            self.assertEqual(treasure.read_battle_data(), data)
        self.assertEqual(len(sql), 1)
        self.assertEqual(raw.execute("SELECT action FROM audit").fetchall(), [("created",), ("repaired",)])

    def test_failure_to_repair_later_field_leaves_no_partial_defaults(self):
        treasure = self._seed()
        raw = self.manager.conn._raw
        raw.executescript("""
            UPDATE natal_treasure SET level=NULL,exp=NULL;
            CREATE TRIGGER refuse BEFORE UPDATE OF exp ON natal_treasure
            BEGIN SELECT RAISE(ABORT,'denied'); END;
        """)
        with self.assertRaisesRegex(sqlite3.IntegrityError, "denied"):
            treasure.read_battle_data()
        self.assertEqual(raw.execute("SELECT level,exp FROM natal_treasure").fetchone(), (None, None))

    def test_repair_does_not_overwrite_a_level_filled_after_the_initial_read(self):
        treasure = self._seed()
        raw = self.manager.conn._raw
        raw.execute("UPDATE natal_treasure SET level=NULL,exp=NULL")
        raw.commit()
        initial_read = self.manager.get_fields

        def concurrent_write(*args, **kwargs):
            row = initial_read(*args, **kwargs)
            if row["level"] is None:
                with sqlite3.connect(self.manager.database_path) as other:
                    other.execute("UPDATE natal_treasure SET level=9")
            return row

        with patch.object(self.manager, "get_fields", side_effect=concurrent_write):
            data = treasure.read_battle_data()
        self.assertEqual((data["level"], data["exp"]), (9, 0))
