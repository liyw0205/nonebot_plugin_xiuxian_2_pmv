from __future__ import annotations

import json
import sqlite3
import tempfile
import threading
import unittest
from pathlib import Path

from nonebot_plugin_xiuxian_2.features.build_preset.application import (
    BuildPresetApplication,
    execute_build_preset,
    parse_build_command,
)
from nonebot_plugin_xiuxian_2.features.build_preset.domain import (
    ACCESSORY_SLOTS,
    PRESET_SLOTS,
    build_content,
)
from nonebot_plugin_xiuxian_2.features.build_preset.migrations import (
    apply_build_preset_operations,
    apply_build_presets,
)
from nonebot_plugin_xiuxian_2.features.build_preset.repository import (
    BuildPresetRepository,
)
from nonebot_plugin_xiuxian_2.infrastructure.database.attached_uow import (
    AttachedDatabaseUnitOfWork,
)


def _make_dbs(root: Path) -> tuple[Path, Path]:
    game_db = root / "game.db"
    player_db = root / "player.db"
    with sqlite3.connect(game_db) as conn:
        conn.execute("CREATE TABLE user_xiuxian (user_id TEXT PRIMARY KEY, level TEXT)")
        conn.execute(
            "CREATE TABLE BuffInfo (id INTEGER PRIMARY KEY, user_id TEXT, "
            "main_buff INTEGER DEFAULT 0, sub_buff INTEGER DEFAULT 0, "
            "faqi_buff INTEGER DEFAULT 0, armor_buff INTEGER DEFAULT 0)"
        )
        conn.execute(
            "CREATE TABLE back (user_id TEXT, goods_id INTEGER, goods_name TEXT, "
            "goods_type TEXT, goods_num INTEGER, state INTEGER DEFAULT 0)"
        )
        conn.execute("INSERT INTO user_xiuxian VALUES ('u1', '炼气'), ('u2', '炼气')")
        conn.execute(
            "INSERT INTO BuffInfo(user_id, main_buff, sub_buff, faqi_buff, armor_buff) "
            "VALUES ('u1', 9001, 0, 7001, 6001)"
        )
        # u1 owns 9002 (功法), 8001 (神通) and 7002 (法器). 7003 belongs ONLY to u2.
        conn.executemany(
            "INSERT INTO back(user_id, goods_id, goods_name, goods_type, goods_num, state) VALUES (?,?,?,?,?,0)",
            [
                ("u1", 9001, "吐纳功法", "功法", 1),
                ("u1", 9002, "冰心诀", "功法", 1),
                ("u1", 8001, "灵光印", "神通", 1),
                ("u1", 7001, "精铁符剑", "法器", 1),
                ("u1", 7002, "桃木符剑", "法器", 1),
                ("u2", 7003, "他人飞剑", "法器", 1),
            ],
        )
    acc_u1 = {
        "手镯": {"uid": "b1", "name": "青木镯", "part": "手镯"},
        "戒指": {"uid": "r1", "name": "玄铁戒", "part": "戒指"},
        "手环": None,
        "项链": None,
    }
    bag_u1 = [
        {"uid": "r2", "name": "流火戒", "part": "戒指"},
        {"uid": "n2", "name": "避尘链", "part": "项链"},
    ]
    with sqlite3.connect(player_db) as conn:
        conn.execute(
            "CREATE TABLE player_accessory (user_id TEXT PRIMARY KEY, equipped TEXT, bag TEXT)"
        )
        conn.execute(
            "INSERT INTO player_accessory(user_id, equipped, bag) VALUES (?,?,?)",
            ("u1", json.dumps(acc_u1, ensure_ascii=False), json.dumps(bag_u1, ensure_ascii=False)),
        )
        other_eq = {
            "手镯": {"uid": "b_other", "name": "他人手镯", "part": "手镯"},
            "戒指": None, "手环": None, "项链": None,
        }
        conn.execute(
            "INSERT INTO player_accessory(user_id, equipped, bag) VALUES (?,?,?)",
            ("u2", json.dumps(other_eq, ensure_ascii=False), "[]"),
        )
    with AttachedDatabaseUnitOfWork(game_db, attachments={"player_data": player_db}, immediate=True) as uow:
        apply_build_presets(uow)
        apply_build_preset_operations(uow)
        apply_build_presets(uow)  # idempotent
        apply_build_preset_operations(uow)
    return game_db, player_db


class BuildPresetCoreTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="build_preset_test_")
        self.root = Path(self._tmp.name)
        self.game_db, self.player_db = _make_dbs(self.root)
        self.app = BuildPresetApplication(self.game_db, self.player_db)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _buffs(self, user_id: str = "u1") -> dict:
        with sqlite3.connect(self.game_db) as conn:
            conn.row_factory = sqlite3.Row
            row = conn.execute("SELECT * FROM BuffInfo WHERE user_id=?", (user_id,)).fetchone()
            return dict(row) if row else {}

    def _acc(self, user_id: str = "u1") -> tuple[dict, list]:
        with sqlite3.connect(self.player_db) as conn:
            row = conn.execute("SELECT equipped, bag FROM player_accessory WHERE user_id=?", (user_id,)).fetchone()
            return json.loads(row[0]), json.loads(row[1])

    def test_save_list_view_and_overwrite(self) -> None:
        res = self.app.save("u1", "剑修", operation_id="save-1")
        self.assertTrue(res.ok)
        self.assertEqual(res.status, "applied")
        saved = self.app.get_preset("u1", "剑修")
        self.assertIsNotNone(saved)
        self.assertEqual(saved["content"]["buff_slots"]["main_buff"], 9001)
        self.assertEqual(saved["content"]["accessories"]["戒指"], "r1")
        self.assertIsNone(saved["content"]["accessories"]["项链"])

        # Save again with different content under a new op_id -> overwrite works.
        content2 = build_content({"main_buff": 9002, "faqi_buff": 7002}, {"戒指": "r2"})
        res2 = self.app.save("u1", "剑修", content2, operation_id="save-2")
        self.assertTrue(res2.ok)
        listed = self.app.repository.list_presets("u1")
        self.assertEqual(len(listed), 1)
        self.assertEqual(listed[0]["content"]["buff_slots"]["main_buff"], 9002)

        # Isolation: u2 cannot see u1 preset.
        self.assertEqual(self.app.repository.list_presets("u2"), [])
        self.assertIsNone(self.app.repository.get_preset("u2", "剑修"))

        view = self.app.view("u1", "剑修", item_provider={9002: "冰心诀", 7002: "桃木符剑"})
        self.assertTrue(view["ok"])
        self.assertIn("冰心诀", view["text"])
        missing = self.app.view("u1", "不存在")
        self.assertFalse(missing["ok"])
        self.assertEqual(missing["reason"], "preset_not_found")

    def test_atomic_apply_updates_both_dbs_and_swaps_accessories(self) -> None:
        content = build_content(
            {"main_buff": 9002, "sub_buff": 0, "faqi_buff": 7002, "armor_buff": 6001},
            {"戒指": "r2", "项链": "n2"},
        )
        res = self.app.save("u1", "爆发流", content, operation_id="s-burst")
        self.assertTrue(res.ok)
        out = self.app.apply("u1", "爆发流", operation_id="a-burst")
        self.assertTrue(out.ok, out.message)
        self.assertEqual(out.status, "applied")
        self.assertTrue(out.changes)

        buffs = self._buffs()
        self.assertEqual(buffs["main_buff"], 9002)
        self.assertEqual(buffs["faqi_buff"], 7002)
        self.assertEqual(buffs["armor_buff"], 6001)

        eq, bag = self._acc()
        self.assertEqual(eq["戒指"]["uid"], "r2")
        self.assertEqual(eq["项链"]["uid"], "n2")
        bag_uids = [x["uid"] for x in bag]
        self.assertIn("r1", bag_uids)  # old ring returned to bag
        self.assertNotIn("r2", bag_uids)
        self.assertNotIn("n2", bag_uids)
        # None slots (手镯) kept unchanged; no duplicate uids anywhere.
        self.assertEqual(eq["手镯"]["uid"], "b1")
        all_uids = [v["uid"] for v in eq.values() if v] + bag_uids
        self.assertEqual(len(all_uids), len(set(all_uids)))

        # Applying twice with a NEW operation_id when already equipped is a no-op change list.
        out_again = self.app.apply("u1", "爆发流", operation_id="a-burst-new")
        self.assertTrue(out_again.ok)
        self.assertEqual(list(out_again.changes), [])

    def test_none_accessory_semantics_keep_current_equipped(self) -> None:
        # Only specify 项链, leave 手镯 and 戒指 as None -> unchanged.
        content = build_content({"main_buff": 9002}, {"项链": "n2"})
        self.app.save("u1", "换项链", content, operation_id="s-n1")
        # Change bracelet before applying to prove untouched slots are not reverted.
        with sqlite3.connect(self.player_db) as conn:
            cur_eq = json.loads(conn.execute("SELECT equipped FROM player_accessory WHERE user_id='u1'").fetchone()[0])
            cur_eq["手镯"] = {"uid": "b_new", "name": "新镯", "part": "手镯"}
            conn.execute("UPDATE player_accessory SET equipped=? WHERE user_id='u1'", (json.dumps(cur_eq, ensure_ascii=False),))
            conn.execute("DELETE FROM player_accessory WHERE user_id='nobody'")
            # Add b_new uid record into bag? Not needed for non-target slots.
        out = self.app.apply("u1", "换项链", operation_id="a-n1")
        self.assertTrue(out.ok, out.message)
        eq, _ = self._acc()
        self.assertEqual(eq["手镯"]["uid"], "b_new")  # None = untouched
        self.assertEqual(eq["戒指"]["uid"], "r1")
        self.assertEqual(eq["项链"]["uid"], "n2")

    def test_replay_idempotency_and_operation_conflict(self) -> None:
        content = build_content({"main_buff": 9002, "faqi_buff": 7002})
        self.app.save("u1", "p", content, operation_id="op-save")
        # Reusing op-save with different content -> operation_conflict.
        conflict = self.app.save("u1", "p", build_content({"main_buff": 9001}), operation_id="op-save")
        self.assertFalse(conflict.ok)
        self.assertEqual(conflict.reason, "operation_conflict")
        # Reusing op-save with identical content -> duplicate.
        dup_save = self.app.save("u1", "p", content, operation_id="op-save")
        self.assertTrue(dup_save.ok)
        self.assertEqual(dup_save.status, "duplicate")
        # Exact apply replay is verified in test_exact_replay_does_not_reapply_after_manual_change.

    def test_exact_replay_does_not_reapply_after_manual_change(self) -> None:
        content = build_content({"main_buff": 9002})
        state = self.app.repository.read_state("u1")
        r1 = self.app.repository.apply_preset(
            "dup-op", "u1", "p", content,
            expected_buffs=state["buffs"], expected_equipped=state["accessories"],
        )
        self.assertTrue(r1.ok)
        with sqlite3.connect(self.game_db) as conn:
            conn.execute("UPDATE BuffInfo SET main_buff=9999 WHERE user_id='u1'")
        r2 = self.app.repository.apply_preset(
            "dup-op", "u1", "p", content,
            expected_buffs=state["buffs"], expected_equipped=state["accessories"],
        )
        self.assertTrue(r2.ok)
        self.assertEqual(r2.status, "duplicate")
        self.assertEqual(self._buffs()["main_buff"], 9999)  # not re-applied

    def test_buffinfo_raise_abort_rolls_back_both_databases(self) -> None:
        content = build_content({"main_buff": 9002}, {"戒指": "r2"})
        self.app.save("u1", "剑修", content, operation_id="s1")
        before_buffs = self._buffs()
        before_eq, before_bag = self._acc()
        with sqlite3.connect(self.game_db) as conn:
            conn.execute(
                "CREATE TRIGGER fail_buff BEFORE UPDATE ON BuffInfo "
                "BEGIN SELECT RAISE(ABORT, 'forced buff failure'); END"
            )
        out = self.app.apply("u1", "剑修", operation_id="apply-abort")
        self.assertFalse(out.ok)
        self.assertEqual(self._buffs(), before_buffs)
        self.assertEqual(self._acc(), (before_eq, before_bag))
        # No operation receipt should have been committed.
        self.assertIsNone(self.app.repository.replay("apply-abort"))

    def test_buffinfo_raise_ignore_triggers_rowcount_rollback(self) -> None:
        content = build_content({"main_buff": 9002}, {"戒指": "r2"})
        self.app.save("u1", "剑修", content, operation_id="s2")
        before_buffs = self._buffs()
        before_eq, before_bag = self._acc()
        with sqlite3.connect(self.game_db) as conn:
            conn.execute(
                "CREATE TRIGGER ignore_buff BEFORE UPDATE ON BuffInfo "
                "BEGIN SELECT RAISE(IGNORE); END"
            )
        out = self.app.apply("u1", "剑修", operation_id="apply-ignore")
        self.assertFalse(out.ok)
        self.assertEqual(out.reason, "build_preset_write_failed")
        self.assertEqual(self._buffs(), before_buffs)
        self.assertEqual(self._acc(), (before_eq, before_bag))
        self.assertIsNone(self.app.repository.replay("apply-ignore"))

    def test_accessory_write_failure_rolls_back_buffinfo(self) -> None:
        content = build_content({"main_buff": 9002}, {"戒指": "r2"})
        self.app.save("u1", "剑修", content, operation_id="s3")
        before_buffs = self._buffs()
        with sqlite3.connect(self.player_db) as conn:
            conn.execute(
                "CREATE TRIGGER fail_acc BEFORE UPDATE ON player_accessory "
                "BEGIN SELECT RAISE(ABORT, 'forced accessory failure'); END"
            )
        out = self.app.apply("u1", "剑修", operation_id="apply-acc-fail")
        self.assertFalse(out.ok)
        # BuffInfo was updated earlier in the transaction and MUST be rolled back.
        self.assertEqual(self._buffs(), before_buffs)
        self.assertIsNone(self.app.repository.replay("apply-acc-fail"))

    def test_missing_and_other_user_items_rejected_with_reason_and_subject(self) -> None:
        # 1. Buff item only in u2's back -> rejected build_item_missing
        content = build_content({"faqi_buff": 7003})
        out = self.app.apply("u1", "偷剑", content, operation_id="m1", expected_buffs=self.app.repository.read_state("u1")["buffs"])
        self.assertFalse(out.ok)
        self.assertEqual(out.reason, "build_item_missing")
        self.assertEqual(out.subject, "faqi_buff")
        self.assertEqual(self._buffs()["faqi_buff"], 7001)

        # 2. Item nonexistent anywhere -> also build_item_missing
        content2 = build_content({"main_buff": 999999})
        out2 = self.app.apply("u1", "不存在", content2, operation_id="m2")
        self.assertFalse(out2.ok)
        self.assertEqual(out2.reason, "build_item_missing")
        self.assertEqual(out2.subject, "main_buff")

        # 3. Accessory uid belonging to u2 -> rejected build_accessory_missing
        content3 = build_content({}, {"手镯": "b_other"})
        out3 = self.app.apply("u1", "偷镯", content3, operation_id="m3")
        self.assertFalse(out3.ok)
        self.assertEqual(out3.reason, "build_accessory_missing")
        self.assertEqual(out3.subject, "手镯")

        # 4. Wrong part accessory -> build_accessory_slot_mismatch
        content4 = build_content({}, {"手镯": "n2"})  # n2 is a 项链
        out4 = self.app.apply("u1", "错部位", content4, operation_id="m4")
        self.assertFalse(out4.ok)
        self.assertEqual(out4.reason, "build_accessory_slot_mismatch")
        self.assertEqual(out4.subject, "手镯")

    def test_stale_expected_state_cas_and_concurrent_switch(self) -> None:
        state = self.app.repository.read_state("u1")
        c_a = build_content({"main_buff": 9002, "faqi_buff": 7002})
        c_b = build_content({"main_buff": 9001, "faqi_buff": 7002})

        # Sequential CAS failure
        r_a = self.app.repository.apply_preset(
            "cas-a", "u1", "A", c_a, expected_buffs=state["buffs"], expected_equipped=state["accessories"]
        )
        self.assertTrue(r_a.ok)
        r_stale = self.app.repository.apply_preset(
            "cas-b", "u1", "B", c_b, expected_buffs=state["buffs"], expected_equipped=state["accessories"]
        )
        self.assertFalse(r_stale.ok)
        self.assertEqual(r_stale.reason, "state_changed")
        self.assertEqual(r_stale.subject, "main_buff")

        # Real concurrent race: both threads start from the SAME expected snapshot.
        self.app.apply("u1", "reset", {"buff_slots": {"main_buff": 9001, "sub_buff": 0, "faqi_buff": 7001, "armor_buff": 6001}, "accessories": {}}, operation_id="reset-op")
        fresh = self.app.repository.read_state("u1")
        barrier = threading.Barrier(2)
        outcomes: list = []

        def worker(op_id: str, content: dict) -> None:
            app = BuildPresetApplication(self.game_db, self.player_db)
            barrier.wait(timeout=10)
            outcomes.append(
                app.repository.apply_preset(
                    op_id, "u1", "race", content,
                    expected_buffs=fresh["buffs"], expected_equipped=fresh["accessories"],
                )
            )

        t1 = threading.Thread(target=worker, args=("race-1", build_content({"main_buff": 9002})))
        t2 = threading.Thread(target=worker, args=("race-2", build_content({"faqi_buff": 7002})))
        t1.start()
        t2.start()
        t1.join(timeout=20)
        t2.join(timeout=20)
        statuses = sorted(o.status for o in outcomes)
        self.assertEqual(statuses, ["applied", "rejected"])
        rejected = [o for o in outcomes if o.status == "rejected"][0]
        self.assertEqual(rejected.reason, "state_changed")

    def test_preview_is_read_only_and_supports_attr_calculator(self) -> None:
        content = build_content({"main_buff": 9002, "faqi_buff": 7002, "armor_buff": 6001, "sub_buff": 0}, {"戒指": "r2"})
        self.app.save("u1", "剑修", content, operation_id="s-prev")
        before_g = Path(self.game_db).read_bytes()
        before_p = Path(self.player_db).read_bytes()

        def calc(user_id, b_buffs, b_acc, a_buffs, a_acc):
            return {"攻击": {"before": 100, "after": 150, "delta": 50}, "level": "atk"}

        out = self.app.preview("u1", "剑修", item_provider={9001: "吐纳功法", 9002: "冰心诀"}, attr_calculator=calc)
        self.assertTrue(out["ok"])
        self.assertEqual(len(out["changes"]), 3)
        self.assertIn("吐纳功法", out["text"])
        self.assertIn("冰心诀", out["text"])
        self.assertIn("+50", out["text"])
        self.assertEqual(Path(self.game_db).read_bytes(), before_g)
        self.assertEqual(Path(self.player_db).read_bytes(), before_p)

    def test_execute_build_preset_module_entry_and_parse(self) -> None:
        from nonebot_plugin_xiuxian_2.features.build_preset import application as mod

        # Point module-level default app to isolated temp databases.
        old_app = mod._DEFAULT_APP
        mod._DEFAULT_APP = BuildPresetApplication(self.game_db, self.player_db)
        try:
            self.assertEqual(parse_build_command("流派预设 保存 剑修")["action"], "save")
            self.assertEqual(parse_build_command("流派预设 保存 剑修")["name"], "剑修")
            self.assertEqual(parse_build_command("切换 剑修")["action"], "apply")
            self.assertEqual(parse_build_command("")["action"], "list")
            self.assertEqual(parse_build_command("对比 剑修")["action"], "preview")

            out_list = execute_build_preset("u1", "", "e0")
            self.assertTrue(out_list["ok"])
            self.assertIn("text", out_list)
            self.assertNotIn("mqqapi://", out_list["text"])

            out_save = execute_build_preset("u1", "保存 剑修", "e-save")
            self.assertTrue(out_save["ok"], out_save["text"])
            self.assertEqual(set(["ok", "status", "reason", "subject", "message", "text"]) - set(out_save), set())

            out_view = execute_build_preset("u1", "查看 剑修", "e-view")
            self.assertTrue(out_view["ok"])
            self.assertIn("剑修", out_view["text"])

            out_cmp = execute_build_preset("u1", "对比 剑修", "e-cmp")
            self.assertTrue(out_cmp["ok"])

            out_del = execute_build_preset("u1", "删除 剑修", "e-del")
            self.assertTrue(out_del["ok"])
            self.assertEqual(out_del["status"], "applied")

            # Switch preset created for another build, then switch back via 切换
            execute_build_preset("u1", "保存 剑修", "e-save2")
            with sqlite3.connect(self.game_db) as conn:
                conn.execute("UPDATE BuffInfo SET main_buff=9002 WHERE user_id='u1'")
            out_sw = execute_build_preset("u1", "切换 剑修", "e-sw")
            self.assertTrue(out_sw["ok"], out_sw["text"])
            self.assertEqual(self._buffs()["main_buff"], 9001)
            self.assertEqual(out_sw["status"], "applied")

            out_help = execute_build_preset("u1", "帮助", "e-help")
            self.assertTrue(out_help["ok"])
            self.assertIn("流派预设", out_help["text"])

            # Player-facing copy: TextReply cards, blue links, buttons, no engineering jargon.
            from nonebot_plugin_xiuxian_2.core.messaging import TextReply
            from nonebot_plugin_xiuxian_2.core.messaging import TextReply as _TR
            forbidden = ("原子", "回滚", "快照", "幂等", "操作号", "回执", "事务", "BuffInfo",
                         "slot", "payload", "uid", "item_id", "goods_id")
            for out in (out_list, out_save, out_view, out_cmp, out_del, out_sw, out_help):
                self.assertIsInstance(out["reply"], _TR)
                self.assertEqual(out["text"], out["reply"].plain)
                self.assertNotIn("mqqapi://", out["text"])
                for word in forbidden:
                    self.assertNotIn(word, out["text"], f"{word} leaked into player copy")
                for label, command in out["reply"].buttons:
                    self.assertTrue(command.startswith("流派预设"), command)
            self.assertIn("流派预设", out_list["text"])
            # Empty state still teaches the save command; populated list gets switch links.
            self.assertIn("保存", out_list["text"])
            self.assertIn("整套换上", [b[0] for b in out_view["reply"].buttons])
            self.assertTrue(out_view["reply"].buttons)
            self.assertIn("整套换上", [b[0] for b in out_view["reply"].buttons])
        finally:
            mod._DEFAULT_APP = old_app


if __name__ == "__main__":
    unittest.main()
