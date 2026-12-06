import json
import sqlite3
import unittest
from unittest.mock import patch

from tests import test_void_realm_commands as fixtures
from tests.test_void_realm_rules import battle_fixture
from nonebot_plugin_xiuxian_2.features.void_realm import application, commands
from nonebot_plugin_xiuxian_2.features.void_realm.content import SKILL_CODES
from nonebot_plugin_xiuxian_2.features.void_realm.run import new_run
from nonebot_plugin_xiuxian_2.features.void_realm.screens import run_screen, token


class VersionCompatibilityTests(unittest.TestCase):
    def setUp(self):
        self.f = fixtures.CommandTests()
        self.f.setUp()
        self.addCleanup(self.f.doCleanups)

    def save(self, run):
        with sqlite3.connect(self.f.db) as conn:
            conn.execute("UPDATE void_realm_runs SET state_json=? WHERE run_id=?", (json.dumps(run.to_dict()), run.id))

    def dump(self):
        with sqlite3.connect(self.f.db) as conn:
            return list(conn.iterdump())

    def test_supported_old_tokens_follow_saved_content_after_default_changes(self):
        for version in ("vr_1", "vr_2"):
            with self.subTest(version=version):
                f = fixtures.CommandTests()
                f.setUp()
                self.addCleanup(f.doCleanups)
                f.call("开始")
                saved, counter = f.repo.active(f.owner)
                run, _ = new_run(saved.id, f.owner, "compat", content_version=version)
                with sqlite3.connect(f.db) as conn:
                    conn.execute("UPDATE void_realm_runs SET state_json=? WHERE run_id=?", (json.dumps(run.to_dict()), run.id))
                frozen_map = json.dumps(run.map, sort_keys=True)
                with patch.object(application, "CONTENT_VERSION", "vr_3"), patch.object(commands, "CONTENT_VERSION", "vr_3"):
                    f.assert_rejection("button_content_version_expired", f"选线 A {token(run.id, counter, 1000, 'vr_3')}")
                    f.call(f"选线 A {token(run.id, counter, 1000, version)}", operation="old-token")
                    before = f.repo.active(f.owner)[0].to_dict()
                    f.call(f"选线 A {token(run.id, counter, 1000, version)}", operation="old-token")
                    self.assertEqual(f.repo.active(f.owner)[0].to_dict(), before)
                    f.call("进入", operation="typed-old")
                    current, _ = f.repo.active(f.owner)
                    self.assertEqual(current.content_version, version)
                    self.assertEqual(json.dumps(current.map, sort_keys=True), frozen_map)
                    f.assert_rejection("button_content_version_expired", "开始 @new.0.1000.vr_2", owner="onebot:bot:unused")

    def test_old_implicit_application_receipt_replays_after_default_switch(self):
        with patch.object(application, "CONTENT_VERSION", "vr_2"), patch.object(application, "new_run",
                side_effect=lambda *args: new_run(*args, content_version="vr_2")):
            self.f.pve.execute(self.f.owner, "implicit", "start", issued_at=1000)
        self.assertEqual(self.f.repo.active(self.f.owner)[0].content_version, "vr_2")
        before = self.dump()
        with patch.object(application, "CONTENT_VERSION", "vr_3"):
            result = self.f.pve.execute(self.f.owner, "implicit", "start", issued_at=1000)
        self.assertTrue(result["replayed"])
        self.assertEqual(self.dump(), before)

    def test_old_frozen_preview_is_confirmable_after_default_switch(self):
        self.f.save_view_fixture("accident", "vr_ev_echo_tide", content_version="vr_2")
        self.f.call("事件 1")
        with patch.object(application, "CONTENT_VERSION", "vr_3"), patch.object(commands, "CONTENT_VERSION", "vr_3"):
            self.f.call("事故确认 1", operation="legacy-confirm")
            opened, _ = self.f.repo.active(self.f.owner)
            self.assertEqual(opened.phase, "reward")
            self.assertEqual(opened.content_version, "vr_2")
            self.assertEqual(len(opened.node_state["offer"]), 2)
            before = self.dump()
            self.f.call("事故确认 1", operation="legacy-confirm")
            self.assertEqual(self.dump(), before)

    def test_vr1_historical_global_preview_marker_does_not_invalidate_snapshot(self):
        run, _ = self.f.save_view_fixture("accident", "vr_ev_bridge", content_version="vr_1")
        self.save(run)
        self.f.call("事件 1")
        with sqlite3.connect(self.f.db) as conn:
            row = conn.execute("SELECT context_json FROM void_realm_previews WHERE owner=?", (self.f.owner,)).fetchone()
            context = json.loads(row[0])
            context["content_version"] = "vr_2"
            conn.execute("UPDATE void_realm_previews SET context_json=? WHERE owner=?", (json.dumps(context), self.f.owner))
        with patch.object(application, "CONTENT_VERSION", "vr_3"), patch.object(commands, "CONTENT_VERSION", "vr_3"):
            self.f.call("事故确认 1")
        self.assertNotEqual(self.f.repo.active(self.f.owner)[0].phase, "accident")

    def test_new_cleanse_rejection_is_visible_and_reward_preview_explains_mark(self):
        self.f.call("开始")
        run, counter = self.f.repo.active(self.f.owner)
        run.phase = "battle"
        run.routes[str(run.stage)] = "A"
        run.battle = battle_fixture("S46")
        run.battle.actors[0].identity = "vr_id_thorn"
        screen = run_screen(run, counter, 1000)
        self.assertIn("没有此技能能清除", " ".join(screen.lines))
        run.phase, run.battle = "reward", None
        run.node_state["offer"] = [{"kind": "book", "definition": SKILL_CODES["S51"], "id": "new-mark"}]
        self.save(run)
        before = self.f.repo.active(self.f.owner)[0].to_dict()
        preview = self.f.call("奖励选择 1")
        self.assertIn("本次伤害不消新印", " ".join(preview.lines))
        self.assertEqual(self.f.repo.active(self.f.owner)[0].to_dict(), before)


if __name__ == "__main__":
    unittest.main()
