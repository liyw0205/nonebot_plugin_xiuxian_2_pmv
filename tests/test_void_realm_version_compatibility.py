import json
import sqlite3
import unittest
from copy import deepcopy
from unittest.mock import patch

from tests import test_void_realm_commands as fixtures
from tests import test_void_realm_pvp as pvp_fixtures
from tests.test_void_realm_rules import battle_fixture
from nonebot_plugin_xiuxian_2.features.void_realm import application, commands, content, map as maps, pvp
from nonebot_plugin_xiuxian_2.features.void_realm.content import IDENTITIES, SKILL_CODES, SKILLS
from nonebot_plugin_xiuxian_2.features.void_realm.randomness import RandomStreams
from nonebot_plugin_xiuxian_2.features.void_realm.repository import VoidRealmRepository
from nonebot_plugin_xiuxian_2.features.void_realm.run import Run, new_run, transition
from nonebot_plugin_xiuxian_2.features.void_realm.screens import run_screen, token
from nonebot_plugin_xiuxian_2.features.void_realm.schemas import Rejection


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

    def test_missing_active_versions_never_inherit_plugin_defaults(self):
        self.f.call("开始")
        run, _ = self.f.repo.active(self.f.owner)
        original = run.to_dict()
        for field in ("content_version", "rules_version", "map_profile"):
            with self.subTest(field=field):
                saved = dict(original)
                del saved[field]
                with sqlite3.connect(self.f.db) as conn:
                    conn.execute("UPDATE void_realm_runs SET state_json=? WHERE run_id=?", (json.dumps(saved), run.id))
                before = self.dump()
                with self.assertRaises(Rejection) as caught:
                    self.f.repo.active(self.f.owner)
                self.assertEqual((caught.exception.reason, caught.exception.subject), ("saved_version_missing", field))
                self.assertEqual(self.dump(), before)

    def test_pvp_reads_reject_unsupported_saved_versions_without_writes(self):
        f = pvp_fixtures.PvpTests()
        f.setUp()
        self.addCleanup(f.doCleanups)
        match_id = f.start_match()
        state, _ = f.pvp.match(f.left, match_id)
        state["rules_version"] = "vr_future"
        with sqlite3.connect(f.db) as conn:
            conn.execute("UPDATE void_realm_matches SET state_json=? WHERE match_id=?", (json.dumps(state), match_id))
        with sqlite3.connect(f.db) as conn:
            before = list(conn.iterdump())
        with self.assertRaises(Rejection) as caught:
            f.pvp.match(f.left, match_id)
        self.assertEqual((caught.exception.reason, caught.exception.subject), ("saved_rules_version_unavailable", "vr_future"))
        with sqlite3.connect(f.db) as conn:
            self.assertEqual(list(conn.iterdump()), before)

    def test_invalid_run_versions_are_locatable_on_read_and_action(self):
        self.f.call("开始")
        run, counter = self.f.repo.active(self.f.owner)
        for field, reason in (("content_version", "saved_content_version_unavailable"),
                              ("rules_version", "saved_rules_version_unavailable"),
                              ("map_profile", "saved_map_profile_unavailable")):
            for value in ("future", "", None):
                with self.subTest(field=field, value=value):
                    saved = run.to_dict()
                    saved[field] = value
                    with sqlite3.connect(self.f.db) as conn:
                        conn.execute("UPDATE void_realm_runs SET state_json=? WHERE run_id=?", (json.dumps(saved), run.id))
                    before = self.dump()
                    for read in (lambda: self.f.repo.get_run(self.f.owner, run.id),
                                 lambda: self.f.call("局面"),
                                 lambda: self.f.pve.execute(self.f.owner, "invalid", "route", {"route": "A"}, run_id=run.id, version=counter)):
                        with self.assertRaises(Rejection) as caught:
                            read()
                        self.assertEqual((caught.exception.reason, caught.exception.subject), (reason, str(value)))
                        self.assertEqual(self.dump(), before)

    def test_terminal_summary_is_the_only_missing_version_proof(self):
        self.f.call("开始")
        run, _ = self.f.repo.active(self.f.owner)
        run, _ = new_run(run.id, run.owner, "legacy", content_version="vr_1")
        ended, _ = transition(run, "end", {"confirmed": True})
        original = ended.to_dict()
        missing = deepcopy(original)
        for key in ("content_version", "rules_version", "map_profile"):
            del missing[key]
        with sqlite3.connect(self.f.db) as conn:
            conn.execute("UPDATE void_realm_runs SET state_json=? WHERE run_id=?", (json.dumps(missing), run.id))
        before = self.dump()
        restored, _ = self.f.repo.get_run(run.owner, run.id)
        self.assertEqual(restored.to_dict(), original)
        self.assertEqual(Run.from_dict(restored.to_dict()).to_dict(), original)
        self.assertEqual(self.f.call("战绩详情 " + run.id).lines[0], "主动结束")
        self.assertEqual(self.dump(), before)
        for key in ("content_version", "rules_version", "map_profile"):
            broken = deepcopy(original)
            broken["summary"][key] = "future"
            with self.assertRaises(Rejection) as caught:
                Run.from_dict(broken)
            self.assertEqual((caught.exception.reason, caught.exception.subject), ("saved_version_conflict", key))
        broken = deepcopy(missing)
        broken["summary"]["content_version"] = "future"
        with self.assertRaises(Rejection) as caught:
            Run.from_dict(broken)
        self.assertEqual(caught.exception.reason, "saved_content_version_unavailable")

    def test_all_pool_boundaries_reject_unknown_version_before_rng(self):
        for reader in (content.skill_ids, content.equipment_ids, content.item_ids,
                       content.enemy_ids, content.events_for, content.themes_for, maps.map_profile_for):
            with self.subTest(reader=reader.__name__):
                with self.assertRaises(Rejection) as caught:
                    reader("future")
                self.assertEqual((caught.exception.reason, caught.exception.subject), ("saved_content_version_unavailable", "future"))
        rng = RandomStreams("no-reroll")
        with self.assertRaises(Rejection):
            maps.make_map(rng, "future")
        self.assertFalse(rng.cursors)

    def test_missing_receipt_version_is_not_guessed_during_implicit_replay(self):
        self.f.pve.execute(self.f.owner, "implicit", "start")
        with sqlite3.connect(self.f.db) as conn:
            request = json.loads(conn.execute("SELECT request_json FROM void_realm_operations WHERE owner=? AND operation='implicit'", (self.f.owner,)).fetchone()[0])
            del request["content_version"]
            conn.execute("UPDATE void_realm_operations SET request_json=? WHERE owner=? AND operation='implicit'", (json.dumps(request), self.f.owner))
        before = self.dump()
        with self.assertRaises(Rejection) as caught:
            self.f.pve.execute(self.f.owner, "implicit", "start")
        self.assertEqual((caught.exception.reason, caught.exception.subject), ("saved_version_missing", "receipt.content_version"))
        self.assertEqual(self.dump(), before)

    def test_four_versions_upgrade_aliases_views_and_shop_pools(self):
        for version in content.SUPPORTED_CONTENT_VERSIONS:
            with self.subTest(version=version):
                f = fixtures.CommandTests()
                f.setUp()
                self.addCleanup(f.doCleanups)
                f.call("开始")
                current, _ = f.repo.active(f.owner)
                run, _ = new_run(current.id, current.owner, "seed", content_version=version)
                with sqlite3.connect(f.db) as conn:
                    conn.execute("UPDATE void_realm_runs SET state_json=? WHERE run_id=?", (json.dumps(run.to_dict()), run.id))
                special = IDENTITIES[run.actor.identity].special
                before = run.to_dict()
                for stage in SKILLS[special].stages:
                    self.assertEqual(commands.definition(stage.name, SKILLS), special)
                for text in ("局面", "技能 " + SKILLS[special].at(5).name, "路线图", "构筑建议 12 取舍"):
                    self.assertTrue(f.call(text).lines)
                    self.assertEqual(f.repo.active(f.owner)[0].to_dict(), before)
                f.call("选线 A")
                run, _ = f.repo.active(f.owner)
                run.node.update(kind="encounter", event="vr_ev_spring")
                with sqlite3.connect(f.db) as conn:
                    conn.execute("UPDATE void_realm_runs SET state_json=? WHERE run_id=?", (json.dumps(run.to_dict()), run.id))
                f.call("进入")
                run, _ = f.repo.active(f.owner)
                name = SKILLS[special].at(5).name
                f.call("强化 " + name)
                f.call("确认强化", operation="upgrade")
                upgraded, _ = f.repo.active(f.owner)
                self.assertEqual(upgraded.actor.skills[special], 2)
                self.assertEqual(upgraded.coin, run.coin - 8)
                self.assertEqual((upgraded.map, upgraded.rng.cursors), (run.map, run.rng.cursors))
                committed = f.repo.get_run(f.owner, run.id)[0].to_dict()
                f.call("确认强化", operation="upgrade")
                self.assertEqual(f.repo.get_run(f.owner, run.id)[0].to_dict(), committed)
                upgraded.phase = "node"
                upgraded.node["kind"] = "shop"
                entered, _ = transition(upgraded, "enter")
                refreshed, _ = transition(entered, "refresh")
                for stock in (entered.node_state["stock"], refreshed.node_state["stock"]):
                    for row in stock:
                        reward = row["reward"]
                        kind = reward["kind"]
                        definition = reward["instance"]["definition"] if kind == "equipment" else reward["definition"]
                        pool = content.equipment_ids(version) if kind == "equipment" else content.skill_ids(version) if kind == "book" else content.item_ids(version)
                        self.assertIn(definition, pool)

    def test_vr1_global_menu_tokens_preserve_cas_and_pending_confirmation(self):
        self.f.call("开始")
        run, counter = self.f.repo.active(self.f.owner)
        run, _ = new_run(run.id, run.owner, "legacy-marker", content_version="vr_1")
        self.save(run)
        old_mark = token(run.id, counter, 1000, "vr_2")
        self.f.call("选线 A " + old_mark, operation="old-route")
        committed = self.dump()
        self.f.call("选线 A " + old_mark, operation="old-route")
        self.assertEqual(self.dump(), committed)
        self.f.assert_rejection("stale_state", "进入 " + old_mark)
        self.assertEqual(self.dump(), committed)
        run, counter = self.f.repo.active(self.f.owner)
        self.assertEqual(run.content_version, "vr_1")
        self.assertEqual(run.map, new_run(run.id, run.owner, "legacy-marker", content_version="vr_1")[0].map)
        run.node.update(kind="accident", event="vr_ev_bridge")
        self.save(run)
        self.f.call("进入")
        run, counter = self.f.repo.active(self.f.owner)
        old_mark = token(run.id, counter, 1000, "vr_2")
        self.f.call("事件 1 " + old_mark)
        before = self.dump()
        self.f.assert_rejection("button_content_version_expired", "事故确认 1 " + token(run.id, counter, 1000, "vr_3"))
        self.assertEqual(self.dump(), before)
        self.f.call("事故确认 1", operation="old-confirm")
        self.assertEqual(self.f.repo.active(self.f.owner)[0].content_version, "vr_1")
        committed = self.dump()
        self.f.call("事故确认 1", operation="old-confirm")
        self.assertEqual(self.dump(), committed)

    def test_old_rewards_cannot_receive_new_definitions_or_unlock_them(self):
        self.f.call("开始")
        current, _ = self.f.repo.active(self.f.owner)
        for version in ("vr_1", "vr_2", "vr_3"):
            for reward in ({"kind": "item", "definition": "vr_it_disrupt"},
                           {"kind": "equipment", "instance": {"definition": "vr_eq_shield_flow", "grade": "fan"}}):
                with self.subTest(version=version, reward=reward):
                    run, _ = new_run(current.id, current.owner, "frozen", content_version=version)
                    run.routes["1"] = "A"
                    run.phase = "reward"
                    run.node_state.update(offer=[reward], offer_after="complete")
                    self.save(run)
                    before = self.dump()
                    with self.assertRaises(Rejection) as caught:
                        self.f.pve.execute(self.f.owner, "leak", "take", {"choice": 1}, run_id=run.id, version=1)
                    self.assertEqual(caught.exception.reason, "saved_definition_unavailable")
                    self.assertEqual(self.dump(), before)

    def test_pvp_missing_and_invalid_versions_guard_every_saved_match_path(self):
        f = pvp_fixtures.PvpTests()
        f.setUp()
        self.addCleanup(f.doCleanups)
        match_id = f.start_match()
        original, counter = f.pvp.match(f.left, match_id)
        cases = (("content_version", None, "saved_version_missing", "content_version"),
                 ("rules_version", None, "saved_version_missing", "rules_version"),
                 ("content_version", "future", "saved_content_version_unavailable", "future"),
                 ("rules_version", "future", "saved_rules_version_unavailable", "future"))
        for field, value, reason, subject in cases:
            with self.subTest(field=field, value=value):
                state = deepcopy(original)
                if value is None:
                    del state[field]
                else:
                    state[field] = value
                state["result"] = "won"
                with sqlite3.connect(f.db) as conn:
                    conn.execute("UPDATE void_realm_matches SET state_json=? WHERE match_id=?", (json.dumps(state), match_id))
                with sqlite3.connect(f.db) as conn:
                    before = list(conn.iterdump())
                for read in (lambda: f.pvp.match(f.left, match_id),
                             lambda: f.pvp.records(f.left),
                             lambda: f.pvp.spectate("onebot:bot:", match_id),
                             lambda: pvp.replay_match(state),
                             lambda: f.pvp.execute(f.left, "invalid", "tick", {"match": match_id}, version=counter),
                             lambda: f.repo.open_surrender_preview(f.left, "preview", f.left, match_id, counter, 1000, "invalid")):
                    with self.assertRaises(Rejection) as caught:
                        read()
                    self.assertEqual((caught.exception.reason, caught.exception.subject), (reason, subject))
                    with sqlite3.connect(f.db) as conn:
                        self.assertEqual(list(conn.iterdump()), before)
        state = deepcopy(original)
        state["content_version"] = "vr_3"
        state["builds"][0]["items"] = ["vr_it_disrupt"]
        with self.assertRaises(Rejection) as caught:
            pvp.replay_match(state)
        self.assertEqual(caught.exception.reason, "saved_definition_unavailable")

    def test_old_catalog_new_earned_unlocks_do_not_reinterpret_active_pvp(self):
        f = self.f
        owners = (f.owner, "onebot:bot:10002")
        for owner in owners:
            run, gains = new_run("old-" + owner.rsplit(":", 1)[1], owner, "old-catalog", content_version="vr_1")
            f.repo.operate(owner, "historical-start", {}, 1000,
                lambda active, uow: ([(run, 0)], gains, {"status": "success", "run_id": run.id}))
            f.call("PVP 保存", owner=owner)
        with patch.object(pvp, "CONTENT_VERSION", "vr_1"):
            f.call("PVP 邀请 10002")
            f.call("PVP 应战 1", owner=owners[1])
            f.call("PVP 确认 1")
        old_state, _ = f.pvp.match(f.owner)
        old_match = old_state["battle"]["id"]
        self.assertEqual(old_state["content_version"], "vr_1")
        with sqlite3.connect(f.db) as conn:
            old_catalog = list(conn.execute("SELECT * FROM void_realm_catalog ORDER BY owner,kind,definition"))
        for owner in owners:
            run, counter = f.repo.active(owner)
            f.pve.execute(owner, "end-old", "end", {"confirmed": True}, run_id=run.id, version=counter)
            f.pve.execute(owner, "new-start", "start")
            self.assertEqual(f.repo.active(owner)[0].content_version, "vr_4")
        rewards = ({"kind": "book", "definition": SKILL_CODES["S50"]},
                   {"kind": "equipment", "instance": maps.equipment_instance(RandomStreams("earned"), "earned-ring", "vr_eq_shield_flow", "ling")},
                   {"kind": "item", "definition": "vr_it_disrupt", "amount": 1})
        for index, reward in enumerate(rewards):
            run, counter = f.repo.active(f.owner)
            run.routes["1"] = "A"
            if len(maps.nodes_at(run.map, run.stage, run.route, run.depth)) == 2:
                run.branches[run.branch_key] = "left"
            run.phase = "reward"
            run.node_state.update(offer=[reward], offer_after="complete")
            self.save(run)
            before = self.dump()
            f.assert_rejection("reward_choice_invalid", "奖励选择 2")
            self.assertEqual(self.dump(), before)
            f.call("奖励选择 1")
            f.call("奖励 1", operation=f"earned-{index}")
            committed = self.dump()
            f.call("奖励 1", operation=f"earned-{index}")
            self.assertEqual(self.dump(), committed)
        catalog = {(r["kind"], r["definition"]): r["rank"] for r in f.repo.catalog(f.owner)}
        self.assertEqual(catalog[("skill", SKILL_CODES["S50"])], 1)
        self.assertEqual(catalog[("equipment", "vr_eq_shield_flow")], 2)
        self.assertEqual(catalog[("item", "vr_it_disrupt")], 1)
        with sqlite3.connect(f.db) as conn:
            for row in old_catalog:
                self.assertEqual(conn.execute("SELECT * FROM void_realm_catalog WHERE owner=? AND kind=? AND definition=?", row[:3]).fetchone(), row)
        for text in ("PVP 编辑 技能", "PVP 编辑 装备", "PVP 编辑 道具"):
            self.assertTrue(f.call(text).lines)
        before = self.dump()
        f.assert_rejection("pvp_item_not_unlocked", "PVP 道具 1 裂盾砂")
        self.assertEqual(self.dump(), before)
        f.call("PVP 技能 1 S50 1")
        f.call("PVP 装备 3 化盾环 灵")
        f.call("PVP 道具 1 断势符")
        f.call("PVP 保存", operation="new-build")
        committed = self.dump()
        f.call("PVP 保存", operation="new-build")
        self.assertEqual(self.dump(), committed)
        initial_pve = [f.repo.active(owner)[0].to_dict() for owner in owners]
        for move in range(12):
            f.pvp = pvp.VoidRealmPvpApplication(VoidRealmRepository(f.db), clock=lambda: 1000)
            state, counter = f.pvp.match(f.owner, old_match)
            self.assertEqual((state["content_version"], state["builds"], state["initial_battle"]),
                             ("vr_1", old_state["builds"], old_state["initial_battle"]))
            if state["result"]:
                break
            f.pvp.execute(f.owner, f"old-tick-{move}", "tick", {"match": old_match}, version=counter)
            state, _ = f.pvp.match(f.owner, old_match)
            self.assertEqual(state["battle"], pvp.replay_match(state).to_dict())
            committed = self.dump()
            self.assertTrue(f.pvp.execute(f.owner, f"old-tick-{move}", "tick", {"match": old_match}, version=counter)["replayed"])
            self.assertEqual(self.dump(), committed)
        self.assertTrue(state["result"])
        f.commands = commands.VoidRealmCommands(f.pve, f.pvp)
        for text in ("PVP 战报 " + old_match, "PVP 重放 " + old_match, "PVP 战绩"):
            screen = f.call(text)
            self.assertTrue(screen.lines)
            if "重放" in text:
                self.assertIn("与原战报一致", screen.lines[0])
        self.assertEqual([f.repo.active(owner)[0].to_dict() for owner in owners], initial_pve)
        f.call("PVP 邀请 10002")
        f.call("PVP 应战 1", owner=owners[1])
        f.call("PVP 确认 1")
        fresh, _ = f.pvp.match(f.owner)
        self.assertEqual(fresh["content_version"], "vr_4")
        self.assertEqual(fresh["builds"][0]["items"], ["vr_it_disrupt"])
        self.assertEqual(fresh["builds"][0]["equipment"][2]["definition"], "vr_eq_shield_flow")
        f.pvp.execute(f.owner, "fresh-tick", "tick", {"match": fresh["battle"]["id"]}, version=1)
        fresh, _ = f.pvp.match(f.owner)
        self.assertEqual(fresh["battle"], pvp.replay_match(fresh).to_dict())
        self.assertEqual([f.repo.active(owner)[0].to_dict() for owner in owners], initial_pve)

    def test_pending_legacy_invite_and_surrender_tokens_survive_upgrade(self):
        f = pvp_fixtures.PvpTests()
        f.setUp()
        self.addCleanup(f.doCleanups)
        with patch.object(pvp, "CONTENT_VERSION", "vr_2"):
            invite = f.pvp.execute(f.left, "old-invite", "invite", {"target": f.right}, version=1)
        frozen_build = f.pvp.invitations(f.left)[0]["state"]["builds"][0]
        f.pvp = pvp.VoidRealmPvpApplication(VoidRealmRepository(f.db), clock=lambda: 1000)
        f.pvp.execute(f.right, "accept", "accept", {"invite": invite["invite_id"]}, version=1)
        started = f.pvp.execute(f.left, "confirm", "confirm", {"invite": invite["invite_id"]}, version=2)
        fresh, _ = f.pvp.match(f.left, started["match_id"])
        self.assertEqual((fresh["content_version"], fresh["builds"][0]), ("vr_4", frozen_build))
        f.pvp.execute(f.left, "finish-new", "surrender", {"match": started["match_id"]}, version=1)
        with patch.object(pvp, "CONTENT_VERSION", "vr_1"):
            old_invite = f.pvp.execute(f.left, "invite-vr1", "invite", {"target": f.right}, version=1)
            f.pvp.execute(f.right, "accept-vr1", "accept", {"invite": old_invite["invite_id"]}, version=1)
            started = f.pvp.execute(f.left, "confirm-vr1", "confirm", {"invite": old_invite["invite_id"]}, version=2)
        state, counter = f.pvp.match(f.left, started["match_id"])
        self.assertEqual(state["builds"][0], frozen_build)
        cli = commands.VoidRealmCommands(f.pve, f.pvp)
        with sqlite3.connect(f.db) as conn:
            before = list(conn.iterdump())
        with self.assertRaises(Rejection) as caught:
            cli.handle(f.left, "wrong", "PVP 认输 当前 " + token(started["match_id"], counter, 1000, "vr_3"))
        self.assertEqual((caught.exception.reason, caught.exception.subject), ("button_content_version_expired", "vr_3"))
        with sqlite3.connect(f.db) as conn:
            self.assertEqual(list(conn.iterdump()), before)
        cli.handle(f.left, "preview", "PVP 认输 当前 " + token(started["match_id"], counter, 1000, "vr_2"))
        cli.handle(f.left, "surrender", "PVP 认输 当前 确认")
        state, _ = f.pvp.match(f.left, started["match_id"])
        self.assertEqual((state["content_version"], state["end_reason"]), ("vr_1", "surrender"))
        with sqlite3.connect(f.db) as conn:
            committed = list(conn.iterdump())
        cli.handle(f.left, "surrender", "PVP 认输 当前 确认")
        with sqlite3.connect(f.db) as conn:
            self.assertEqual(list(conn.iterdump()), committed)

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
