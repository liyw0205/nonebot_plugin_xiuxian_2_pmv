"""Bounded real journeys and legacy restart contracts, not balance claims."""

import json
import sqlite3
import unittest
from unittest.mock import patch

from tests import test_void_realm_commands as fixtures
from tests import test_void_realm_pvp as pvp_fixtures
from tests.void_realm_play import choose
from nonebot_plugin_xiuxian_2.features.void_realm import pvp
from nonebot_plugin_xiuxian_2.features.void_realm.application import VoidRealmApplication
from nonebot_plugin_xiuxian_2.features.void_realm.content import (
    CONTENT_VERSION, RULES_VERSION, equipment_ids, skill_ids,
)
from nonebot_plugin_xiuxian_2.features.void_realm.interaction_migration import apply_interaction_schema
from nonebot_plugin_xiuxian_2.features.void_realm.map import LEGACY_MAP_PROFILE, MAP_PROFILE
from nonebot_plugin_xiuxian_2.features.void_realm.migrations import apply_schema
from nonebot_plugin_xiuxian_2.features.void_realm.repository import VoidRealmRepository
from nonebot_plugin_xiuxian_2.features.void_realm.route_map import project_route_map, route_text
from nonebot_plugin_xiuxian_2.features.void_realm.run import new_run, transition
from nonebot_plugin_xiuxian_2.features.void_realm.schemas import Rejection
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


def dump(db):
    with sqlite3.connect(db) as conn:
        return list(conn.iterdump())


def reapply_schema(db):
    before = dump(db)
    with DatabaseUnitOfWork(db) as uow:
        for _ in range(2):
            apply_schema(uow)
            apply_interaction_schema(uow)
        uow.commit()
    return before == dump(db)


class RouteJourneyTests(unittest.TestCase):
    def test_new_and_both_legacy_runs_finish_after_every_action_restart(self):
        self.assertEqual((CONTENT_VERSION, RULES_VERSION), ("vr_4", "vr_1"))
        for content_version in ("vr_4", "vr_3", "vr_2", "vr_1"):
            with self.subTest(content_version=content_version):
                f = fixtures.CommandTests()
                f.setUp()
                self.addCleanup(f.doCleanups)
                app = VoidRealmApplication(f.repo, clock=lambda: 1000, seed_factory=lambda: "normal-6")
                if content_version == CONTENT_VERSION:
                    started = app.execute(f.owner, "start", "start")
                    run, _ = app.current(f.owner)
                else:
                    run, gains = new_run("legacy-" + content_version, f.owner, "normal-6", content_version=content_version)
                    started = f.repo.operate(f.owner, "historical-start", {}, 1000,
                                             lambda active, uow: ([(run, 0)], gains, {"status": "success", "run_id": run.id}))
                self.assertTrue(reapply_schema(f.db))
                frozen_map = json.dumps(run.map, sort_keys=True)
                self.assertEqual(run.map_profile, MAP_PROFILE if content_version in ("vr_3", "vr_4") else LEGACY_MAP_PROFILE)
                seen_stages, forks, reward_checks, selections = set(), [], 0, []
                for move in range(1200):
                    app = VoidRealmApplication(VoidRealmRepository(f.db), clock=lambda: 1000)
                    run, counter = app.current(f.owner)
                    self.assertEqual(run.content_version, content_version)
                    self.assertEqual(json.dumps(run.map, sort_keys=True), frozen_map)
                    seen_stages.add(run.stage)
                    before = run.to_dict()
                    route_text(project_route_map(run))
                    self.assertEqual(run.to_dict(), before)
                    action, args = choose(run, "C")
                    if action == "branch":
                        forks.append((run.stage, run.depth, args["side"]))
                    if run.phase == "reward":
                        database_before = dump(f.db)
                        for rejected_args, reason in (({"choice": 0}, "reward_choice_invalid"),
                                                       ({"choice": 1, "mode": "invalid"}, "reward_receive_mode_invalid")):
                            with self.assertRaises(Rejection) as caught:
                                app.execute(f.owner, f"rejected-{move}-{reason}", "take", rejected_args,
                                            run_id=run.id, version=counter, content_version=content_version)
                            self.assertEqual(caught.exception.reason, reason)
                            self.assertEqual(dump(f.db), database_before)
                        restored, _ = VoidRealmRepository(f.db).active(f.owner)
                        self.assertEqual(restored.to_dict(), before)
                        reward_checks += 1
                    expected, _ = transition(run, action, args)
                    operation = f"move-{move}"
                    response = app.execute(f.owner, operation, action, args, run_id=run.id,
                                           version=counter, content_version=content_version)
                    actual, _ = VoidRealmRepository(f.db).get_run(f.owner, started["run_id"])
                    self.assertEqual(actual.to_dict(), expected.to_dict())
                    if move % 25 == 0 or action in ("route", "branch", "take", "accident", "event"):
                        committed = dump(f.db)
                        repeated = app.execute(f.owner, operation, action, args, run_id=run.id,
                                               version=counter, content_version=content_version)
                        self.assertTrue(repeated["replayed"])
                        self.assertEqual(repeated["version"], response["version"])
                        self.assertEqual(dump(f.db), committed)
                    if action != "act":
                        row = {"stage": run.stage, "depth": run.depth, "action": action,
                               "hp": run.actor.hp, "energy": run.actor.energy, "coin": run.coin}
                        if action == "take":
                            row["chosen"] = run.node_state["offer"][args["choice"] - 1]
                        selections.append(row)
                    if actual.phase == "terminal":
                        break
                else:
                    self.fail("bounded journey did not terminate")
                self.assertEqual(actual.summary["result"], "clear")
                self.assertEqual(actual.summary["counts"]["resolved"], 30)
                self.assertEqual(actual.summary["counts"]["stage_boss"], 3)
                self.assertEqual(seen_stages, {1, 2, 3})
                self.assertGreater(reward_checks, 3)
                if content_version in ("vr_3", "vr_4"):
                    self.assertEqual(len(forks), 6)
                    for stage in run.map.values():
                        self.assertEqual(len({n["theme"] for n in stage}), 3)
                else:
                    catalog = f.repo.catalog(f.owner)
                    self.assertTrue({r["definition"] for r in catalog if r["kind"] == "skill"} <= set(skill_ids(content_version)))
                    self.assertTrue({r["definition"] for r in catalog if r["kind"] == "equipment"} <= set(equipment_ids(content_version)))
                self.assertEqual(f.repo.records(f.owner)[0], actual.summary)
                self.assertIsNone(f.repo.active(f.owner))
                self.assertTrue(reapply_schema(f.db))
                filters = {key: actual.summary[key] for key in
                           ("content_version", "rules_version", "map_profile", "difficulty", "identity", "risk_stages")}
                self.assertEqual(len(f.repo.leaderboard(filters)), 1)
                other = dict(filters, content_version="vr_2" if content_version == "vr_3" else "vr_3")
                self.assertFalse(f.repo.leaderboard(other))
                print("ROUTE_JOURNEY " + json.dumps({"seed": "normal-6", "version": content_version,
                      "moves": move + 1, "forks": forks, "frozen_reward_checks": reward_checks,
                      "summary": actual.summary, "resource_choices": selections}, ensure_ascii=False, sort_keys=True))

    def test_legacy_catalog_and_active_pvp_resume_with_identical_replay(self):
        for version in ("vr_1", "vr_2"):
            with self.subTest(version=version):
                f = pvp_fixtures.PvpTests()
                f.setUp()
                self.addCleanup(f.doCleanups)
                for owner in (f.left, f.right):
                    self.assertTrue({r["definition"] for r in f.repo.catalog(owner) if r["kind"] == "equipment"} <= set(equipment_ids(version)))
                with patch.object(pvp, "CONTENT_VERSION", version):
                    match_id = f.start_match()
                state, counter = f.pvp.match(f.left, match_id)
                initial = state["initial_battle"]
                self.assertEqual(state["content_version"], version)
                self.assertTrue(reapply_schema(f.db))
                for move in range(12):
                    f.pvp = pvp.VoidRealmPvpApplication(VoidRealmRepository(f.db), clock=lambda: 1000)
                    state, counter = f.pvp.match(f.left, match_id)
                    if state["result"]:
                        break
                    f.pvp.execute(f.left, f"tick-{move}", "tick", {"match": match_id}, version=counter)
                    state, _ = f.pvp.match(f.left, match_id)
                    self.assertEqual(state["initial_battle"], initial)
                    self.assertEqual(state["content_version"], version)
                    self.assertEqual(state["battle"], pvp.replay_match(state).to_dict())
                self.assertTrue(state["result"])
                self.assertFalse(f.pvp.pending())
                print("LEGACY_PVP", version, state["result"], state["battle"]["turns_committed"])

    def test_legacy_frozen_surrender_preview_survives_default_switch(self):
        for version in ("vr_1", "vr_2"):
            with self.subTest(version=version):
                f = pvp_fixtures.PvpTests()
                f.setUp()
                self.addCleanup(f.doCleanups)
                with patch.object(pvp, "CONTENT_VERSION", version):
                    match_id = f.start_match()
                f.repo.open_surrender_preview(f.left, "preview", f.left, match_id, 1, 1000, "legacy preview")
                if version == "vr_1":
                    with sqlite3.connect(f.db) as conn:
                        row = conn.execute("SELECT context_json FROM void_realm_previews WHERE owner=?", (f.left,)).fetchone()
                        context = json.loads(row[0])
                        context["content_version"] = "vr_2"
                        conn.execute("UPDATE void_realm_previews SET context_json=? WHERE owner=?", (json.dumps(context), f.left))
                f.pvp = pvp.VoidRealmPvpApplication(VoidRealmRepository(f.db), clock=lambda: 1000)
                args = {"match": match_id, "_confirmation": True, "_scene": f.left}
                response = f.pvp.execute(f.left, "surrender", "surrender", args, version=1)
                committed = dump(f.db)
                replayed = f.pvp.execute(f.left, "surrender", "surrender", args, version=1)
                self.assertEqual(replayed["result"], response["result"])
                self.assertTrue(replayed["replayed"])
                self.assertEqual(dump(f.db), committed)


if __name__ == "__main__":
    unittest.main()
