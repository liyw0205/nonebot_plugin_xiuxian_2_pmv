"""Bounded seeded journeys and earned-catalog automatic PVP, not balance claims."""

import json
import unittest

from tests import test_void_realm_commands as fixtures
from tests.void_realm_play import choose
from nonebot_plugin_xiuxian_2.features.void_realm.application import VoidRealmApplication
from nonebot_plugin_xiuxian_2.features.void_realm.content import IDENTITIES, SKILLS
from nonebot_plugin_xiuxian_2.features.void_realm.pvp import VoidRealmPvpApplication, default_build, replay_match
from nonebot_plugin_xiuxian_2.features.void_realm.repository import VoidRealmRepository


class SeededJourneyTests(unittest.TestCase):
    def test_six_real_seeded_runs_resource_choices_and_earned_catalog_pvp(self):
        f = fixtures.CommandTests()
        f.setUp()
        self.addCleanup(f.doCleanups)
        owners = ("onebot:bot:sample-a", "onebot:bot:sample-b")
        summaries = []
        for owner in owners:
            for index, route in enumerate(("A", "B", "C")):
                seed = f"normal-{(0, 6, 8)[index]}"
                label = owner + "/" + seed
                app = VoidRealmApplication(f.repo, clock=lambda: 1000, seed_factory=lambda: seed)
                started = app.execute(owner, label, "start")
                run, version = app.current(owner)
                identity = run.actor.identity
                selections, battle_actions = [], 0
                for move in range(1200):
                    if run.phase == "terminal":
                        break
                    action, args = choose(run, route)
                    before = {"hp": run.actor.hp, "energy": run.actor.energy, "coin": run.coin,
                              "items": dict(run.actor.items), "skills": dict(run.actor.skills)}
                    phase, stage, depth = run.phase, run.stage, run.depth
                    offered = run.nodes.get(run.node["id"], {}).get("offer", []) if run.phase == "reward" else []
                    app = VoidRealmApplication(VoidRealmRepository(f.db), clock=lambda: 1000)
                    current, version = app.current(owner)
                    operation = label + f"/{move}"
                    response = app.execute(owner, operation, action, args, run_id=current.id, version=version)
                    if move % 25 == 0:
                        repeated = app.execute(owner, operation, action, args, run_id=current.id, version=version)
                        self.assertTrue(repeated["replayed"])
                        self.assertEqual(repeated["version"], response["version"])
                    run, _ = app.repository.get_run(owner, started["run_id"])
                    if action == "act":
                        battle_actions += 1
                    else:
                        row = {"stage": stage, "depth": depth, "phase": phase, "action": action, "args": args,
                               "before": before, "after": None if run.phase == "terminal" else {
                                   "hp": run.actor.hp, "energy": run.actor.energy, "coin": run.coin,
                                   "items": dict(run.actor.items), "skills": dict(run.actor.skills)}}
                        if action == "take":
                            row["chosen"] = offered[args["choice"] - 1]
                        selections.append(row)
                self.assertEqual(run.phase, "terminal", (seed, route))
                self.assertLessEqual(run.summary["counts"]["resolved"], 30)
                self.assertLessEqual(run.summary["counts"]["stage_boss"], 3)
                self.assertIsNone(f.repo.active(owner))
                self.assertFalse(f.pvp.records(owner))
                report = {"owner": owner, "seed": seed, "route": route, "identity": identity,
                          "summary": run.summary, "moves": move, "battle_actions": battle_actions,
                          "resource_choices": selections, "catalog": f.repo.catalog(owner)}
                print("SEEDED_JOURNEY " + json.dumps(report, ensure_ascii=False, sort_keys=True))
                summaries.append(run.summary)
        self.assertTrue(any(s["counts"]["stage_boss"] for s in summaries))
        # Use only genuinely earned entries; missing template pieces are not injected.
        pvp = VoidRealmPvpApplication(f.repo, clock=lambda: 1000, seed_factory=lambda: "earned-builds")
        builds = []
        for owner in owners:
            catalog = f.repo.catalog(owner)
            build = default_build(catalog)
            extras = [r for r in catalog if r["kind"] == "skill" and r["definition"] != IDENTITIES[build["identity"]].special][:3]
            build["extras"] = [{"skill": r["definition"], "level": r["rank"]} for r in extras]
            build["skill_order"] += [r["definition"] for r in extras]
            pvp.execute(owner, "build", "save_build", {"build": build})
            builds.append(build)
        invited = pvp.execute(owners[0], "invite", "invite", {"target": owners[1]}, version=1)
        pvp.execute(owners[1], "accept", "accept", {"invite": invited["invite_id"]}, version=1)
        match = pvp.execute(owners[0], "confirm", "confirm", {"invite": invited["invite_id"]}, version=2)
        for tick in range(12):
            state, version = pvp.match(owners[0], match["match_id"])
            if state["result"]:
                break
            pvp.execute(owners[0], f"tick-{tick}", "tick", {"match": match["match_id"]}, version=version)
            pvp = VoidRealmPvpApplication(VoidRealmRepository(f.db), clock=lambda: 1000)
        state, _ = pvp.match(owners[0], match["match_id"])
        self.assertTrue(state["result"])
        self.assertEqual(state["battle"], replay_match(state).to_dict())
        self.assertTrue(all(f.repo.active(o) is None for o in owners))
        print("EARNED_PVP " + json.dumps({"builds": builds, "result": state["result"],
              "turns": state["battle"]["turns_committed"], "replay_equal": True}, ensure_ascii=False, sort_keys=True))
