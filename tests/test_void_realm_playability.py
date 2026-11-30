import unittest

from tests.void_realm_play import play


class PlayabilityTests(unittest.TestCase):
    def test_normal_routes_a_b_samples_cover_six_identities_and_branch_event_paths(self):
        outcomes, identities = [], set()
        for route in ("A", "B"):
            for index in range(12):
                run, moves, identity = play(f"normal-{index}", route)
                identities.add(identity)
                outcomes.append((route, identity, run.summary["result"], run.summary["counts"]["resolved"]))
                self.assertTrue(any(m["action"] == "branch" for m in moves))
        print("A/B normal play samples:", outcomes)
        self.assertEqual(len(identities), 6)
        for route in ("A", "B"):
            self.assertTrue(any(r == route and result == "clear" for r, _, result, _ in outcomes))

    def test_normal_three_rounds_without_injected_stats_or_rewards(self):
        outcomes = []
        for index in range(12):
            run, moves, identity = play(f"normal-{index}")
            outcomes.append((identity, run.summary["result"], run.summary["counts"]["resolved"], len(moves)))
        print("normal play samples:", outcomes)
        self.assertTrue(any(result == "clear" for _, result, _, _ in outcomes), outcomes)

    def test_normal_three_rounds_persisted_restarted_after_every_action(self):
        import tempfile
        from pathlib import Path
        from nonebot_plugin_xiuxian_2.features.void_realm.application import VoidRealmApplication
        from nonebot_plugin_xiuxian_2.features.void_realm.pvp import VoidRealmPvpApplication
        from nonebot_plugin_xiuxian_2.features.void_realm.repository import VoidRealmRepository
        from nonebot_plugin_xiuxian_2.features.void_realm.migrations import apply_schema
        from nonebot_plugin_xiuxian_2.features.void_realm.interaction_migration import apply_interaction_schema
        from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork

        with tempfile.TemporaryDirectory() as directory:
            db = Path(directory) / "game.db"
            with DatabaseUnitOfWork(db) as uow:
                apply_schema(uow)
                apply_interaction_schema(uow)
                uow.commit()
            repo = VoidRealmRepository(db)
            owner = "onebot:bot:player"
            application = VoidRealmApplication(repo, seed_factory=lambda: "normal-6")
            start = application.execute(owner, "start", "start")
            initial, _ = repo.active(owner)
            actions = []

            def execute(run, command, args):
                app = VoidRealmApplication(VoidRealmRepository(db))
                current, version = app.current(owner)
                actions.append((command, args))
                response = app.execute(owner, f"action-{len(actions)}", command, args, run_id=current.id, version=version)
                replayed = app.execute(owner, f"action-{len(actions)}", command, args, run_id=current.id, version=version)
                self.assertTrue(replayed["replayed"])
                self.assertEqual(response["version"], replayed["version"])
                return app.repository.get_run(owner, start["run_id"])[0]

            run, moves, _ = play("normal-6", execute=execute, initial=initial)
            self.assertEqual(run.summary["result"], "clear")
            self.assertEqual(run.summary["counts"]["resolved"], 30)
            self.assertEqual(run.summary["counts"]["stage_boss"], 3)
            self.assertIsNone(repo.active(owner))
            self.assertEqual(repo.records(owner)[0], run.summary)
            self.assertTrue(any(g["kind"] == "title" for g in repo.catalog(owner)))
            self.assertFalse(VoidRealmPvpApplication(repo).records(owner))
            self.assertTrue(any(m["action"] == "upgrade" for m in moves))
            self.assertTrue(any(m["action"] == "buy" for m in moves))
            self.assertTrue(any(m["action"] == "equip" for m in moves))
