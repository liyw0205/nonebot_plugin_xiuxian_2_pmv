from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from nonebot_plugin_xiuxian_2.features.compensation import migrations
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, Migration


class CompensationMigratedSnapshotTests(unittest.TestCase):
    def test_published_snapshot_migration_checksums_remain_unchanged(self) -> None:
        # Frozen from the develop baseline before relocating the snapshots.
        expected = (
            ("005", migrations.apply_compensation_definition_schema,
             "7e2b9fd45bfedbbcfc727f38f07de4843f36ac39a56a78efb0400608e33fb77c"),
            ("006", migrations.apply_compensation_reward_catalog_schema,
             "59e9c0f771ba09c8edfe8acae7aeeca3b2af293639025815e075d029441bbc34"),
            ("007", migrations.apply_compensation_invitation_snapshot_migration,
             "28ffcedc231dbbc8cd066f129b1473ec5a563db940589aedff8048de16c999e4"),
        )
        for suffix, callback, checksum in expected:
            version = "legacy.compensation." + suffix
            with self.subTest(version=version):
                migration = Migration(version, version.replace(".", "_") + "_migrations", callback)
                self.assertEqual(migration.checksum, checksum)

    def test_default_snapshots_import_without_the_old_source_directory(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            module = root / "features" / "compensation" / "migrations.py"
            snapshots = module.parent / "presentation" / "compensation_data"
            payloads = {
                "compensation/compensation_records.json": {"C1": {"items": []}},
                "compensation/claimed_records.json": {"u1": ["C1"]},
                "gift_package/gift_package_records.json": {"G1": {"items": []}},
                "gift_package/claimed_gift_packages.json": {"u1": ["G1"]},
                "redeem_code/redeem_codes.json": {"R1": {"items": [], "used_count": 3}},
                "redeem_code/claimed_redeem_codes.json": {"u1": ["R1"]},
                "invitation_data/invitation_records.json": {"u1": ["u2"]},
                "invitation_data/invitation_claimed.json": {"u1": [1]},
                "invitation_data/invitation_rewards.json": {"1": [{"quantity": 5}]},
            }
            for filename, payload in payloads.items():
                path = snapshots / filename
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(json.dumps(payload), encoding="utf-8")
            self.assertFalse((root / "xiuxian").exists())
            with patch.object(migrations, "__file__", str(module)):
                with DatabaseUnitOfWork(root / "game.db") as uow:
                    migrations.apply_compensation_reward_claim_schema(uow)
                    migrations.apply_compensation_invitation_reward_schema(uow)
                    migrations.apply_compensation_invitation_definition_schema(uow)
                    for _ in range(2):
                        migrations.apply_compensation_definition_schema(uow)
                        migrations.apply_compensation_reward_catalog_schema(uow)
                        migrations.apply_compensation_invitation_snapshot_migration(uow)
                    self.assertEqual(uow.query_one("SELECT record_id FROM compensation_definitions")["record_id"], "C1")
                    self.assertEqual(len(uow.query_all("SELECT * FROM compensation_reward_definitions")), 2)
                    self.assertEqual(len(uow.query_all("SELECT * FROM reward_claims")), 3)
                    self.assertEqual(uow.query_one("SELECT baseline_count FROM reward_claim_counters")["baseline_count"], 2)
                    self.assertEqual(uow.query_one("SELECT invited_id FROM invitation_reward_invites")["invited_id"], "u2")
                    self.assertEqual(uow.query_one("SELECT threshold FROM invitation_reward_claims")["threshold"], 1)
                    self.assertEqual(json.loads(uow.query_one("SELECT rewards_json FROM invitation_reward_definitions")["rewards_json"]), [{"quantity": 5}])


if __name__ == "__main__":
    unittest.main()
