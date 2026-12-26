from __future__ import annotations

import tempfile
from pathlib import Path

from nonebot_plugin_xiuxian_2.features.compensation.migrations import (
    apply_compensation_reward_claim_schema,
)
from nonebot_plugin_xiuxian_2.features.compensation.reward_claim_repository import (
    CompensationRewardClaimSqlRepository,
)
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.plugin import build_migrations


def test_compensation_claim_schema_is_registered_as_followup_legacy_migration():
    versions = [migration.version for migration in build_migrations()]
    assert "legacy.compensation.001" in versions
    assert "legacy.compensation.002" in versions
    assert "legacy.compensation.003" in versions
    assert "legacy.compensation.004" in versions
    assert "legacy.compensation.005" in versions
    assert "legacy.compensation.006" in versions
    assert "legacy.compensation.007" in versions
    assert versions == sorted(set(versions))


def test_claim_schema_migration_preserves_existing_rows():
    with tempfile.TemporaryDirectory() as temp:
        database = Path(temp) / "game.db"
        with DatabaseUnitOfWork(database) as uow:
            uow.execute(
                "CREATE TABLE reward_claims("
                "reward_type TEXT NOT NULL,record_id TEXT NOT NULL,user_id TEXT NOT NULL,"
                "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,"
                "PRIMARY KEY(reward_type,record_id,user_id))"
            )
            uow.execute(
                "INSERT INTO reward_claims(reward_type,record_id,user_id) VALUES(?,?,?)",
                ("补偿", "old", "u"),
            )
            apply_compensation_reward_claim_schema(uow)

        repository = CompensationRewardClaimSqlRepository(database, 99)
        assert repository.has_claimed("补偿", "old", "u")


