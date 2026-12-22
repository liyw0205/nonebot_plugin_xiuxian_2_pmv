from __future__ import annotations

from pathlib import Path


ROOT = Path(__file__).parents[1]


def test_default_activity_task_claim_uses_feature_application_and_startup_schema():
    service = ((Path(__file__).parents[1]) / 'nonebot_plugin_xiuxian_2/features/activity/service.py').read_text(encoding="utf-8")
    plugin = (ROOT / "nonebot_plugin_xiuxian_2/plugin.py").read_text(encoding="utf-8")
    assert "ActivityTaskClaimApplication" in service
    adapter = (ROOT / "nonebot_plugin_xiuxian_2/adapters/nonebot/activity_mutations.py").read_text(encoding="utf-8")
    application = (ROOT / "nonebot_plugin_xiuxian_2/features/activity_reward/task_claim_application.py").read_text(encoding="utf-8")
    assert "claim_application = _activity_task_claim_application()" in service
    assert "claim_application.claim(" in service
    assert "previous = resume_manual_claim(claim_application, \"task\"" in service
    assert '"task_claim", args.extract_plain_text()' in adapter
    assert "def resume_pending(self, operation_id: str, user_id: str)" in application
    assert "result = self.repository.reconcile(operation_id)" in application
    assert 'Migration("activity_reward.004", "activity_task_reward_claims"' in plugin
    assert 'Migration("activity_reward.005", "activity_task_reward_legacy_receipts"' in plugin


def test_legacy_task_claim_facade_has_no_cross_database_write_transaction():
    source = ((Path(__file__).parents[1]) / 'nonebot_plugin_xiuxian_2/features/activity/transaction_service.py').read_text(encoding="utf-8")
    claim = source[
        source.index("class ActivityTaskClaimService:"):
        source.index("class ActivityPassClaimService:")
    ]
    assert "ActivityTaskClaimApplication" in claim
    assert "ATTACH DATABASE" not in claim
    assert "CREATE TABLE" not in claim
