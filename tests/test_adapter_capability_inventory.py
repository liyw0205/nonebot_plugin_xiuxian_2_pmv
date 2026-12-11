from __future__ import annotations

from functools import lru_cache

from scripts.export_nonebot_capability_inventory import build_inventory


@lru_cache(maxsize=1)
def _inventory():
    return build_inventory()


def test_capability_inventory_resolves_all_reviewed_source_anchors() -> None:
    inventory = _inventory()

    assert inventory["unresolved_evidence"] == []
    assert set(inventory["platforms"]) == {"onebot_v11", "qq"}
    for rows in inventory["platforms"].values():
        assert len(rows) == 12
        assert all(row["evidence"] for row in rows if row["status"] != "not_supported")


def test_member_query_and_qq_flag_matrix_does_not_promote_unused_apis() -> None:
    inventory = _inventory()
    onebot = {row["capability"]: row for row in inventory["platforms"]["onebot_v11"]}
    qq = {row["capability"]: row for row in inventory["platforms"]["qq"]}

    assert onebot["group_member_query"]["status"] == "protocol_api_only_no_plugin_callsite"
    assert qq["group_member_query"]["status"] == "protocol_api_only_no_plugin_callsite"
    assert inventory["qq_capability_configuration"]["member_query_production_call_sites"] == {
        "onebot_v11": [],
        "qq": [],
    }
    assert inventory["qq_capability_configuration"]["consumer_call_sites"]["interaction"] == []
    assert qq["interaction_ack"]["status"] == "integrated_for_interaction_events"
