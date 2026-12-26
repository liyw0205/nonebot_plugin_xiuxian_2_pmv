from __future__ import annotations

from scripts.export_scheduler_job_inventory import build_inventory


def test_scheduler_inventory_links_runtime_lifecycle_and_host_timezone_contract() -> None:
    inventory = build_inventory()
    lifecycle = inventory["runtime_lifecycle"]

    assert all(
        entry["lines"]
        for section in lifecycle["anchors"].values()
        for entry in section
    )
    assert "filesystem -> database -> migrations -> repositories -> jobs -> web" in lifecycle["semantics"]["startup"]
    assert "reverse order" in lifecycle["semantics"]["failure"]
    assert "host scheduler timezone" in lifecycle["semantics"]["timezone"]
    assert inventory["counts"]["declarations"] == len(inventory["jobs"]) > 0
    assert {job["kind"] for job in inventory["jobs"]} == {"scheduled_job", "add_job", "schedule"}
    assert all(entry["file"].endswith("infrastructure/scheduler/deferred.py") for entry in lifecycle["anchors"]["deferred_scheduler"])
    assert all(entry["file"].endswith("adapters/nonebot/runtime.py") for entry in lifecycle["anchors"]["nonebot_host_wiring"])
