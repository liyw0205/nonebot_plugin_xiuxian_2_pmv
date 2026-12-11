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
    assert inventory["counts"]["declarations"] == 46
