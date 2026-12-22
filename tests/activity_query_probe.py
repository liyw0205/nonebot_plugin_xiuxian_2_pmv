"""Offline activity query journeys through the live registry and NoneBot DI.

Run in a fresh process with ``--report``. ``--source-root`` accepts an archived
package so the same fixture can compare a previous implementation's replies.
"""
from __future__ import annotations

import argparse
import asyncio
from collections import Counter
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from types import SimpleNamespace

import tests
from tests.command_probe import install_boundary, inventory, isolate_source, prepare, run_case
from tests.profile_info_probe import changed_tables, database_projection


QUERY_HANDLERS = {
    "help_": "活动帮助",
    "manage_": "活动管理",
    "info_": "活动",
    "center_": "活动中心",
    "stage_": "活动阶段",
    "rewards_": "活动奖励",
    "tasks_": "活动任务",
    "pass_": "活动战令",
    "gameplay_": "活动玩法",
    "rank_": "活动排行",
    "bag_": "活动背包",
    "points_": "活动积分",
    "shop_": "活动商店",
    "boss_": "活动首领",
    "boss_rank_": "活动首领排行",
    "community_": "活动共建",
}
PLAYER_HANDLERS = frozenset({"info_", "pass_", "bag_", "points_", "shop_"})


class FixtureDateTime(datetime):
    @classmethod
    def now(cls, tz=None):
        value = datetime(2026, 11, 11, 12, tzinfo=timezone(timedelta(hours=8)))
        return value.astimezone(tz) if tz else value.replace(tzinfo=None)


def _projections(context):
    return {
        name: database_projection(getattr(context.paths, f"{name}_db"))
        for name in ("game", "player", "impart")
    }


def _query_entries(activity_commands):
    entries = {}
    registered = inventory()
    for handler, command in QUERY_HANDLERS.items():
        matcher = getattr(activity_commands, f"activity_{handler.removesuffix('_')}_cmd")
        matches = [entry for entry in registered if entry["matcher"] is matcher]
        assert len(matches) == 1, (handler, matches)
        entry, = matches
        assert entry["handlers"], entry
        names = {entry["command"], *entry["aliases"]}
        assert command in names, (handler, names)
        entries[handler] = entry
    assert set(entries) == set(QUERY_HANDLERS), sorted(entries)
    return entries


def _qq_read_model_outputs(read_model):
    outputs = {}
    for label, message_name, text_name, arguments in (
        ("center", "activity_center_message", "activity_center_text", ("900001",)),
        ("bag", "collect_bag_guidance_message", "collect_bag_guidance_text", ("900001",)),
        ("community", "festival_progress_message", "festival_progress_text", ("900001",)),
        ("info", "activity_info_message", "activity_info_text", ("900001",)),
        ("rewards", "reward_catalog_message", "reward_catalog_text", ("900001",)),
        ("gameplay", "gameplay_personal_message", "gameplay_personal_text", ("900001",)),
    ):
        options = {"kind": "community_goal", "query": ""} if label == "community" else {}
        if hasattr(read_model, message_name):
            from nonebot_plugin_xiuxian_2.adapters.nonebot.activity_messages import render_activity_message

            outputs[label] = render_activity_message(getattr(read_model, message_name)(*arguments, **options))
        else:
            outputs[label] = getattr(read_model, text_name)(*arguments, **options)
    return outputs


async def probe():
    context, _managers = await prepare()
    from nonebot_plugin_xiuxian_2.features.activity.presentation import activity_commands, activity_config
    from nonebot_plugin_xiuxian_2.adapters.web.activity_holidays import festival_gameplay_templates
    from nonebot_plugin_xiuxian_2.features.base import public_display_snapshot

    config = activity_config._migrate_config(activity_config._load_default_config())[0]
    config["gameplay_activities"].extend(row["config"] for row in festival_gameplay_templates().values())
    read_model = activity_commands.activity_application.read_model
    read_model.config_loader = lambda: config
    read_model.clock = SimpleNamespace(now=FixtureDateTime.now)
    # Freeze only this snapshot timestamp dependency, not the asyncio clock.
    public_display_snapshot.datetime = FixtureDateTime
    entries = _query_entries(activity_commands)
    rows = []
    baseline = _projections(context)
    for handler, command in QUERY_HANDLERS.items():
        entry = entries[handler]
        names = sorted({entry["command"], *entry["aliases"]} - {command})
        cases = [
            ("registered", command, "900001", "group"),
            ("unregistered", command, "900099", "group"),
            ("private", command, "900001", "private"),
            *(("alias", name, "900001", "group") for name in names),
        ]
        if handler == "manage_":
            cases.extend((
                ("superuser", command, "900003", "group"),
                ("superuser-private", command, "900003", "private"),
            ))
        if handler == "rank_":
            cases.append(("argument", command + " 活跃", "900001", "group"))
        if handler == "community_":
            cases.append(("argument", command + " 共建", "900001", "group"))
        for scenario, text, actor, event_type in cases:
            before = _projections(context)
            result = await run_case(
                entry, scenario, 984000 + len(rows), input_text=text,
                actor=actor, event_type=event_type,
            )
            after = _projections(context)
            changes = {
                name: changed_tables(before[name], after[name])
                for name in before if before[name] != after[name]
            }
            allowed = handler != "manage_" or actor == "900003"
            expected = "pass" if allowed else "blocked"
            assert result["status"] == expected, json.dumps(result, ensure_ascii=False, indent=2)
            if not allowed:
                assert result["reason"] == "permission/rule rejected", result
                assert not result["replies"] and not result["errors"] and not result["blocked"], result
            else:
                assert result["replies"] and not result["errors"] and not result["blocked"], result
                if scenario == "unregistered" and handler in PLAYER_HANDLERS:
                    assert "修仙界没有道友的信息" in "\n".join(result["replies"]), result
            assert not changes, json.dumps({"command": command, "scenario": scenario, "changes": changes}, ensure_ascii=False, indent=2)
            rows.append({
                "handler": handler, "command": command, "scenario": scenario,
                "input": text, "actor": actor, "event_type": event_type,
                "status": result["status"], "reason": result["reason"],
                "replies": result["replies"], "databases_changed": sorted(changes),
            })
    before_qq = _projections(context)
    qq_outputs = _qq_read_model_outputs(read_model)
    after_qq = _projections(context)
    assert before_qq == after_qq, "QQ read-model rendering mutated fixture databases"
    assert baseline == after_qq, "Activity query journeys mutated fixture databases"
    return {
        "scope": "live registry/permission/rule/DI/handlers; isolated databases; mocked OneBot transport; QQ host rendering",
        "commands": len(entries), "cases": len(rows),
        "summary": dict(Counter(row["status"] for row in rows)),
        "databases_unchanged": ["game", "player", "impart"],
        "qq_outputs": qq_outputs, "results": rows,
    }


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--source-root", type=Path)
    return parser.parse_args(argv)


def main():
    args = parse_args()
    with args.report.open("w", encoding="utf-8") as report:
        isolate_source(args.source_root)
        install_boundary(tests._data_dir)
        result = asyncio.run(probe())
        json.dump(result, report, ensure_ascii=False, indent=2)
        report.write("\n")
        print(json.dumps({key: value for key, value in result.items() if key not in {"results", "qq_outputs"}}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
