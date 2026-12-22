"""Compare activity write commands through the archived and current NoneBot paths."""
from __future__ import annotations

import argparse
import asyncio
from collections import Counter
import json
from pathlib import Path

import tests
import tests.command_probe as command_probe
from tests.command_probe import install_boundary, inventory, isolate_source, prepare, run_case


CASES = (
    ("活动抽奖", "lottery", "draw_activity_lottery", "活动抽奖 端午"),
    ("共建领奖", "community", "claim_community_rewards", "共建领奖 端午"),
    ("活动阶段领取", "stage-claim", "claim_stage_rewards", "活动阶段领取 集字"),
    ("活动领取", "claim-all", "claim_activity_rewards", "活动领取"),
    ("活动任务领取", "task-claim", "claim_activity_tasks", "活动任务领取 daily"),
    ("活动战令领取", "pass-claim", "claim_activity_pass_rewards", "活动战令领取 pass"),
    ("活动签到", "sign", "claim_sign", "活动签到"),
    ("活动排行领取", "rank-claim", "claim_rank_rewards", "活动排行领取 活跃"),
    ("活动兑换", "collect-exchange", "claim_collect_phrase", "活动兑换 端午安康"),
    ("活动换字", "collect-synthesis", "synthesize_collect_token", "活动换字 源字 目标字"),
    ("活动购买", "point-shop", "claim_point_shop_item", "活动购买 灵石补给"),
    ("活动讨伐", "boss-coop", "activity_boss.fight_cooperative_boss", "活动讨伐"),
    ("活动首领领奖", "boss-claim", "activity_boss.claim_boss_rewards", "活动首领领奖 排行"),
    ("开启活动", "config-open", "config_open", "开启活动 集字"),
    ("关闭活动", "config-close", "config_close", "关闭活动 集字"),
)


def _entries_for_activity(entries):
    result = {}
    for command, *_ in CASES:
        matches = [row for row in entries if row["command"] == command]
        if len(matches) != 1:
            raise AssertionError(f"expected one live matcher for {command}, got {len(matches)}")
        result[command] = matches[0]
    return result


def _action_and_query(command, raw):
    action = next(action for name, action, *_ in CASES if name == command)
    query = raw[len(command):].strip()
    if action == "boss-coop":
        query = ""
    return action, query


async def probe(source_root: Path):
    source = isolate_source(source_root)
    install_boundary(tests._data_dir)
    _context, managers = await prepare()
    entries = _entries_for_activity(inventory())
    contracts = [
        {key: entry[key] for key in ("command", "aliases", "priority", "block", "permission_mode", "permission_checkers")}
        for entry in entries.values()
    ]
    from nonebot_plugin_xiuxian_2.features.activity.presentation import activity_commands
    from nonebot_plugin_xiuxian_2.core.result import OperationOutcome
    from tests.command_probe import FixtureSnapshot

    app = activity_commands.activity_application
    original_execute = app.execute
    snapshot = FixtureSnapshot(tests._data_dir, managers)
    calls = []
    modes = {"fake_application": True, "reject_application": False}

    def execute_spy(**kwargs):
        if modes["fake_application"]:
            calls.append({"kind": "application.execute", "kwargs": kwargs})
            action = str(kwargs["payload"]["action"])
            if modes["reject_application"]:
                return OperationOutcome.rejected(
                    kwargs["operation_id"], f"activity.{action}", "活动期次已变更。",
                    code="activity_instance_expired",
                    data={
                        "status": "rejected", "reason": "activity_instance_expired",
                        "subject": "activity", "message": "活动期次已变更。",
                    },
                )
            return OperationOutcome.applied(
                kwargs["operation_id"], f"activity.{action}",
                data={"message": "活动写入探针结果"}, message="活动写入探针结果",
            )
        result = original_execute(**kwargs)
        calls.append({
            "kind": "application.execute", "kwargs": kwargs,
            "status": result.status, "replayed": result.replayed,
            "message": result.message,
        })
        return result

    def set_enabled_spy(**kwargs):
        calls.append({"kind": "config.set_enabled", "kwargs": kwargs})
        return "活动配置探针结果"

    app.execute = execute_spy
    app.config.set_enabled = set_enabled_spy
    if hasattr(app.config, "set_enabled_result"):
        from nonebot_plugin_xiuxian_2.features.activity.config_application import ActivityConfigToggleResult

        def set_enabled_result_spy(**kwargs):
            return ActivityConfigToggleResult(set_enabled_spy(**kwargs))

        app.config.set_enabled_result = set_enabled_result_spy

    # Add independently identifiable IDs to real OneBot events without changing their message ID.
    make_event = command_probe.make_event

    def event_with_distinct_ids(text, uid, number, *, event_type="group"):
        event = make_event(text, uid, number, event_type=event_type)
        object.__setattr__(event, "event_id", f"event-{number}")
        object.__setattr__(event, "message_reference_id", f"reference-{number}")
        return event

    command_probe.make_event = event_with_distinct_ids
    service_contexts = []
    service_rejections = []
    mutation_module = None
    if (source / "features/activity/mutation_command_service.py").is_file():
        from nonebot_plugin_xiuxian_2.adapters.nonebot import activity_mutations
        from nonebot_plugin_xiuxian_2.features.activity.mutation_command_service import ActivityMutationCommandService

        mutation_module = activity_mutations
        delivery_module = activity_mutations
        original_service_execute = ActivityMutationCommandService.execute

        def service_execute_spy(service, command_context, action, query=""):
            service_contexts.append({
                "action": action, "message_id": command_context.message_id,
                "reference_id": command_context.reply_to_message_id,
                "event_id": command_context.event_id,
            })
            reply = original_service_execute(service, command_context, action, query)
            if reply.content.reason:
                service_rejections.append({
                    "reason": reply.content.reason,
                    "subject": reply.content.subject,
                    "lines": reply.content.lines,
                })
            return reply

        ActivityMutationCommandService.execute = service_execute_spy
    else:
        delivery_module = activity_commands

    original_handle_send = delivery_module.handle_send

    async def handle_send_spy(*args, **kwargs):
        message = args[2] if len(args) > 2 else kwargs.get("message", "")
        calls.append({"kind": "handle_send", "plain": str(message)})
        return await original_handle_send(*args, **kwargs)

    delivery_module.handle_send = handle_send_spy

    rows = []
    for index, (command, action, app_action, input_text) in enumerate(CASES):
        snapshot.restore()
        calls.clear()
        number = 916000 + index
        entry = entries[command]
        result = await run_case(
            entry, "registered", number, input_text=input_text,
            actor="900003" if action.startswith("config-") else "900001",
        )
        _, query = _action_and_query(command, input_text)
        expected_operation = f"activity:{action}:" + ("900003" if action.startswith("config-") else "900001") + f":{number}"
        expected_call = (
            {"kind": "config.set_enabled", "kwargs": {
                "operation_id": expected_operation,
                "enabled": action == "config-open", "target": query, "operator_id": "900003",
            }}
            if action.startswith("config-") else
            {"kind": "application.execute", "kwargs": {
                "operation_id": expected_operation, "user_id": "900001",
                "payload": {"action": app_action, **({"query": query} if query else {})},
            }}
        )
        assert result["status"] == "pass" and result["replies"], (command, result)
        assert calls[0] == expected_call, (command, calls, expected_call)
        assert [call["kind"] for call in calls] == [expected_call["kind"], "handle_send"], (command, calls)
        expected_reply = "活动配置探针结果" if action.startswith("config-") else "活动写入探针结果"
        assert expected_reply in "\n".join(result["replies"]), (command, result)
        rows.append({
            "command": command, "operation_id": expected_operation,
            "call": expected_call, "calls": calls.copy(), "replies": result["replies"],
        })

    aliases = []
    sequence = 916300
    for command, action, _, input_text in CASES:
        entry = entries[command]
        for name, scene in [(alias, "group") for alias in entry["aliases"]] + [(command, "private")]:
            snapshot.restore()
            calls.clear()
            sequence += 1
            result = await run_case(
                entry, "registered", sequence, input_text=name + input_text[len(command):], event_type=scene,
                actor="900003" if action.startswith("config-") else "900001",
            )
            assert result["status"] == "pass" and result["replies"], (name, scene, result)
            assert len(calls) == 2 and calls[1]["kind"] == "handle_send", calls
            aliases.append({"input": name, "scene": scene, "calls": calls.copy(), "replies": result["replies"]})

    # Keep the alternate boss-attack branch under the same command matcher.
    snapshot.restore()
    calls.clear()
    boss_entry = entries["活动讨伐"]
    boss_item_result = await run_case(
        boss_entry, "argument", 916100, input_text="活动讨伐 爆竹", actor="900001",
    )
    item_call = calls[0]
    assert item_call["kwargs"] == {
        "operation_id": "activity:boss-item:900001:916100", "user_id": "900001",
        "payload": {"action": "activity_boss.use_item_on_boss", "query": "爆竹"},
    }, item_call
    assert "活动写入探针结果" in "\n".join(boss_item_result["replies"]), boss_item_result

    # Registration rejection must happen before any activity application call.
    snapshot.restore()
    calls.clear()
    unregistered = await run_case(
        entries["活动领取"], "unregistered_player", 916101,
        input_text="活动领取", actor="900099",
    )
    assert not any(call["kind"] == "application.execute" for call in calls), calls
    assert "修仙界没有道友的信息" in "\n".join(unregistered["replies"]), unregistered
    unregistered_calls = calls.copy()

    # The framework permission gate must stop non-superusers before configuration service entry.
    snapshot.restore()
    calls.clear()
    denied = await run_case(
        entries["开启活动"], "missing", 916102,
        input_text="开启活动 集字", actor="900001",
    )
    assert denied["status"] == "blocked" and not calls, (denied, calls)
    denied_calls = calls.copy()

    snapshot.restore()
    calls.clear()
    modes["reject_application"] = True
    rejection = await run_case(
        entries["活动领取"], "registered", 916150,
        input_text="活动领取", actor="900001",
    )
    rejection_calls = calls.copy()
    if mutation_module is not None:
        assert service_rejections[-1] == {
            "reason": "activity_instance_expired", "subject": "activity",
            "lines": ("活动期次已变更。",),
        }, service_rejections
    modes["reject_application"] = False

    if mutation_module is not None:
        assert service_contexts, "current adapter did not call the neutral mutation service"
        first_context = service_contexts[0]
        assert first_context == {
            "action": "lottery", "message_id": "916000",
            "reference_id": "reference-916000", "event_id": "event-916000",
        }, first_context
        # A transport event ID or reply reference is not a message idempotency key.
        snapshot.restore()
        calls.clear()
        original_message_id = mutation_module.command_message_id
        mutation_module.command_message_id = lambda _event: ""
        before_context_count = len(service_contexts)
        no_message = await run_case(
            entries["活动领取"], "registered", 916103,
            input_text="活动领取", actor="900001",
        )
        mutation_module.command_message_id = original_message_id
        missing_context = service_contexts[before_context_count]
        assert missing_context == {
            "action": "claim_all", "message_id": None,
            "reference_id": "reference-916103", "event_id": "event-916103",
        }, missing_context
        assert not any(call["kind"] == "application.execute" for call in calls), calls
        assert no_message["replies"] and "真实消息编号" in "\n".join(no_message["replies"]), no_message

    # Seed the legacy operation key, then replay it through the migrated matcher.
    snapshot.restore()
    calls.clear()
    modes["fake_application"] = False
    receipt_number = 916200
    receipt_operation = f"activity:claim-all:900001:{receipt_number}"
    legacy_ok, legacy_text, legacy_data = activity_commands._run_activity_action(
        "claim_activity_rewards", receipt_operation, "900001",
    )
    first_calls = calls.copy()
    assert legacy_data.get("status") in {"applied", "rejected", "duplicate"}, legacy_data
    legacy_reply = activity_commands._activity_action_reply(
        "活动领取失败", legacy_ok, legacy_text, legacy_data,
    )
    calls.clear()
    first = await run_case(
        entries["活动领取"], "registered", receipt_number,
        input_text="活动领取", actor="900001",
    )
    replay_calls = calls.copy()
    assert len(first_calls) == 1 and [call["kind"] for call in replay_calls] == ["application.execute", "handle_send"], (first_calls, replay_calls)
    assert first_calls[0]["kwargs"]["operation_id"] == replay_calls[0]["kwargs"]["operation_id"] == receipt_operation
    assert replay_calls[0]["replayed"] is True, replay_calls
    delivered_legacy_reply = first["replies"][0].removeprefix("[CQ:at,qq=900001]\r").replace("\r", "\n")
    assert delivered_legacy_reply == legacy_reply, (first, legacy_reply)
    assert replay_calls[1]["plain"] == legacy_reply, (replay_calls, legacy_reply)

    return {
        "source": str(source), "commands": len(rows), "contracts": contracts, "aliases": aliases,
        "summary": dict(Counter(row["command"] for row in rows)),
        "write_cases": rows, "boss_item": {"call": item_call, "replies": boss_item_result["replies"]},
        "unregistered": unregistered, "unregistered_calls": unregistered_calls,
        "superuser_denied": denied, "superuser_denied_calls": denied_calls,
        "rejection": rejection, "rejection_calls": rejection_calls,
        "service_rejections": service_rejections,
        "contexts": service_contexts, "no_message_id": no_message["replies"] if mutation_module else None,
        "duplicate_receipt": {
            "operation_id": receipt_operation,
            "legacy_status": first_calls[0]["status"], "replay_status": replay_calls[0]["status"],
            "replayed": replay_calls[0]["replayed"], "legacy_reply": legacy_reply,
            "replay_reply": first["replies"],
        },
    }


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-root", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    return parser.parse_args(argv)


def main():
    args = parse_args()
    with args.report.open("w", encoding="utf-8") as report:
        result = asyncio.run(probe(args.source_root))
        json.dump(result, report, ensure_ascii=False, indent=2)
        report.write("\n")
        print(json.dumps({key: value for key, value in result.items() if key != "write_cases"}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
