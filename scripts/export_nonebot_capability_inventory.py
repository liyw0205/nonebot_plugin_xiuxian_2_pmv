"""Export the reviewed OneBot v11 and official QQ integration capability map."""

from __future__ import annotations

import argparse
import ast
import json
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
PACKAGE = ROOT / "nonebot_plugin_xiuxian_2"
DEFAULT_OUTPUT = ROOT / "doc" / "platform_inventory" / "adapter_capabilities.json"


def _evidence(file: str, needle: str, meaning: str) -> dict[str, str]:
    return {"file": file, "needle": needle, "meaning": meaning}


# Statuses distinguish active application paths from adapter API availability.
MATRIX: tuple[dict[str, Any], ...] = (
    {
        "capability": "text_send",
        "onebot_v11": {
            "status": "integrated",
            "behavior": "Group/private output routes to send_group_msg/send_private_msg; common event replies use those same APIs rather than an event-bound reply segment.",
            "evidence": [
                _evidence("adapters/nonebot/message_sender.py", '"send_group_msg"', "active group send API"),
                _evidence("adapters/nonebot/message_sender.py", '"send_private_msg"', "active private send API"),
                _evidence("adapters/nonebot/message_helpers.py", "async def handle_send2(", "legacy event response entry"),
            ],
        },
        "qq": {
            "status": "integrated",
            "behavior": "Group/C2C output uses the bundled official adapter send_to_group/send_to_c2c methods and preserves returned message data when available.",
            "evidence": [
                _evidence("adapters/nonebot/message_sender.py", "bot.send_to_group", "active group send API"),
                _evidence("adapters/nonebot/message_sender.py", "bot.send_to_c2c", "active C2C send API"),
                _evidence("adapters/nonebot/transport/vendor/adapter_qq/nonebot/adapters/qq/bot.py", "async def send_to_group(", "bundled QQ group implementation"),
                _evidence("adapters/nonebot/transport/vendor/adapter_qq/nonebot/adapters/qq/bot.py", "async def send_to_c2c(", "bundled QQ C2C implementation"),
            ],
        },
    },
    {
        "capability": "image_send",
        "onebot_v11": {
            "status": "integrated",
            "behavior": "Image segments are built at the adapter boundary; this path supplies segment/file input rather than a separate OneBot upload negotiation contract.",
            "evidence": [
                _evidence("infrastructure/messaging/media.py", "async def build_segment(", "media-to-segment boundary"),
                _evidence("adapters/nonebot/event_bridge.py", "def image(bot: Any, file: Any):", "OneBot/QQ image segment factory"),
            ],
        },
        "qq": {
            "status": "integrated",
            "behavior": "Image/file segments are resolved by the bundled adapter, which performs group/C2C media upload before sending where required.",
            "evidence": [
                _evidence("infrastructure/messaging/media.py", "async def build_segment(", "media-to-segment boundary"),
                _evidence("adapters/nonebot/transport/vendor/adapter_qq/nonebot/adapters/qq/bot.py", "async def post_c2c_upload(", "QQ C2C upload workflow"),
                _evidence("adapters/nonebot/transport/vendor/adapter_qq/nonebot/adapters/qq/bot.py", "async def post_group_upload(", "QQ group upload workflow"),
            ],
        },
    },
    {
        "capability": "group_mention",
        "onebot_v11": {
            "status": "conditional",
            "behavior": "Legacy group text can prepend an at segment when at_sender is enabled; image-rendered replies instead include the sender name in text.",
            "evidence": [
                _evidence("adapters/nonebot/message_helpers.py", "MessageSegment.at(bot, event.get_user_id())", "configured group mention path"),
                _evidence("adapters/nonebot/event_bridge.py", "def at(bot: Any, user_id: str):", "protocol-specific mention segment factory"),
            ],
        },
        "qq": {
            "status": "conditional",
            "behavior": "The same legacy group reply branch constructs an adapter-specific at segment when at_sender is enabled; support is scene/message-type dependent.",
            "evidence": [
                _evidence("adapters/nonebot/message_helpers.py", "MessageSegment.at(bot, event.get_user_id())", "configured group mention path"),
                _evidence("adapters/nonebot/event_bridge.py", "def at(bot: Any, user_id: str):", "protocol-specific mention segment factory"),
            ],
        },
    },
    {
        "capability": "event_reply",
        "onebot_v11": {
            "status": "adapter_api_only_for_reply_segment",
            "behavior": "The bundled Bot.send(event=...) API can prepend a reply segment, but the common group/private send helper uses send_*_msg and does not attach the source message as a quote.",
            "evidence": [
                _evidence("adapters/nonebot/transport/vendor/adapter_onebot/nonebot/adapters/onebot/v11/bot.py", "full_message += MessageSegment.reply", "adapter Bot.send reply segment behavior"),
                _evidence("adapters/nonebot/message_helpers.py", "return await delivery_service.reply(", "common event response uses delivery service"),
                _evidence("adapters/nonebot/message_sender.py", '"send_group_msg"', "common group path uses active send API"),
            ],
        },
        "qq": {
            "status": "integrated",
            "behavior": "Group/C2C delivery forwards the source message/event ID; optional quote references use msg_ref_id when configured and available, with a TypeError compatibility retry that omits the quote field.",
            "evidence": [
                _evidence("infrastructure/messaging/delivery.py", "source_message_id=source_message_id", "event source id enters delivery request"),
                _evidence("adapters/nonebot/message_sender.py", 'kwargs.setdefault("msg_id", eid)', "QQ passive reply message id"),
                _evidence("adapters/nonebot/message_sender.py", "msg_ref_id=msg_ref_id", "QQ quote reference argument"),
                _evidence("adapters/nonebot/transport/vendor/adapter_qq/nonebot/adapters/qq/bot.py", "msg_ref_id: str | None = None", "bundled QQ API accepts reference id"),
            ],
        },
    },
    {
        "capability": "markdown",
        "onebot_v11": {
            "status": "not_supported_by_common_path",
            "behavior": "The common legacy message helper explicitly disables Markdown for OneBot v11.",
            "evidence": [
                _evidence("adapters/nonebot/message_helpers.py", "markdown_status = False", "OneBot Markdown disable branch"),
            ],
        },
        "qq": {
            "status": "conditional_with_partial_per_app_override",
            "behavior": "Legacy Markdown is controlled by XiuConfig; the newer enhanced reply path also checks QQCapabilities.markdown. Per-AppID capability settings do not gate every legacy direct MessageSegment call.",
            "evidence": [
                _evidence("infrastructure/config/main.py", "self.markdown_status = True", "legacy Markdown default"),
                _evidence("infrastructure/messaging/delivery.py", "if not is_qq_bot(bot) or not capabilities.markdown:", "enhanced reply capability gate"),
                _evidence("adapters/nonebot/qq/capabilities.py", "xiuxian_qq_capabilities", "AppID capability configuration key"),
            ],
        },
    },
    {
        "capability": "keyboard",
        "onebot_v11": {
            "status": "not_supported_by_common_path",
            "behavior": "The repository's command-button keyboard builders are QQ-specific; OneBot v11 output is routed to plain text instead of Markdown keyboard output.",
            "evidence": [
                _evidence("adapters/nonebot/message_helpers.py", "markdown_status = False", "OneBot Markdown/keyboard path is disabled"),
                _evidence("adapters/nonebot/keyboards.py", "if not capabilities.keyboard:", "QQ keyboard capability guard"),
            ],
        },
        "qq": {
            "status": "conditional_with_partial_per_app_override",
            "behavior": "QQ keyboard construction is supported; the enhanced delivery and typed builder honor QQCapabilities.keyboard, but legacy direct segment construction is not universally covered by that override.",
            "evidence": [
                _evidence("adapters/nonebot/keyboards.py", "if not capabilities.keyboard:", "QQ typed keyboard capability guard"),
                _evidence("infrastructure/messaging/delivery.py", "rows if capabilities.keyboard else []", "enhanced reply keyboard capability gate"),
                _evidence("adapters/nonebot/qq/capabilities.py", "keyboard: bool = True", "QQ keyboard default"),
            ],
        },
    },
    {
        "capability": "group_member_query",
        "onebot_v11": {
            "status": "protocol_api_only_no_plugin_callsite",
            "behavior": "The bundled OneBot v11 API stubs declare member query endpoints, but no production plugin callsite was found outside the adapter vendor tree.",
            "evidence": [
                _evidence("adapters/nonebot/transport/vendor/adapter_onebot/nonebot/adapters/onebot/v11/bot.pyi", "async def get_group_member_info(", "OneBot member-info API declaration"),
                _evidence("adapters/nonebot/transport/vendor/adapter_onebot/nonebot/adapters/onebot/v11/bot.pyi", "async def get_group_member_list(", "OneBot member-list API declaration"),
            ],
        },
        "qq": {
            "status": "protocol_api_only_no_plugin_callsite",
            "behavior": "The bundled QQ adapter exposes the group-member listing endpoint, but no production plugin callsite was found outside the adapter vendor tree. Guild get_members/get_member APIs are separate and are not treated as QQ group lookup.",
            "evidence": [
                _evidence("adapters/nonebot/transport/vendor/adapter_qq/nonebot/adapters/qq/bot.py", "async def post_group_members(", "QQ group-member listing API"),
            ],
        },
    },
    {
        "capability": "delivery_audit",
        "onebot_v11": {
            "status": "no_known_audit_result_path",
            "behavior": "No OneBot v11-specific audit pending/result API path was found in the delivery service.",
            "evidence": [
                _evidence("infrastructure/messaging/delivery.py", "async def _audit_result(", "shared audit exception handling requires audit result API"),
                _evidence("adapters/nonebot/transport/vendor/adapter_qq/nonebot/adapters/qq/bot.py", "raise AuditException(audit_id)", "QQ adapter audit exception source"),
            ],
        },
        "qq": {
            "status": "integrated",
            "behavior": "The QQ adapter raises AuditException with audit_id; delivery maps unresolved checks to pending_audit and can await the audit result when a timeout is configured.",
            "evidence": [
                _evidence("adapters/nonebot/transport/vendor/adapter_qq/nonebot/adapters/qq/bot.py", "raise AuditException(audit_id)", "QQ audit exception source"),
                _evidence("infrastructure/messaging/delivery.py", "async def _audit_result(", "pending/pass/reject handling"),
                _evidence("infrastructure/messaging/delivery.py", 'status="pending_audit"', "pending audit result mapping"),
            ],
        },
    },
    {
        "capability": "message_id_capture",
        "onebot_v11": {
            "status": "integrated_optional_result_id",
            "behavior": "Send result identifiers are extracted and recorded when present; absent protocol IDs remain absent.",
            "evidence": [
                _evidence("adapters/nonebot/message_records.py", "def extract_result_message_id(", "cross-adapter result id extraction"),
                _evidence("adapters/nonebot/message_sender.py", "message_id = extract_result_message_id(result)", "send result recording"),
            ],
        },
        "qq": {
            "status": "integrated_optional_result_id",
            "behavior": "Send result identifiers are extracted and recorded when present; QQ source IDs and reference IDs remain distinct fields.",
            "evidence": [
                _evidence("adapters/nonebot/message_records.py", "def extract_result_message_id(", "cross-adapter result id extraction"),
                _evidence("infrastructure/messaging/delivery.py", "def _send_result_from_raw(", "delivery id mapping"),
                _evidence("infrastructure/messaging/delivery.py", "reference_id=extract_result_reference_id(raw)", "reference id mapping"),
            ],
        },
    },
    {
        "capability": "message_recall",
        "onebot_v11": {
            "status": "integrated_group_private",
            "behavior": "Recall uses delete_msg with a numeric conversion for numeric message IDs; a missing ID is rejected rather than synthesized.",
            "evidence": [
                _evidence("adapters/nonebot/message_actions.py", "async def delete_message_compat(", "shared recall boundary"),
                _evidence("adapters/nonebot/message_actions.py", "return await bot.delete_msg(message_id=mid)", "OneBot recall API"),
            ],
        },
        "qq": {
            "status": "integrated_scene_specific",
            "behavior": "Recall dispatches group, C2C, channel-group and channel-private messages to distinct QQ delete APIs and requires the corresponding real target ID.",
            "evidence": [
                _evidence("adapters/nonebot/message_actions.py", "return await bot.delete_group_message(", "QQ group recall"),
                _evidence("adapters/nonebot/message_actions.py", "return await bot.delete_c2c_message(", "QQ C2C recall"),
                _evidence("adapters/nonebot/message_actions.py", "return await bot.delete_message(", "QQ channel recall"),
                _evidence("adapters/nonebot/message_actions.py", "return await bot.delete_dms_message(", "QQ channel-DM recall"),
            ],
        },
    },
    {
        "capability": "interaction_ack",
        "onebot_v11": {
            "status": "not_supported",
            "behavior": "No OneBot v11 interaction acknowledgement API path is present.",
            "evidence": [],
        },
        "qq": {
            "status": "integrated_for_interaction_events",
            "behavior": "QQ interaction events are acknowledged once per interaction ID with a timed fallback; the QQCapabilities.interaction per-AppID flag is currently not consulted by this path.",
            "evidence": [
                _evidence("adapters/nonebot/qq/interaction.py", "async def ack(", "deduplicated acknowledgement"),
                _evidence("adapters/nonebot/qq/interaction.py", "async def _fallback()", "timed fallback"),
                _evidence("adapters/nonebot/transport/vendor/adapter_qq/nonebot/adapters/qq/bot.py", "async def put_interaction(", "QQ acknowledgement API"),
                _evidence("adapters/nonebot/events.py", "async def arm_qq_interaction_ack(", "event lifecycle hookup"),
            ],
        },
    },
    {
        "capability": "channel_messaging",
        "onebot_v11": {
            "status": "not_supported_by_v11_adapter",
            "behavior": "The plugin's channel_group/channel_private sending path is QQ-adapter-specific; OneBot v11 has no matching channel route in this integration.",
            "evidence": [
                _evidence("infrastructure/messaging/delivery.py", "async def _send_channel(", "channel dispatch boundary"),
                _evidence("adapters/nonebot/transport/vendor/adapter_qq/nonebot/adapters/qq/bot.py", "async def send_to_channel(", "QQ channel API implementation"),
            ],
        },
        "qq": {
            "status": "integrated",
            "behavior": "Channel and channel-private delivery dispatch to send_to_channel/send_to_dms; recall uses their corresponding delete APIs.",
            "evidence": [
                _evidence("infrastructure/messaging/delivery.py", "async def _send_channel(", "channel dispatch boundary"),
                _evidence("adapters/nonebot/transport/vendor/adapter_qq/nonebot/adapters/qq/bot.py", "async def send_to_channel(", "QQ channel API implementation"),
                _evidence("adapters/nonebot/transport/vendor/adapter_qq/nonebot/adapters/qq/bot.py", "async def send_to_dms(", "QQ channel-private API implementation"),
            ],
        },
    },
)


def _resolve_evidence(root: Path, references: list[dict[str, str]]) -> tuple[list[dict[str, Any]], list[dict[str, str]]]:
    resolved: list[dict[str, Any]] = []
    missing: list[dict[str, str]] = []
    for reference in references:
        path = root / reference["file"]
        try:
            lines = path.read_text(encoding="utf-8").splitlines()
        except OSError:
            lines = []
        matches = [index for index, line in enumerate(lines, 1) if reference["needle"] in line]
        if not matches:
            missing.append({key: reference[key] for key in ("file", "needle")})
            continue
        resolved.append({
            "file": reference["file"],
            "lines": matches,
            "meaning": reference["meaning"],
        })
    return resolved, missing


def _production_member_query_calls(package: Path) -> dict[str, list[dict[str, Any]]]:
    needles = {
        "onebot_v11": ("get_group_member_info", "get_group_member_list"),
        "qq": ("post_group_members",),
    }
    results = {platform: [] for platform in needles}
    for path in sorted(package.rglob("*.py")):
        relative = path.relative_to(package).as_posix()
        if "vendor" in path.parts or "tests" in path.parts or path.suffix == ".pyi":
            continue
        try:
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        except (OSError, SyntaxError):
            continue
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            call = ast.unparse(node.func)
            literal_api = [
                item.value for item in (*node.args, *(keyword.value for keyword in node.keywords))
                if isinstance(item, ast.Constant) and isinstance(item.value, str)
            ]
            for platform, symbols in needles.items():
                if any(symbol in call or symbol in literal_api for symbol in symbols):
                    results[platform].append({"file": f"nonebot_plugin_xiuxian_2/{relative}", "line": node.lineno, "call": call})
    for locations in results.values():
        locations.sort(key=lambda item: (item["file"], item["line"], item["call"]))
    return results


def build_inventory(package: Path = PACKAGE) -> dict[str, Any]:
    platforms: dict[str, list[dict[str, Any]]] = {"onebot_v11": [], "qq": []}
    unresolved = []
    for row in MATRIX:
        for platform in platforms:
            item = row[platform]
            evidence, missing = _resolve_evidence(package, item["evidence"])
            platforms[platform].append({
                "capability": row["capability"],
                "status": item["status"],
                "behavior": item["behavior"],
                "evidence": evidence,
            })
            unresolved.extend({"capability": row["capability"], "platform": platform, **entry} for entry in missing)
    member_calls = _production_member_query_calls(package)
    return {
        "schema": 1,
        "source": "reviewed integration matrix with source anchors regenerated from the current checkout",
        "scope": {
            "platforms": ["OneBot v11", "bundled official QQ adapter"],
            "status": "integration status describes this repository's active production paths; protocol API existence alone is labeled protocol_api_only",
            "limitations": "static evidence links source locations but does not execute a Bot, connect to QQ, prove AppID permissions or claim remote network success",
            "qq_capabilities": "QQCapabilities defaults and AppID overrides are applied only at callsites that explicitly consult the registry; legacy direct message-segment construction may bypass these flags",
        },
        "platforms": platforms,
        "qq_capability_configuration": {
            "key": "xiuxian_qq_capabilities",
            "defaults": {"markdown": True, "keyboard": True, "interaction": True, "full_message": True},
            "consumer_call_sites": {
                "markdown": ["infrastructure/messaging/delivery.py:reply_enhanced"],
                "keyboard": ["infrastructure/messaging/delivery.py:reply_enhanced"],
                "interaction": [],
                "full_message": [],
            },
            "member_query_production_call_sites": member_calls,
        },
        "unresolved_evidence": unresolved,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="export-nonebot-capability-inventory")
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--stdout", action="store_true")
    args = parser.parse_args(argv)
    payload = build_inventory()
    serialized = json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
    if args.stdout:
        print(serialized, end="")
    else:
        output = args.output.expanduser().resolve()
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(serialized, encoding="utf-8")
        print(output)
    return 1 if payload["unresolved_evidence"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
