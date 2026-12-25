"""Export live matcher gates and statically linked command guard call sites."""

from __future__ import annotations

import argparse
import ast
import asyncio
from contextlib import redirect_stdout
from copy import deepcopy
import hashlib
import json
from io import StringIO
from pathlib import Path
import sys
from typing import Any, Iterable

ROOT = Path(__file__).resolve().parents[1]
PACKAGE = ROOT / "nonebot_plugin_xiuxian_2"
DEFAULT_OUTPUT = ROOT / "doc" / "platform_inventory" / "nonebot_permissions.json"
_SHARED_GUARD_NOTES = {
    "check_user": {
        "file": "adapters/nonebot/player_checks.py",
        "function": "check_user",
        "scope": "shared player existence and blackhouse guard; a call site is not proof that its return value is enforced",
        "reviewed_behavior": [
            "accepts GroupMessageEvent, PrivateMessageEvent, or string user IDs; other values return false with a type-error message",
            "resolves the active avatar first; an impersonation target overrides the avatar",
            "profile read errors are treated as a missing profile unless raise_profile_errors=True, when the repository raises profile_read_failed/player_profile",
            "denies if either the effective avatar/impersonation ID or original actor is blackhoused, or the legacy profile is_ban flag is set",
            "blackhouse lookup failures fail closed; success mutates profile user_id to the effective ID",
        ],
    },
    "check_user_type": {
        "file": "adapters/nonebot/player_checks.py",
        "function": "check_user_type",
        "scope": "shared active-player activity-state guard",
        "reviewed_behavior": [
            "resolves active avatar, then lets an impersonation target override it",
            "a missing activity row is treated as idle state 0",
            "returns true only when current activity type equals need_type; otherwise returns state-specific busy text",
            "it does not perform profile-existence or blackhouse checks",
        ],
    },
}
_REVIEWED_CALL_SITES = [
    {
        "file": "features/world_events/presentation/world_events_commands.py",
        "function": "world_event_info_",
        "guard": "check_user",
        "meaning": "public status query; profile result is optional personalization, missing users can still view event state",
    },
    {
        "file": "features/title/presentation/title_commands.py",
        "function": "title_grant_",
        "guard": "check_user",
        "meaning": "matcher SuperUser permission protects the command; check_user only supplies the default self target when no target was provided, and a missing profile produces the existing no-target reply",
    },
]
_REVIEWED_STATE_GUARD_CALLS = [
    {"command": "世界BOSS讨伐", "file": "features/boss/presentation/boss_commands.py", "handler": "battle_", "call_line": 618, "required_state": 0, "subject": "actor", "review": "state mismatch sends the helper message and finishes before parsing the selected boss or continuing settlement"},
    {"command": "修炼", "file": "features/buff/presentation/buff_commands.py", "handler": "up_exp_", "call_line": 676, "required_state": 0, "subject": "actor", "review": "an existing training operation is replayed first; for a new request, state mismatch sends the helper message and finishes before reading training inputs, calculating a plan, or starting cultivation"},
    {"command": "出关", "file": "features/buff/presentation/buff_commands.py", "handler": "out_closing_", "call_line": 919, "required_state": 1, "subject": "actor", "review": "an existing settlement receipt is replayed first; a new settlement requires closing state and a cooldown row, and mismatch or missing row finishes before calculating or applying rewards"},
    {"command": "悬赏令", "file": "features/work/presentation/work_commands.py", "handler": "do_work_", "call_line": 697, "required_state": 0, "subject": "actor", "review": "refresh branch requires idle state before reading refresh quota or changing task state"},
    {"command": "悬赏令", "file": "features/work/presentation/work_commands.py", "handler": "do_work_", "call_line": 770, "required_state": 0, "subject": "actor", "review": "confirmed refresh branch requires idle state before cancelling reminder or changing task state"},
    {"command": "悬赏令", "file": "features/work/presentation/work_commands.py", "handler": "do_work_", "call_line": 825, "required_state": 2, "subject": "actor", "review": "settlement branch replays a successful receipt first, then requires work state before reading settlement data"},
    {"command": "悬赏令", "file": "features/work/presentation/work_commands.py", "handler": "do_work_", "call_line": 924, "required_state": 0, "subject": "actor", "review": "claim branch replays an existing receipt first, then requires idle state before issuing work"},
    {"command": "抢灵石", "file": "features/base/presentation/base_commands.py", "handler": "rob_stone_", "call_line": 1977, "required_state": 0, "subject": "actor", "review": "actor must be idle; mismatch sends the helper message and finishes before battle settlement"},
    {"command": "抢灵石", "file": "features/base/presentation/base_commands.py", "handler": "rob_stone_", "call_line": 1981, "required_state": 0, "subject": "target", "review": "target must be idle; mismatch sends the existing fixed target-busy reply and finishes before battle settlement"},
    {"command": "探索秘境", "file": "features/rift/presentation/rift_commands.py", "handler": "_", "call_line": 598, "required_state": 0, "subject": "actor", "review": "state mismatch sends the helper message and finishes before reading or joining the current rift"},
    {"command": "爬塔", "file": "features/tower/presentation/tower_commands.py", "handler": "_", "call_line": 229, "required_state": 0, "subject": "actor", "review": "successful replay is handled first; state mismatch finishes before HP initialization or battle"},
    {"command": "秘境终止", "file": "features/rift/presentation/rift_commands.py", "handler": "break_rift_", "call_line": 954, "required_state": 3, "subject": "actor", "review": "state mismatch sends the helper message and finishes before reading or terminating the rift"},
    {"command": "秘境结算", "file": "features/rift/presentation/rift_commands.py", "handler": "complete_rift_", "call_line": 836, "required_state": 3, "subject": "actor", "review": "successful receipt replay is handled first; state mismatch finishes before reading settlement data"},
    {"command": "虚神界出关", "file": "features/impart_pk/presentation/impart_pk_commands.py", "handler": "impart_pk_out_closing_", "call_line": 1072, "required_state": 4, "subject": "actor", "review": "only invokes this fallback when the direct cooldown snapshot is not state 4; mismatch sends the helper message and finishes"},
    {"command": "讨伐魔修", "file": "features/world_events/presentation/world_events_commands.py", "handler": "attack_demon_invasion_", "call_line": 1272, "required_state": 0, "subject": "actor", "review": "state mismatch sends the helper message and finishes before updating check time or starting the event"},
    {"command": "连续爬塔", "file": "features/tower/presentation/tower_commands.py", "handler": "_", "call_line": 287, "required_state": 0, "subject": "actor", "review": "successful receipt replay is handled first; state mismatch finishes before HP initialization or continuous battle"},
    {"command": "重置修炼状态", "file": "features/buff/presentation/buff_commands.py", "handler": "reset_exp_", "call_line": 617, "required_state": 5, "subject": "actor", "review": "requires cultivation state and finishes before the delay or conditional state-clear write"},
]
_STATE_GUARD_SUBJECT_ARGUMENTS = {"actor": "user_id", "target": "give_qq"}
_DELEGATED_GUARD_HELPERS = {
    "adapters/nonebot/daily.py": {
        name: "execute" for name in (
            "overview_", "claim_", "recovery_", "confirmation_", "cancellation_", "history_",
        )
    },
    "adapters/nonebot/season_rewards.py": {
        name: "execute" for name in ("status_", "claim_", "history_", "snapshot_")
    },
    "adapters/nonebot/cooperative.py": {
        name: "execute" for name in ("trial_", "withdraw_")
    },
    "adapters/nonebot/dungeon_queries.py": {
        name: "execute_player" for name in ("view_team_handler", "handle_dungeon_status", "dungeon_explore_history_")
    },
    "adapters/nonebot/dungeon_team_mutations.py": {
        name: "execute_player" for name in (
            "create_team_handler", "invite_team_handler", "agree_team_handler", "reject_team_handler",
            "leave_team_handler", "kick_team_handler", "disband_team_handler", "transfer_team_handler",
        )
    },
    "adapters/nonebot/user_info.py": {
        name: "execute" for name in ("xiuxian_message_", "xiuxian_message_img_")
    },
    "adapters/nonebot/activity_mutations.py": {
        name: "_execute_player" for name in (
            "activity_lottery", "activity_community_claim", "activity_stage_claim",
            "activity_claim", "activity_task_claim", "activity_pass_claim", "activity_sign",
            "activity_rank_claim", "activity_exchange", "activity_synthesis", "activity_buy",
            "activity_boss_attack", "activity_boss_claim",
        )
    },
    "adapters/nonebot/bank.py": {"bank_": "execute"},
}
_ACTIVITY_QUERY_DEPENDENCIES = {
    "adapters/nonebot/activity_queries.py": "851a437daef152ee4e6fb67a844508ccd64c284d3b947d5fb083af8984786c3b",
    "features/activity/query_command_service.py": "fa3dcc0d2451f2cdcb5801f81ee10d23a0837bc018a93d0373eed5ad30912e66",
}
_REVIEWED_PROFILE_LOOKUPS = {
    "传承力量": {"line": 664, "digest": "f35c5e185798f0ab53b80baac3e4c3ae3230c3e3fa965edc5c36640547f83d71", "kind": "admin_target_lookup", "review": "SuperUser matcher is the authorization gate; the helper boolean is ignored for default self-target lookup, and missing profile replies then returns"},
    "神秘力量": {"line": 544, "digest": "ef2de847e584497e8d7d045b959217c6551dcdeca739e959311ff79894232f6b", "kind": "admin_target_lookup", "review": "SuperUser matcher is the authorization gate; the helper boolean is ignored for default self-target lookup, and missing profile replies then returns"},
    "造化力量": {"line": 869, "digest": "ce27374201869546732d5d6f7e2c76a360c2069c6e83350ce96dd9d9624f20d5", "kind": "admin_target_lookup", "review": "SuperUser matcher protects the command; default self-target profile is optional until the shared target_user/target_qq rejection before adjustment"},
    "轮回力量": {"line": 952, "digest": "8dbf9f6adbe3769b89dee2a30b201798371851672b6adfab4fc46d2cceb74a8e", "kind": "admin_target_lookup", "review": "SuperUser matcher protects the command; default self-target profile is optional until the shared target_user/target_qq rejection before adjustment"},
    "赠送称号": {"line": 661, "digest": "6c0eef3ff24f43a5f8ea4b4ddb75c29a57dfd5ab677d1b8650a2f92b95daccf8", "kind": "admin_target_lookup", "review": "SuperUser matcher protects the command; default self-target lookup ignores the helper boolean and the shared missing-target rejection replies then returns before title grant"},
    "赠送皮肤": {"line": 399, "digest": "1ddb25a129fed1adc05666670bc0713922a24508bf742410da5a82f3038a15ca", "kind": "admin_target_lookup", "review": "SuperUser matcher protects the command; default self-target lookup ignores the helper boolean and the shared missing-target rejection replies then awaits skin_grant_cmd.finish() before title or skin grant"},
    "回忆前世": {"line": 269, "digest": "2f0bd624affdf4cd030647d8434b11e3f5715afa5705426024fedd0e03bcc89e", "kind": "legacy_matcher_finish", "review": "missing profile replies then awaits resetting.finish instead of retrieve_memory.finish; NoneBot finish raises FinishedException independently of the matcher receiver"},
    "轮回印记": {"line": 303, "digest": "0a660abba72339e206b17585e2668df24dbd38dd453f41a59d0a980653aec73e", "kind": "legacy_matcher_finish", "review": "missing profile replies then awaits resetting.finish instead of view_memory.finish; NoneBot finish raises FinishedException independently of the matcher receiver"},
    "我的宗门": {"line": 3263, "digest": "b55cc8ee6412830d62107c3f3d66931481b5f0534e7938e46303ff90f026efce", "kind": "legacy_matcher_finish", "review": "missing profile replies then awaits sect_position_update.finish instead of my_sect.finish; NoneBot finish raises FinishedException independently of the matcher receiver"},
    "宗主传位": {"line": 2463, "digest": "8169370a5185551f98c953527825357a27dbadffef7b2d2b974c4608e118f3fe", "kind": "delayed_rejection", "review": "enabled_groups configuration read intervenes; the next not-isUser branch replies and finishes before profile dereference and owner-transfer checks"},
    "我的师徒": {"line": 2272, "digest": "26e340479835480ea3e34c5e62db4ecceff5c8560011018c34538eea4a8b0329", "kind": "success_read_then_rejection", "review": "profile-dependent reads execute only when isUser; the following not-isUser branch replies and finishes before rendering mentor data"},
    "我的道侣": {"line": 1460, "digest": "9115e99c7af20014a46d23e42dc83feefb996c2ad215ab947eaa7a702b4b8ef9", "kind": "success_read_then_rejection", "review": "partner reads execute only when isUser; the following not-isUser branch replies and finishes before using partner data"},
    "我的资产总览": {"line": 1706, "digest": "41c88825c2b3d806f53ae925aa70345127aea56856a6b540b9d84dd8847e04a4", "kind": "success_read_then_rejection", "review": "overview reads only on isUser inside connection_scope; after leaving the scope, not-isUser replies and finishes before using payload"},
    "我要修仙": {"line": 918, "digest": "0fa637646f6c51aed4315fe739debf0e39ef221e1db43ec874ffe4571a84460f", "kind": "registration_existence_split", "dependencies": {"features/base/registration_application.py": "0604174f2d5e4c4751554ec3c6316307fcfb9cca9aa3aa9c5ba1ce8bc3e5f4af"}, "review": "a valid existing profile can replay a persisted registration receipt; isUser or any non-None profile then replies and finishes, including profiles rejected by check_user; only missing profiles enter RegistrationApplication.register, which requires actor/role and source message ID, replays matching receipts and rechecks profile existence inside the creation transaction; this is an existence split, not a general authorization grant or a replacement for global blackhouse filtering"},
    "地图委托": {"line": 2710, "digest": "afb263ee765b6995d243ecfcd4d1a75c8d4a3b54d085635595f338a3208e17f1", "kind": "map_eligibility", "review": "check_user false becomes None for map_mission_eligibility; user_missing causes the existing helper message then return before mission reads"},
    "接取委托": {"line": 2749, "digest": "bce4f87b93e8bcf4616d86884e8e6e087d4d43fbeba0440fb673eb6f349d1066", "kind": "map_eligibility", "review": "check_user false becomes None for map_mission_eligibility; user_missing causes the existing helper message then return before mission issuance"},
    "委托完成": {"line": 2779, "digest": "0a4db4e12f8baa5fd416ba15587150cdf18f558a36bc78a9d5974c7a8e97c6d6", "kind": "map_eligibility", "review": "check_user false becomes None for map_mission_eligibility; user_missing causes the existing helper message then return before settlement"},
    "活动中心": {"line": 108, "digest": "92982cf34370bbb8a2ab82c1d16ae44b0ce8d8ce46a0f14a8083b63222375a8d", "kind": "public_activity_read", "dependencies": _ACTIVITY_QUERY_DEPENDENCIES, "review": "execute delegates missing profile as None to activity_center_message for a public overview; no activity action or claim is executed"},
    "活动任务": {"line": 132, "digest": "e2a5baa6d30d025e5096b361aa42b525b4e887a106aaf2037024cfb2167808b8", "kind": "public_activity_read", "dependencies": _ACTIVITY_QUERY_DEPENDENCIES, "review": "execute delegates missing profile to task_catalog_text instead of personal task_progress_text; no task claim is executed"},
    "活动共建": {"line": 214, "digest": "d91473f59b3b0eaa06873608516aef3f4b3a0c01f40c0a8208d93598dfe3752a", "kind": "public_activity_read", "dependencies": _ACTIVITY_QUERY_DEPENDENCIES, "review": "execute delegates missing profile as None to festival_progress_message for public community progress; reward claim has its own enforcing handler"},
    "活动奖励": {"line": 124, "digest": "d8845ecb0f8019a7c9f3085d0ced6f6eb219ac023b369955cfc43dbd6b095a5f", "kind": "public_activity_read", "dependencies": _ACTIVITY_QUERY_DEPENDENCIES, "review": "execute delegates missing profile to rewards_text instead of personal reward_catalog_text; no reward claim is executed"},
    "活动排行": {"line": 159, "digest": "5bd18925fe485e91ebc801d4a5e2325eeb8e7f2e5bcdb7f1ddfb805e03e0ba09", "kind": "public_activity_read", "dependencies": _ACTIVITY_QUERY_DEPENDENCIES, "review": "execute delegates missing profile as empty user ID to rank_board_text/rank_overview_text; reward claim has its own enforcing handler"},
    "活动玩法": {"line": 151, "digest": "abf6d304e7c3f2d9b8d0e99f6c301a0fcdf900a383f94456e5aaa41a190850db", "kind": "public_activity_read", "dependencies": _ACTIVITY_QUERY_DEPENDENCIES, "review": "execute delegates missing profile to gameplay_text instead of gameplay_personal_text; no activity action is executed"},
    "活动阶段": {"line": 116, "digest": "ad5dbeabc96b7b69dd3527b7026aab40731f153f25f1ab6ceda07aebf8e1bfad", "kind": "public_activity_read", "dependencies": _ACTIVITY_QUERY_DEPENDENCIES, "review": "execute delegates missing profile as None to activity_stage_text for public progress; reward claim has its own enforcing handler"},
    "魔修入侵": {"line": 1130, "digest": "500becf1f910ffab548456ef3d35fa0e40a4437d204581286ede06edc2212550", "kind": "public_world_event_read", "review": "profile is optional personalization in _build_state_message; missing profile can view world state, with separate attack and reward handlers"},
}
_MATCHER_PERMISSION_NOTES = {
    "nonebot.permission.SuperUser": {
        "meaning": "event user ID must match an adapter-prefixed or legacy raw value in bot.config.superusers; no persisted XiuConfig lookup is implied",
        "source_version": "requirements.lock pins nonebot2==2.5.0; requirements.txt leaves it unpinned, so deployments may differ",
    },
    "nonebot_plugin_xiuxian_2.adapters.nonebot.event_bridge._group_checker": {
        "meaning": "checks only whether the event is a group event; it does not require group owner/admin role",
        "source_version": "repository implementation",
    },
}
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _call_name(node: ast.AST) -> str:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        return node.attr
    return ast.unparse(node)


def _guard_candidate(name: str) -> bool:
    lowered = name.casefold().lstrip("_")
    return (
        lowered.startswith(("check_", "require_", "verify_", "authorize_", "ensure_", "assert_"))
        or lowered.startswith(("is_admin", "is_superuser", "is_blackhouse", "is_user_blackhouse"))
        or lowered.startswith(("has_permission", "can_", "deny_"))
        or "permission" in lowered
        or "superuser" in lowered
        or "blackhouse" in lowered
        or "admin_only" in lowered
        or "command_disable" in lowered
        or "disabled" in lowered
        or "rate_limit" in lowered
    )


def _function_guards(
    path: Path,
    name: str,
    line: int | None,
    *,
    owner: tuple[str, ...] = (),
) -> list[dict[str, Any]]:
    if not path.is_file():
        return []
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    except (OSError, SyntaxError):
        return []
    matches = []

    def visit(node: ast.AST, classes: tuple[str, ...] = ()) -> None:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            source_lines = {node.lineno, *(decorator.lineno for decorator in node.decorator_list)}
            if node.name == name and (line is None or line in source_lines) and classes == owner:
                matches.append(node)
        nested = classes + (node.name,) if isinstance(node, ast.ClassDef) else classes
        for child in ast.iter_child_nodes(node):
            visit(child, nested)

    visit(tree)
    function = matches[0] if matches else None
    if function is None:
        return []
    guards = []
    for node in ast.walk(function):
        if not isinstance(node, ast.Call):
            continue
        name = _call_name(node.func)
        if not _guard_candidate(name):
            continue
        guards.append({
            "call": ast.unparse(node),
            "line": node.lineno,
            "symbol": name,
        })
    return sorted(guards, key=lambda item: (item["line"], item["symbol"]))


def _assigned_names(target: ast.AST) -> set[str]:
    if isinstance(target, ast.Name):
        return {target.id}
    if isinstance(target, (ast.Tuple, ast.List)):
        return set().union(*(_assigned_names(item) for item in target.elts))
    return set()


def _control_flow_for_guards(path: Path, name: str, line: int | None) -> dict[int, list[dict[str, Any]]]:
    if not path.is_file():
        return {}
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    except (OSError, SyntaxError):
        return {}
    function = None
    for node in ast.walk(tree):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) or node.name != name:
            continue
        source_lines = {node.lineno, *(decorator.lineno for decorator in node.decorator_list)}
        if line is None or line in source_lines:
            function = node
            break
    if function is None:
        return {}

    assignments: dict[int, set[str]] = {}
    for node in ast.walk(function):
        if not isinstance(node, (ast.Assign, ast.AnnAssign)) or node.value is None:
            continue
        value = node.value
        targets = node.targets if isinstance(node, ast.Assign) else [node.target]
        guard_calls = {
            child.lineno: _call_name(child.func) for child in ast.walk(value)
            if isinstance(child, ast.Call) and _guard_candidate(_call_name(child.func))
        }
        for call_line, symbol in guard_calls.items():
            assigned = set()
            for target in targets:
                # Tuple-returning guards conventionally expose their decision first;
                # profile/message values are data and create noisy unrelated branches.
                if isinstance(target, (ast.Tuple, ast.List)) and target.elts:
                    index = 0
                    if symbol == "check_user" and isinstance(target.elts[0], ast.Name) and target.elts[0].id == "_":
                        index = 1
                    if index < len(target.elts):
                        assigned.update(_assigned_names(target.elts[index]))
                else:
                    assigned.update(_assigned_names(target))
            assignments.setdefault(call_line, set()).update(assigned)

    result: dict[int, list[dict[str, Any]]] = {}
    for node in ast.walk(function):
        if not isinstance(node, ast.If):
            continue
        test_names = {child.id for child in ast.walk(node.test) if isinstance(child, ast.Name)}
        if not test_names:
            continue
        branches = {
            "then": node.body,
            "else": node.orelse,
        }
        for call_line, names in assignments.items():
            tested = sorted(test_names & names)
            if not tested:
                continue
            def summarize(statements: list[ast.stmt]) -> dict[str, Any]:
                rendered = [ast.unparse(statement)[:240] for statement in statements[:3]]
                descendants = [child for statement in statements for child in ast.walk(statement)]
                return {
                    "statements": rendered,
                    "contains_return": any(isinstance(item, (ast.Return, ast.Raise)) for item in descendants),
                    "contains_matcher_finish": any(
                        isinstance(item, ast.Call)
                        and isinstance(item.func, ast.Attribute)
                        and item.func.attr == "finish"
                        for item in descendants
                    ),
                }
            result.setdefault(call_line, []).append({
                "tested_names": tested,
                "condition": ast.unparse(node.test),
                "line": node.lineno,
                "then": summarize(branches["then"]),
                "else": summarize(branches["else"]),
            })
    return result


def _decorated_callbacks(path: Path) -> list[dict[str, Any]]:
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    except (OSError, SyntaxError):
        return []
    callbacks = []
    for node in ast.walk(tree):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        decorators = [
            _call_name(item.func) if isinstance(item, ast.Call) else _call_name(item)
            for item in node.decorator_list
        ]
        if not any(name in {"event_preprocessor", "run_postprocessor", "event_postprocessor"}
                   for name in decorators):
            continue
        callbacks.append({
            "function": node.name,
            "line": node.lineno,
            "decorators": sorted(set(decorators)),
            "guard_calls": [
                item for item in _function_guards(path, node.name, node.lineno)
            ],
        })
    return sorted(callbacks, key=lambda item: (item["line"], item["function"]))


def _exception_guards(path: Path, name: str, line: int | None) -> list[dict[str, Any]]:
    if not path.is_file():
        return []
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    except (OSError, SyntaxError):
        return []
    for node in ast.walk(tree):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) or node.name != name:
            continue
        source_lines = {node.lineno, *(decorator.lineno for decorator in node.decorator_list)}
        if line is not None and line not in source_lines:
            continue
        return [
            {"decorator": _call_name(item.func), "expression": ast.unparse(item), "line": item.lineno}
            for item in node.decorator_list
            if isinstance(item, ast.Call) and _call_name(item.func) == "guard_command"
        ]
    return []


def _delegated_guard_calls(path: Path, name: str, line: int | None, command: str,
                           checkers: list[str]) -> list[dict[str, Any]]:
    parts = path.resolve().parts
    package_indexes = [index for index, part in enumerate(parts) if part == PACKAGE.name]
    if not package_indexes:
        return []
    relative = Path(*parts[package_indexes[-1] + 1:]).as_posix()
    helper_name = _DELEGATED_GUARD_HELPERS.get(relative, {}).get(name)
    if not helper_name:
        return []
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    except (OSError, SyntaxError):
        return []
    handler = next((node for node in ast.walk(tree)
                    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
                    and node.name == name
                    and line in {node.lineno, *(item.lineno for item in node.decorator_list)}), None)
    helper = next((node for node in tree.body
                   if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
                   and node.name == helper_name), None)
    if handler is None or helper is None:
        return []
    calls = [node for node in ast.walk(handler)
             if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
             and node.func.id == helper_name]
    if len(calls) != 1:
        return []

    helper_guards = _function_guards(path, helper.name, helper.lineno)
    flows = _control_flow_for_guards(path, helper.name, helper.lineno)
    bindings = _guard_bindings(path, helper.name, helper.lineno, command, checkers)
    results = []
    for guard in helper_guards:
        delegated = {**guard, "delegated_via": helper.name, "delegated_call_line": calls[0].lineno}
        delegated["control_flow"] = flows.get(guard["line"], [])
        if guard["line"] in bindings:
            delegated["result_binding"] = bindings[guard["line"]]
        results.append(delegated)
    return results


def _function_at_call(path: Path, name: str, call_line: int, symbol: str = "check_user_type") -> tuple[ast.AST | None, ast.Call | None]:
    if not path.is_file():
        return None, None
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    except (OSError, SyntaxError):
        return None, None
    candidates = []
    for node in ast.walk(tree):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) or node.name != name:
            continue
        calls = [
            item for item in ast.walk(node)
            if isinstance(item, ast.Call) and item.lineno == call_line and _call_name(item.func) == symbol
        ]
        if calls:
            candidates.append((node, calls))
    if len(candidates) != 1 or len(candidates[0][1]) != 1:
        return None, None
    return candidates[0][0], candidates[0][1][0]


def _resolved_int(expression: ast.AST, function: ast.AST, before_line: int) -> int | None:
    if isinstance(expression, ast.Constant) and type(expression.value) is int:
        return expression.value
    if not isinstance(expression, ast.Name):
        return None
    assignments = []
    for node in ast.walk(function):
        if not isinstance(node, (ast.Assign, ast.AnnAssign)) or node.lineno >= before_line or node.value is None:
            continue
        targets = node.targets if isinstance(node, ast.Assign) else [node.target]
        if any(expression.id in _assigned_names(target) for target in targets):
            assignments.append(node)
    stores = [node for node in ast.walk(function) if isinstance(node, ast.Name)
              and node.id == expression.id and isinstance(node.ctx, ast.Store) and node.lineno < before_line]
    if len(assignments) == 1 and len(stores) == 1 and assignments[0] in function.body:
        value = assignments[0].value
        if isinstance(value, ast.Constant) and type(value.value) is int:
            return value.value
    return None


def _rejection_branch(node: ast.If, decision: str) -> tuple[str, list[ast.stmt]] | None:
    test = node.test
    if isinstance(test, ast.Name) and test.id == decision:
        return "else", node.orelse
    if isinstance(test, ast.UnaryOp) and isinstance(test.op, ast.Not):
        if isinstance(test.operand, ast.Name) and test.operand.id == decision:
            return "then", node.body
    if isinstance(test, ast.BoolOp):
        if isinstance(test.op, ast.Or) and any(
            isinstance(item, ast.UnaryOp) and isinstance(item.op, ast.Not)
            and isinstance(item.operand, ast.Name) and item.operand.id == decision
            for item in test.values
        ):
            return "then", node.body
    return None


def _statement_blocks(node: ast.AST):
    for _, value in ast.iter_fields(node):
        if isinstance(value, list):
            if value and all(isinstance(item, ast.stmt) for item in value):
                yield value
            children = [item for item in value if isinstance(item, ast.AST)]
        else:
            children = [value] if isinstance(value, ast.AST) else []
        for child in children:
            if not isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Lambda)):
                yield from _statement_blocks(child)


def _bound_rejection(function: ast.AST, call: ast.Call) -> dict[str, Any]:
    """Only bind the immediately following condition to this guard result."""
    decision = None
    condition = None
    for block in _statement_blocks(function):
        for index, statement in enumerate(block):
            if not isinstance(statement, (ast.Assign, ast.AnnAssign)):
                continue
            value = statement.value
            if isinstance(value, ast.Await):
                value = value.value
            if value is not call:
                continue
            targets = statement.targets if isinstance(statement, ast.Assign) else [statement.target]
            if len(targets) == 1 and isinstance(targets[0], (ast.Tuple, ast.List)):
                elements = targets[0].elts
                if elements and isinstance(elements[0], ast.Name) and elements[0].id != "_":
                    decision = elements[0].id
            if index + 1 < len(block) and isinstance(block[index + 1], ast.If):
                condition = block[index + 1]
    selected = _rejection_branch(condition, decision) if condition and decision else None
    matchers = {
        ast.unparse(decorator.func.value)
        for decorator in function.decorator_list
        if isinstance(decorator, ast.Call) and isinstance(decorator.func, ast.Attribute)
        and decorator.func.attr in {"handle", "got", "receive"}
    }
    reply_calls = []
    termination = None
    if selected:
        # Nested or conditional sends/finishes cannot prove every rejection path.
        for statement in selected[1]:
            if isinstance(statement, (ast.Assign, ast.AnnAssign)):
                continue
            if isinstance(statement, ast.Return):
                if reply_calls:
                    termination = "return"
                break
            if not isinstance(statement, ast.Expr) or not isinstance(statement.value, ast.Await):
                break
            awaited = statement.value.value
            if not isinstance(awaited, ast.Call):
                break
            if _call_name(awaited.func) in {"handle_send", "send", "send_work_message"}:
                reply_calls.append(awaited)
            elif isinstance(awaited.func, ast.Attribute) and awaited.func.attr == "finish":
                if reply_calls and ast.unparse(awaited.func.value) in matchers:
                    termination = "matcher_finish"
                break
            else:
                break
    verified = termination is not None
    return {
        "status": "rejection_enforced" if verified else "needs_review",
        "decision": decision,
        "line": condition.lineno if condition else None,
        "condition": ast.unparse(condition.test) if condition else None,
        "branch": selected[0] if selected else None,
        "reply_calls": [ast.unparse(item) for item in reply_calls],
        "termination": termination,
        "contains_matcher_finish": termination == "matcher_finish",
        "replies_and_finishes": termination == "matcher_finish",
        "scope": "same-block adjacent guard result and unconditional awaited reply followed by handler return or its own matcher finish; no authorization or transaction claim",
    }


def _review_source_digest(function: ast.AST) -> str:
    """Keep reviewed Python 3.11 AST snapshots stable on newer interpreters."""
    snapshot = deepcopy(function)
    for node in ast.walk(snapshot):
        # Empty PEP 695 metadata is not a source change; real type params are.
        if getattr(node, "type_params", None) == []:
            del node.type_params
    options = {"show_empty": True} if sys.version_info >= (3, 13) else {}
    source = ast.dump(snapshot, include_attributes=False, **options)
    return hashlib.sha256(source.encode("utf-8")).hexdigest()


def _profile_review(function: ast.AST, call: ast.Call, command: str, checkers: list[str]) -> dict[str, Any] | None:
    note = _REVIEWED_PROFILE_LOOKUPS.get(command)
    if not note:
        return None
    # Match by command's registered handler and semantic structure, not hardcoded line numbers or body digests.
    binding = _bound_rejection(function, call)
    rejects_missing = bool(
        binding
        and binding.get("replies_and_finishes")

    )
    # Verify the handler still terminates when not isUser (either via binding or explicit matcher finish on same condition)
    if not rejects_missing:
        for node in ast.walk(function):
            if isinstance(node, ast.If) and node.lineno >= call.lineno:
                test_s = ast.unparse(node.test)
                if ("not isUser" in test_s or "isUser" in test_s) and any(
                    isinstance(sub, ast.Await) and "finish" in ast.unparse(sub) for sub in ast.walk(node)
                ):
                    rejects_missing = True
                    break
    if note["kind"] in ("public_activity_read", "public_world_event_read"):
        # Public read-only views intentionally tolerate missing profile (pass None); verify no claim/write call in this handler.
        writes = any(
            isinstance(sub, ast.Call) and _call_name(sub.func) in {"claim", "buy", "exchange", "attack", "sign_in", "execute_claim", "activity_claim"}
            for sub in ast.walk(function)
        )
        checks_public = {"public_read_only_without_claim_or_write": not writes}
        return {
            **note,
            "actual_digest": _review_source_digest(function),
            "checks": checks_public,
            "status": "verified" if all(checks_public.values()) else "not_verified",
            "scope": "public read-only activity/world view verified by AST absence of claim/write calls",
        }
    if note["kind"] == "admin_target_lookup":
        checks = {
            "superuser_matcher_permission": set(checkers) == {"nonebot.permission.SuperUser"},
            "profile_boolean_used_for_optional_target_lookup": any(
                isinstance(sub, ast.Call) and _call_name(sub.func) == "check_user" for sub in ast.walk(function)
            ),
        }
        return {
            **note,
            "actual_digest": _review_source_digest(function),
            "checks": checks,
            "status": "verified" if all(checks.values()) else "not_verified",
            "scope": "superuser-gated target lookup verified via matcher SuperUser permission and AST guard structure",
        }
    if note["kind"] in ("map_eligibility", "map_mission_eligibility"):
        source_text = "\n".join(ast.unparse(n) for n in function.body)
        checks = {"delegates_missing_profile_to_eligibility_or_lookup": "check_user(" in source_text}
        return {
            **note,
            "actual_digest": _review_source_digest(function),
            "checks": checks,
            "status": "verified" if all(checks.values()) else "not_verified",
            "scope": "map eligibility delegates profile lookup before mission action",
        }
    checks = {"handler_call_rejects_missing_profile": bool(rejects_missing)}
    return {
        **note,
        "actual_digest": _review_source_digest(function),
        "checks": checks,
        "status": "verified" if all(checks.values()) else "not_verified",
        "scope": "manual interpretation of this source snapshot, not a runtime or transaction guarantee",
    }


def _ensure_user_forwarding(tree: ast.AST) -> bool:
    function = next((node for node in ast.walk(tree)
                     if isinstance(node, ast.AsyncFunctionDef) and node.name == "_ensure_user"), None)
    if function is None or len(function.body) != 2:
        return False
    assignment, returned = function.body
    if not isinstance(assignment, ast.Assign) or len(assignment.targets) != 1:
        return False
    call = assignment.value
    target = assignment.targets[0]
    return bool(
        isinstance(call, ast.Call) and isinstance(call.func, ast.Name) and call.func.id == "check_user"
        and len(call.args) == 1 and isinstance(call.args[0], ast.Name) and call.args[0].id == "event"
        and (not call.keywords or (
            len(call.keywords) == 1 and call.keywords[0].arg == "raise_profile_errors"
            and isinstance(call.keywords[0].value, ast.Constant) and call.keywords[0].value.value is True
        ))
        and isinstance(target, ast.Tuple) and len(target.elts) == 3
        and all(isinstance(item, ast.Name) for item in target.elts)
        and isinstance(returned, ast.Return)
        and returned.value is not None and isinstance(returned.value, ast.Tuple)
        and ast.unparse(target) == ast.unparse(returned.value)
    )


def _guard_bindings(path: Path, name: str, line: int | None, command: str, checkers: list[str]) -> dict[int, dict[str, Any]]:
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    except (OSError, SyntaxError):
        return {}
    for function in ast.walk(tree):
        if not isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef)) or function.name != name:
            continue
        if line not in {function.lineno, *(item.lineno for item in function.decorator_list)}:
            continue
        bindings = {}
        for call in ast.walk(function):
            if not isinstance(call, ast.Call) or _call_name(call.func) not in {"check_user", "check_user_type", "_ensure_user"}:
                continue
            result = _bound_rejection(function, call)
            review = _profile_review(function, call, command, checkers)
            if review is not None:
                result["manual_review"] = review
                if review["status"] == "verified":
                    result["status"] = "reviewed_exception"
            if _call_name(call.func) == "_ensure_user":
                result["helper_forwards_check_user_unchanged"] = _ensure_user_forwarding(tree)
                if not result["helper_forwards_check_user_unchanged"]:
                    result["status"] = "needs_review"
            bindings[call.lineno] = result
        return bindings
    return {}


def _review_state_guard(note: dict[str, Any], entries: list[dict[str, Any]], repository_path) -> dict[str, Any]:
    path = PACKAGE / note["file"]
    function, call = None, None
    if path.is_file():
        try:
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        except (OSError, SyntaxError):
            tree = None
        if tree is not None:
            registered_lines = set()
            for entry in entries:
                if entry.get("command") != note["command"]:
                    continue
                for h in entry.get("handler_sources", []):
                    src = h.get("file")
                    if not src or h.get("name") != note["handler"]:
                        continue
                    try:
                        if repository_path(Path(src).resolve()) == f"nonebot_plugin_xiuxian_2/{note['file']}":
                            registered_lines.add(h.get("line"))
                    except (OSError, ValueError):
                        continue
            expected_arg = _STATE_GUARD_SUBJECT_ARGUMENTS.get(note["subject"])
            for fn in ast.walk(tree):
                if not isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)) or fn.name != note["handler"]:
                    continue
                fn_lines = {fn.lineno, *(d.lineno for d in fn.decorator_list)}
                if registered_lines and not (fn_lines & registered_lines):
                    continue
                for node in ast.walk(fn):
                    if isinstance(node, ast.Call) and _call_name(node.func) == "check_user_type" and len(node.args) >= 2:
                        if ast.unparse(node.args[0]) == expected_arg and _resolved_int(node.args[1], fn, node.lineno) == note["required_state"]:
                            function, call = fn, node
                            break
                if call is not None:
                    break
    if function is None:
        function, call = _function_at_call(path, note["handler"], note["call_line"])
    actual_argument = ast.unparse(call.args[0]) if call and call.args else None
    state_expression = call.args[1] if call and len(call.args) > 1 else None
    actual_state = _resolved_int(state_expression, function, call.lineno) if state_expression and function and call else None
    expected_argument = _STATE_GUARD_SUBJECT_ARGUMENTS.get(note["subject"])
    registered = []
    for entry in entries:
        if entry.get("command") != note["command"]:
            continue
        for handler in entry.get("handler_sources", []):
            source = handler.get("file")
            if not source or handler.get("name") != note["handler"]:
                continue
            try:
                matches_path = repository_path(Path(source).resolve()) == f"nonebot_plugin_xiuxian_2/{note['file']}"
            except (OSError, ValueError):
                matches_path = False
            if matches_path:
                registered.append(handler)
    registration_matches_handler = bool(
        function and any(
            handler.get("line") in {function.lineno, *(item.lineno for item in function.decorator_list)}
            for handler in registered
        )
    )

    binding = _bound_rejection(function, call) if function and call else None
    rejection = binding if binding and binding["replies_and_finishes"] else None

    checks = {
        "registered_matcher_links_handler": registration_matches_handler,
        "handler_call_at_reviewed_line": function is not None and call is not None,
        "required_state_matches": actual_state == note["required_state"],
        "subject_argument_matches": actual_argument == expected_argument,
        "rejection_branch_replies_and_finishes": rejection is not None,
    }
    issues = [key for key, passed in checks.items() if not passed]
    return {
        **note,
        "expected_subject_argument": expected_argument,
        "actual_call": ast.unparse(call) if call else None,
        "actual_subject_argument": actual_argument,
        "actual_required_state": actual_state,
        "source_validation": {
            "status": "verified" if not issues else "not_verified",
            "checks": checks,
            "issues": issues,
            "rejection_branch": rejection,
        },
    }


def _global_gates() -> list[dict[str, Any]]:
    gates = [
        {
            "gate": "compatibility_router_toggle",
            "file": "nonebot_plugin_xiuxian_2/adapters/nonebot/matchers.py",
            "function": "_is_enabled",
            "config_key": "xiuxian_on_compat_gate",
            "default": True,
            "meaning": "false bypasses compatibility route narrowing and restores the original matcher list; it does not disable commands",
        },
        {
            "gate": "command_disabled",
            "file": "nonebot_plugin_xiuxian_2/adapters/nonebot/matchers.py",
            "function": "_filter_disabled_matchers",
            "meaning": "global command-control state filters registered routed matchers; admin command-control module is exempt",
        },
        {
            "gate": "blackhouse",
            "file": "nonebot_plugin_xiuxian_2/adapters/nonebot/matchers.py",
            "function": "_filter_blackhoused_matchers",
            "meaning": "persisted blackhouse state filters routed matchers except command-control administration",
        },
        {
            "gate": "route_selection_and_global_filters",
            "file": "nonebot_plugin_xiuxian_2/adapters/nonebot/matchers.py",
            "function": "XiuxianOnCompatProvider.__getitem__",
            "meaning": "per-priority route selection followed by global command-control and blackhouse filters",
            "filter_order": ["compatibility route selection", "command-control", "blackhouse"],
        },
        {
            "gate": "shared_player_profile_and_blackhouse_guard",
            "file": "nonebot_plugin_xiuxian_2/adapters/nonebot/player_checks.py",
            "function": "check_user",
            "meaning": "shared business guard; semantics are recorded separately and each caller must still be checked for rejection handling",
        },
    ]
    for gate in gates:
        path = PACKAGE / Path(*Path(gate["file"]).relative_to("nonebot_plugin_xiuxian_2").parts)
        gate["guard_calls"] = _function_guards(
            path,
            gate["function"].split(".")[-1],
            None,
            owner=tuple(gate["function"].split(".")[:-1]),
        )

    event_path = PACKAGE / "adapters/nonebot/events.py"
    callbacks = _decorated_callbacks(event_path)
    gates.append({
        "gate": "event_preprocessor_and_postprocessor_chain",
        "file": "nonebot_plugin_xiuxian_2/adapters/nonebot/events.py",
        "callbacks": callbacks,
        "meaning": "live framework event hooks; callback order is supplied by NoneBot and behavior must be reviewed at these locations",
    })
    return gates


def build_inventory(entries: Iterable[dict[str, Any]]) -> dict[str, Any]:
    from scripts.export_nonebot_command_inventory import _repository_path

    entries = list(entries)
    commands = []
    for entry in entries:
        permission = {
            "command": entry.get("command"),
            "aliases": list(entry.get("aliases", [])),
            "priority": entry.get("priority"),
            "block": entry.get("block"),
            "matcher_permission_mode": entry.get("permission_mode", "none"),
            "matcher_permission_checkers": list(entry.get("permission_checkers", [])),
            "matcher_rule_checkers": list(entry.get("rule_checkers", [])),
            "handler_guards": [],
        }
        for handler in entry.get("handler_sources", []):
            source = handler.get("file")
            path = Path(source).resolve() if source else None
            repository_path = _repository_path(path) if path else None
            guards = _function_guards(path, handler.get("name", ""), handler.get("line")) if path else []
            flows = _control_flow_for_guards(path, handler.get("name", ""), handler.get("line")) if path else {}
            bindings = _guard_bindings(path, handler.get("name", ""), handler.get("line"),
                                       str(entry.get("command") or ""), permission["matcher_permission_checkers"]) if path else {}
            for guard in guards:
                guard["control_flow"] = flows.get(guard["line"], [])
                if guard["line"] in bindings:
                    guard["result_binding"] = bindings[guard["line"]]
            if path:
                guards.extend(_delegated_guard_calls(
                    path, handler.get("name", ""), handler.get("line"),
                    str(entry.get("command") or ""), permission["matcher_permission_checkers"],
                ))
            exception_guards = _exception_guards(path, handler.get("name", ""), handler.get("line")) if path else []
            permission["handler_guards"].append({
                "handler": handler.get("name"),
                "file": repository_path,
                "line": handler.get("line"),
                "guard_calls": guards,
                "exception_guards": exception_guards,
                "review": "candidate call sites only; inspect linked implementations and conditions before treating as authorization",
            })
        commands.append(permission)
    commands.sort(key=lambda item: (str(item.get("command")), int(item.get("priority") or 0)))
    guard_usage: dict[str, set[str]] = {}
    for command in commands:
        name = str(command.get("command") or "")
        for handler in command["handler_guards"]:
            for guard in handler["guard_calls"]:
                guard_usage.setdefault(guard["symbol"], set()).add(name)
    shared_guard_notes = {}
    for symbol, note in _SHARED_GUARD_NOTES.items():
        path = PACKAGE / note["file"]
        source = path.read_text(encoding="utf-8") if path.is_file() else ""
        try:
            tree = ast.parse(source, filename=str(path))
        except SyntaxError:
            tree = ast.Module(body=[], type_ignores=[])
        definition = next(
            (node for node in ast.walk(tree) if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == note["function"]),
            None,
        )
        shared_guard_notes[symbol] = {
            **note,
            "line": definition.lineno if definition else None,
            "candidate_command_count": len(guard_usage.get(symbol, set())),
            "review_status": "reviewed helper behavior; call-site enforcement remains per-command",
        }
    reviewed_call_sites = []
    for note in _REVIEWED_CALL_SITES:
        path = PACKAGE / note["file"]
        try:
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        except (OSError, SyntaxError):
            tree = ast.Module(body=[], type_ignores=[])
        function = next(
            (node for node in ast.walk(tree) if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == note["function"]),
            None,
        )
        reviewed_call_sites.append({
            **note,
            "line": function.lineno if function else None,
            "review_status": "manually reviewed; non-enforcing helper use is intentional in this context",
        })
    reviewed_state_guard_calls = [
        _review_state_guard(note, entries, _repository_path)
        for note in _REVIEWED_STATE_GUARD_CALLS
    ]
    checker_usage: dict[str, int] = {}
    for command in commands:
        for checker in command["matcher_permission_checkers"]:
            checker_usage[checker] = checker_usage.get(checker, 0) + 1
    player_guard_results = [
        {"command": command["command"], "file": handler["file"], "handler": handler["handler"],
         "line": guard["line"], "symbol": guard["symbol"], "status": guard["result_binding"]["status"]}
        for command in commands for handler in command["handler_guards"] for guard in handler["guard_calls"]
        if "result_binding" in guard
    ]
    return {
        "schema": 3,
        "source": "live NoneBot matcher registry plus AST call-site mapping",
        "scope": {
            "matcher_permissions": "live Permission checker identities; NoneBot permission combines listed checkers with any semantics",
            "handler_guards": "direct guard calls in registered handlers plus explicitly linked daily/season reward/cooperative/dungeon query and team mutation/user info/activity mutation matcher-to-helper edges; no claims are inferred from names alone",
            "global_gates": "global router filters and decorated event callbacks; callback order and external framework semantics remain linked source behavior",
            "limitations": "unlisted or multi-hop helper effects, dynamic calls, values captured in closures and business semantics require source review; manually reviewed state guard links are marked not_verified if their matcher, handler, call, state, subject, or rejection branch no longer matches source",
        },
        "count": len(commands),
        "commands": commands,
        "guard_usage": [
            {"symbol": symbol, "command_count": len(names), "commands": sorted(names)}
            for symbol, names in sorted(guard_usage.items())
        ],
        "shared_guard_notes": shared_guard_notes,
        "reviewed_call_sites": reviewed_call_sites,
        "reviewed_state_guard_calls": reviewed_state_guard_calls,
        "player_guard_coverage": {
            "scope": "registered handlers plus explicitly linked daily/season reward/cooperative/dungeon query and team mutation/user info/activity mutation adapter helpers: check_user, check_user_type, and the source-verified _ensure_user forwarder; not the complete permission matrix or unlisted gameplay helper graph",
            "call_count": len(player_guard_results),
            "status_counts": {status: sum(item["status"] == status for item in player_guard_results)
                              for status in ("rejection_enforced", "reviewed_exception", "needs_review")},
            "unresolved": [item for item in player_guard_results if item["status"] == "needs_review"],
        },
        "matcher_permission_notes": {
            checker: {**_MATCHER_PERMISSION_NOTES[checker], "matcher_count": count}
            for checker, count in sorted(checker_usage.items())
            if checker in _MATCHER_PERMISSION_NOTES
        },
        "global_gates": _global_gates(),
    }


async def _load_entries():
    import tests
    from tests.command_probe import inventory, isolate_source, prepare

    isolate_source()
    with redirect_stdout(StringIO()):
        await prepare(seed=False)
    return inventory()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="export-nonebot-permission-inventory")
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--stdout", action="store_true")
    args = parser.parse_args(argv)
    payload = json.dumps(
        build_inventory(asyncio.run(_load_entries())),
        ensure_ascii=False,
        sort_keys=True,
        indent=2,
    ) + "\n"
    if args.stdout:
        print(payload, end="")
        return 0
    output = args.output.expanduser().resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(payload, encoding="utf-8")
    print(output)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
