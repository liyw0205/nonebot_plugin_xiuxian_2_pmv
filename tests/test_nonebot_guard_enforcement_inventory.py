import ast
import hashlib
import sys

import pytest

from scripts import export_nonebot_permission_inventory as exporter
from scripts.export_nonebot_permission_inventory import _bound_rejection, _resolved_int


def binding(body, symbol="check_user"):
    tree = ast.parse("@matcher.handle()\nasync def handler(event):\n" + body)
    function = tree.body[0]
    call = next(node for node in ast.walk(function)
                if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
                and node.func.id == symbol)
    return _bound_rejection(function, call)


@pytest.mark.parametrize("guard,exit_statement,termination", [
    ("check_user(event)", "await matcher.finish()", "matcher_finish"),
    ("await _ensure_user(event)", "return", "return"),
    ("check_user_type(user_id, 0)", "await matcher.finish()", "matcher_finish"),
])
def test_guard_reply_and_exit_bind_to_the_same_assignment(guard, exit_statement, termination):
    symbol = "_ensure_user" if "_ensure_user" in guard else guard.split("(")[0]
    result = binding(
        f"    ok, message = {guard}\n"
        "    if not ok:\n"
        "        await handle_send(bot, event, message)\n"
        f"        {exit_statement}\n",
        symbol,
    )
    assert result["status"] == "rejection_enforced"
    assert result["termination"] == termination
    assert result["line"] == 4


@pytest.mark.parametrize("body", [
    "    ok, message = previous_guard(event)\n"
    "    if not ok:\n"
    "        await handle_send(bot, event, message)\n"
    "        await matcher.finish()\n"
    "    ok, message = check_user(event)\n"
    "    apply_business_write()\n",
    "    ok, message = check_user(event)\n"
    "    ok = True\n"
    "    if not ok:\n"
    "        await handle_send(bot, event, message)\n"
    "        await matcher.finish()\n",
    "    ok, message = check_user(event)\n"
    "    if not ok:\n"
    "        if other_condition:\n"
    "            await handle_send(bot, event, message)\n"
    "            await matcher.finish()\n",
    "    ok, message = check_user(event)\n"
    "    if not ok:\n"
    "        await handle_send(bot, event, message)\n"
    "        await other_matcher.finish()\n",
    "    ok, message = check_user(event)\n"
    "    if not ok:\n"
    "        handle_send(bot, event, message)\n"
    "        await matcher.finish()\n",
    "    ok, message = check_user(event)\n"
    "    if not ok:\n"
    "        await matcher.finish()\n"
    "        await handle_send(bot, event, message)\n",
])
def test_unrelated_or_conditional_exits_are_not_guard_enforcement(body):
    assert binding(body)["status"] == "needs_review"


def test_later_reassignment_does_not_erase_an_already_bound_rejection():
    result = binding("    ok, message = check_user(event)\n"
                     "    if not ok:\n"
                     "        await handle_send(bot, event, message)\n"
                     "        return\n"
                     "    ok, message = other_guard(event)\n")
    assert result["status"] == "rejection_enforced"


@pytest.mark.parametrize("assignments,expected", [
    ("    state = 5\n", 5),
    ("    state = 5\n    state = dynamic_state()\n", None),
    ("    state = 5\n    state += 1\n", None),
    ("    if condition:\n        state = 5\n", None),
    ("    state = True\n", None),
])
def test_required_state_is_not_inferred_from_stale_or_conditional_constants(assignments, expected):
    function = ast.parse("def handler():\n" + assignments + "    check_user_type(user_id, state)\n").body[0]
    call = function.body[-1].value
    assert _resolved_int(call.args[1], function, call.lineno) == expected


@pytest.mark.parametrize("body,expected", [
    ("    ok, user, message = check_user(event)\n    return ok, user, message\n", True),
    ("    ok, user, message = check_user(event, raise_profile_errors=True)\n    return ok, user, message\n", True),
    ("    ok, user, message = check_user(event, raise_profile_errors=dynamic)\n    return ok, user, message\n", False),
    ("    ok, user, message = check_user(event)\n    return True, user, message\n", False),
    ("    ok, user, message = check_user(event)\n    user = other_user\n    return ok, user, message\n", False),
])
def test_activity_forwarder_must_preserve_the_entire_guard_result(body, expected):
    tree = ast.parse("async def _ensure_user(event):\n" + body)
    assert exporter._ensure_user_forwarding(tree) is expected


@pytest.mark.parametrize("name", (
    "activity_lottery", "activity_community_claim", "activity_stage_claim", "activity_claim",
    "activity_task_claim", "activity_pass_claim", "activity_sign", "activity_rank_claim",
    "activity_exchange", "activity_synthesis", "activity_buy", "activity_boss_attack", "activity_boss_claim",
))
def test_activity_mutations_link_player_guard_to_the_actual_helper(name):
    path = exporter.PACKAGE / "adapters/nonebot/activity_mutations.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    handler = next(node for node in tree.body if isinstance(node, ast.AsyncFunctionDef) and node.name == name)
    calls = exporter._delegated_guard_calls(path, name, handler.lineno, "活动写入", [])
    assert len(calls) == 1
    assert calls[0]["delegated_via"] == "_execute_player"
    assert calls[0]["result_binding"]["status"] == "rejection_enforced"
    assert calls[0]["result_binding"]["helper_forwards_check_user_unchanged"]


def test_daily_adapter_links_user_guard_through_shared_execute_helper():
    path = exporter.PACKAGE / "adapters/nonebot/daily.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    handler = next(node for node in tree.body if isinstance(node, ast.AsyncFunctionDef) and node.name == "claim_")
    calls = exporter._delegated_guard_calls(path, handler.name, handler.lineno, "修行领取", [])

    assert len(calls) == 1
    assert calls[0]["symbol"] == "check_user"
    assert calls[0]["delegated_via"] == "execute"
    assert calls[0]["result_binding"]["status"] == "rejection_enforced"
    assert calls[0]["result_binding"]["termination"] == "return"
    help_handler = next(node for node in tree.body if isinstance(node, ast.AsyncFunctionDef) and node.name == "help_")
    assert exporter._delegated_guard_calls(path, help_handler.name, help_handler.lineno, "修行帮助", []) == []


def test_bank_adapter_links_player_guard_through_shared_execute_helper():
    path = exporter.PACKAGE / "adapters/nonebot/bank.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    handler = next(node for node in tree.body if isinstance(node, ast.AsyncFunctionDef) and node.name == "bank_")
    calls = exporter._delegated_guard_calls(path, handler.name, handler.lineno, "灵庄", [])

    assert len(calls) == 1
    assert calls[0]["symbol"] == "check_user"
    assert calls[0]["delegated_via"] == "execute"
    assert calls[0]["result_binding"]["status"] == "rejection_enforced"
    assert calls[0]["result_binding"]["termination"] == "return"


@pytest.mark.parametrize("name,command", (
    ("status_", "赛季奖励"), ("claim_", "领取赛季奖励"),
    ("history_", "赛季记录"), ("snapshot_", "赛季历史"),
))
def test_season_reward_adapter_links_shared_player_rejection(name, command):
    path = exporter.PACKAGE / "adapters/nonebot/season_rewards.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    handler = next(node for node in tree.body if isinstance(node, ast.AsyncFunctionDef) and node.name == name)
    calls = exporter._delegated_guard_calls(path, name, handler.lineno, command, [])

    assert len(calls) == 1
    assert calls[0]["symbol"] == "check_user"
    assert calls[0]["delegated_via"] == "execute"
    assert calls[0]["result_binding"]["status"] == "rejection_enforced"
    assert calls[0]["result_binding"]["termination"] == "return"


@pytest.mark.parametrize("name,command", (("trial_", "仙途共闯"), ("withdraw_", "退出共闯")))
def test_cooperative_adapter_links_player_rejection_but_keeps_help_public(name, command):
    path = exporter.PACKAGE / "adapters/nonebot/cooperative.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    handler = next(node for node in tree.body if isinstance(node, ast.AsyncFunctionDef) and node.name == name)
    calls = exporter._delegated_guard_calls(path, name, handler.lineno, command, [])

    assert len(calls) == 1
    assert calls[0]["symbol"] == "check_user"
    assert calls[0]["delegated_via"] == "execute"
    assert calls[0]["result_binding"]["status"] == "rejection_enforced"
    assert calls[0]["result_binding"]["termination"] == "return"
    help_handler = next(node for node in tree.body if isinstance(node, ast.AsyncFunctionDef) and node.name == "help_")
    assert exporter._delegated_guard_calls(path, "help_", help_handler.lineno, "仙途共闯帮助", []) == []


@pytest.mark.parametrize("name,command", (
    ("view_team_handler", "查看队伍"), ("handle_dungeon_status", "我的副本状态"),
    ("dungeon_explore_history_", "我的副本记录"),
))
def test_dungeon_query_adapter_links_only_player_queries(name, command):
    path = exporter.PACKAGE / "adapters/nonebot/dungeon_queries.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    handler = next(node for node in tree.body if isinstance(node, ast.AsyncFunctionDef) and node.name == name)
    calls = exporter._delegated_guard_calls(path, name, handler.lineno, command, [])
    assert len(calls) == 1
    assert calls[0]["delegated_via"] == "execute_player"
    assert calls[0]["result_binding"]["status"] == "rejection_enforced"
    assert calls[0]["result_binding"]["termination"] == "return"
    for public in ("handle_dungeon_info", "handle_dungeon_shop", "help_team_cmd_", "help_dungeon_cmd_"):
        handler = next(node for node in tree.body if isinstance(node, ast.AsyncFunctionDef) and node.name == public)
        assert exporter._delegated_guard_calls(path, public, handler.lineno, command, []) == []


@pytest.mark.parametrize("name,command", (
    ("create_team_handler", "创建队伍"), ("invite_team_handler", "邀请组队"),
    ("agree_team_handler", "同意组队"), ("reject_team_handler", "拒绝组队"),
    ("leave_team_handler", "离开队伍"), ("kick_team_handler", "踢出队伍"),
    ("disband_team_handler", "解散队伍"), ("transfer_team_handler", "转移队长"),
))
def test_dungeon_team_mutations_link_profile_rejection(name, command):
    path = exporter.PACKAGE / "adapters/nonebot/dungeon_team_mutations.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    handler = next(node for node in tree.body if isinstance(node, ast.AsyncFunctionDef) and node.name == name)
    calls = exporter._delegated_guard_calls(path, name, handler.lineno, command, [])
    assert len(calls) == 1
    assert calls[0]["symbol"] == "check_user"
    assert calls[0]["delegated_via"] == "execute_player"
    assert calls[0]["result_binding"]["status"] == "rejection_enforced"
    assert calls[0]["result_binding"]["termination"] == "return"


@pytest.mark.parametrize("name,command", (("xiuxian_message_", "我的修仙信息"), ("xiuxian_message_img_", "我的修仙信息图片版")))
def test_user_info_adapter_links_shared_profile_rejection(name, command):
    path = exporter.PACKAGE / "adapters/nonebot/user_info.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    handler = next(node for node in tree.body if isinstance(node, ast.AsyncFunctionDef) and node.name == name)
    calls = exporter._delegated_guard_calls(path, name, handler.lineno, command, [])
    assert len(calls) == 1
    assert calls[0]["delegated_via"] == "execute"
    assert calls[0]["symbol"] == "check_user"
    assert calls[0]["result_binding"]["status"] == "rejection_enforced"
    assert calls[0]["result_binding"]["termination"] == "return"


@pytest.mark.parametrize("changed_source,checkers,expected", [
    (False, ["nonebot.permission.SuperUser"], "verified"),
    (True, ["nonebot.permission.SuperUser"], "not_verified"),
    (False, [], "not_verified"),
    (False, ["nonebot.permission.SuperUser", "public_checker"], "not_verified"),
])
def test_manual_review_is_invalidated_by_source_or_permission_drift(monkeypatch, changed_source, checkers, expected):
    function = ast.parse("async def handler(event):\n    _, user, _ = check_user(event)\n    return user\n").body[0]
    call = function.body[0].value
    digest = exporter._review_source_digest(function)
    monkeypatch.setattr(exporter, "_REVIEWED_PROFILE_LOOKUPS", {
        "test_command": {"line": call.lineno, "digest": digest, "kind": "admin_target_lookup"},
    })
    if changed_source:
        function.body[-1].value = ast.Constant(value=None)
    result = exporter._profile_review(function, call, "test_command", checkers)
    assert result["status"] == expected


def test_review_digest_preserves_python311_snapshot_without_mutating_ast():
    function = ast.parse("async def handler(event):\n    return event\n").body[0]
    before = ast.dump(function, include_attributes=True)
    python311_snapshot = (
        "AsyncFunctionDef(name='handler', args=arguments(posonlyargs=[], "
        "args=[arg(arg='event')], kwonlyargs=[], kw_defaults=[], defaults=[]), "
        "body=[Return(value=Name(id='event', ctx=Load()))], decorator_list=[])"
    )
    assert exporter._review_source_digest(function) == hashlib.sha256(python311_snapshot.encode("utf-8")).hexdigest()
    assert ast.dump(function, include_attributes=True) == before


@pytest.mark.parametrize("name,command", (
    ("center_", "活动中心"), ("stage_", "活动阶段"), ("rewards_", "活动奖励"),
    ("tasks_", "活动任务"), ("gameplay_", "活动玩法"), ("rank_", "活动排行"),
    ("community_", "活动共建"),
))
def test_activity_public_review_binds_real_handler_and_delegated_sources(name, command, monkeypatch, tmp_path):
    path = exporter.PACKAGE / "adapters/nonebot/activity_queries.py"
    handler = next(node for node in ast.parse(path.read_text(encoding="utf-8")).body
                   if isinstance(node, ast.AsyncFunctionDef) and node.name == name)
    call = next(node for node in ast.walk(handler) if isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name) and node.func.id == "check_user")
    result = exporter._profile_review(handler, call, command, [])
    assert result["status"] == "verified" and len(result["checks"]) == 3
    assert set(result["dependencies"]) == {
        "adapters/nonebot/activity_queries.py", "features/activity/query_command_service.py",
    }
    monkeypatch.setattr(exporter, "PACKAGE", tmp_path)
    result = exporter._profile_review(handler, call, command, [])
    assert result["status"] == "not_verified"
    assert result["checks"]["handler_source_matches_review"]
    assert not any(value for key, value in result["checks"].items() if key.startswith("dependency_"))


@pytest.mark.parametrize("name", ("info_", "pass_", "bag_", "points_", "shop_"))
def test_activity_player_query_direct_guard_rejects_before_service(name):
    path = exporter.PACKAGE / "adapters/nonebot/activity_queries.py"
    handler = next(node for node in ast.parse(path.read_text(encoding="utf-8")).body
                   if isinstance(node, ast.AsyncFunctionDef) and node.name == name)
    call = next(node for node in ast.walk(handler) if isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name) and node.func.id == "check_user")
    result = exporter._bound_rejection(handler, call)
    assert result["status"] == "rejection_enforced" and result["termination"] == "return"


def test_dependency_review_rejects_changed_and_missing_source(monkeypatch, tmp_path):
    function = ast.parse("async def handler(event):\n    _, user, _ = check_user(event)\n    return user\n").body[0]
    source = tmp_path / "service.py"
    monkeypatch.setattr(exporter, "PACKAGE", tmp_path)
    monkeypatch.setattr(exporter, "_REVIEWED_PROFILE_LOOKUPS", {
        "query": {"line": function.body[0].value.lineno, "digest": exporter._review_source_digest(function),
                  "kind": "public_activity_read", "dependencies": {"service.py": hashlib.sha256(b"reviewed").hexdigest()}},
    })
    # Generated fixtures only; production sources stay untouched.
    for content, expected in ((b"reviewed", "verified"), (b"changed", "not_verified")):
        source.write_bytes(content)
        assert exporter._profile_review(function, function.body[0].value, "query", [])["status"] == expected
    source.unlink()
    assert exporter._profile_review(function, function.body[0].value, "query", [])["status"] == "not_verified"


@pytest.mark.skipif(sys.version_info < (3, 12), reason="PEP 695 syntax starts in Python 3.12")
def test_review_digest_does_not_ignore_real_type_parameters():
    plain = ast.parse("async def handler(event):\n    return event\n").body[0]
    generic = ast.parse("async def handler[T](event):\n    return event\n").body[0]
    assert exporter._review_source_digest(plain) != exporter._review_source_digest(generic)


def test_review_digest_keeps_nested_empty_fields_and_semantic_changes():
    tree = ast.parse("def outer():\n    class Inner:\n        def method(self):\n            return None\n    return Inner\n")
    expected = (
        "FunctionDef(name='outer', args=arguments(posonlyargs=[], args=[], kwonlyargs=[], kw_defaults=[], defaults=[]), "
        "body=[ClassDef(name='Inner', bases=[], keywords=[], body=[FunctionDef(name='method', "
        "args=arguments(posonlyargs=[], args=[arg(arg='self')], kwonlyargs=[], kw_defaults=[], defaults=[]), "
        "body=[Return(value=Constant(value=None))], decorator_list=[])], decorator_list=[]), "
        "Return(value=Name(id='Inner', ctx=Load()))], decorator_list=[])"
    )
    assert exporter._review_source_digest(tree.body[0]) == hashlib.sha256(expected.encode("utf-8")).hexdigest()
    tree.body[0].body[-1].value = ast.Constant(value=False)
    assert exporter._review_source_digest(tree.body[0]) != hashlib.sha256(expected.encode("utf-8")).hexdigest()
