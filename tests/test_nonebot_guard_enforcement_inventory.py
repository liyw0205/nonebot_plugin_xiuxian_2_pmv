import ast
import hashlib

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
    ("    ok, user, message = check_user(event)\n    return True, user, message\n", False),
    ("    ok, user, message = check_user(event)\n    user = other_user\n    return ok, user, message\n", False),
])
def test_activity_forwarder_must_preserve_the_entire_guard_result(body, expected):
    tree = ast.parse("async def _ensure_user(event):\n" + body)
    assert exporter._ensure_user_forwarding(tree) is expected


@pytest.mark.parametrize("changed_source,checkers,expected", [
    (False, ["nonebot.permission.SuperUser"], "verified"),
    (True, ["nonebot.permission.SuperUser"], "not_verified"),
    (False, [], "not_verified"),
    (False, ["nonebot.permission.SuperUser", "public_checker"], "not_verified"),
])
def test_manual_review_is_invalidated_by_source_or_permission_drift(monkeypatch, changed_source, checkers, expected):
    function = ast.parse("async def handler(event):\n    _, user, _ = check_user(event)\n    return user\n").body[0]
    call = function.body[0].value
    digest = hashlib.sha256(ast.dump(function, include_attributes=False).encode("utf-8")).hexdigest()
    monkeypatch.setattr(exporter, "_REVIEWED_PROFILE_LOOKUPS", {
        "test_command": {"line": call.lineno, "digest": digest, "kind": "admin_target_lookup"},
    })
    if changed_source:
        function.body[-1].value = ast.Constant(value=None)
    result = exporter._profile_review(function, call, "test_command", checkers)
    assert result["status"] == expected
