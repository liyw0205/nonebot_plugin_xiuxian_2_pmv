import ast
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from nonebot_plugin_xiuxian_2.core.player_reasons import reason_text
from nonebot_plugin_xiuxian_2.features.dungeon.team_mutation_presenter import TeamMutationPresenter


def result(status, **changes):
    values = {
        "status": status, "team_id": "team-id", "team_name": "测试队", "leader_id": "leader",
        "member_count": 2, "max_members": 4, "invite_id": "invite", "target_id": "target",
        "group_id": "group", "cooldown_seconds": 3661, "cooldown_until": "2026-12-13 12:00:00",
        "new_leader_id": "", "cooldown_members": (), "disbanded": False, "reason": "", "subject": "",
    }
    return SimpleNamespace(**{**values, **changes})


def profiles():
    reader = Mock()
    reader.get_user_info_with_id.side_effect = lambda user_id: {
        "target": {"user_name": "队员"}, "leader": {"user_name": "队长"},
    }.get(user_id)
    return reader


@pytest.mark.parametrize("status", ("applied", "duplicate"))
@pytest.mark.parametrize("action,expected", (
    ("create", "🎉 队伍【测试队】创建成功！\n队伍ID：team-id\n📢 使用【邀请组队 道号】来邀请其他人加入！"),
    ("invite", "📨 已向队员发送组队邀请，等待对方回应..."),
    ("join", "✅ 你已成功加入队伍【测试队】！\n👑 队长：队长\n👥 当前成员：2/4"),
    ("reject", "已拒绝组队邀请。"),
    ("transfer", "👑 队长已成功转移给 队员！"),
))
def test_mutation_success_and_historical_duplicate_keep_exact_output(action, expected, status):
    assert TeamMutationPresenter(profiles()).mutation(action, result(status)) == expected


@pytest.mark.parametrize("action,status,expected", (
    ("create", "group_required", "组队功能只能在群聊中使用！"),
    ("create", "user_missing", "未找到道友数据，创建队伍失败！"),
    ("create", "user_has_team", "你已经在一个队伍中了，请先退出当前队伍！"),
    ("create", "session_active", "副本探索会话进行中，无法创建队伍！"),
    ("invite", "target_missing", "未找到指定的用户，请检查道号或艾特是否正确！"),
    ("invite", "user_missing", "目标用户信息异常，无法发送邀请！"),
    ("invite", "team_disbanded", "你还没有创建或加入任何队伍！"),
    ("invite", "actor_not_leader", "只有队长才能邀请成员！"),
    ("invite", "team_full", "队伍已满，无法邀请新成员！"),
    ("invite", "user_has_team", "队员已有队伍！"),
    ("invite", "invite_pending", "对方已有待处理的组队邀请，请稍后再试！"),
    ("invite", "session_active", "副本探索会话进行中，无法变更队伍！"),
    ("join", "invite_invalid", "没有有效的待处理组队邀请！"),
    ("join", "wrong_group", "此邀请是在群group发出的，请在该群或私聊中进行操作。"),
    ("join", "team_disbanded", "该队伍已解散！"),
    ("join", "user_has_team", "你已经在一个队伍中了，无法接受邀请！"),
    ("join", "team_full", "该队伍已满员！"),
    ("join", "session_active", "副本探索会话进行中，无法变更队伍！"),
    ("reject", "wrong_group", "此邀请是在群group发出的，请在该群或私聊中进行操作。"),
    ("reject", "invite_invalid", "拒绝组队：没有有效的待处理组队邀请。"),
    ("transfer", "team_missing", "你不在任何队伍中！"),
    ("transfer", "actor_not_leader", "只有队长才能转移队长职位！"),
    ("transfer", "self_target", "你已经是队长了，无需转移给自己。"),
    ("transfer", "target_not_member", "只能将队长转移给当前队伍内的成员！"),
    ("transfer", "session_active", "副本探索会话进行中，无法变更队伍！"),
))
def test_legacy_status_replies_remain_action_specific(action, status, expected):
    assert TeamMutationPresenter(profiles()).mutation(action, result(status)) == expected


@pytest.mark.parametrize("seconds,expected", ((5, "5秒"), (65, "1分5秒"), (3661, "1小时1分1秒")))
def test_cooldown_output_retains_seconds_and_target(seconds, expected):
    presenter = TeamMutationPresenter(profiles())
    outcome = result("cooldown_active", cooldown_seconds=seconds)
    assert presenter.mutation("create", outcome) == f"你当前处于组队冷却中，剩余：{expected}，不可创建队伍。"
    assert presenter.mutation("invite", outcome) == f"队员当前处于组队冷却中（剩余{expected}），不可被邀请。"
    assert presenter.mutation("join", outcome) == "你当前处于组队冷却中，无法加入队伍！"


@pytest.mark.parametrize("action,suffix,subject,label,title", (
    ("create", "state_write_rejected", "team-id", "队伍【测试队】", "创建队伍"),
    ("invite", "expiry_write_rejected", "old-invite", "旧邀请【old-invite】", "邀请组队"),
    ("invite", "state_write_rejected", "target", "被邀请者【队员】", "邀请组队"),
    ("join", "invite_write_rejected", "invite", "邀请【invite】", "同意组队"),
    ("join", "cooldown_write_rejected", "target", "入队玩家【队员】", "同意组队"),
    ("join", "members_write_rejected", "team-id", "队伍【测试队】", "同意组队"),
    ("reject", "receipt_write_rejected", "invite", "邀请【invite】", "拒绝组队"),
    ("transfer", "members_write_rejected", "team-id", "队伍【测试队】", "转移队长"),
))
def test_known_mutation_reason_takes_precedence_and_callback_receives_original_result(action, suffix, subject, label, title):
    outcome = result("failed", reason=f"dungeon_team_{action}_{suffix}", subject=subject)
    before = vars(outcome).copy()
    expected = f"{title}：{label}，{reason_text(outcome.reason)}"
    assert TeamMutationPresenter(profiles()).mutation(action, outcome) == expected
    failure = Mock(return_value="host-rendered")
    assert TeamMutationPresenter(profiles(), failure=failure).mutation(action, outcome) == "host-rendered"
    failure.assert_called_once_with(title, outcome, subjects={subject: label})
    assert vars(outcome) == before


@pytest.mark.parametrize("action,prefix,label,title", (
    ("leave", "state", "队伍【测试队】", "离开队伍"),
    ("leave", "cooldown", "离队玩家", "离开队伍"),
    ("leave", "invite", "邀请【subject-id】", "离开队伍"),
    ("kick", "members", "队伍【测试队】", "踢出队伍"),
    ("kick", "cooldown", "被移除队员", "踢出队伍"),
    ("kick", "invite", "邀请【subject-id】", "踢出队伍"),
    ("disband", "receipt", "队伍【测试队】", "解散队伍"),
    ("disband", "cooldown", "队伍成员【subject-id】", "解散队伍"),
    ("disband", "invite", "邀请【subject-id】", "解散队伍"),
))
def test_exit_reason_keeps_member_invite_or_team_subject(action, prefix, label, title):
    outcome = result("failed", reason=f"dungeon_team_{action}_{prefix}_write_rejected", subject="subject-id")
    reader = profiles()
    assert TeamMutationPresenter(reader).exit(action, outcome) == f"{title}：{label}，{reason_text(outcome.reason)}"
    reader.get_user_info_with_id.assert_not_called()


@pytest.mark.parametrize("status,expected", (
    ("team_missing", "你不在任何队伍中！"),
    ("actor_not_member", "你不在任何队伍中！"),
    ("actor_not_leader", "只有队长才能执行此操作！"),
    ("target_not_member", "该成员不在你的队伍中！"),
    ("self_target", "不能踢出自己！"),
    ("session_active", "副本探索会话进行中，无法变更队伍！"),
))
def test_legacy_exit_refusals_do_not_claim_success_or_rollback(status, expected):
    assert TeamMutationPresenter(profiles()).exit("leave", result(status)) == expected


@pytest.mark.parametrize("status", ("applied", "duplicate"))
def test_exit_outputs_preserve_leadership_and_conditional_cooldowns(status):
    presenter = TeamMutationPresenter(profiles())
    outcome = result(status)
    assert presenter.exit("leave", outcome) == "你已离开队伍【测试队】。"
    outcome.new_leader_id = "leader"
    assert presenter.exit("leave", outcome) == "你已离开队伍【测试队】，当前队长为队长。"
    outcome.cooldown_members = ("target",)
    assert presenter.exit("leave", outcome).endswith("\n组队冷却至2026-12-13 12:00:00。")
    outcome.disbanded = True
    assert presenter.exit("leave", outcome) == "你已离开队伍【测试队】，队伍已解散。\n组队冷却至2026-12-13 12:00:00。"
    assert presenter.exit("kick", outcome) == "已将成员队员踢出队伍。\n对方组队冷却至2026-12-13 12:00:00。"
    assert presenter.exit("disband", outcome) == "队伍【测试队】已解散。\n1名符合冷却条件的队员组队冷却至2026-12-13 12:00:00。"
    outcome.cooldown_members = ()
    assert presenter.exit("kick", outcome) == "已将成员队员踢出队伍。"
    assert presenter.exit("disband", outcome) == "队伍【测试队】已解散。"


def test_missing_display_profile_keeps_raw_identity():
    reader = Mock()
    reader.get_user_info_with_id.return_value = None
    presenter = TeamMutationPresenter(reader)
    assert presenter.mutation("invite", result("applied")) == "📨 已向target发送组队邀请，等待对方回应..."
    assert "队长：leader" in presenter.mutation("join", result("duplicate"))
    assert presenter.exit("kick", result("applied")) == "已将成员target踢出队伍。"


def test_no_subject_reason_and_legacy_rejection_use_existing_diagnostics():
    presenter = TeamMutationPresenter(profiles())
    outcome = result("state_changed", reason="operation_conflict")
    assert presenter.mutation("create", outcome) == f"创建队伍：{reason_text('operation_conflict')}"
    assert presenter.exit("leave", outcome) == f"退出队伍：{reason_text('operation_conflict')}"
    outcome.reason = "legacy_rejection"
    assert presenter.exit("leave", outcome) == f"退出队伍：{reason_text('legacy_rejection')}"


@pytest.mark.parametrize("action,title", (
    ("create", "创建队伍"), ("invite", "邀请组队"), ("join", "同意组队"),
    ("reject", "拒绝组队"), ("transfer", "转移队长"),
))
def test_operation_conflict_subject_is_preserved_without_an_entity_label(action, title):
    outcome = result("state_changed", reason="operation_conflict", subject="operation")
    reader = profiles()
    assert TeamMutationPresenter(reader).mutation(action, outcome) == f"{title}：{reason_text(outcome.reason)}"
    reader.get_user_info_with_id.assert_not_called()
    failure = Mock(return_value="host-rendered")
    assert TeamMutationPresenter(reader, failure=failure).mutation(action, outcome) == "host-rendered"
    failure.assert_called_once_with(title, outcome)


@pytest.mark.parametrize("action", ("leave", "kick", "disband"))
def test_exit_operation_conflict_keeps_legacy_title_and_no_entity_label(action):
    outcome = result("state_changed", reason="operation_conflict", subject="operation")
    assert TeamMutationPresenter(profiles()).exit(action, outcome) == f"退出队伍：{reason_text(outcome.reason)}"


def test_unknown_result_and_profile_errors_remain_available_to_host_guard():
    presenter = TeamMutationPresenter(profiles())
    with pytest.raises(ValueError, match="unmapped team result"):
        presenter.mutation("create", result("failed", reason="unrecognized_fixture_reason"))
    with pytest.raises(ValueError, match="unmapped team result"):
        presenter.exit("leave", result("unrecognized_fixture_status"))
    with pytest.raises(ValueError, match="unsupported team mutation action"):
        presenter.mutation("unrecognized_fixture_action", result("applied"))
    with pytest.raises(ValueError, match="unsupported team exit action"):
        presenter.exit("unrecognized_fixture_action", result("applied"))
    error = RuntimeError("profile fixture unavailable")
    reader = Mock()
    reader.get_user_info_with_id.side_effect = error
    with pytest.raises(RuntimeError) as caught:
        TeamMutationPresenter(reader).mutation("invite", result("applied"))
    assert caught.value is error


def test_presenter_source_only_imports_neutral_modules():
    source = Path(__file__).resolve().parents[1] / "nonebot_plugin_xiuxian_2/features/dungeon/team_mutation_presenter.py"
    tree = ast.parse(source.read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            assert not set((node.module or "").split(".")) & {
                "adapters", "compatibility", "infrastructure", "nonebot", "astrbot", "flask",
            }


def test_presenter_import_and_execution_need_no_framework_or_database():
    script = r'''
import importlib.abc
from pathlib import Path
import sqlite3
import sys
import types

package = types.ModuleType("nonebot_plugin_xiuxian_2")
package.__path__ = [str(Path.cwd() / "nonebot_plugin_xiuxian_2")]
sys.modules[package.__name__] = package

class NoHostImports(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split(".", 1)[0] in {"nonebot", "astrbot", "flask"} or fullname.startswith((
            "nonebot_plugin_xiuxian_2.adapters", "nonebot_plugin_xiuxian_2.compatibility",
        )):
            raise AssertionError("unexpected host dependency: " + fullname)
        return None

def no_database(*args, **kwargs):
    raise AssertionError("unexpected database connection")

sys.meta_path.insert(0, NoHostImports())
sqlite3.connect = no_database
from nonebot_plugin_xiuxian_2.features.dungeon.team_mutation_presenter import TeamMutationPresenter

reader = types.SimpleNamespace(get_user_info_with_id=lambda _: {"user_name": "队员"})
outcome = types.SimpleNamespace(status="applied", target_id="target")
assert TeamMutationPresenter(reader).mutation("invite", outcome) == "📨 已向队员发送组队邀请，等待对方回应..."
'''
    process = subprocess.run([sys.executable, "-c", script], cwd=Path(__file__).resolve().parents[1],
                             capture_output=True, text=True, timeout=30)
    assert process.returncode == 0, process.stdout + process.stderr
