from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.features.title.auto_unlock import (
    TitleAutoUnlockApplication,
    condition_matches,
    find_unlockable_titles,
    format_new_title_message,
    parse_condition,
)


LEVELS = ("炼气初期", "筑基圆满", "金丹初期")


def test_source_precedence_keeps_statistics_tower_realm_then_profile():
    snapshot = SimpleNamespace(
        statistics={"通天塔最高层": 2, "境界": "统计境界", "score": 4},
        tower={"max_floor": 50, "score": 30},
        profile={"level": "金丹初期", "通天塔积分": 60, "score": 80},
    )

    def matches(text):
        return condition_matches(parse_condition(text), snapshot, levels=LEVELS, declared_keys=())

    assert matches("通天塔最高层==2;境界==统计境界;score==4")
    assert not matches("通天塔最高层>=3")
    assert matches("通天塔积分==30")
    snapshot.statistics = {}
    assert matches("境界>=筑基;score==80")
    assert not matches("境界>=不存在")


def test_catalog_controls_zero_defaults_and_never_auto_unlocks_unconditional_titles():
    catalog = {
        "manual": {"condition": ""},
        "broken": {"condition": "not a condition"},
        "missing": {"name": "未开始", "condition": "修仙签到==0"},
        "positive": {"condition": "修仙签到>0"},
    }
    snapshot = SimpleNamespace(profile=None, statistics={}, tower={})
    assert [title["id"] for title in find_unlockable_titles(
        title_catalog=catalog, snapshot=snapshot, unlocked_title_ids=[], levels=LEVELS,
    )] == ["missing"]
    assert not condition_matches(
        parse_condition("未声明==0"), snapshot, levels=LEVELS, declared_keys={"修仙签到"},
    )
    assert find_unlockable_titles(
        title_catalog=catalog, snapshot=snapshot, unlocked_title_ids=["missing"], levels=LEVELS,
    ) == []


def test_coordinator_uses_explicit_catalog_identity_formatter_and_sorted_operation():
    catalog = {
        "season": {"name": "赛季", "condition": "赛季计数>=1"},
        "2": {"name": "签到", "condition": "修仙签到>=1"},
    }
    snapshot = SimpleNamespace(profile=None, statistics={"赛季计数": 1, "修仙签到": 2}, tower={})
    eligibility = SimpleNamespace(read_snapshot=Mock(return_value=snapshot))
    titles = SimpleNamespace(
        get_state=Mock(return_value={"unlocked": "[]"}),
        execute=Mock(return_value=SimpleNamespace(ok=True)),
    )
    formatter = Mock(return_value="unlocked")
    application = TitleAutoUnlockApplication(
        title_catalog=catalog, levels=LEVELS, eligibility_application=eligibility,
        title_application=titles, formatter=formatter,
    )
    assert application.refresh("u", statistics_user_id="statistics-u") == "unlocked"
    eligibility.read_snapshot.assert_called_once_with(
        user_id="u", statistics_user_id="statistics-u", condition_keys={"赛季计数", "修仙签到"},
    )
    request = titles.execute.call_args.kwargs
    assert request["operation_id"] == "title-auto-unlock:u:2,season"
    assert request["payload"] == {
        "action": "unlock_batch", "expected_unlocked": [], "title_ids": ["season", "2"],
    }
    assert [title["id"] for title in formatter.call_args.args[0]] == ["season", "2"]


def test_refused_title_write_is_visible_and_same_batch_can_recover(tmp_path):
    from nonebot_plugin_xiuxian_2.features.title.application import TitleApplication
    from nonebot_plugin_xiuxian_2.features.title.migrations import apply_title_schema
    from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger

    database = tmp_path / "player.db"
    with DatabaseUnitOfWork(database) as uow:
        apply_title_schema(uow)
        OperationLedger().ensure_schema(uow)
        uow.execute("INSERT INTO title VALUES('u','[]','')")
        uow.execute("CREATE TRIGGER refuse_unlock BEFORE UPDATE ON title BEGIN SELECT RAISE(IGNORE); END")
    snapshot = SimpleNamespace(profile=None, statistics={"突破成功": 1}, tower={})
    application = TitleAutoUnlockApplication(
        title_catalog={"2": {"name": "突破", "condition": "突破成功>=1"}},
        levels=LEVELS, eligibility_application=SimpleNamespace(read_snapshot=lambda **_: snapshot),
        title_application=TitleApplication(database), formatter=format_new_title_message,
    )
    with pytest.raises(DomainError) as caught:
        application.refresh("u")
    assert caught.value.details == {
        "reason": "title_batch_unlock_state_write_rejected", "subject": "2",
    }
    with DatabaseUnitOfWork(database) as uow:
        assert uow.query_one("SELECT unlocked FROM title WHERE user_id='u'")["unlocked"] == "[]"
        assert uow.query_one("SELECT * FROM title_transaction_operations") is None
        uow.execute("DROP TRIGGER refuse_unlock")
    assert "突破" in application.refresh("u")
    assert application.refresh("u") == ""
    assert json.loads(application.title_application.get_state("u")["unlocked"]) == ["2"]


def test_auto_unlock_import_and_execution_need_no_host_or_storage():
    script = """
import sys, types
from pathlib import Path
package = types.ModuleType('nonebot_plugin_xiuxian_2')
package.__path__ = [str(Path.cwd() / 'nonebot_plugin_xiuxian_2')]
sys.modules[package.__name__] = package
class BlockHostImports:
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in {'nonebot', 'astrbot', 'flask', 'loguru'} or any(
            fullname.startswith('nonebot_plugin_xiuxian_2.' + part)
            for part in ('infrastructure', 'compatibility', 'adapters', 'paths')
        ):
            raise AssertionError(fullname)
sys.meta_path.insert(0, BlockHostImports())
from nonebot_plugin_xiuxian_2.features.title.auto_unlock import TitleAutoUnlockApplication
snapshot = types.SimpleNamespace(profile=None, statistics={'counter': 1}, tower={})
application = TitleAutoUnlockApplication(
    title_catalog={'1': {'condition': 'counter>=1'}}, levels=(),
    eligibility_application=types.SimpleNamespace(read_snapshot=lambda **kwargs: snapshot),
    title_application=types.SimpleNamespace(
        get_state=lambda user: {'unlocked': '[]'},
        execute=lambda **kwargs: types.SimpleNamespace(ok=True),
    ), formatter=lambda titles: titles[0]['id'],
)
assert application.refresh('u') == '1'
"""
    result = subprocess.run(
        [sys.executable, "-S", "-c", script], cwd=Path(__file__).resolve().parents[1],
        capture_output=True, text=True, timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr
