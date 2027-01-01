"""战报入口回归，真实 NoneBot 依赖注入、Flask 路由和隔离 SQLite。"""

import asyncio
from contextlib import AsyncExitStack
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import nonebot
import pytest
from flask import Flask
from nonebot.adapters import Bot
from nonebot.adapters.qq.event import C2CMessageCreateEvent, GroupAtMessageCreateEvent
from nonebot.rule import TrieRule

from nonebot_plugin_xiuxian_2.adapters.nonebot import battle_report, matchers, player_checks
from nonebot_plugin_xiuxian_2.features.battle_report.application import BattleReportApplication
from nonebot_plugin_xiuxian_2.features.battle_report.migrations import MIGRATIONS
from nonebot_plugin_xiuxian_2.features.battle_report.schemas import ReportRetention
from nonebot_plugin_xiuxian_2.features.battle_report.web import blueprint
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


@pytest.fixture
def reports(tmp_path):
    path = tmp_path / "reports.db"
    with DatabaseUnitOfWork(path) as uow:
        for migration in MIGRATIONS:
            migration.apply(uow)
    return BattleReportApplication(path, retention=ReportRetention(max_reports_per_gameplay=150))


def _store(reports):
    result = reports.store(
        operation_id="battle-1", owner_user_id="owner", participants=("guest",),
        gameplay="tower", title="试炼记录", outcome="胜",
        nodes=["入场", "☆------第1回合------☆", *[f"挥剑{i}" for i in range(1, 10)],
               "☆------第2回合------☆", "胜负已分"],
    )
    assert result.ok, result
    return result.data["report_id"]


@pytest.fixture
def ingress(reports, monkeypatch):
    from nonebot_plugin_xiuxian_2.adapters.nonebot import cooldown

    def patch_context(bot, event):
        # Isolate identity binding and message logging, keep the real cooldown dependency.
        object.__setattr__(event, "user_id", event.get_user_id())
        return bot, event

    config = Mock()
    config.read_data.return_value = {"private": True}
    config.is_group_xiuxian_disabled.return_value = False
    monkeypatch.setattr(cooldown, "patch_context", patch_context)
    monkeypatch.setattr(cooldown, "JsonConfig", lambda: config)
    monkeypatch.setattr(cooldown, "XiuConfig", lambda: SimpleNamespace(at_response=False, admin_debug=False))
    monkeypatch.setattr(cooldown, "limit_all_data", {})
    monkeypatch.setattr(cooldown, "limit_num", 100)
    driver = SimpleNamespace()
    holder = {"context": SimpleNamespace(services={"battle_report": reports})}
    monkeypatch.setattr(TrieRule, "prefix", type(TrieRule.prefix)())
    for name in ("_MATCHER_ROUTES", "_PRIMARY_COMMAND_NAMES", "_COMMAND_SUBMODULES"):
        monkeypatch.setattr(matchers, name, getattr(matchers, name).copy())
    monkeypatch.setattr(nonebot.get_driver().config, "superusers", set())
    send = AsyncMock()
    monkeypatch.setattr(battle_report, "handle_send", send)
    monkeypatch.setattr(battle_report, "log_message", Mock())
    identity = {"user_id": "guest"}
    monkeypatch.setattr(player_checks, "check_user", lambda event: (True, identity, ""))
    monkeypatch.setattr(player_checks, "get_impersonating_target", lambda _: None)
    registered = battle_report.register_battle_report_matchers(driver, holder)
    matcher, = registered

    async def invoke(text, *, group=False, silent=False):
        payload = {"id": "message-1", "content": text, "timestamp": "2026-07-10T00:00:00+08:00"}
        if group:
            event = GroupAtMessageCreateEvent.model_validate({
                **payload, "group_id": "group-1", "group_openid": "g1",
                "author": {"id": "raw-user", "member_openid": "platform-user", "bot": False},
            })
        else:
            event = C2CMessageCreateEvent.model_validate({
                **payload, "author": {"id": "raw-user", "user_openid": "platform-user"},
            })
        bot, state = Mock(spec=Bot), {}
        send.reset_mock()
        TrieRule.get_value(bot, event, state)
        async with AsyncExitStack() as stack:
            assert await matcher.check_rule(bot, event, state, stack, {})
            await matcher().run(bot, event, state, stack, {})
        if silent:
            send.assert_not_awaited()
            return
        send.assert_awaited_once()
        args, kwargs = send.await_args
        assert "mqqapi://" not in args[2]
        return args[2], [kwargs.get(f"v{i}") for i in range(1, 5)]

    try:
        assert battle_report.register_battle_report_matchers(driver, holder) is registered
        yield invoke, identity, config
    finally:
        matcher.destroy()


def test_real_matcher_routes_alias_and_uses_effective_player(reports, ingress, monkeypatch):
    rid = _store(reports)
    invoke, identity, _ = ingress

    async def exercise():
        for alias in ("最近战报", "战斗回放"):
            text, commands = await invoke(alias)
            assert rid in text and "试炼记录" in text
            assert f"战报 回放 {rid}" in commands
        help_text, commands = await invoke("战报")
        assert "战报 回合" in help_text and "战报 列表" in commands
        replay, _ = await invoke(f"战报 {rid}")
        assert "入场" in replay
        first, commands = await invoke("战报 回合 最新 1")
        assert "挥剑7" in first and "挥剑8" not in first and "胜负已分" not in first
        next_page = f"战报 回合 {rid} 1 2"
        assert next_page in commands and next_page in first
        last, _ = await invoke(next_page)
        assert "挥剑9" in last and "挥剑7" not in last and "胜负已分" not in last
        assert f"战报 回合 {rid} 2" in last
        opening, _ = await invoke(f"战报 回合 {rid} 0")
        assert "入场" in opening and "挥剑" not in opening
        missing, _ = await invoke(f"战报 回合 {rid} 3")
        assert "没有第3回合" in missing and "battle_report_page_missing" in missing
        overflow, _ = await invoke(f"战报 回合 {rid} 1 3")
        assert "第1回合共2页" in overflow and f"战报 回合 {rid} 1 1" in overflow
        identity["user_id"] = "stranger"
        for superusers in (set(), {"platform-user"}):
            monkeypatch.setattr(nonebot.get_driver().config, "superusers", superusers)
            assert rid not in (await invoke("最近战报"))[0]
            for command in (next_page, f"战报 统计 {rid}", f"战报 回放 {rid}"):
                denied, _ = await invoke(command)
                assert "battle_report_forbidden" in denied and rid in denied
                assert "挥剑" not in denied
            assert "挥剑" not in (await invoke("战报 回放 最新"))[0]
        identity["user_id"] = "owner"
        monkeypatch.setattr(player_checks, "get_impersonating_target", lambda _: "owner")
        assert "伪装" in (await invoke("最近战报"))[0]
        assert "挥剑" not in (await invoke(next_page))[0]

    asyncio.run(exercise())


def test_real_matcher_obeys_group_switch_and_rate_limit(ingress):
    from nonebot_plugin_xiuxian_2.adapters.nonebot import cooldown

    invoke, _, config = ingress
    config.is_group_xiuxian_disabled.return_value = True
    asyncio.run(invoke("最近战报", group=True, silent=True))
    config.is_group_xiuxian_disabled.assert_called_once_with("group-1")
    assert cooldown.limit_all_data["platform-user"] == 1
    cooldown.limit_all_data["platform-user"] = cooldown._RATE_LIMIT_BLOCKED
    asyncio.run(invoke("战报", silent=True))


@pytest.mark.parametrize("by_round", [False, True])
def test_long_replay_follows_real_next_segment_buttons_without_losing_text(reports, ingress, by_round):
    invoke, identity, _ = ingress
    content = ("玄剑  回风\n" * 1300) + "收剑："
    marker = "☆------第1回合------☆"
    stored = reports.store(
        operation_id="long-replay", owner_user_id="guest", gameplay="tower",
        nodes=[marker, content, *[f"记录{n}" for n in range(7)]],
    )
    assert stored.ok, stored
    rid = stored.data["report_id"]
    base = f"战报 回合 {rid} 1" if by_round else f"战报 回放 {rid}"
    command = "战报 回合 最新 1" if by_round else "战报 回放 最新"
    body = []
    for index in range(1, 12):
        text, actions = asyncio.run(invoke(command))
        assert len(text) <= 3500 - 512 and f"第{index}/" in text
        body.append(text.split("\n\n", 1)[1].rsplit("\n\n", 1)[0])
        if index > 1:
            assert f"{base} 1 第{index - 1}段" in actions
        if "下一段：" not in text:
            assert f"{base} 2" in actions and f"{base} 2" in text
            break
        command = text.split("下一段：", 1)[1].splitlines()[0]
        assert command == f"{base} 1 第{index + 1}段" and command in actions
    else:
        pytest.fail("回放续看没有到达末段")
    assert len(body) >= 3
    assert "".join(body) == "\n".join([
        f"0. [第1回合] {marker}", f"1. [第1回合] {content}",
        *[f"{n + 2}. [第1回合] 记录{n}" for n in range(6)],
    ])
    next_page, _ = asyncio.run(invoke(f"{base} 2"))
    assert "记录6" in next_page and "下一段：" not in next_page
    overflow, _ = asyncio.run(invoke(f"{base} 1 第99段"))
    assert f"共{len(body)}段" in overflow and f"{base} 1 第1段" in overflow
    identity["user_id"] = "stranger"
    denied, _ = asyncio.run(invoke(command))
    assert "battle_report_forbidden" in denied and "玄剑" not in denied


def _client(reports, admin=True):
    web = Flask(__name__)
    web.register_blueprint(blueprint(reports, permission=lambda role: admin and role == "admin"))
    return web.test_client()


def test_admin_routes_require_permission_and_page_within_round(reports):
    rid = _store(reports)
    detail = "/api/v1/battle-report/detail"
    recent = "/api/v1/battle-report/recent"
    denied = _client(reports, admin=False)
    for route in (detail, recent):
        response = denied.get(route, query_string={"report_id": rid, "owner_user_id": "owner"})
        assert response.status_code == 403 and "data" not in response.get_json()
    client = _client(reports)
    response = client.get(detail, query_string={"report_id": rid, "round_no": 1, "page": 2, "page_size": 8})
    assert response.status_code == 200
    data = response.get_json()["data"]
    assert [n["content"] for n in data["nodes"]] == ["挥剑8", "挥剑9"]
    assert data["page"] == 2 and data["has_more"] is False and data["round_no"] == 1
    for params in ({"page": 0}, {"page_size": -1}, {"page": "bad"}):
        assert client.get(detail, query_string={"report_id": rid, **params}).status_code == 400
        assert client.get(recent, query_string=params).status_code == 400
    assert client.get(detail, query_string={"report_id": rid, "round_no": -1}).status_code == 400
    missing = client.get(detail, query_string={"report_id": rid, "round_no": 3})
    assert missing.status_code == 400
    assert missing.get_json()["error"]["code"] == "battle_report_page_missing"


def test_admin_and_personal_pages_go_beyond_100_and_stop_on_full_last_page(reports):
    for index in range(102):
        stored = reports.store(
            operation_id=f"list-{index}", owner_user_id="owner", participants=("guest",),
            gameplay="tower", title=f"战斗{index}", nodes=["记录"],
        )
        assert stored.ok, stored
    client = _client(reports)
    for params in ({}, {"owner_user_id": "owner"}, {"viewer_user_id": "guest"}):
        for page, expected, more in ((50, ["战斗3", "战斗2"], True), (51, ["战斗1", "战斗0"], False), (52, [], False)):
            response = client.get("/api/v1/battle-report/recent", query_string={
                **params, "gameplay": "通天塔", "page": page, "page_size": 2,
            })
            assert response.status_code == 200
            data = response.get_json()["data"]
            assert [row["title"] for row in data["reports"]] == expected
            assert data["page"] == page and data["count"] == len(expected) and data["has_more"] is more
