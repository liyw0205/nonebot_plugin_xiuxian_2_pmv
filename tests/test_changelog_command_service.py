import asyncio
from io import BytesIO
from pathlib import Path
import subprocess
import sys
import threading
from unittest.mock import Mock

import pytest

from nonebot_plugin_xiuxian_2.core.ports import CommandContext
from nonebot_plugin_xiuxian_2.features.info.changelog_command_service import (
    ChangelogCommandService, ChangelogImage, parse_changelog_page,
)


def context():
    return CommandContext("fake", "private", message_id="real", reply_to_message_id="reference", event_id="event")


async def collect(service, text=""):
    return [reply async for reply in service.execute(context(), text)]


@pytest.mark.parametrize("text,page", [("", 1), ("  ", 1), ("0", 1), (" 2 ", 2),
                                      ("0012", 12), ("１２", 12), ("١٢", 12)])
def test_parser_keeps_default_zero_and_decimal_rules(text, page):
    assert parse_changelog_page(text) == page


@pytest.mark.parametrize("text", ["-1", "+1", "abc", "1 2", "1.0", "²", "1" * 5000])
def test_invalid_page_returns_specific_rejection_without_loading_or_external_work(text):
    query, render = Mock(), Mock()
    replies = asyncio.run(collect(ChangelogCommandService(commits=query, render=render), text))
    assert len(replies) == 1
    assert (replies[0].content.reason, replies[0].content.subject) == ("changelog_page_invalid", "page")
    assert replies[0].content.plain == "页码格式错误，请发送：更新日志 1"
    query.assert_not_called()
    render.assert_not_called()


def test_loading_precedes_threaded_query_and_render_and_public_actor_is_optional():
    main_thread = threading.get_ident()
    calls = []
    commits = [{"commit": "fixture"}]
    image = BytesIO(b"fixture")

    def query(page):
        assert threading.get_ident() != main_thread
        calls.append(("query", page))
        return commits

    def render(values, page):
        assert values is commits and threading.get_ident() != main_thread
        calls.append(("render", page))
        return image

    async def run():
        replies = ChangelogCommandService(commits=query, render=render).execute(context(), "2")
        first = await anext(replies)
        assert first.content.plain == "正在获取更新日志，请稍候..." and not calls
        second = await anext(replies)
        assert second.content == ChangelogImage(2, image) and second.content.value is image
        with pytest.raises(StopAsyncIteration):
            await anext(replies)

    asyncio.run(run())
    assert calls == [("query", 2), ("render", 2)]


@pytest.mark.parametrize("values", [None, []])
def test_empty_or_failed_feed_keeps_historical_hint_without_guessing_the_cause(values):
    render = Mock()
    replies = asyncio.run(collect(ChangelogCommandService(commits=Mock(return_value=values), render=render)))
    assert len(replies) == 2
    assert (replies[-1].content.reason, replies[-1].content.subject) == ("changelog_unavailable", "feed")
    assert replies[-1].content.plain == "无法获取更新日志，可能已到达最后一页，或 GitHub 请求失败。"
    render.assert_not_called()


@pytest.mark.parametrize("phase", ["query", "render"])
def test_unknown_external_failures_raise_for_host_diagnostic(phase):
    query = Mock(return_value=[{}], side_effect=RuntimeError("query") if phase == "query" else None)
    render = Mock(side_effect=RuntimeError("render"))
    with pytest.raises(RuntimeError, match=phase):
        asyncio.run(collect(ChangelogCommandService(commits=query, render=render)))
    if phase == "query":
        render.assert_not_called()


def test_closing_after_loading_does_not_start_query():
    query, render = Mock(), Mock()

    async def run():
        replies = ChangelogCommandService(commits=query, render=render).execute(context())
        await anext(replies)
        await replies.aclose()

    asyncio.run(run())
    query.assert_not_called()
    render.assert_not_called()


def test_fresh_neutral_service_runs_without_host_or_database():
    script = r'''
import asyncio
import importlib.abc
from pathlib import Path
import sqlite3
import sys
import types
package = types.ModuleType("nonebot_plugin_xiuxian_2")
package.__path__ = [str(Path.cwd() / "nonebot_plugin_xiuxian_2")]
sys.modules[package.__name__] = package
class RejectHost(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split(".")[0] in {"nonebot", "flask", "astrbot"} or fullname.startswith((
            "nonebot_plugin_xiuxian_2.adapters", "nonebot_plugin_xiuxian_2.compatibility",
        )):
            raise AssertionError(fullname)
sys.meta_path.insert(0, RejectHost())
sqlite3.connect = lambda *a, **k: (_ for _ in ()).throw(AssertionError("database opened"))
from nonebot_plugin_xiuxian_2.core.ports import CommandContext
from nonebot_plugin_xiuxian_2.features.info.changelog_command_service import ChangelogCommandService
calls = []
service = ChangelogCommandService(commits=lambda page: calls.append(page) or [{}], render=lambda rows, page: b"image")
async def run():
    context = CommandContext("fake", "private", message_id="message", reply_to_message_id="reference", event_id="event")
    rejected = [reply async for reply in service.execute(context, "-1")]
    assert rejected[0].content.reason == "changelog_page_invalid" and not calls
    replies = [reply async for reply in service.execute(context, "0")]
    assert replies[0].content.plain.startswith("正在获取")
    assert replies[-1].content.value == b"image" and replies[-1].content.page == 1 and calls == [1]
    assert (context.message_id, context.reply_to_message_id, context.event_id) == ("message", "reference", "event")
asyncio.run(run())
'''
    result = subprocess.run([sys.executable, "-c", script], cwd=Path(__file__).resolve().parents[1],
                            text=True, capture_output=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr
