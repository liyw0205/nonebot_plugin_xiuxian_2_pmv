from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from typing import Any

from ...core.messaging import TextReply
from ...core.ports import CommandContext
from ...core.result import ReplyPlan


@dataclass(frozen=True)
class ChangelogImage:
    page: int
    value: Any


def parse_changelog_page(text: str = "") -> int | None:
    value = str(text or "").strip()
    if not value:
        return 1
    if not value.isdigit():
        return None
    try:
        return max(1, int(value))
    except ValueError:
        return None


class ChangelogCommandService:
    def __init__(self, *, commits: Callable[[int], Any], render: Callable[[list, int], Any]) -> None:
        self.commits = commits
        self.render = render

    async def execute(self, context: CommandContext, text: str = "") -> AsyncIterator[ReplyPlan]:
        page = parse_changelog_page(text)
        if page is None:
            yield ReplyPlan(TextReply(("页码格式错误，请发送：更新日志 1",),
                                      reason="changelog_page_invalid", subject="page"))
            return
        # Yield before starting external work so the host can deliver the loading reply first.
        yield ReplyPlan(TextReply(("正在获取更新日志，请稍候...",)))
        commits = await asyncio.to_thread(self.commits, page)
        if not commits:
            yield ReplyPlan(TextReply(("无法获取更新日志，可能已到达最后一页，或 GitHub 请求失败。",),
                                      reason="changelog_unavailable", subject="feed"))
            return
        image = await asyncio.to_thread(self.render, commits, page)
        yield ReplyPlan(ChangelogImage(page, image))


__all__ = ["ChangelogCommandService", "ChangelogImage", "parse_changelog_page"]
