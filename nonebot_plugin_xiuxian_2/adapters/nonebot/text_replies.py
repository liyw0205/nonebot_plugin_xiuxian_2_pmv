from __future__ import annotations

from ...core.messaging import TextReply
from .markdown import build_md_command_link, escape_markdown_text


def _render_line_part(part) -> str:
    if isinstance(part, tuple) and len(part) == 2:
        return build_md_command_link(part[0], part[1])
    return escape_markdown_text(part)


def _render_line(line) -> str:
    # A line may be plain text, an inline link tuple (label, command), or a list of mixed segments.
    if isinstance(line, list):
        return "".join(_render_line_part(seg) for seg in line)
    return _render_line_part(line)


def render_text_reply(reply: TextReply) -> str:
    lines = [_render_line(line) for line in reply.lines]
    if reply.links:
        # 紧凑蓝字统一放一行用 ` | ` 分隔，避免单行纯链接被抽成零散按钮
        lines.extend(["", " | ".join(build_md_command_link(label, command) for label, command in reply.links)])
    return "\n".join(lines)


__all__ = ["render_text_reply"]
