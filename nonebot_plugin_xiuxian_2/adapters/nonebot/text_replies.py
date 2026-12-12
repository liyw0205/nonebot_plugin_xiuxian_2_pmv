from __future__ import annotations

from ...core.messaging import TextReply
from .markdown import build_md_command_link, escape_markdown_text


def render_text_reply(reply: TextReply) -> str:
    lines = [escape_markdown_text(line) for line in reply.lines]
    lines.extend(build_md_command_link(label, command) for label, command in reply.links)
    return "\n".join(lines)


__all__ = ["render_text_reply"]
