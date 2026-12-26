from __future__ import annotations

from nonebot_plugin_xiuxian_2.adapters.nonebot.markdown import (
    enhance_markdown_display,
    strip_md_command_links,
)


def test_enhance_markdown_display_preserves_source_formatting_exactly():
    """Never rewrite business-authored quotes globally (caused mixed font sizes)."""
    sample = (
        "**标题**\n---\n"
        "- 列表项\n- 第二项\n\n"
        "标签\n> 值一\n标签二\n> 长一点的值二\n\n"
        "> 尾注小字"
    )
    assert enhance_markdown_display(sample) == sample


def test_plain_fallback_strips_quotes_and_links_cleanly():
    out = strip_md_command_links("**标题**\n标签\n> [蓝字](mqqapi://aio/inlinecmd?command=abc&enter=false&reply=false)")
    assert "mqqapi://" not in out and ">" not in out and "蓝字" in out
