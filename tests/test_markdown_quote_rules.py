from __future__ import annotations

from nonebot_plugin_xiuxian_2.adapters.nonebot.markdown import (
    refine_markdown_quotes,
    strip_md_command_links,
)


def test_heading_never_quoted_and_short_result_all_normal():
    msg = "> **灵庄结息**\n---\n结息成功\n获得灵石\n> 123456枚"
    out = refine_markdown_quotes(msg)
    assert "> **灵庄结息**" not in out
    assert "**灵庄结息**" in out
    assert "> 123456枚" not in out
    assert "123456枚" in out


def test_status_panel_partial_quote_short_values_normal_long_notes_quoted():
    msg = (
        "**我的状态**\n---\n"
        "气血\n> 123456/200000 (61.23%)\n"
        "真元\n> 88888/90000 (98.76%)\n"
        "攻击力\n> 350000\n"
        "修为\n> 20.95兆\n"
        "主修功法\n> 两仪心经（这是一段非常长且用于解释功法特殊效果和来源的补充说明文字，长度超过二十六字）"
    )
    out = refine_markdown_quotes(msg)
    assert "**我的状态**" in out and "> **我的状态**" not in out
    # Only first 2 hero values stay normal-sized; remaining values are quoted (partial shrink)
    assert "\n123456/200000 (61.23%)\n" in out  # first hero value normal
    assert "\n> 20.95兆\n" in out              # later value quoted smaller
    assert "\n> 350000\n" in out
    assert "\n> 两仪心经（这是一段非常长" in out


def test_long_help_keeps_title_normal_and_body_quoted_and_codeblock_untouched():
    msg = (
        "**本命法宝操作帮助**\n---\n"
        "1. **觉醒**\n> 发送：【觉醒本命法宝】\n> 首次觉醒免费，随机获得形态和初始一个道纹。\n"
        "2. **重塑**\n> 发送：【重塑本命法宝】\n> 重塑会消耗神秘经书，重塑所有道纹属性。\n"
        "> 请谨慎操作，确认后再进行重塑以免损失材料。\n\n"
        "```python\n> 这里的 > 是代码符号不能动\n**粗体也不能动**\n```\n"
    )
    out = refine_markdown_quotes(msg)
    assert "**本命法宝操作帮助**" in out and "> **本命法宝操作帮助**" not in out
    assert "> 发送：【觉醒本命法宝】" in out
    assert "> 这里的 > 是代码符号不能动" in out
    assert "**粗体也不能动**" in out  # inside code block untouched (no quote stripping of **)


def test_help_list_cmd_desc_untouched_and_plain_fallback_clean():
    msg = "**背包帮助**\n---\n- 我的背包\n> 查看背包物品\n- 使用物品\n> 使用指定物品"
    out = refine_markdown_quotes(msg)
    assert "- 我的背包\n> 查看背包物品" in out
    plain = strip_md_command_links(out)
    assert "> " not in plain  # plain fallback converts > to 2-space indent
