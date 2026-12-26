from __future__ import annotations

import re

from nonebot_plugin_xiuxian_2.features.skins.data import load_skins, sorted_skins
from nonebot_plugin_xiuxian_2.features.skins.presentation.skins_messages import (
    render_bag,
    render_catalog,
    render_exchange_list,
)


def _commands_in_links(md: str) -> list[str]:
    # build_md_command_link percent-encodes command
    from urllib.parse import unquote, urlparse, parse_qs

    out = []
    for url in re.findall(r"\(mqqapi://aio/inlinecmd\?[^)]+\)", md):
        url = url[1:-1]
        q = parse_qs(urlparse(url).query)
        out.extend(q.get("command", []))
    return out


def test_bag_has_clickable_equip_and_reset_links_and_tidy_fallback():
    skins = sorted_skins()
    state = {
        "owned": (31000, 31001, 31002),
        "equipped": {"修炼": 31001, "存档": 31000},
        "title_granted": (),
        "schema_missing": False,
    }
    md, plain = render_bag(state, skins)
    cmds = _commands_in_links(md)
    assert "使用皮肤 剑心通明" in cmds
    assert "使用皮肤 云海问仙" in cmds
    # Equipped 修炼 is 剑心通明 -> 恢复默认 link resets 修炼
    assert "使用默认皮肤 修炼" in cmds
    assert "使用默认皮肤 存档" in cmds
    # Not-equipped categories should NOT have a redundant reset link
    assert "使用默认皮肤 秘境" not in cmds
    # Fallback must not contain Markdown link syntax or dump ALL 49 unowned names
    assert "mqqapi://" not in plain
    assert "恢复默认" in plain
    # Owned section is compact: only 3 owned skins shown on page 1, not 46 unowned skins
    assert plain.count("使用皮肤 ") <= 3


def test_catalog_filter_nav_pagination_and_action_links():
    skins = sorted_skins()
    md, plain = render_catalog(skins, owned=(31001,), equipped={}, page=1, category="修炼", page_size=10)
    cmds = _commands_in_links(md)
    # Category quick filter nav
    assert "皮肤列表 存档" in cmds
    assert "皮肤列表 秘境" in cmds
    # Owned single skin offers 立即使用, non-owned exchangeable offers 去兑换
    assert "使用皮肤 剑心通明" in cmds
    assert any(c.startswith("皮肤兑换 ") for c in cmds)
    assert "mqqapi://" not in plain

    # Pagination carries current category filter on a multi-page category
    md_full, _ = render_catalog(skins, owned=(), equipped={}, page=1, category="修炼", page_size=3)
    full_cmds = _commands_in_links(md_full)
    assert "皮肤列表 修炼 2" in full_cmds


def test_exchange_list_and_bag_pagination():
    skins = load_skins()
    ex_skins = sorted_skins()
    md, plain = render_exchange_list(ex_skins, owned=(31001,), page=1, page_size=5)
    cmds = _commands_in_links(md)
    assert "皮肤兑换 墨韵仙途" in cmds
    assert "皮肤兑换 第2页" in cmds
    assert "mqqapi://" not in plain

    bag_md, _ = render_bag({"owned": tuple(range(31000, 31020)), "equipped": {}}, sorted_skins(), page=1, page_size=8)
    bag_cmds = _commands_in_links(bag_md)
    assert "皮肤背包 2" in bag_cmds
