"""B3: button template parity and mixelixir small-domain cutover."""

from __future__ import annotations

import ast
from pathlib import Path

from nonebot_plugin_xiuxian_2.adapters.nonebot.button_templates import (
    MIXELIXIR_FIRE_UPGRADE_BUTTONS,
    MIXELIXIR_HARVEST_BUTTONS,
    MIXELIXIR_RECIPE_BUTTONS,
    ButtonTemplate,
)


def test_template_kwargs_match_original_handle_send_keywords() -> None:
    tpl = MIXELIXIR_FIRE_UPGRADE_BUTTONS
    assert tpl.kwargs() == {
        "md_type": "炼丹",
        "k1": "升级",
        "v1": "升级丹药控火",
        "k2": "信息",
        "v2": "我的炼丹信息",
        "k3": "帮助",
        "v3": "炼丹帮助",
    }
    # kwargs() must return a fresh dict so callers cannot mutate shared template state.
    first = tpl.kwargs()
    first["k1"] = "mutated"
    assert tpl.k1 == "升级"

    two_buttons = ButtonTemplate("背包", "饰品", "饰品背包", "背包", "我的背包")
    assert two_buttons.kwargs() == {
        "md_type": "背包",
        "k1": "饰品",
        "v1": "饰品背包",
        "k2": "背包",
        "v2": "我的背包",
    }


def test_mixelixir_commands_uses_templates_for_high_frequency_buttons() -> None:
    source = (
        Path(__file__).parents[1]
        / "nonebot_plugin_xiuxian_2/features/mixelixir/presentation/mixelixir_commands.py"
    ).read_text(encoding="utf-8")
    tree = ast.parse(source)
    templates = {
        "MIXELIXIR_FIRE_UPGRADE_BUTTONS": MIXELIXIR_FIRE_UPGRADE_BUTTONS.kwargs(),
        "MIXELIXIR_HARVEST_BUTTONS": MIXELIXIR_HARVEST_BUTTONS.kwargs(),
        "MIXELIXIR_RECIPE_BUTTONS": MIXELIXIR_RECIPE_BUTTONS.kwargs(),
    }
    seen = {key: 0 for key in templates}
    for node in ast.walk(tree):
        if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "handle_send"):
            continue
        unpacked = [kw.value for kw in node.keywords if kw.arg is None]
        for value in unpacked:
            if isinstance(value, ast.Call) and isinstance(value.func, ast.Attribute) and isinstance(value.func.value, ast.Name):
                name = value.func.value.id
                if name in templates:
                    assert templates[name] is not None
                    seen[name] += 1
    assert seen == {
        "MIXELIXIR_FIRE_UPGRADE_BUTTONS": 10,
        "MIXELIXIR_HARVEST_BUTTONS": 4,
        "MIXELIXIR_RECIPE_BUTTONS": 10,
    }
