"""Reusable high-frequency ``handle_send`` button templates (B3).

Templates expose ``kwargs()`` so call sites keep the exact keyword arguments of
``handle_send(..., md_type=..., k1=..., v1=...)``.  Existing monkeypatches of a
module's ``handle_send`` symbol therefore continue to observe identical calls.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class ButtonTemplate:
    md_type: str | None = None
    k1: str | None = None
    v1: str | None = None
    k2: str | None = None
    v2: str | None = None
    k3: str | None = None
    v3: str | None = None

    def kwargs(self) -> dict:
        data = {"md_type": self.md_type}
        for index in (1, 2, 3):
            label = getattr(self, f"k{index}")
            value = getattr(self, f"v{index}")
            if label is not None or value is not None:
                data[f"k{index}"] = label
                data[f"v{index}"] = value
        return data


# 炼丹域高频三按钮模板
MIXELIXIR_FIRE_UPGRADE_BUTTONS = ButtonTemplate(
    "炼丹", "升级", "升级丹药控火", "信息", "我的炼丹信息", "帮助", "炼丹帮助"
)
MIXELIXIR_RECIPE_BUTTONS = ButtonTemplate(
    "炼丹", "炼丹", "配方", "信息", "我的炼丹信息", "丹药", "丹药背包"
)
MIXELIXIR_HARVEST_BUTTONS = ButtonTemplate(
    "炼丹", "收取", "灵田收取", "查看", "洞天福地查看", "帮助", "洞天福地帮助"
)

__all__ = [
    "ButtonTemplate",
    "MIXELIXIR_FIRE_UPGRADE_BUTTONS",
    "MIXELIXIR_HARVEST_BUTTONS",
    "MIXELIXIR_RECIPE_BUTTONS",
]
