from __future__ import annotations

WEB_PANEL_THEMES = {
    "jade": "01 青玉工作台",
    "sky": "02 晴空控制台",
    "cinnabar": "03 朱砂案台",
    "stone": "04 石白极简",
    "rose": "05 樱白轻拟物",
}


def normalize_web_theme(value: object) -> str:
    return value if isinstance(value, str) and value in WEB_PANEL_THEMES else "jade"
