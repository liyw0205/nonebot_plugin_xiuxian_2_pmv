from __future__ import annotations

from types import SimpleNamespace
from pathlib import Path

import tests
import nonebot
import pytest

nonebot.init()

from nonebot_plugin_xiuxian_2.adapters.web import config as config_routes
from nonebot_plugin_xiuxian_2.adapters.web import core
from nonebot_plugin_xiuxian_2.features.plugin_config.application import PluginConfigApplication
from nonebot_plugin_xiuxian_2.features.plugin_config.schema import CONFIG_EDITABLE_FIELDS
from nonebot_plugin_xiuxian_2.features.plugin_config.themes import WEB_PANEL_THEMES


@pytest.fixture
def theme_application(tmp_path):
    source = tmp_path / "main.py"
    source.write_text(
        'class XiuConfig:\n    def __init__(self):\n        self.web_theme = "jade"\n',
        encoding="utf-8",
    )
    return PluginConfigApplication(
        config_factory=lambda: SimpleNamespace(web_theme="jade"), config_file=source
    )


@pytest.mark.parametrize("theme", WEB_PANEL_THEMES)
def test_theme_save_is_persistent_without_reloading_game_settings(theme_application, theme):
    ok, message = theme_application.save_values(
        {"web_theme": theme}, include_restart_notice=True
    )
    assert ok
    assert "重启" not in message
    assert theme_application.get_web_theme() == theme
    assert theme_application.get_values()["web_theme"] == theme
    fresh = PluginConfigApplication(
        config_factory=lambda: SimpleNamespace(web_theme="jade"),
        config_file=theme_application.config_file,
    )
    assert fresh.get_web_theme() == theme
    field = fresh.config_by_category()["Web面板"][0]
    assert field["value"] == theme
    assert field["options"] == list(WEB_PANEL_THEMES)


@pytest.mark.parametrize("theme", ["dark", "light", "", None, [], {}, '<script>alert(1)</script>'])
def test_invalid_theme_does_not_write_any_configuration(theme_application, theme):
    before = theme_application.config_file.read_bytes()
    ok, message = theme_application.save_values({"web_theme": theme, "bot_uin": 123})
    assert not ok
    assert "无效的面板主题" in message
    assert theme_application.config_file.read_bytes() == before


def test_theme_read_caches_literal_and_detects_external_edits(theme_application, monkeypatch):
    import nonebot_plugin_xiuxian_2.features.plugin_config.application as module

    original = module.ast.parse
    calls = []

    def counted_parse(*args, **kwargs):
        calls.append(1)
        return original(*args, **kwargs)

    monkeypatch.setattr(module.ast, "parse", counted_parse)
    assert theme_application.get_web_theme() == "jade"
    assert theme_application.get_web_theme() == "jade"
    assert len(calls) == 1
    theme_application.config_file.write_text(
        'class XiuConfig:\n    def __init__(self):\n        self.web_theme = "cinnabar"\n',
        encoding="utf-8",
    )
    assert theme_application.get_web_theme() == "cinnabar"
    assert len(calls) == 2


def test_failed_write_does_not_change_active_theme(theme_application):
    theme_application._writer = lambda *args: (False, "磁盘不可写")
    assert theme_application.save_values({"web_theme": "rose"}) == (False, "磁盘不可写")
    assert theme_application.get_web_theme() == "jade"


@pytest.fixture
def panel_client(theme_application, monkeypatch):
    monkeypatch.setattr(config_routes, "plugin_config_application", theme_application)
    monkeypatch.setattr(core, "ADMIN_IDS", {"panel-admin"})
    monkeypatch.setitem(core.app.config, "TESTING", True)
    monkeypatch.setitem(core.app.config, "SECRET_KEY", "panel-theme-test")
    client = core.app.test_client()
    with client.session_transaction() as session:
        session["admin_id"] = "panel-admin"
        session["_csrf_token"] = "panel-theme-csrf"
    return client


@pytest.mark.parametrize("theme", WEB_PANEL_THEMES)
def test_real_panel_template_and_save_route_use_selected_theme(panel_client, theme):
    saved = panel_client.post(
        "/save_config", json={"web_theme": theme},
        headers={"X-CSRF-Token": "panel-theme-csrf"},
    )
    assert saved.status_code == 200
    assert saved.json["success"] is True
    assert saved.json["web_theme"] == theme
    page = panel_client.get("/config").get_data(as_text=True)
    assert f'data-theme="{theme}"' in page
    assert 'role="tabpanel"' in page
    for key, label in WEB_PANEL_THEMES.items():
        assert f'data-theme-choice="{key}"' in page
        assert label in page
    assert 'ambient-light-field' not in page
    assert "localStorage.getItem('theme')" not in page
    assert "X-CSRF-Token" in page
    assert "pageCache" in page


def test_theme_route_preserves_csrf_and_rejects_invalid_values(panel_client, theme_application):
    before = theme_application.config_file.read_bytes()
    assert panel_client.post("/save_config", json={"web_theme": "sky"}).status_code == 403
    rejected = panel_client.post(
        "/save_config", json={"web_theme": "dark"},
        headers={"X-CSRF-Token": "panel-theme-csrf"},
    )
    assert rejected.json["success"] is False
    assert "web_theme" not in rejected.json
    assert theme_application.config_file.read_bytes() == before


def test_schema_theme_options_match_all_available_themes():
    assert CONFIG_EDITABLE_FIELDS["web_theme"]["options"] == list(WEB_PANEL_THEMES)


def test_panel_styles_are_light_local_and_do_not_override_message_navigation():
    root = Path(__file__).parents[1] / "nonebot_plugin_xiuxian_2/adapters/web"
    style = (root / "panel_static/style.css").read_text(encoding="utf-8")
    assert "color-scheme: light" in style
    assert "ambient-light" not in style
    assert "linear-gradient" not in style
    assert ".modal { display: none;" in style
    base = (root / "panel_templates/base.html").read_text(encoding="utf-8")
    assert "cdnjs.cloudflare.com" not in base
    assert "assets/fontawesome/css/all.min.css" in base
    assert base.index("window.history.pushState({spaPage: true}") < base.index("await executePageScripts(main, absoluteUrl, token)")
    message = (root / "panel_templates/messages.html").read_text(encoding="utf-8")
    assert "body.messages-layout nav {" not in message
    assert "body.messages-layout nav a span {" not in message
    for name in ("fa-solid-900", "fa-regular-400", "fa-brands-400"):
        assert (root / f"panel_static/assets/fontawesome/webfonts/{name}.woff2").is_file()


def test_section_boundaries_do_not_depend_on_undefined_legacy_colors():
    root = Path(__file__).parents[1] / "nonebot_plugin_xiuxian_2/adapters/web"
    style = (root / "panel_static/style.css").read_text(encoding="utf-8")
    assert "--section-border-color: color-mix(in srgb, var(--border-color) 70%, var(--text-secondary))" in style
    for path in [*root.glob("panel_templates/*.html"), *root.glob("panel_static/**/*.css")]:
        assert "--glass-border-muted" not in path.read_text(encoding="utf-8"), path.name
    for name in ("activity", "reward_center"):
        template = (root / f"panel_templates/{name}.html").read_text(encoding="utf-8")
        assert "border: 1px solid var(--section-border-color)" in template
    economy = (root / "panel_templates/economy_logs.html").read_text(encoding="utf-8")
    assert "--primary-color" not in economy and "--card-bg" not in economy
    assert "border-color: var(--accent-color)" in economy
