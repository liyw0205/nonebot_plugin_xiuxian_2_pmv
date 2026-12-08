from __future__ import annotations

from html.parser import HTMLParser
import importlib
import json
import re
from pathlib import Path
import shutil
import subprocess

import tests
import nonebot
import pytest

nonebot.init()
from nonebot_plugin_xiuxian_2.adapters.web import core

for _name in ("pages", "system", "database", "backups", "command_registry_web", "messages", "commands", "activity", "reward_center", "scheduler", "logs", "economy_logs"):
    importlib.import_module("nonebot_plugin_xiuxian_2.adapters.web." + _name)

ROOT = Path(__file__).parents[1] / "nonebot_plugin_xiuxian_2/adapters/web"


class InlineScripts(HTMLParser):
    def __init__(self):
        super().__init__()
        self.scripts = []
        self.current = None

    def handle_starttag(self, tag, attrs):
        if tag == "script" and "src" not in dict(attrs):
            self.current = []

    def handle_data(self, data):
        if self.current is not None:
            self.current.append(data)

    def handle_endtag(self, tag):
        if tag == "script" and self.current is not None:
            self.scripts.append("".join(self.current))
            self.current = None


def run_node(source, payload):
    node = shutil.which("node")
    if node is None:
        pytest.skip("Node is required for frontend JavaScript contract checks")
    result = subprocess.run(
        [node, "-e", source], input=json.dumps(payload), text=True,
        capture_output=True, timeout=20,
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("template,path,context", [
    ("home.html", "/", {"admin_id": "test-admin"}),
    ("database.html", "/database", {"tables": {
        "修仙数据库": {"path": "/data/xiuxian/long-directory-name/test.db", "tables": {
            "users": {"name": "用户", "fields": ["user_id"]},
        }},
    }}),
    ("config.html", "/config", {"config_by_category": {}, "web_themes": {"jade": "青玉"}, "web_theme": "jade"}),
    ("backups.html", "/backups", {}),
    ("update.html", "/update", {}),
    ("terminal.html", "/terminal", {"admin_id": "test-admin"}),
    ("messages.html", "/messages", {}),
    ("command_registry.html", "/command_registry", {
        "stats": {"total": 1, "disabled": 0, "categories": 1},
        "groups": [{"category": "cultivation", "label": "基础", "total": 1, "disabled_count": 0,
                    "commands": [{"name": "修炼", "disabled": False}]}],
        "active_category": "cultivation", "filters": {"q": "", "category": "", "only_disabled": False},
    }),
    ("table_view.html", "/table/users", {
        "table_name": "users", "table_info": {"name": "用户", "fields": ["user_id"]},
        "primary_key": "user_id", "search_field": "", "search_condition": "=",
        "search_value": "", "data": {"total": 1, "page": 1, "per_page": 1,
                                      "total_pages": 1, "data": [{"user_id": "10000"}]},
    }),
    ("row_edit.html", "/table/users/10000", {
        "table_name": "users", "table_info": {"name": "用户", "fields": ["user_id"]},
        "primary_key_fields": ["user_id"], "is_composite_key": False,
        "row_data": {"user_id": "10000"},
    }),
])
def test_rendered_page_scripts_compile_and_scope_exists_before_content(template, path, context):
    with core.app.test_request_context(path):
        core.session["admin_id"] = "test-admin"
        page = core.render_template(template, **context)
    parser = InlineScripts()
    parser.feed(page)
    run_node(
        "const vm=require('node:vm'); const scripts=JSON.parse(require('node:fs').readFileSync(0,'utf8')); "
        "for(const script of scripts) new vm.Script(script);", parser.scripts,
    )
    if template == "config.html":
        assert "pageEvents.abort()" in page
        assert "window.__xiuxianPageCleanup" in page
    else:
        assert page.index("window.XiuxianPageScope = function") < page.index("= window.XiuxianPageScope()")


def test_page_scope_cancels_timers_fetch_and_only_removes_its_own_handlers():
    parser = InlineScripts()
    parser.feed((ROOT / "panel_templates/base.html").read_text(encoding="utf-8"))
    run_node(r"""
const assert = require('node:assert/strict');
const vm = require('node:vm');
const source = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));
let lastInit;
const window = {
    location: {href: 'http://localhost/backups', origin: 'http://localhost'},
    fetch: async (input, init) => { lastInit=init; return {json: async () => ({success: true})}; },
    setTimeout, clearTimeout, setInterval, clearInterval
};
const document = {querySelector: () => ({getAttribute: () => 'csrf-test'})};
vm.runInNewContext(source, {window, document, AbortController, Request, Headers, URL, DOMException});
(async () => {
    const page = window.XiuxianPageScope();
    let calls = 0;
    page.setTimeout(() => calls++, 5);
    page.setInterval(() => calls++, 5);
    page.expose({action: () => 'old', unchanged: () => 'old'});
    const replacement = () => 'new';
    window.action = replacement;
    const response = await page.fetch('/save', {method: 'POST'});
    assert.equal(lastInit.headers.get('X-CSRF-Token'), 'csrf-test');
    assert.equal(lastInit.signal.aborted, false);
    page.cleanup();
    assert.equal(lastInit.signal.aborted, true);
    await assert.rejects(() => response.json(), {name: 'AbortError'});
    await new Promise(resolve => setTimeout(resolve, 20));
    assert.equal(calls, 0);
    assert.equal(window.action, replacement);
    assert.equal(window.unchanged, undefined);
})().catch(error => { console.error(error); process.exit(1); });
""", parser.scripts[0])


def test_navigation_and_mobile_controls_do_not_reintroduce_whole_page_reload():
    base = (ROOT / "panel_templates/base.html").read_text(encoding="utf-8")
    assert "pageRequest?.abort()" in base
    assert "await executePageScripts" in base
    assert "navigationError" in base
    assert "window.location.reload()" not in base
    assert base.index("rememberPageState();") < base.index("cleanupCurrentPage();")
    ui = (ROOT / "panel_static/components/ui.js").read_text(encoding="utf-8")
    assert "cloneNode" not in ui
    assert "ui-cell-detail" in ui
    assert "messageObserver?.disconnect()" in ui
    for template in ("command_registry.html", "table_view.html", "row_edit.html"):
        source = (ROOT / "panel_templates" / template).read_text(encoding="utf-8")
        assert "location.reload()" not in source
        assert "window.__xiuxianPageCleanup" in source


def test_shared_feedback_and_selected_states_keep_their_accessibility_contract():
    ui = (ROOT / "panel_static/components/ui.js").read_text(encoding="utf-8")
    run_node("new (require('node:vm').Script)(JSON.parse(require('node:fs').readFileSync(0,'utf8')));", ui)
    assert "dialog.showModal()" in ui
    assert "dialog.addEventListener(\"close\"" in ui
    assert "invoker.focus({preventScroll: true})" in ui
    assert "toasts.size > 3" in ui
    messages = (ROOT / "panel_templates/messages.html").read_text(encoding="utf-8")
    for dialog in ("broadcastDialog", "messageConfigOverlay", "sessionRemarkDialog"):
        assert f'<dialog id="{dialog}"' in messages
    assert "background: var(--surface-glass-strong) !important" not in messages
    assert "alert(" not in messages
    assert "window.prompt(" not in messages
    css = (ROOT / "panel_static/components/ui.css").read_text(encoding="utf-8")
    assert ".mode-toggle-card[aria-pressed='true']:hover" in css
    assert ".composer-actions .btn { flex: 0 0 auto; white-space: nowrap;" in css
    database = (ROOT / "panel_templates/database.html").read_text(encoding="utf-8")
    assert '<details class="database-entry"' in database
    assert 'class="database-entry-title"' in database
    assert '<section class="stats-grid">' not in database


def test_section_navigation_preserves_panels_and_scopes_nested_groups():
    ui = (ROOT / "panel_static/components/ui.js").read_text(encoding="utf-8")
    source = ui[ui.index("const tabGroups = new WeakMap();"):ui.index("/* ---------- Page init ---------- */")]
    run_node(r"""
const assert = require('node:assert/strict');
const vm = require('node:vm');
const source = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));
const elements = new Map(), stored = new Map();
class Element extends EventTarget {
    constructor(id, hidden = false) {
        super(); this.id=id; this.hidden=hidden; this.dataset={}; this.attributes={};
        this.scrollLeft=0; this.scrollTop=0; this.classes=new Set();
        this.classList={toggle:(name, active) => active ? this.classes.add(name) : this.classes.delete(name)};
        elements.set(id, this);
    }
    setAttribute(name, value) { this.attributes[name]=value; }
    getAttribute(name) { return this.attributes[name]; }
    querySelectorAll() { return this.tabs; }
    focus() { document.activeElement=this; }
    getBoundingClientRect() { return this.rect || {left:0, right:200, top:0, bottom:40}; }
}
const document={getElementById:id=>elements.get(id)};
const context={window:{}, document, location:{pathname:'/update'}, WeakMap, CustomEvent,
    sessionStorage:{getItem:key=>stored.get(key), setItem:(key,value)=>stored.set(key,value)}};
vm.createContext(context); vm.runInContext(source, context);
function group(id, panels) {
    const nav=new Element(id);
    nav.tabs=panels.map((panel, index)=>{
        const tab=new Element(`${id}-${index}`); tab.dataset.uiTab=panel.id; return tab;
    });
    return nav;
}
const monitor=new Element('monitor'), service=new Element('service', true);
monitor.inputValue='unsaved';
const outer=group('outer', [monitor, service]);
const local=new Element('local'), cloud=new Element('cloud', true);
const nested=group('nested', [local, cloud]);
let changes=0; outer.addEventListener('xiuxian:tab-change', ()=>changes++);
context.selectTab('outer', 'monitor');
context.selectTab('nested', 'local');
outer.tabs[1].dispatchEvent(new Event('click'));
assert.equal(monitor.hidden, true); assert.equal(service.hidden, false);
assert.equal(outer.tabs[1].attributes['aria-selected'], 'true');
assert.equal(outer.tabs[0].tabIndex, -1);
assert.equal(service.attributes['aria-labelledby'], outer.tabs[1].id);
context.selectTab('nested', 'cloud');
assert.equal(service.hidden, false); assert.equal(outer.dataset.activePanel, 'service');
assert.equal(cloud.hidden, false); assert.equal(local.hidden, true);
const key=new Event('keydown', {cancelable:true}); Object.defineProperty(key, 'key', {value:'Home'});
outer.tabs[1].dispatchEvent(key);
assert.equal(key.defaultPrevented, true); assert.equal(document.activeElement, outer.tabs[0]);
assert.equal(monitor.inputValue, 'unsaved'); assert.equal(monitor.hidden, false);
const before=changes;
context.selectTab('outer', 'monitor');
assert.equal(changes, before);
outer.setAttribute('aria-orientation', 'vertical');
outer.tabs[1].rect={left:0, right:200, top:80, bottom:120};
const down=new Event('keydown', {cancelable:true}); Object.defineProperty(down, 'key', {value:'ArrowDown'});
outer.tabs[0].dispatchEvent(down);
assert.equal(down.defaultPrevented, true); assert.equal(document.activeElement, outer.tabs[1]);
assert.equal(outer.scrollTop, 80);
assert.equal(service.hidden, false);
context.selectTab('outer', 'monitor');
const afterVertical=changes;
assert.equal(context.selectTab('outer', 'missing'), false);
assert.equal(stored.get('xiuxian:tabs:/update:outer'), 'monitor');
// Enhancing the same DOM twice must not attach duplicate click listeners.
context.enhanceTabs(outer); outer.tabs[1].dispatchEvent(new Event('click'));
assert.equal(changes, afterVertical+1);
// Re-entering the page restores its last section without rebuilding panels.
const replacement=group('outer', [new Element('monitor'), new Element('service', true)]);
context.enhanceTabs(replacement);
assert.equal(replacement.dataset.activePanel, 'service');
""", source)


def test_continuous_message_scroll_does_not_starve_history_loading():
    source = (ROOT / "panel_templates/messages.html").read_text(encoding="utf-8")
    function = re.search(r"function onMessageListScroll\(\) \{.*?\n\}", source, re.S).group()
    run_node(r"""
const assert=require('node:assert/strict');
const vm=require('node:vm');
const source=JSON.parse(require('node:fs').readFileSync(0,'utf8'));
let timer, scheduled=0, loads=0;
const context={historyScrollTimer:null, hasUnreadWhileReadingHistory:true,
  document:{getElementById:()=>({})}, shouldStickToBottom:()=>false, hideUnreadHint:()=>{},
  setTimeout:cb=>{timer=cb;scheduled++;return scheduled;},
  maybePrefetchHistoryOnScroll:()=>loads++};
vm.createContext(context);vm.runInContext(source,context);
for(let i=0;i<100;i++)context.onMessageListScroll();
assert.equal(scheduled,1);
timer();assert.equal(loads,1);assert.equal(context.historyScrollTimer,null);
context.onMessageListScroll();timer();assert.equal(loads,2);
""", function)
