from __future__ import annotations

from html.parser import HTMLParser
import importlib
import json
import re
from pathlib import Path
import shutil
import sqlite3
import subprocess

import tests
import nonebot
import pytest

nonebot.init()
from nonebot_plugin_xiuxian_2.adapters.web import core

for _name in ("pages", "system", "database", "backups", "command_registry_web", "messages", "commands", "activity", "reward_center", "scheduler", "logs", "economy_logs"):
    importlib.import_module("nonebot_plugin_xiuxian_2.adapters.web." + _name)

ROOT = Path(__file__).parents[1] / "nonebot_plugin_xiuxian_2/adapters/web"


def test_functional_sections_switch_separators_on_small_screens():
    style = (ROOT / "panel_static/style.css").read_text(encoding="utf-8")
    ui = (ROOT / "panel_static/components/ui.css").read_text(encoding="utf-8")
    assert ".command-grid > .tab-content, .config-workspace > .tab-content { border-left: 1px solid var(--section-border-color)" in style
    mobile = style.split("@media (max-width: 900px)", 1)[1]
    assert "border-bottom: 1px solid var(--section-border-color)" in mobile
    assert ".command-grid > .tab-content, .config-workspace > .tab-content { border-left: 0; padding-left: 0; }" in mobile
    assert ".ui-section-columns > * + * { border-left: 1px solid var(--section-border-color)" in ui
    stacked = ui.split("@media (max-width: 768px)", 1)[1].split("body.app-shell", 1)[0]
    assert "border-left: 0" in stacked and "border-top: 1px solid var(--section-border-color)" in stacked
    assert ".database-entry[open] > summary { border-bottom: 1px solid var(--section-border-color)" in ui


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


@pytest.fixture
def panel_ledger_client(tmp_path, monkeypatch):
    from nonebot_plugin_xiuxian_2.adapters.web import economy_logs
    from nonebot_plugin_xiuxian_2.features.economy_ledger.repository import EconomyLedgerSqlRepository

    database = tmp_path / "ledger.db"
    with sqlite3.connect(database) as connection:
        connection.execute("""CREATE TABLE economy_log (
            id INTEGER PRIMARY KEY, user_id TEXT, source TEXT, action TEXT,
            stone_delta INTEGER, created_at TEXT
        )""")
        connection.executemany(
            "INSERT INTO economy_log VALUES (?, ?, ?, ?, ?, ?)",
            [(1, "u1", "quest", "claim", 50, "2026-01-01 10:00:00"),
             (2, "u1", "quest", "claim", 30, "2026-01-02 10:00:00"),
             (3, "u2", "shop", "buy", -20, "2026-01-03 10:00:00")],
        )
    monkeypatch.setattr(economy_logs.ledger, "repository", EconomyLedgerSqlRepository(database))
    monkeypatch.setattr(core, "ADMIN_IDS", {"test-admin"})
    client = core.app.test_client()
    with client.session_transaction() as session:
        session["admin_id"] = "test-admin"
    return client


@pytest.mark.parametrize("path", [
    "/economy_logs", "/pages/economy_logs",
    "/economy_logs?source=quest&page_size=1&page=2",
    "/pages/economy_logs?source=missing",
])
def test_economy_ledger_panel_routes_render_the_spa_shell(panel_ledger_client, path, monkeypatch):
    from nonebot_plugin_xiuxian_2.adapters.web import economy_logs
    monkeypatch.setattr(economy_logs.ledger, "query_page", lambda args: pytest.fail("shell must not query ledger"))
    response = panel_ledger_client.get(path, follow_redirects=True)
    assert response.status_code == 200
    html = response.get_data(as_text=True)
    assert '<main class="container" id="pageContent">' in html
    assert 'href="/economy_logs" data-refresh-page="true" class="active"' in html
    assert 'id="economyContent" aria-busy="true"' in html
    assert "正在加载经济流水" in html
    parser = InlineScripts()
    parser.feed(html)
    run_node(
        "const vm=require('node:vm'); for(const script of "
        "JSON.parse(require('node:fs').readFileSync(0,'utf8'))) new vm.Script(script);",
        parser.scripts,
    )
    assert "window.__xiuxianPageCleanup" in html


def test_economy_ledger_panel_pagination_and_export_preserve_filters(panel_ledger_client):
    from urllib.parse import parse_qs, urlsplit

    response = panel_ledger_client.get("/pages/economy_logs/content?source=quest&page_size=1")
    html = response.json["content"]
    assert 'class="economy-log-filters"' in html
    next_url = re.search(r'<a href="([^"]+)">下一页</a>', html).group(1).replace("&amp;", "&")
    assert parse_qs(urlsplit(next_url).query) == {"source": ["quest"], "page_size": ["1"], "page": ["2"]}
    next_page = panel_ledger_client.get(next_url, follow_redirects=True)
    assert next_page.status_code == 200
    assert "source=quest" in next_page.get_data(as_text=True)
    next_content = panel_ledger_client.get("/pages/economy_logs/content?" + urlsplit(next_url).query)
    assert "当前第 2 / 2 页" in next_content.json["content"]
    for path in ("/economy_logs/export?source=quest", "/api/v1/economy-logs/export?source=quest"):
        export = panel_ledger_client.get(path)
        assert export.status_code == 200
        assert export.mimetype == "text/csv"
        assert "u1" in export.get_data(as_text=True)
        assert "u2" not in export.get_data(as_text=True)


def test_economy_ledger_panel_empty_database_and_anonymous_access(panel_ledger_client, tmp_path, monkeypatch):
    from nonebot_plugin_xiuxian_2.adapters.web import economy_logs
    from nonebot_plugin_xiuxian_2.features.economy_ledger.repository import EconomyLedgerSqlRepository

    monkeypatch.setattr(economy_logs.ledger, "repository", EconomyLedgerSqlRepository(tmp_path / "missing.db"))
    response = panel_ledger_client.get("/economy_logs", follow_redirects=True)
    assert response.status_code == 200
    assert b'id="pageContent"' in response.data
    content = panel_ledger_client.get("/pages/economy_logs/content")
    assert "修仙数据库不存在" in content.json["content"]
    anonymous = core.app.test_client()
    for path in ("/economy_logs", "/pages/economy_logs", "/pages/economy_logs/content", "/api/v1/economy-logs", "/economy_logs/export"):
        denied = anonymous.get(path)
        assert denied.status_code in {302, 401, 403}
        assert b'id="pageContent"' not in denied.data


@pytest.mark.parametrize("path", ["/", "/config", "/messages", "/command_registry", "/pages/economy_logs"])
def test_panel_navigation_returns_only_content_and_keeps_authentication(panel_ledger_client, path):
    headers = {"X-Xiuxian-Fragment": "1"}
    response = panel_ledger_client.get(path, headers=headers)
    assert response.status_code == 200
    assert response.json["success"]
    assert response.json["csrfToken"]
    parser = InlineScripts()
    parser.feed(response.json["content"])
    run_node("const vm=require('node:vm'); for(const s of JSON.parse(require('node:fs').readFileSync(0,'utf8'))) new vm.Script(s);",
             parser.scripts)
    assert "<html" not in response.json["content"]
    assert 'class="app-sidebar"' not in response.json["content"]
    assert "pageCache = new Map" not in response.json["content"]
    assert response.headers["Cache-Control"] == "private, no-store"
    assert "X-Xiuxian-Fragment" in response.vary
    full = panel_ledger_client.get(path)
    assert full.status_code == 200
    assert b'<html' in full.data
    assert len(response.data) < len(full.data)
    anonymous = core.app.test_client().get(path, headers=headers)
    assert anonymous.status_code in {302, 401, 403}
    assert not anonymous.is_json or "content" not in (anonymous.json or {})


def test_dashboard_sections_use_independent_expiry_and_fresh_reads(panel_ledger_client, monkeypatch):
    from nonebot_plugin_xiuxian_2.adapters.web import system
    from nonebot_plugin_xiuxian_2.infrastructure.cache.shared_read_cache import ProcessReadCache
    now = [0]
    calls = {"stats": 0, "system": 0, "processes": 0}
    monkeypatch.setattr(system, "dashboard_cache", ProcessReadCache(clock=lambda: now[0]))
    def collect(name):
        calls[name] += 1
        return {"sample": calls[name]}
    monkeypatch.setattr(system, "_collect_dashboard_stats", lambda: collect("stats"))
    monkeypatch.setattr(system, "_collect_system_snapshot", lambda: collect("system"))
    monkeypatch.setattr(system, "_collect_process_snapshot", lambda limit: collect("processes"))
    for _ in range(2):
        stats = panel_ledger_client.get("/api/dashboard/summary?section=stats").json
        assert stats["stats"] == {"sample": 1}
        assert "system" not in stats and "processes" not in stats
    assert calls == {"stats": 1, "system": 0, "processes": 0}
    panel_ledger_client.get("/api/dashboard/summary?section=system")
    now[0] = 6
    panel_ledger_client.get("/api/dashboard/summary?section=system")
    panel_ledger_client.get("/api/dashboard/summary?section=stats")
    assert calls == {"stats": 1, "system": 2, "processes": 0}
    now[0] = 31
    assert panel_ledger_client.get("/api/dashboard/summary?section=stats").json["stats"] == {"sample": 2}
    assert panel_ledger_client.get("/api/dashboard/summary?section=stats&fresh=1").json["stats"] == {"sample": 3}
    assert panel_ledger_client.get("/api/dashboard/summary?section=stats").json["stats"] == {"sample": 3}
    assert panel_ledger_client.get("/api/dashboard/summary?section=invalid").status_code == 400
    assert core.app.test_client().get("/api/dashboard/summary?section=stats").status_code == 401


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


def test_read_cache_expiry_abort_failure_and_mutation_invalidation():
    base = (ROOT / "panel_templates/base.html").read_text(encoding="utf-8")
    read = base[base.index("        async function requestJson"):base.index("        async function loadCachedPage")]
    invalidate = base[base.index("        function invalidatePageCache"):base.index("        function findExactNavLinkForUrl")]
    run_node(r"""
const assert = require('node:assert/strict'), vm = require('node:vm');
const source = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));
let now=0, calls=0, reply={success:true, value:1}, pending;
const sandbox = {Headers, URL, DOMException, structuredClone, Date:{now:()=>now},
    window:{location:{origin:'http://localhost', href:'http://localhost/'}},
    fetch:async ()=>{calls++; if(pending) await pending;
        return {ok:true, status:200, json:async ()=>reply};}};
vm.createContext(sandbox);
vm.runInContext(`const readCache=new Map(), pageCache=new Map(); let cacheGeneration=0;
    const pageKey=url=>new URL(url, 'http://localhost').href;` + source, sandbox);
(async()=>{
    const read = sandbox.readJson;
    const first=await read('/api/one?filter=a', {cacheTtl:100}); first.value=99;
    assert.equal((await read('/api/one?filter=a', {cacheTtl:100})).value, 1);
    assert.equal(calls, 1);
    await read('/api/one?filter=b', {cacheTtl:100}); assert.equal(calls, 2);
    now=101; await read('/api/one?filter=a', {cacheTtl:100}); assert.equal(calls, 3);
    reply={success:true, value:2};
    assert.equal((await read('/api/one?filter=a', {cacheTtl:100, bypassCache:true})).value, 2);
    assert.equal((await read('/api/one?filter=a', {cacheTtl:100})).value, 2);
    assert.equal(calls, 4);
    await assert.rejects(()=>read('/api/one', {method:'POST'})); assert.equal(calls, 4);
    const controller=new AbortController(); controller.abort();
    await assert.rejects(()=>read('/api/one?filter=a', {signal:controller.signal}), {name:'AbortError'});
    reply={success:false, error:'read failed'};
    for(let i=0;i<2;i++) await assert.rejects(()=>read('/api/fail', {cacheTtl:100}), /read failed/);
    reply={success:true, value:3};
    let release; pending=new Promise(resolve=>release=resolve);
    const inFlight=read('/api/pending', {cacheTtl:100});
    sandbox.invalidatePageCache(); release(); await inFlight; pending=null;
    const before=calls; await read('/api/pending', {cacheTtl:100}); assert.equal(calls, before+1);
    reply={success:true, content:'x'.repeat(1000001)};
    const start=calls; await read('/api/large', {cacheTtl:100}); await read('/api/large', {cacheTtl:100});
    assert.equal(calls, start+2);
})().catch(error=>{console.error(error);process.exit(1);});
""", read + invalidate)


def test_page_libraries_are_local_and_keep_their_licenses():
    for template in ("messages.html", "logs.html"):
        html = (ROOT / "panel_templates" / template).read_text(encoding="utf-8")
        assert "cdn.jsdelivr.net" not in html
    vendor = ROOT / "panel_static/assets/vendor"
    for script, license_file in (
        ("marked-15.0.12/marked.min.js", "marked-15.0.12/LICENSE.md"),
        ("dompurify-3.5.1/purify.min.js", "dompurify-3.5.1/LICENSE"),
        ("ansi-up-5.1.0/ansi_up.js", "ansi-up-5.1.0/LICENSE"),
    ):
        run_node("new (require('node:vm').Script)(JSON.parse(require('node:fs').readFileSync(0,'utf8')));",
                 (vendor / script).read_text(encoding="utf-8"))
        assert (vendor / license_file).is_file()
        response = core.app.test_client().get("/static/assets/vendor/" + script)
        try:
            assert response.status_code == 200
            assert response.headers["Cache-Control"] == "public, max-age=31536000, immutable"
        finally:
            response.close()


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
    assert 'class="db-nav-item' in database and '<details class="database-entry"' not in database
    assert 'class="db-nav-label"' in database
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


def test_message_avatar_retries_once_then_keeps_the_mention_target():
    source = (ROOT / "panel_templates/messages.html").read_text(encoding="utf-8")
    functions = re.findall(
        r"function (?:escapeHtml|getInitial|isHttpUrl|renderAvatarImage|renderAvatar|onMessageAvatarError)\(.*?\n\}",
        source, re.S,
    )
    run_node(r"""
const assert = require('node:assert/strict');
const context = {};
require('node:vm').runInNewContext(JSON.parse(require('node:fs').readFileSync(0, 'utf8')), context);
const row = {user_id:'member', username:'alice', avatar:'https://example.invalid/a?v=1&size=2',
             avatar_fallback:'https://q.qlogo.cn/qqapp/app/member/0'};
const html = context.renderAvatar(row);
assert.ok(html.includes('src="https://example.invalid/a?v=1&amp;size=2"'));
assert.ok(html.includes('data-fallback="' + row.avatar_fallback + '"'));
const box = {dataset:{name:row.username, userId:row.user_id}};
const img = {matches:()=>true, src:row.avatar, dataset:{fallback:row.avatar_fallback}, parentElement:box};
context.onMessageAvatarError({target:img});
assert.equal(img.src, row.avatar_fallback);
assert.equal(img.dataset.fallback, undefined);
context.onMessageAvatarError({target:img});
assert.equal(box.textContent, 'A');
assert.equal(box.dataset.userId, row.user_id);
""", "\n".join(functions))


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
