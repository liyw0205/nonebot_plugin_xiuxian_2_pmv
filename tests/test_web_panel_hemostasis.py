from __future__ import annotations

from html.parser import HTMLParser
from pathlib import Path
import json
import re
import shutil
import subprocess

import pytest


ROOT = Path(__file__).parents[1] / "nonebot_plugin_xiuxian_2/adapters/web"
MESSAGES_HTML = (ROOT / "panel_templates/messages.html").read_text(encoding="utf-8")
BASE_HTML = (ROOT / "panel_templates/base.html").read_text(encoding="utf-8")


def run_node(source: str, payload: dict | str) -> None:
    node = shutil.which("node")
    if node is None:
        pytest.skip("Node is required for frontend JavaScript contract checks")
    data = json.dumps(payload)
    result = subprocess.run(
        [node, "-e", source], input=data, text=True, capture_output=True, timeout=20
    )
    assert result.returncode == 0, result.stderr


def extract_function(source: str, name: str) -> str:
    match = re.search(rf"(?:async )?function {re.escape(name)}\(.*?\n\}}", source, re.S)
    assert match, f"function {name} not found"
    return match.group()


class MetaParser(HTMLParser):
    def __init__(self):
        super().__init__()
        self.metas = []

    def handle_starttag(self, tag, attrs):
        if tag == "meta":
            self.metas.append(dict(attrs))


def test_csrf_meta_and_js_readers_share_xiuxian_csrf_token_with_fallback():
    parser = MetaParser()
    parser.feed(BASE_HTML)
    names = [m.get("name") for m in parser.metas]
    assert "xiuxian-csrf-token" in names

    for script in (
        (ROOT / "panel_static/core/api.js").read_text(encoding="utf-8"),
        (ROOT / "static/core/api.js").read_text(encoding="utf-8"),
    ):
        assert 'meta[name="xiuxian-csrf-token"]' in script
        assert 'meta[name="csrf-token"]' in script
        assert script.index('meta[name="xiuxian-csrf-token"]') < script.index('meta[name="csrf-token"]')

    run_node(
        r"""
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const [apiSource, legacySource] = JSON.parse(fs.readFileSync(0, 'utf8'));
for (const source of [apiSource.replace(/^export\s+/gm, ''), legacySource.replace(/^export\s+/gm, '')]) {
    const metaAttrs = {'xiuxian-csrf-token': 'primary-token', 'csrf-token': 'legacy-token'};
    const document = {querySelector: sel => {
        const match = /meta\[name="([^"]+)"\]/.exec(sel);
        if (match && metaAttrs[match[1]]) return {content: metaAttrs[match[1]]};
        return null;
    }};
    let sentHeaders;
    const context = {document, Headers, crypto: {randomUUID: () => 'req-1'},
        setTimeout, clearTimeout, AbortController,
        fetch: async (url, init) => { sentHeaders = init.headers; return {ok: true, json: async () => ({data: {ok: 1}})}; }};
    vm.createContext(context);
    vm.runInContext(source, context);
    (async () => {
        await context.requestJson('/save', {method: 'POST'});
        assert.equal(sentHeaders.get('X-CSRF-Token'), 'primary-token');
        delete metaAttrs['xiuxian-csrf-token'];
        await context.requestJson('/save', {method: 'POST'});
        assert.equal(sentHeaders.get('X-CSRF-Token'), 'legacy-token');
    })().catch(e => { console.error(e); process.exit(1); });
}
""",
        [
            (ROOT / "panel_static/core/api.js").read_text(encoding="utf-8"),
            (ROOT / "static/core/api.js").read_text(encoding="utf-8"),
        ],
    )


def test_dompurify_fallback_escapes_raw_html():
    snippet = extract_function(MESSAGES_HTML, "renderMarkdown")
    run_node(
        r"""
const assert = require('node:assert/strict');
const vm = require('node:vm');
const src = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));
function escapeHtml(s) { return String(s ?? '').replace(/[&<>"']/g, m => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[m])); }
for (const domPurify of [undefined, null, {}]) {
    const marked = {Renderer: function() {}, parse: () => '<img src=x onerror="alert(1)">' + '<b>"hi"</b>'};
    const ctx = {window: {DOMPurify: domPurify, marked}, escapeHtml, marked,
        replaceMentionsForMarkdown: t => t};
    vm.runInNewContext(src, ctx);
    const out = ctx.renderMarkdown('**x**', {});
    assert.ok(out.includes('&lt;img src=x onerror=&quot;alert(1)&quot;&gt;'), out);
    assert.ok(!out.includes('<img src=x'), out);
}
const safeMarked = {Renderer: function() {}, parse: () => '<p>ok</p><img src=x>'};
const safeCtx = {window: {DOMPurify: {sanitize: html => html.replace(/<img[^>]*>/g, '')}, marked: safeMarked}, escapeHtml,
    marked: {Renderer: function() {}, parse: () => '<p>ok</p><img src=x>'}, replaceMentionsForMarkdown: t => t};
vm.runInNewContext(src, safeCtx);
assert.ok(safeCtx.renderMarkdown('**x**').includes('<p>ok</p>'));
""",
        snippet,
    )


def test_sticker_rendering_uses_escaped_data_attributes_and_delegated_events():
    sticker_section = MESSAGES_HTML[
        MESSAGES_HTML.index("function renderStickerTabs()"):MESSAGES_HTML.index("function selectStickerPack(")
    ]
    assert "onclick=" not in sticker_section
    assert 'data-pack-id="${escapeHtml(p.id)}"' in sticker_section
    assert 'data-sticker-token="${escapeHtml(token)}"' in sticker_section
    assert 'src="${escapeHtml(url)}"' in sticker_section

    handlers = "\n".join(
        extract_function(MESSAGES_HTML, name)
        for name in (
            "handleStickerTabsClick",
            "handleStickerDetailClick",
            "handleStickerGridClick",
        )
    )
    run_node(
        r"""
const assert = require('node:assert/strict');
const vm = require('node:vm');
const src = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));
let activePack = '', downloaded = '', sent = '';
const context = {
    stickerCatalog: {packs: [
        {id: 'p1" onclick="evil()', name: '<b>Pack</b>', installed: true, count: 1,
         items: [{token: 'p1/a" onerror="x', id: 'a', url: 'x" onerror="evil()'}]},
        {id: 'p2', name: 'Pack2', installed: false}
    ]},
    stickerActivePackId: '',
    escapeHtml: s => String(s ?? '').replace(/[&<>"']/g, m => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[m])),
    selectStickerPack: id => { activePack = id; },
    downloadStickerPack: id => { downloaded = id; },
    sendSticker: token => { sent = token; },
    document: {getElementById: id => context.els[id]},
    els: {stickerTabs: {innerHTML: ''}, stickerGrid: {innerHTML: ''}, stickerPackDetail: {innerHTML: '', classList: {add() {}, remove() {}}}}
};
vm.createContext(context);
vm.runInContext(src, context);
context.renderStickerTabs();
context.renderStickerGrid();
assert.ok(!/onclick\s*="/i.test(context.els.stickerTabs.innerHTML));
assert.ok(!context.els.stickerTabs.innerHTML.includes('<b>Pack</b>'));
assert.ok(!/onclick\s*="/i.test(context.els.stickerGrid.innerHTML));
assert.ok(!/onerror\s*="/i.test(context.els.stickerGrid.innerHTML));
context.handleStickerTabsClick({target: {closest: () => ({dataset: {packId: 'pack-b'}})}});
assert.equal(activePack, 'pack-b');
context.handleStickerGridClick({target: {closest: () => ({dataset: {stickerToken: 'pack-b/1'}})}});
assert.equal(sent, 'pack-b/1');
context.handleStickerDetailClick({target: {closest: () => ({dataset: {downloadPackId: 'pack-c'}})}});
assert.equal(downloaded, 'pack-c');
context.stickerActivePackId = 'p2';
context.renderStickerGrid();
assert.ok(!/onclick\s*="/i.test(context.els.stickerPackDetail.innerHTML));
assert.ok(context.els.stickerPackDetail.innerHTML.includes('data-download-pack-id="p2"'));
""",
        sticker_section + "\n" + handlers,
    )


def test_message_polling_pauses_when_hidden_backs_off_and_cancels():
    functions = "\n".join(
        extract_function(MESSAGES_HTML, name)
        for name in (
            "getNextPollDelay",
            "clearAutoRefreshTimer",
            "abortPollRequests",
            "scheduleNextPoll",
            "runAutoRefreshTick",
            "handleAutoRefreshVisibilityChange",
            "handleAutoRefreshPageHide",
        )
    )
    ensure_refresh = extract_function(MESSAGES_HTML, "ensureAutoRefresh")
    assert "setInterval" not in ensure_refresh

    run_node(
        r"""
const assert = require('node:assert/strict');
const vm = require('node:vm');
const src = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));
(async () => {
    const timers = new Map();
    let nextTimer = 1;
    const listeners = {};
    const context = {
        clearTimeout: id => timers.delete(id),
        setTimeout: (cb, delay) => { const id = nextTimer++; timers.set(id, {cb, delay}); return id; },
        AbortController, console: {error() {}},
        document: {hidden: false, addEventListener: (t, fn) => { listeners[t] = fn; },
            getElementById: () => ({classList: {add() {}}, title: ''})},
        pageScope: {signal: {aborted: false}},
        currentSession: {scene: 'group', target_id: '1'},
        refreshPending: false, autoRefresh: true, autoRefreshTimer: null,
        pollAbortController: null, pollInFlight: false, pollRerunRequested: false,
        pollDisposed: false, pollIdleRounds: 0, pollFailureCount: 0,
        POLL_BASE_INTERVAL_MS: 2000, POLL_MAX_BACKOFF_MS: 30000,
        results: [], sessionResults: [], activeCalls: 0, maxConcurrent: 0, fetchSignals: [],
        loadSessionUpdates: async signal => { context.fetchSignals.push(signal); return context.sessionResults.shift() ?? false; },
        loadMessagesSince: async signal => { context.fetchSignals.push(signal); return context.results.shift() ?? false; },
    };
    context.addMessagePageListener = (target, type, fn) => { listeners[type] = fn; };
    vm.createContext(context);
    vm.runInContext(src, context);

    // Delay curve: idle backoff and failure backoff
    assert.equal(context.getNextPollDelay(0, 0), 2000);
    assert.equal(context.getNextPollDelay(3, 0), 3000);
    assert.equal(context.getNextPollDelay(4, 0), 5000);
    assert.equal(context.getNextPollDelay(5, 0), 10000);
    assert.equal(context.getNextPollDelay(30, 0), 10000);
    assert.equal(context.getNextPollDelay(0, 1), 3000);
    assert.equal(context.getNextPollDelay(0, 2), 6000);
    assert.equal(context.getNextPollDelay(0, 3), 12000);
    assert.equal(context.getNextPollDelay(0, 10), 30000);

    // Hidden page never schedules or fetches
    context.document.hidden = true;
    context.ensureAutoRefresh();
    assert.equal(timers.size, 0);
    await context.runAutoRefreshTick();
    assert.equal(context.fetchSignals.length, 0);

    // Visible triggers immediate pull
    context.document.hidden = false;
    context.handleAutoRefreshVisibilityChange();
    await new Promise(r => setImmediate(r));
    assert.equal(context.fetchSignals.length, 2);
    assert.equal(timers.size, 1);

    // Idle rounds gradually slow polling to max 10s
    for (let i = 0; i < 5; i++) {
        const [t] = [...timers.values()];
        timers.clear();
        await t.cb();
    }
    assert.equal([...timers.values()][0].delay, 10000);

    // Failure triggers exponential backoff
    context.loadMessagesSince = async () => { throw new Error('network down'); };
    let [t] = [...timers.values()]; timers.clear(); await t.cb();
    [t] = [...timers.values()]; timers.clear(); await t.cb();
    assert.equal([...timers.values()][0].delay, 6000);

    // Success resets failure backoff and idle counter
    context.results.push(true);
    context.loadMessagesSince = async signal => { context.fetchSignals.push(signal); return context.results.shift() ?? false; };
    [t] = [...timers.values()]; timers.clear(); await t.cb();
    assert.equal(context.pollFailureCount, 0);
    assert.equal(context.pollIdleRounds, 0);
    assert.equal([...timers.values()][0].delay, 2000);

    // Visibility hidden aborts in-flight fetch and stops timers
    let aborted = false;
    context.loadSessionUpdates = signal => new Promise((resolve, reject) => {
        signal.addEventListener('abort', () => { aborted = true; reject(Object.assign(new Error('aborted'), {name: 'AbortError'})); });
    });
    [t] = [...timers.values()]; timers.clear();
    const inflight = t.cb();
    await new Promise(r => setImmediate(r));
    context.document.hidden = true;
    context.handleAutoRefreshVisibilityChange();
    await inflight;
    assert.equal(aborted, true);
    assert.equal(timers.size, 0);
    assert.equal(context.pollFailureCount, 0);

    // pagehide cancels pending timer
    context.handleAutoRefreshPageHide();
    assert.equal(context.pollDisposed, true);
})().catch(e => { console.error(e); process.exit(1); });
""",
        functions + "\n" + ensure_refresh,
    )
