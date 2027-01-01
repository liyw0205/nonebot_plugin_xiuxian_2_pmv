from __future__ import annotations

from pathlib import Path
import json
import re
import shutil
import subprocess

import pytest


ROOT = Path(__file__).parents[1] / "nonebot_plugin_xiuxian_2/adapters/web"
MESSAGES_HTML = (ROOT / "panel_templates/messages.html").read_text(encoding="utf-8")


def extract_function(source: str, name: str) -> str:
    match = re.search(rf"(?:async )?function {re.escape(name)}\(.*?\n\}}", source, re.S)
    assert match, f"function {name} not found"
    return match.group()


def run_node(source: str, payload: str) -> None:
    node = shutil.which("node")
    if node is None:
        pytest.skip("Node is required for frontend JavaScript contract checks")
    result = subprocess.run(
        [node, "-e", source], input=json.dumps(payload), text=True, capture_output=True, timeout=20
    )
    assert result.returncode == 0, result.stderr


def test_render_sessions_uses_keyed_diff_not_inner_html_rebuild():
    render_fn = extract_function(MESSAGES_HTML, "renderSessionsFromCache")
    assert "reconcileSessionList(" in render_fn
    assert "getSessionKey" in render_fn
    # innerHTML 仅用于空态占位与显式全量重置，不再拼接会话列表 HTML
    assert "list.innerHTML = sessionsCache.map" not in render_fn
    assert "list.innerHTML = ''" in render_fn
    for inner_html_use in re.findall(r"list\.innerHTML\s*=.*", render_fn):
        assert "empty-state" in inner_html_use or "list.innerHTML = ''" in inner_html_use

    update_fn = extract_function(MESSAGES_HTML, "updateSessionItemElement")
    # 保持原有 onclick/oncontextmenu、data-session-idx 与 active class 契约，不额外重复绑定监听器
    assert "data-session-key" in update_fn
    assert "data-session-idx" in update_fn
    assert "selectSession(" in update_fn
    assert "onSessionContextMenu(event, " in update_fn
    assert "classList.toggle('active'" in update_fn
    assert "addEventListener" not in update_fn
    # 头像只在变化时写 src
    assert "existingImg.getAttribute('src') !== avatarUrl" in update_fn


MOCK_DOM_JS = r"""
const assert = require('node:assert/strict');
const vm = require('node:vm');
const src = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));

const stats = { moves: 0, removes: 0, textWrites: 0, attrWrites: 0, srcWrites: 0, created: 0 };

class Element {
    constructor(tag) {
        this.tagName = tag.toUpperCase();
        this.childNodes = [];
        this.parentNode = null;
        this.attributes = {};
        this.classSet = new Set();
        this._text = '';
        this.scrollTop = 0;
        const self = this;
        this.classList = {
            add(...names) { names.forEach(n => self.classSet.add(n)); self._syncClass(); },
            remove(...names) { names.forEach(n => self.classSet.delete(n)); self._syncClass(); },
            contains(n) { return self.classSet.has(n); },
            toggle(n, force) {
                const next = force === undefined ? !self.classSet.has(n) : !!force;
                if (next) self.classSet.add(n); else self.classSet.delete(n);
                self._syncClass();
                return next;
            }
        };
        stats.created++;
    }
    _syncClass() { this.attributes.class = [...this.classSet].join(' '); }
    get className() { return this.attributes.class || ''; }
    set className(v) {
        this.classSet = new Set(String(v || '').split(/\s+/).filter(Boolean));
        this.attributes.class = String(v || '');
    }
    get children() { return this.childNodes.filter(n => n instanceof Element); }
    get textContent() {
        if (this.childNodes.length) return this.childNodes.map(n => n.textContent).join('');
        return this._text;
    }
    set textContent(v) {
        stats.textWrites++;
        this.childNodes.slice().forEach(n => this.removeChild(n));
        this._text = String(v ?? '');
    }
    appendChild(node) { return this.insertBefore(node, null); }
    insertBefore(node, ref) {
        if (node.parentNode) {
            stats.moves++;
            const prevIdx = node.parentNode.childNodes.indexOf(node);
            if (prevIdx >= 0) node.parentNode.childNodes.splice(prevIdx, 1);
        } else if (this.childNodes.includes(node)) {
            stats.moves++;
        }
        const idx = ref ? this.childNodes.indexOf(ref) : -1;
        if (idx >= 0) this.childNodes.splice(idx, 0, node);
        else this.childNodes.push(node);
        node.parentNode = this;
        if (node._text !== undefined) node._parentDirty = true;
        return node;
    }
    removeChild(node) {
        const idx = this.childNodes.indexOf(node);
        if (idx >= 0) {
            if (node.classList && node.classList.contains('session-item')) stats.removes++;
            this.childNodes.splice(idx, 1);
            node.parentNode = null;
        }
        return node;
    }
    setAttribute(name, value) {
        stats.attrWrites++;
        if (name === 'class') this.className = value;
        else {
            if (name === 'src') stats.srcWrites++;
            this.attributes[name] = String(value);
        }
    }
    getAttribute(name) {
        return Object.prototype.hasOwnProperty.call(this.attributes, name) ? this.attributes[name] : null;
    }
    _matches(sel) {
        const parts = sel.split('.');
        const tag = parts[0];
        const classes = parts.slice(1).filter(Boolean);
        if (tag && this.tagName !== tag.toUpperCase()) return false;
        return classes.every(p => this.classSet.has(p));
    }
    querySelectorAll(sel) {
        const out = [];
        const walk = el => {
            for (const c of el.children) {
                if (c._matches(sel)) out.push(c);
                walk(c);
            }
        };
        walk(this);
        return out;
    }
    querySelector(sel) { return this.querySelectorAll(sel)[0] || null; }
}

const sessionListEl = new Element('div');
sessionListEl.id = 'sessionList';
const context = {
    document: {
        createElement: tag => new Element(tag),
        getElementById: id => (id === 'sessionList' ? sessionListEl : null)
    },
    fmtTime: s => String(s || '').replace('T', ' ').slice(0, 19),
    shortTime: s => (s ? String(s).replace('T', ' ').slice(11, 16) : ''),
    isHttpUrl: url => /^https?:\/\//i.test(String(url || '').trim()),
    getInitial: (t, f = '?') => String(t || '').trim().slice(0, 1).toUpperCase() || f,
    currentSession: null,
    sessionsCache: [],
    lastRenderedSessionKeys: [],
};
vm.createContext(context);
vm.runInContext(src, context);

function makeSession(targetId, extra = {}) {
    return Object.assign({
        adapter: 'onebot', scene: 'group', target_id: targetId,
        title: '群' + targetId, raw_title: '群' + targetId,
        last_time: '2026-12-31T10:00:00', last_row_id: 1,
        last_preview: '预览' + targetId, avatar: '', avatar_text: targetId.slice(0, 1),
        is_pinned: false, is_full_message: false, group_remark: ''
    }, extra);
}
const sA = makeSession('A', { avatar: 'https://img.example/a.png' });
const sB = makeSession('B', { is_pinned: true, is_full_message: true, last_row_id: 3 });
const sC = makeSession('C', { last_row_id: 2 });

// 1) 首次渲染创建 3 个节点并保留 active / 置顶徽章 / 全量徽章 / 内联事件
context.currentSession = { adapter: 'onebot', scene: 'group', target_id: 'A' };
context.sessionsCache = [sB, sC, sA];
context.renderSessionsFromCache(false);
const [nB, nC, nA] = sessionListEl.children;
assert.equal(sessionListEl.children.length, 3);
assert.equal(nB.getAttribute('data-session-key'), 'onebot__group__B');
assert.equal(nA.classList.contains('active'), true);
assert.equal(nB.classList.contains('active'), false);
assert.ok(nB.querySelector('.session-badge-pin'));
assert.ok(nB.querySelector('.session-badge-full'));
assert.equal(nA.getAttribute('onclick'), 'selectSession(2)');
assert.equal(nA.getAttribute('oncontextmenu'), 'return onSessionContextMenu(event, 2)');

""";


def test_session_list_incremental_dom_reuse_and_reorder():
    functions = "\n".join(
        extract_function(MESSAGES_HTML, name)
        for name in (
            "getSessionKey",
            "getSessionRenderKey",
            "reconcileSessionList",
            "createSessionItemElement",
            "syncSessionBadges",
            "updateSessionItemElement",
            "renderSessionsFromCache",
        )
    )
    prefix = MOCK_DOM_JS
    script = prefix + r"""
Object.defineProperty(Element.prototype, 'innerHTML', {
    set(v) { this._innerHTMLWrites = (this._innerHTMLWrites || 0) + 1; this.childNodes.slice().forEach(n => this.removeChild(n)); this._text = String(v); },
    get() { return this._innerHTMLWrites || 0; }
});

const beforeCounts = Object.assign({}, stats);
context.renderSessionsFromCache(true);
assert.strictEqual(sessionListEl.children[0], nB);
assert.strictEqual(sessionListEl.children[1], nC);
assert.strictEqual(sessionListEl.children[2], nA);
assert.equal(sessionListEl._innerHTMLWrites || 0, 0);
assert.equal(stats.moves - beforeCounts.moves, 0);
assert.equal(stats.removes - beforeCounts.removes, 0);
assert.equal(stats.textWrites - beforeCounts.textWrites, 0);
assert.equal(stats.srcWrites - beforeCounts.srcWrites, 0);

// 3) 新消息把 C 顶到最前，同时新增 D；只移动/更新/新增，不销毁已有节点
const oldAImg = nA.querySelector('img.avatar-img');
const sB2 = Object.assign({}, sB, { is_pinned: false, last_preview: '新预览B', last_time: '2026-12-31T11:00:00', group_remark: '群B备注' });
const sC2 = Object.assign({}, sC, { last_row_id: 10, last_preview: 'C的新消息', avatar: 'https://img.example/c.png' });
const sD = makeSession('D', { last_row_id: 5, title: '新会话D' });
context.sessionsCache = [sC2, sD, sB2, sA];

context.renderSessionsFromCache(true);
const kids = sessionListEl.children;
assert.equal(kids.length, 4);
assert.deepEqual(kids.map(k => k.getAttribute('data-session-key')), [
    'onebot__group__C', 'onebot__group__D', 'onebot__group__B', 'onebot__group__A'
]);
// 复用原节点引用
assert.strictEqual(kids[0], nC);
assert.strictEqual(kids[2], nB);
assert.strictEqual(kids[3], nA);
assert.ok(kids[1] !== nA && kids[1] !== nB && kids[1] !== nC);
// 被移除/销毁数只有 0（D 是新建，A/B/C 全保留）
assert.equal(stats.removes - beforeCounts.removes, 0);
// idx / onclick / active / 备注 title / 置顶徽章同步
assert.equal(nC.getAttribute('data-session-idx'), '0');
assert.equal(nC.getAttribute('onclick'), 'selectSession(0)');
assert.equal(nB.getAttribute('onclick'), 'selectSession(2)');
assert.equal(kids[1].getAttribute('onclick'), 'selectSession(1)');
assert.equal(nA.classList.contains('active'), true);
assert.equal(nB.querySelector('.session-badge-pin'), null);
assert.ok(nB.querySelector('.session-badge-full'), '全量徽章不受置顶切换影响');
assert.equal(nB.querySelector('.session-title').getAttribute('title'), '备注：群B备注\n原名：群B');
assert.equal(nB.querySelector('.session-meta').textContent, '新预览B');
assert.equal(nC.querySelector('.session-meta').textContent, 'C的新消息');
// 未变的头像 URL 不重设 src、图片节点不替换
assert.strictEqual(nA.querySelector('img.avatar-img'), oldAImg);
const cImg = nC.querySelector('img.avatar-img');
assert.ok(cImg, '头像从无 URL 变为 URL 时创建 img');

// 4) 过滤/搜索剔除会话：只移除消失节点，其余仍复用；空列表显示空态
context.sessionsCache = [sC2];
context.renderSessionsFromCache(true);
assert.equal(sessionListEl.children.length, 1);
assert.strictEqual(sessionListEl.children[0], nC);
context.sessionsCache = [];
context.renderSessionsFromCache(true);
assert.equal(sessionListEl.children.length, 0);
assert.ok(sessionListEl.textContent.includes('暂无会话'));

// 再切回非空列表：空态占位被清掉，正常重建会话项
context.sessionsCache = [sA];
context.renderSessionsFromCache(true);
assert.equal(sessionListEl.children.length, 1);
assert.equal(sessionListEl.children[0].getAttribute('data-session-key'), 'onebot__group__A');

// 5) 纯 reconcileSessionList 契约：key 匹配复用、insertBefore 移动、消失项移除
const box = new Element('div');
const log = { created: 0, updated: [] };
const keyOf = x => x.id;
const create = item => { log.created++; const el = new Element('div'); el.id = item.id; el.setAttribute('data-session-key', item.id); return el; };
const update = (el, item, idx) => { el.setAttribute('data-pos', String(idx)); el.textContent = item.label; log.updated.push(item.id); };

context.reconcileSessionList(box, [{id:'a',label:'A'},{id:'b',label:'B'},{id:'c',label:'C'}], keyOf, create, update);
assert.equal(log.created, 3);
const [ra, rb, rc] = box.children;

log.movesStart = stats.moves;
context.reconcileSessionList(box, [{id:'c',label:'C2'},{id:'a',label:'A'},{id:'d',label:'D'}], keyOf, create, update);
assert.deepEqual(box.children.map(e => e.id), ['c', 'a', 'd']);
assert.strictEqual(box.children[0], rc);
assert.strictEqual(box.children[1], ra);
assert.ok(![ra, rb, rc].includes(box.children[2]) && box.children[2].id === 'd');
assert.equal(log.created, 4, '只为新 key d 创建节点，b 移除、未新增 a/c');
assert.equal(box.children[0].getAttribute('data-pos'), '0');
assert.equal(box.children[1].getAttribute('data-pos'), '1');
assert.ok(stats.moves > 0, '顺序变化使用 insertBefore 移动而非重建');
"""
    run_node(script, functions)
