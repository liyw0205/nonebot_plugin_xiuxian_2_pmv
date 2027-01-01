from __future__ import annotations

import re
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1] / "nonebot_plugin_xiuxian_2/adapters/web"


def _run_node(script: str, payload: str) -> None:
    node = shutil.which("node")
    if node is None:
        pytest.skip("node is required for JS rendering checks")
    subprocess.run([node, "-e", script], input=payload, text=True, check=True)


def _extract_fn(source: str, name: str) -> str:
    m = re.search(rf"function {name}\(.*?\n\}}", source, re.S)
    assert m, name
    return m.group(0)


def test_pure_image_and_mixed_image_text_render_compactly_without_blank_blocks():
    source = (ROOT / "panel_templates/messages.html").read_text(encoding="utf-8")
    names = [
        "escapeHtml", "decodeHtmlEntities", "normalizeLoggedHttpUrl", "decodeReprString",
        "extractReprField", "extractAttachmentUrlFromData", "cleanupMessageSegmentRepr",
        "normalizeAttachmentRepr", "stripQQFaceMarkup", "looksLikeMarkdown",
        "renderTextWithMentions", "getAttachmentLabel", "shouldProxyImageUrl",
        "getImageRenderUrl", "renderAttachmentHtml", "appendPlainTextSegment",
        "renderPlainWithAttachments", "renderPlainWithLocalStickers", "hasRenderableAttachment",
        "renderMessageContent", "isImageOnlyMessage",
    ]
    # Pick only functions that are pure/simple; renderTextWithMentions may call escapeHtml/mentionMap.
    names = [n for n in names if re.search(rf"function {n}\(", source)]
    code = "\n".join(_extract_fn(source, n) for n in names)
    payload = code + "\n"
    _run_node(
        r"""
const vm = require('node:vm');
const assert = require('node:assert/strict');
const src = require('node:fs').readFileSync(0, 'utf8');
const ctx = {window: {}};
vm.createContext(ctx);
vm.runInContext(src, ctx);

const pure = 'https://multimedia.nt.qq.com.cn/dl?fileid=abc123';
const pureHtml = ctx.renderMessageContent(`<attachment[image]:${pure}>`);
assert.ok(pureHtml.includes('msg-image'), pureHtml);
assert.ok(!pureHtml.includes('msg-raw'), pureHtml);
assert.ok(pureHtml.includes('<a href='), 'image should link to full size');
assert.ok(ctx.isImageOnlyMessage(`<attachment[image]:${pure}>`), 'pure attachment should be image-only');
assert.ok(ctx.isImageOnlyMessage(`\n  <attachment[image]:${pure}> \n`), 'whitespace around image should still be image-only');

const mixed = `生图编号：ABC\n画质：1k\n<attachment[image]:${pure}>\n  `;
const mixedHtml = ctx.renderMessageContent(mixed);
assert.ok(!ctx.isImageOnlyMessage(mixed), 'text + image must not be image-only');
assert.ok(mixedHtml.includes('生图编号：ABC'), mixedHtml);
// Only one text block, no empty whitespace blocks around the image
const rawCount = (mixedHtml.match(/class="msg-raw"/g) || []).length;
assert.equal(rawCount, 1, mixedHtml);

const mdImg = `![预览](${pure})`;
assert.ok(ctx.isImageOnlyMessage(mdImg), 'markdown-only image should be image-only');
assert.ok(ctx.renderMessageContent(mdImg).includes('msg-image'), ctx.renderMessageContent(mdImg));

const stickerOnly = '<sticker[pack123/abc.png]>';
assert.ok(!ctx.isImageOnlyMessage(stickerOnly));
""",
        payload,
    )


def test_nav_and_scheduler_styles_are_non_sticky_and_wrap():
    polish = (ROOT / "panel_static/components/polish.css").read_text(encoding="utf-8")
    assert "html .command-registry-layout .command-category-nav {\n    position: static !important;" in polish
    assert "html .config-workspace .config-categories {" in polish
    assert "flex-wrap: wrap !important;" in polish
    assert ".tab-nav:not(.command-grid .tab-nav)" in polish


def test_nav_unselected_items_have_faint_border_and_aligned_flex_layout():
    polish = (ROOT / "panel_static/components/polish.css").read_text(encoding="utf-8")
    # Command category buttons must override legacy sidebar width:100% and border-right.
    assert "html .command-registry-layout .command-category-nav > button {" in polish
    assert "width: auto !important;" in polish
    assert "border-right: 0 !important;" in polish
    # Both unselected config tabs and general section nav buttons get a faint visible border.
    assert ".config-categories .tab-link {" in polish
    assert "border: 1px solid color-mix(in srgb, var(--border-color) 70%, transparent);" in polish
    assert ".ui-section-nav:not(.app-nav) > button:not([aria-selected='true']):not(.active)" in polish
