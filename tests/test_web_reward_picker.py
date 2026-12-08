from __future__ import annotations

import json
from pathlib import Path
import shutil
import subprocess
from types import SimpleNamespace

import tests
import nonebot
import pytest

nonebot.init()
from nonebot_plugin_xiuxian_2.adapters.web import core, reward_center
from nonebot_plugin_xiuxian_2.adapters.web.access import WebPermission, WEB_ENDPOINT_PERMISSIONS
from nonebot_plugin_xiuxian_2.features.admin.item_catalog_repository import AdminItemCatalogRepository

ROOT = Path(__file__).resolve().parents[1] / "nonebot_plugin_xiuxian_2/adapters/web"


@pytest.fixture
def reward_catalog_panel(tmp_path, monkeypatch):
    paths = {kind: tmp_path / f"{kind}.json" for kind in ("法器", "丹药", "饰品")}
    for kind, path in paths.items():
        path.write_text(json.dumps({str(100 + list(paths).index(kind)): {
            "name": {"法器": "宝剑", "丹药": "渡厄丹", "饰品": "玉佩"}[kind],
            "detail": {"atk": 123, "description": "not needed in catalog"},
        }}), encoding="utf-8")
    repository = AdminItemCatalogRepository(paths)
    repository.reload()
    monkeypatch.setattr(reward_center, "items", SimpleNamespace(repository=repository))
    monkeypatch.setattr(core, "ADMIN_IDS", {"catalog-admin"})
    client = core.app.test_client()
    with client.session_transaction() as session:
        session["admin_id"] = "catalog-admin"
    return SimpleNamespace(client=client, repository=repository, paths=paths)


def test_reward_catalog_requires_login_and_has_only_read_permission(reward_catalog_panel):
    assert WEB_ENDPOINT_PERMISSIONS["api_reward_items"] == WebPermission.READ
    anonymous = core.app.test_client().get("/api/rewards/items")
    assert anonymous.status_code == 401
    assert "items" not in anonymous.get_json()
    invalid = core.app.test_client()
    with invalid.session_transaction() as session:
        session["admin_id"] = "not-an-admin"
    assert invalid.get("/api/rewards/items").status_code == 401
    assert reward_catalog_panel.client.post("/api/rewards/items").status_code in {404, 405}


def test_reward_catalog_is_compact_cacheable_and_does_not_write(reward_catalog_panel, monkeypatch):
    panel = reward_catalog_panel
    before = {path: path.read_bytes() for path in panel.paths.values()}
    monkeypatch.setattr(panel.repository, "snapshot", lambda: pytest.fail("must not copy full catalog"))
    response = panel.client.get("/api/rewards/items")
    assert response.status_code == 200
    assert response.headers["Cache-Control"] == "private, max-age=300"
    payload = response.get_json()
    assert payload["success"]
    assert payload["types"] == ["法器", "丹药"]
    assert payload["items"] == [
        {"id": "100", "name": "宝剑", "type": "法器", "selectable": True},
        {"id": "102", "name": "玉佩", "type": "饰品", "selectable": False},
        {"id": "101", "name": "渡厄丹", "type": "丹药", "selectable": True},
    ]
    cached = panel.repository.item_choices()
    assert panel.client.get("/api/rewards/items").get_json() == payload
    assert panel.repository.item_choices() is cached
    assert {path: path.read_bytes() for path in panel.paths.values()} == before
    assert not list(next(iter(panel.paths.values())).parent.glob("*.db*"))
    panel.repository.merge_items({"200": {"name": "新剑"}}, "法器")
    assert {item["id"] for item in panel.client.get("/api/rewards/items").get_json()["items"]} == {"100", "101", "102", "200"}


def test_reward_picker_exact_units_legacy_text_and_unambiguous_items():
    node = shutil.which("node")
    if node is None:
        pytest.skip("Node is required for reward picker JavaScript checks")
    source = r"""
const assert = require('node:assert/strict');
const picker = require(process.argv[1]);
for (const [value, unit, amount] of [
    ['1', '1', '1'], ['1', '10000', '10000'], ['1', '1000000', '1000000'],
    ['1', '100000000', '100000000'], ['1.25', '10000', '12500'],
    ['0.0001', '10000', '1'], ['9007199254740993', '100000000', '900719925474099300000000'],
]) assert.equal(picker.quantityAmount(value, unit), amount);
for (const value of ['0', '-1', '1e9', 'NaN', '', '1.5', '1x2'])
    assert.throws(() => picker.quantityAmount(value));
assert.throws(() => picker.quantityAmount('0.00001', '10000'));
assert.throws(() => picker.quantityAmount('1', '100'));
const text = '灵石x300000,渡厄丹x1,100x9007199254740993';
assert.equal(picker.serializeRewards(picker.parseRewards(text)), text);
assert.equal(picker.serializeRewards(picker.parseRewards('灵石x1，渡厄丹')), '灵石x1,渡厄丹x1');
assert.equal(picker.serializeRewards(picker.parseRewards('灵石x10001')), '灵石x10001');
const legacy = '未知物品x2,非法x-1,原名x另一个x3,未知x0';
assert.equal(picker.serializeRewards(picker.parseRewards(legacy)), legacy);
const catalog = picker.normalizeCatalog({items: [
    {id: '1', name: '渡厄丹', type: '丹药'},
    {id: '2', name: '宝剑', type: '法器'}, {id: '3', name: '宝剑', type: '法器'},
    {id: '4', name: '名称x符号', type: '道具'}, {id: '5', name: '名称,逗号', type: '道具'},
    {id: '6', name: '宝剑', type: '饰品', selectable: false},
    {id: '7', name: '12345', type: '道具'},
    {id: 'bad', name: 'invalid', type: '道具'},
]});
assert.equal(catalog.items.length, 7);
assert.equal(catalog.byId.get('6').selectable, false);
assert(!catalog.types.includes('饰品'));
assert.equal(picker.choiceIdentifier(catalog.byId.get('1'), catalog), '渡厄丹');
for (const id of ['2', '3', '4', '5', '6', '7'])
    assert.equal(picker.choiceIdentifier(catalog.byId.get(id), catalog), id);
assert.throws(() => picker.normalizeCatalog({}));
"""
    result = subprocess.run([node, "-e", source, str(ROOT / "panel_static/components/reward-picker.js")],
                            text=True, capture_output=True, timeout=20)
    assert result.returncode == 0, result.stdout + result.stderr


def test_all_reward_editors_share_the_picker_and_keep_the_original_input():
    activity = (ROOT / "panel_templates/activity.html").read_text(encoding="utf-8")
    for field in ("reward-value", "task-reward", "phrase-reward", "shop-item-reward"):
        assert f'class="{field}" type="text" data-reward-input' in activity
    assert "if (field.key === 'reward') input.dataset.rewardInput = '';" in activity
    assert 'id="rewardValue" type="text" data-reward-input' in (ROOT / "panel_templates/reward_center.html").read_text(encoding="utf-8")
    base = (ROOT / "panel_templates/base.html").read_text(encoding="utf-8")
    assert "components/reward-picker.css" in base and "components/reward-picker.js" in base


def test_reward_picker_lists_and_sections_have_responsive_boundaries():
    css = (ROOT / "panel_static/components/reward-picker.css").read_text(encoding="utf-8")
    lists = css.split(".reward-picker-list, .reward-picker-selected {", 1)[1].split("}", 1)[0]
    assert "border: 1px solid var(--section-border-color)" in lists
    assert "overflow-y: auto" in lists
    assert ".reward-choice:last-child, .reward-selected-row:last-child { border-bottom: 0; }" in css
    desktop, mobile = css.split("@media (max-width: 640px)", 1)
    assert ".reward-picker-selection { border-left: 1px solid var(--section-border-color)" in desktop
    selection = mobile.split("\n    .reward-picker-selection {", 1)[1].split("}", 1)[0]
    assert "border-left: 0" in selection
    assert "border-top: 1px solid var(--section-border-color)" in selection
    assert ".reward-picker-selected { flex: none;" in mobile
