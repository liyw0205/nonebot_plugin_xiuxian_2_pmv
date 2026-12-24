from __future__ import annotations

import json

import pytest

from nonebot_plugin_xiuxian_2.features.skins import data


def catalog(monkeypatch, tmp_path, rows):
    path = tmp_path / "skins.json"
    path.write_text(json.dumps(rows, ensure_ascii=False), encoding="utf-8")
    monkeypatch.setattr(data, "skin_data_path", lambda: path)
    return data.load_skins()


def single(**fields):
    return {"name": "单个", "kind": "single", "effects": {"修炼": {"header": "测试"}}, **fields}


@pytest.mark.parametrize("skin_id", ["1", "31000.5", "1e5", "999999999999999999999999999999", "031001"])
def test_catalog_rejects_invalid_or_unsafe_ids(monkeypatch, tmp_path, skin_id):
    assert catalog(monkeypatch, tmp_path, {skin_id: single()}) == {}


@pytest.mark.parametrize("cost", [1.9, True, "300.5", "nan", -1, 0])
def test_exchange_cost_requires_positive_exact_integer(monkeypatch, tmp_path, cost):
    assert catalog(monkeypatch, tmp_path, {"31001": single(
        source_type="exchange", exchange={"currency": "boss_integral", "cost": cost},
    )}) == {}


def test_series_members_and_title_binding_are_supported(monkeypatch, tmp_path):
    titles = tmp_path / "titles.json"
    titles.write_text(json.dumps({"30002": {"name": "持之以恒"}}), encoding="utf-8")
    monkeypatch.setattr(data, "title_data_path", lambda: titles)
    rows = {"31000": single(
        name="主题", kind="theme", series="仙途", members=[31001], source_type="title",
        title_rewards=["持之以恒"], effects={"修炼": {"header": "炼"}, "存档": {"header": "档"}},
    ), "31001": single(series="仙途")}
    skins = catalog(monkeypatch, tmp_path, rows)
    assert skins[31000].series == "仙途"
    assert skins[31000].members == (31001,)
    assert data.skin_title_bindings(skins[31000]) == ("30002",)
    assert data.find_skin("主题").id == 31000
    assert data.find_skin("31001").id == 31001
    assert data.find_skin("31001 OR 1=1") is None
