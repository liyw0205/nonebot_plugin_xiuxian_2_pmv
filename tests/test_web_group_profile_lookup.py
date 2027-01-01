from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import patch

import nonebot
import pytest

nonebot.init()

from nonebot_plugin_xiuxian_2.adapters.web import messages as module


@pytest.fixture(autouse=True)
def clear_cache():
    module._group_profile_cache.clear()
    yield
    module._group_profile_cache.clear()


BOT = object()


def _patch_lookup(name: str, error: Exception | None = None):
    def fake_get_group_info(*, group_openid):
        if error is not None:
            raise error
        return SimpleNamespace(group_name=name)

    bot = SimpleNamespace(get_group_info=fake_get_group_info)
    return (
        patch.object(module, "get_bot_by_adapter", lambda adapter: bot),
        patch.object(module, "run_async", lambda coro: coro),
    )


def test_lookup_group_names_caches_success():
    p1, p2 = _patch_lookup("长相思")
    with p1, p2:
        assert module._lookup_group_names(["G1"]) == {"G1": "长相思"}
    # 第二次不再调用接口（缓存命中）
    with patch.object(module, "get_bot_by_adapter", side_effect=AssertionError("no call")):
        assert module._lookup_group_names(["G1"]) == {"G1": "长相思"}


def test_failed_lookup_cached_short_and_retried():
    p1, p2 = _patch_lookup("", error=RuntimeError("11253"))
    with p1, p2:
        assert module._lookup_group_names(["G2"]) == {}
    import time as _time
    assert module._group_profile_cache["G2"][0] - _time.time() <= module.GROUP_PROFILE_TTL_FAIL_SECONDS + 5
    # 失败后仍可重试（模拟过期）
    module._group_profile_cache["G2"] = (_time.time() - 1, "")
    p1, p2 = _patch_lookup("新群名")
    with p1, p2:
        assert module._lookup_group_names(["G2"]) == {"G2": "新群名"}


def test_lookup_limits_calls_per_round():
    calls = []

    def fake_get_group_info(*, group_openid):
        calls.append(group_openid)
        return SimpleNamespace(group_name=f"群{group_openid}")

    bot = SimpleNamespace(get_group_info=fake_get_group_info)
    ids = ["A", "B", "C", "D"]
    with (
        patch.object(module, "get_bot_by_adapter", lambda adapter: bot),
        patch.object(module, "run_async", lambda coro: coro),
    ):
        names = module._lookup_group_names(ids)
    assert len(calls) == module.GROUP_PROFILE_REFRESH_LIMIT_PER_REQUEST
    assert set(names) == set(calls)


def test_session_rows_prefer_remark_then_group_name():
    rows = [
        {"scene": "group", "target_id": "G1", "title": "G1", "direction": "recv",
         "username": "u", "nickname": "n", "user_id": "u", "last_content": "", "adapter": "QQ"},
        {"scene": "group", "target_id": "G9", "title": "G9", "direction": "recv",
         "username": "u", "nickname": "n", "user_id": "u", "last_content": "", "adapter": "QQ"},
    ]
    p1, p2 = _patch_lookup("长相思")
    remark = {"G9": "我的备注群"}
    with p1, p2, patch.object(module, "_admin_config_application", lambda: SimpleNamespace(
        get_message_session_preferences=lambda: {
            "full_message_groups": set(), "group_remarks": remark, "pinned_sessions": set(),
        }
    )), patch.object(module, "fill_session_display_profiles", lambda rows, human_names=None: rows), \
            patch.object(module, "build_session_preview", lambda source, mention_names=None: ""):
        out = {r["target_id"]: r for r in module._prepare_session_rows(rows)}
    assert out["G1"]["title"] == "长相思" and out["G1"]["raw_title"] == "G1"
    assert out["G9"]["title"] == "我的备注群"
