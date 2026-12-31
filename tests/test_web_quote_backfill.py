from __future__ import annotations

from unittest.mock import patch

import nonebot
import pytest

nonebot.init()

from nonebot_plugin_xiuxian_2.adapters.web import messages as module


class FakeCursor:
    def __init__(self, rows):
        self.rows = rows
        self.queries = []

    def execute(self, sql, params):
        self.queries.append((sql, params))
        return self

    def fetchall(self):
        return self.rows


class FakeConn:
    def __init__(self, rows):
        self.cursor_obj = FakeCursor(rows)

    def cursor(self):
        return self.cursor_obj


def _prepare(rows, quote_rows):
    conn = FakeConn(quote_rows)
    with (
        patch.object(module, "fill_private_username_from_group", lambda rows, conn=None: rows),
        patch.object(module, "fill_message_display_profiles", lambda rows: rows),
        patch.object(module, "get_latest_human_names_by_user_ids", lambda conn, ids: {}),
    ):
        out = module._prepare_message_rows([dict(r) for r in rows], conn=conn)
    return out, conn


RECV = {"direction": "recv", "reference_id": "REFIDX_A", "username": "小明",
        "content": "你好", "adapter": "QQ", "scene": "group", "user_id": "U1"}
SEND = {"direction": "send", "reference_id": "REFIDX_A", "username": "Bot",
        "content": "<reference:REFIDX_A>收到", "adapter": "QQ", "scene": "group", "user_id": "bot"}


def test_recv_rows_are_not_backfilled_with_self_quote():
    out, conn = _prepare([RECV], [{"reference_id": "REFIDX_A", "username": "小明", "content": "你好"}])
    assert not out[0].get("quote_content")
    assert not out[0].get("quote_user")
    # recv 的自身 REFIDX 不代表引用了别人，不应触发被引用消息反查
    assert conn.cursor_obj.queries == []


def test_send_rows_still_backfill_quoted_player_message():
    out, _ = _prepare([SEND], [{"reference_id": "REFIDX_A", "username": "小明", "content": "你好"}])
    assert out[0]["quote_content"] == "你好"
    assert out[0]["quote_user"] == "小明"
