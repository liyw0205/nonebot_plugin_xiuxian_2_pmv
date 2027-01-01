from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from nonebot_plugin_xiuxian_2.adapters.nonebot import message_helpers as mh


class _Config:
    def __init__(self, merge_forward_send=1, markdown_status=False):
        self.merge_forward_send = merge_forward_send
        self.markdown_status = markdown_status
        self.markdown_id = ""
        self.message_optimization = False
        self.img = False
        self.at_sender = False
        self.img_send_type = "io"


def _node(content, name="玩家", uin="10001"):
    return {"type": "node", "data": {"name": name, "uin": uin, "content": content}}


def _event(is_group=True):
    event = SimpleNamespace(group_id=12345, sender=SimpleNamespace(card="甲", nickname="甲"))
    event.get_user_id = lambda: "10001"
    if not is_group:
        event.group_id = None
    return event


@pytest.fixture(autouse=True)
def _fast_sleep(monkeypatch):
    async def _no_sleep(_seconds):
        return None

    monkeypatch.setattr(mh.asyncio, "sleep", _no_sleep)


def test_mode1_empty_inputs_return_without_sending(monkeypatch):
    cfg = _Config(merge_forward_send=1, markdown_status=False)
    monkeypatch.setattr(mh, "XiuConfig", lambda: cfg)
    monkeypatch.setattr(mh, "is_group_event", lambda _e: True)
    monkeypatch.setattr(mh, "get_chat_scene", lambda _e: "group")
    monkeypatch.setattr(mh, "_is_onebot_v11_bot", lambda _b: False)
    monkeypatch.setattr(mh, "_should_reference_reply", lambda _b, _e: False)
    sent = []

    async def fake_handle_send2(bot, event, msg):
        sent.append(msg)

    monkeypatch.setattr(mh, "handle_send2", fake_handle_send2)
    bot = SimpleNamespace(self_id="900")

    async def run():
        await mh.send_msg_handler(bot, _event(), [])
        await mh.send_msg_handler(bot, _event())
        await mh.send_msg_handler(bot, _event(), "名字", "10001", [])
        await mh.send_msg_handler(bot, _event(), [_node("   \n  ")])
        await mh.send_msg_handler(bot, _event(), "名字", "10001", ["", "   "])

    asyncio.run(run())
    assert sent == []


def test_mode1_plain_text_splits_by_chars_and_nodes(monkeypatch):
    cfg = _Config(merge_forward_send=1, markdown_status=False)
    monkeypatch.setattr(mh, "XiuConfig", lambda: cfg)
    monkeypatch.setattr(mh, "is_group_event", lambda _e: True)
    monkeypatch.setattr(mh, "get_chat_scene", lambda _e: "group")
    monkeypatch.setattr(mh, "_is_onebot_v11_bot", lambda _b: False)
    monkeypatch.setattr(mh, "_should_reference_reply", lambda _b, _e: False)
    sent = []

    async def fake_handle_send2(bot, event, msg):
        sent.append(str(msg))

    monkeypatch.setattr(mh, "handle_send2", fake_handle_send2)
    bot = SimpleNamespace(self_id="900")

    long_nodes = [_node("甲" * 1500) for _ in range(4)]
    many_short_nodes = [_node(f"第{i}段战报内容") for i in range(60)]
    single_huge = [_node("乙" * 8000)]

    async def run():
        await mh.send_msg_handler(bot, _event(), long_nodes)
        assert len(sent) == 2
        assert all(len(s) <= 3500 for s in sent)
        assert sum(s.count("甲") for s in sent) == 6000

        sent.clear()
        await mh.send_msg_handler(bot, _event(), many_short_nodes)
        assert len(sent) == 3  # 每片最多 25 个节点

        sent.clear()
        await mh.send_msg_handler(bot, _event(), single_huge)
        assert len(sent) == 3
        assert all(len(s) <= 3500 for s in sent)
        assert sum(s.count("乙") for s in sent) == 8000

        # 官方 QQ Bot 强制降级模式 1 也走同一分片
        sent.clear()
        cfg.merge_forward_send = 4
        cfg.markdown_status = True
        monkeypatch.setattr(mh, "_is_onebot_v11_bot", lambda _b: False)
        monkeypatch.setattr(mh, "handle_send_md", None)
        cfg.markdown_id = ""
        cfg.message_optimization = False

        async def fail_md(*args, **kwargs):
            raise RuntimeError("md disabled")

        monkeypatch.setattr(mh, "handle_send_md", fail_md)
        monkeypatch.setattr(mh, "handle_send_markdown", fail_md)
        await mh.send_msg_handler(bot, _event(), single_huge)
        assert len(sent) == 3
        assert all(len(s) <= 3500 for s in sent)

    asyncio.run(run())


def test_mode4_node_chunking_and_empty(monkeypatch):
    cfg = _Config(merge_forward_send=4, markdown_status=False)
    monkeypatch.setattr(mh, "XiuConfig", lambda: cfg)
    monkeypatch.setattr(mh, "is_group_event", lambda _e: True)
    monkeypatch.setattr(mh, "get_chat_scene", lambda _e: "group")
    monkeypatch.setattr(mh, "_is_onebot_v11_bot", lambda _b: True)
    monkeypatch.setattr(mh, "_should_reference_reply", lambda _b, _e: False)
    calls = []

    class Bot:
        self_id = "900"

        async def call_api(self, api, **kwargs):
            calls.append((api, kwargs))
            return {}

    async def run():
        await mh.send_msg_handler(Bot(), _event(), [])
        assert calls == []

        await mh.send_msg_handler(Bot(), _event(), "甲", "10001", ["   "])
        assert calls == []

        nodes = [_node("甲" * 1500) for _ in range(4)] + [_node("丙" * 6000)]
        await mh.send_msg_handler(Bot(), _event(), nodes)
        assert len(calls) > 1
        assert all(api == "send_group_forward_msg" for api, _ in calls)
        all_messages = [m for _, kw in calls for m in kw["messages"]]
        assert all(m["data"]["content"] for m in all_messages)
        assert all(len(m["data"]["content"]) <= 3500 for m in all_messages)
        joined = "".join(m["data"]["content"] for m in all_messages)
        assert joined.count("丙") == 6000
        assert joined.count("甲") == 6000

    asyncio.run(run())


def test_mode2_and_mode3_unchanged_short(monkeypatch):
    cfg = _Config(merge_forward_send=2, markdown_status=False)
    monkeypatch.setattr(mh, "XiuConfig", lambda: cfg)
    monkeypatch.setattr(mh, "is_group_event", lambda _e: True)
    monkeypatch.setattr(mh, "get_chat_scene", lambda _e: "group")
    monkeypatch.setattr(mh, "_is_onebot_v11_bot", lambda _b: True)
    monkeypatch.setattr(mh, "_should_reference_reply", lambda _b, _e: False)
    calls = []

    class Bot:
        self_id = "900"

        async def call_api(self, api, **kwargs):
            calls.append((api, kwargs))
            return {}

    monkeypatch.setattr(mh, "GroupMessageEvent", ())
    asyncio.run(mh.send_msg_handler(Bot(), _event(), [_node("短战报")]))
    assert calls == [("send_private_forward_msg", {"user_id": "10001", "messages": [_node("短战报")]})]

    cfg.merge_forward_send = 3
    images = []

    class Renderer:
        async def io_draw_to(self, text):
            assert text == "第一回合\n第二回合"
            return b"image-data"

    async def send_image(*, event, bot, message):
        images.append((event, bot, message))

    monkeypatch.setattr(mh, "Txt2Img", Renderer)
    monkeypatch.setattr(mh, "MessageSegment", SimpleNamespace(image=lambda bot, data: ("image", data)))
    monkeypatch.setattr(mh, "_send_event_message", send_image)
    bot, event = Bot(), _event()
    asyncio.run(mh.send_msg_handler(bot, event, [_node("第一回合"), _node("第二回合")]))
    assert images == [(event, bot, ("image", b"image-data"))]
    assert len(calls) == 1
