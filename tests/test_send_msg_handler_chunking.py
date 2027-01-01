from __future__ import annotations

import asyncio
import re
from types import SimpleNamespace

import pytest

from nonebot_plugin_xiuxian_2.adapters.nonebot import message_helpers as mh
from nonebot_plugin_xiuxian_2.adapters.nonebot.markdown import build_md_command_link

_MARKER_RE = re.compile(r"第(\d+)段")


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


# ===========================================================================
# v1.3.37 补齐：模式 1/4 字符+节点双限、标题预算、分页菜单按钮、
#            纯文本回退不泄漏 mqqapi://、主代理 max_messages 限流
# ===========================================================================

def _patch_dispatch(monkeypatch, cfg, onebot=False):
    monkeypatch.setattr(mh, "XiuConfig", lambda: cfg)
    monkeypatch.setattr(mh, "is_group_event", lambda _e: True)
    monkeypatch.setattr(mh, "get_chat_scene", lambda _e: "group")
    monkeypatch.setattr(mh, "_is_onebot_v11_bot", lambda _b: onebot)
    monkeypatch.setattr(mh, "_should_reference_reply", lambda _b, _e: False)


def _capture_send2(monkeypatch):
    sent = []

    async def fake_handle_send2(bot, event, msg):
        sent.append(str(msg))

    monkeypatch.setattr(mh, "handle_send2", fake_handle_send2)
    return sent


class _CallBot:
    """记录 call_api 的假 bot，模式 2/4 走合并转发。"""

    self_id = "900"

    def __init__(self):
        self.calls = []

    async def call_api(self, api, **kwargs):
        self.calls.append((api, kwargs))
        return {}

    def contents(self):
        return [m["data"]["content"] for _, kw in self.calls for m in kw["messages"]]


def _short_nodes(count, prefix="第", unit="段战报"):
    return [_node(f"{prefix}{i}{unit}".ljust(30, "。")) for i in range(count)]


def _link_blob(count):
    return "\n".join(build_md_command_link(f"查看效果{i}", f"查看效果 {i}") for i in range(count))


def _bare_links(count):
    return "\n".join(
        "mqqapi://aio/inlinecmd?command=%E6%9F%A5%E7%9C%8B&enter=false&reply=false" for _ in range(count)
    )


def _markers(text):
    return [int(n) for n in _MARKER_RE.findall(text)]


def test_mode1_title_counted_in_first_chunk_budget(monkeypatch):
    """标题拼在第 1 片最前面，必须占用 3500 预算，不能靠事后拼接超限。"""
    cfg = _Config(merge_forward_send=1, markdown_status=False)
    _patch_dispatch(monkeypatch, cfg)
    sent = _capture_send2(monkeypatch)
    title = "【战报】" * 8
    assert len(title) == 32

    async def run():
        await mh.send_msg_handler(SimpleNamespace(self_id="900"), _event(), [_node("甲" * 3500)], title=title)

    asyncio.run(run())
    assert all(len(s) <= 3500 for s in sent)
    assert len(sent) == 2
    assert sent[0].startswith(title)
    assert sum(s.count("甲") for s in sent) == 3500


def test_mode1_title_budget_splits_short_nodes(monkeypatch):
    """总字数刚好卡进 3500 但加上标题就超：必须多切一片，且首片含标题仍 ≤3500。"""
    cfg = _Config(merge_forward_send=1, markdown_status=False)
    _patch_dispatch(monkeypatch, cfg)
    sent = _capture_send2(monkeypatch)
    title = "【统计数据】" * 6
    nodes = [_node(f"第{i}行".ljust(345, "x")) for i in range(10)]
    assert len(title) + (345 * 10 + 2 * 9) > 3500

    async def run():
        await mh.send_msg_handler(SimpleNamespace(self_id="900"), _event(), nodes, title=title)

    asyncio.run(run())
    assert all(len(s) <= 3500 for s in sent)
    assert len(sent) == 2
    assert sent[0].startswith(title)
    assert sum(s.count("x") for s in sent) == 342 * 10


def test_mode4_short_node_burst_respects_source_node_cap(monkeypatch):
    """交接第 4 节：模式 4 实测 60 个短节点只发一次——缺 25 个源节点上限。"""
    cfg = _Config(merge_forward_send=4, markdown_status=False)
    _patch_dispatch(monkeypatch, cfg, onebot=True)
    bot = _CallBot()

    asyncio.run(mh.send_msg_handler(bot, _event(), _short_nodes(60)))

    assert [api for api, _ in bot.calls] == ["send_group_forward_msg"] * 3  # ceil(60 / 25)
    merged = bot.contents()
    assert all(content and len(content) <= 3500 for content in merged)
    assert all(len(_MARKER_RE.findall(content)) <= 25 for content in merged)
    assert [n for content in merged for n in _markers(content)] == list(range(60))


def test_mode4_fragment_shape_and_lossless_huge_node(monkeypatch):
    """回归护栏：模式 4 仍是每次一个合并节点；超长单节点按字符继续拆且不丢字。"""
    cfg = _Config(merge_forward_send=4, markdown_status=False)
    _patch_dispatch(monkeypatch, cfg, onebot=True)
    bot = _CallBot()
    nodes = [_node("内" * 1700), _node("容" * 1700), _node("巨" * 9000)]

    asyncio.run(mh.send_msg_handler(bot, _event(), nodes))

    assert all(len(kw["messages"]) == 1 for _, kw in bot.calls)
    merged = bot.contents()
    assert all(content and len(content) <= 3500 for content in merged)
    assert len(bot.calls) == 4
    joined = "".join(merged)
    assert (joined.count("内"), joined.count("容"), joined.count("巨")) == (1700, 1700, 9000)


def test_mode1_in_budget_pagination_menu_keeps_markdown_buttons(monkeypatch):
    """分页菜单正文 ≤3500 时走 MD/模板：页码、按钮保留，标题预算不得把菜单挤成分片。"""
    cfg = _Config(merge_forward_send=1, markdown_status=True)
    cfg.markdown_id = "tpl_md"
    _patch_dispatch(monkeypatch, cfg)
    sent = _capture_send2(monkeypatch)
    md_calls = []

    async def fake_md(bot, event, msg, **kwargs):
        md_calls.append((str(msg), kwargs))

    monkeypatch.setattr(mh, "handle_send_md", fake_md)
    lines = ["甲" * 315 for _ in range(11)]
    title = "【背包】\n" + "标" * 60
    body = "\n".join(lines)
    assert len(body) <= 3500 and len(body) + len(title) > 3500  # 只有菜单判定能保住按钮

    async def run():
        await mh.send_msg_handler(SimpleNamespace(self_id="900"), _event(), "背包", "10001", lines, title=title, page=2)

    asyncio.run(run())
    assert sent == []
    assert len(md_calls) == 1
    assert md_calls[0][1]["page"] == 2
    assert md_calls[0][1]["markdown_id"] == "tpl_md"

    # 同样的正文不带 page/page_param/button_id 时按战报处理，会被标题预算挤成分片
    md_calls.clear()
    asyncio.run(mh.send_msg_handler(SimpleNamespace(self_id="900"), _event(), "背包", "10001", lines, title=title))
    assert md_calls == []
    assert len(sent) == 2 and all(len(s) <= 3500 for s in sent)


def test_mode1_over_budget_menu_keeps_template_buttons_on_last_chunk(monkeypatch):
    """前文只发一次，末片保留页码、翻页命令和按钮模板。"""
    cfg = _Config(merge_forward_send=1, markdown_status=True)
    cfg.markdown_id = "tpl_md"
    _patch_dispatch(monkeypatch, cfg)
    sent = _capture_send2(monkeypatch)
    md_calls = []

    async def fake_md(bot, event, msg, **kwargs):
        md_calls.append((str(msg), kwargs))

    monkeypatch.setattr(mh, "handle_send_md", fake_md)
    lines = [f"{i}. 装备名称：玄铁剑，品阶：黄品下阶，数量：1，附注：占位说明" for i in range(120)]
    assert len("\n".join(lines)) > 3500

    async def run():
        await mh.send_msg_handler(
            SimpleNamespace(self_id="900"), _event(), "背包", "10001", lines, title="【背包】\n",
            page=["下一页", "背包 3", "2/5"], button_id="pager", max_messages=0,
        )

    asyncio.run(run())
    assert len(md_calls) == 1
    last, kwargs = md_calls[0]
    assert kwargs["page"] == ["下一页", "背包 3", "2/5"]
    assert kwargs["button_id"] == "pager" and kwargs["markdown_id"] == "tpl_md"
    assert len(sent) == 4
    assert all(s.strip() and len(s) <= 3500 and s.count("装备名称") <= 25 for s in [*sent, last])
    assert "\n".join([*sent, last]) == "【背包】\n" + "\n".join(lines)


def test_mode1_long_menu_native_keyboard_keeps_page_and_all_lines(monkeypatch):
    cfg = _Config(markdown_status=True)
    cfg.markdown_button_status = True
    _patch_dispatch(monkeypatch, cfg)
    sent = _capture_send2(monkeypatch)
    enhanced = []

    async def real_id(user):
        return user

    async def reply_enhanced(bot, event, **kwargs):
        enhanced.append(kwargs)

    monkeypatch.setattr(mh, "get_real_id_async", real_id)
    monkeypatch.setattr(mh, "delivery_service", SimpleNamespace(reply_enhanced=reply_enhanced))
    lines = [f"物品{i}" for i in range(26)]
    asyncio.run(mh.send_msg_handler(_CallBot(), _event(), "背包", "10001", lines,
                                    page=["下一页", "背包 2", "1/3"], max_messages=0))
    assert sent == ["\n".join(lines[:25])]
    assert len(enhanced) == 1
    assert enhanced[0]["keyboard_rows"] == [[("下一页", "背包 2")]]
    assert "物品25" in enhanced[0]["markdown"]
    assert "物品24" not in enhanced[0]["markdown"]
    assert "1/3" in enhanced[0]["markdown"]


@pytest.mark.parametrize("with_template", [True, False])
def test_mode1_channel_menu_plain_fallback_is_bounded_and_sanitized(monkeypatch, with_template):
    cfg = _Config(markdown_status=True)
    cfg.markdown_id = "tpl_md" if with_template else ""
    _patch_dispatch(monkeypatch, cfg)
    monkeypatch.setattr(mh, "get_chat_scene", lambda event: "channel_group")
    sent = _capture_send2(monkeypatch)

    async def real_id(user):
        return user

    async def reject_template(**kwargs):
        raise RuntimeError("模板不可用")

    async def no_native(*args, **kwargs):
        pytest.fail("频道不能发原生 Markdown")

    monkeypatch.setattr(mh, "get_real_id_async", real_id)
    monkeypatch.setattr(mh, "_send_event_message", reject_template)
    monkeypatch.setattr(mh, "handle_send_markdown", no_native)
    monkeypatch.setattr(mh, "MessageSegment", SimpleNamespace(
        markdown_param=lambda key, value: (key, value), markdown_template=lambda *args: args,
    ))
    title = build_md_command_link("标题" * 200, "返回")
    body = "甲" * 3220 + "\n" + _link_blob(1) + "\n" + _bare_links(1)
    asyncio.run(mh.send_msg_handler(_CallBot(), _event(), [_node(body)], title=title,
                                    page_param="第1页", max_messages=0))
    assert len(sent) == 2 and all(s.strip() and len(s) <= 3500 for s in sent)
    assert "".join(sent).rstrip() == "标题" * 200 + "甲" * 3220 + "\n查看效果0"


def test_mode1_failed_menu_tail_only_falls_back_once(monkeypatch):
    cfg = _Config(markdown_status=True)
    cfg.markdown_id = "template"
    _patch_dispatch(monkeypatch, cfg)
    sent = _capture_send2(monkeypatch)
    attempts = []

    async def fail(bot, event, msg, **kwargs):
        attempts.append((msg, kwargs["page_param"]))
        raise RuntimeError("不可用")

    monkeypatch.setattr(mh, "handle_send_md", fail)
    monkeypatch.setattr(mh, "handle_send_markdown", fail)
    lines = [f"物品{i}".ljust(150, "甲") for i in range(25)] + [_link_blob(1)]
    asyncio.run(mh.send_msg_handler(_CallBot(), _event(), "背包", "10001", lines,
                                    page_param="第2页", max_messages=0))
    assert attempts == [("\n".join([*lines[23:25], "查看效果0"]), "第2页")] * 2
    assert sent == ["\n".join(lines[:23]), attempts[0][0]]


def test_template_with_separate_title_failure_keeps_native_menu_tail(monkeypatch):
    cfg = _Config(markdown_status=True)
    cfg.markdown_id = "template"
    _patch_dispatch(monkeypatch, cfg)
    sent = _capture_send2(monkeypatch)
    calls = []

    async def template(bot, event, msg, **kwargs):
        calls.append((msg, kwargs["title"]))
        raise RuntimeError("模板不可用")

    async def native(bot, event, msg, **kwargs):
        calls.append((msg, kwargs["page"]))

    monkeypatch.setattr(mh, "handle_send_md", template)
    monkeypatch.setattr(mh, "handle_send_markdown", native)
    title, body = "题" * 100, "甲" * 3450
    page = ["下一页", "背包 2", "1/2"]
    asyncio.run(mh.send_msg_handler(_CallBot(), _event(), [_node(body)], title=title, page=page))
    assert sent == [title + body[:3400]]
    assert calls == [(body, title), (body[3400:], page)]


@pytest.mark.parametrize("error", [RuntimeError("40034128"), mh.MatcherException()])
def test_markdown_limit_or_control_flow_stops_without_retry(monkeypatch, error):
    cfg = _Config(markdown_status=True)
    cfg.markdown_id = "template"
    _patch_dispatch(monkeypatch, cfg)
    sent = _capture_send2(monkeypatch)
    calls = []

    async def fail(bot, event, msg, **kwargs):
        calls.append(msg)
        raise error

    monkeypatch.setattr(mh, "handle_send_md", fail)
    monkeypatch.setattr(mh, "handle_send_markdown", fail)
    with pytest.raises(type(error)):
        asyncio.run(mh.send_msg_handler(_CallBot(), _event(), [_node("战报")]))
    assert calls == ["战报"] and sent == []


def test_mode1_plain_fallback_does_not_leak_mqqapi(monkeypatch):
    """纯文本回退（单片与多片）都不能把蓝字原始链接发给玩家。"""
    cfg = _Config(merge_forward_send=1, markdown_status=False)
    _patch_dispatch(monkeypatch, cfg)
    sent = _capture_send2(monkeypatch)

    async def run():
        await mh.send_msg_handler(SimpleNamespace(self_id="900"), _event(), [_node(_link_blob(25))], title="【背包】\n")
        assert len(sent) == 1
        await mh.send_msg_handler(SimpleNamespace(self_id="900"), _event(), [_node(_link_blob(900))], title="【战报】\n")

    asyncio.run(run())
    assert len(sent) >= 3
    assert all(len(s) <= 3500 for s in sent)
    assert "mqqapi" not in "".join(sent)
    assert "".join(sent).count("查看效果") == 925


def test_mode4_forward_content_does_not_leak_mqqapi(monkeypatch):
    """合并转发节点同样是纯文本，不能泄漏 mqqapi://（含 markdown 语法与裸链接）。"""
    cfg = _Config(merge_forward_send=4, markdown_status=False)
    _patch_dispatch(monkeypatch, cfg, onebot=True)
    bot = _CallBot()

    asyncio.run(mh.send_msg_handler(bot, _event(), [_node(_link_blob(900))]))

    merged = bot.contents()
    assert all(content and len(content) <= 3500 for content in merged)
    assert "mqqapi" not in "".join(merged)
    assert "".join(merged).count("查看效果") == 900
    assert len(bot.calls) == 3  # 降级后约 5000 字，按 3500 + 分隔符预算切 3 片


def test_mode1_plain_fallback_strips_bare_mqqapi_urls(monkeypatch):
    """裸 mqqapi:// 串（不是 markdown 语法）也必须清掉，且不能发出空白消息。"""
    cfg = _Config(merge_forward_send=1, markdown_status=False)
    _patch_dispatch(monkeypatch, cfg)
    sent = _capture_send2(monkeypatch)

    async def run():
        await mh.send_msg_handler(
            SimpleNamespace(self_id="900"), _event(), [_node("结果如下\n" + _bare_links(400) + "\n完成")], title="【战报】\n"
        )

    asyncio.run(run())
    assert sent, "有正文的战报不能被当成空白丢掉"
    assert all("mqqapi" not in s for s in sent)
    assert all(s.strip() for s in sent)
    assert all(len(s) <= 3500 for s in sent)
    assert "结果如下" in "".join(sent) and "完成" in "".join(sent)


def test_all_link_report_is_dropped_instead_of_blank_message(monkeypatch):
    """整条战报只有蓝字时：降级后为空 ⇒ 空白不发，而不是发出 " " 或裸链接。"""
    cfg = _Config(merge_forward_send=1, markdown_status=False)
    _patch_dispatch(monkeypatch, cfg)
    sent = _capture_send2(monkeypatch)

    async def run():
        await mh.send_msg_handler(SimpleNamespace(self_id="900"), _event(), [_node(_bare_links(3))], title="【战报】\n")
        assert sent == []

    asyncio.run(run())

    cfg.merge_forward_send = 4
    cfg.markdown_status = False
    monkeypatch.setattr(mh, "_is_onebot_v11_bot", lambda _b: True)
    bot = _CallBot()
    asyncio.run(mh.send_msg_handler(bot, _event(), [_node(_bare_links(3))]))
    assert bot.calls == []

    mixed = _CallBot()
    asyncio.run(mh.send_msg_handler(mixed, _event(), [_node(_bare_links(2)), _node(_link_blob(3))]))
    assert mixed.contents() == ["查看效果0\n查看效果1\n查看效果2"]


def test_mode1_menu_plain_fallback_without_template_does_not_leak_mqqapi(monkeypatch):
    """分页菜单在没有 MD 模板时回退纯文本，同样不能泄漏 mqqapi://。"""
    cfg = _Config(merge_forward_send=1, markdown_status=True)
    cfg.markdown_id = ""
    _patch_dispatch(monkeypatch, cfg)
    sent = _capture_send2(monkeypatch)

    async def run():
        await mh.send_msg_handler(
            SimpleNamespace(self_id="900"), _event(), "背包", "10001", ["甲", _link_blob(3)], title="【背包】\n", page=1
        )

    asyncio.run(run())
    assert sent
    assert all("mqqapi" not in s for s in sent)
    assert "甲" in "".join(sent)


def test_max_messages_limits_mode1_plain_chunks(monkeypatch):
    """主代理战报发送器用 max_messages 限流，多出的分片静默不发。"""
    cfg = _Config(merge_forward_send=1, markdown_status=False)
    _patch_dispatch(monkeypatch, cfg)
    sent = _capture_send2(monkeypatch)

    async def run():
        await mh.send_msg_handler(SimpleNamespace(self_id="900"), _event(), _short_nodes(60), max_messages=2)

    asyncio.run(run())
    assert len(sent) == 2
    assert [n for s in sent for n in _markers(s)] == list(range(50))


def test_max_messages_limits_mode2_forward_groups(monkeypatch):
    cfg = _Config(merge_forward_send=2, markdown_status=False)
    _patch_dispatch(monkeypatch, cfg, onebot=True)
    monkeypatch.setattr(mh, "GroupMessageEvent", ())
    bot = _CallBot()
    nodes = [_node("甲" * 1500), _node("乙" * 1500), _node("丙" * 1500)]

    asyncio.run(mh.send_msg_handler(bot, _event(), nodes, max_messages=1))

    assert len(bot.calls) == 1
    assert [m["data"]["content"][:1] for m in bot.calls[0][1]["messages"]] == ["甲", "乙"]


def test_max_messages_limits_mode4_forward_fragments(monkeypatch):
    cfg = _Config(merge_forward_send=4, markdown_status=False)
    _patch_dispatch(monkeypatch, cfg, onebot=True)
    bot = _CallBot()

    asyncio.run(mh.send_msg_handler(bot, _event(), _short_nodes(60), max_messages=1))

    assert len(bot.calls) == 1
    assert _markers(bot.contents()[0]) == list(range(25))


def test_max_messages_none_and_negative_keep_all_fragments(monkeypatch):
    """契约：None 与负数完全保持现有分片与发送行为。"""
    cfg = _Config(merge_forward_send=1, markdown_status=False)
    _patch_dispatch(monkeypatch, cfg)
    sent = _capture_send2(monkeypatch)

    async def run():
        await mh.send_msg_handler(SimpleNamespace(self_id="900"), _event(), _short_nodes(60))
        assert len(sent) == 3
        await mh.send_msg_handler(SimpleNamespace(self_id="900"), _event(), _short_nodes(60), max_messages=None)
        assert len(sent) == 6
        await mh.send_msg_handler(SimpleNamespace(self_id="900"), _event(), _short_nodes(60), max_messages=-1)
        assert len(sent) == 9

    asyncio.run(run())
    assert [n for s in sent for n in _markers(s)] == list(range(60)) * 3


def test_max_messages_zero_sends_no_report_fragment(monkeypatch):
    """契约：max_messages=0 ⇒ 战报一片都不发（主代理只保留结算摘要），且分片不报错。"""
    cfg = _Config(merge_forward_send=1, markdown_status=False)
    _patch_dispatch(monkeypatch, cfg)
    sent = _capture_send2(monkeypatch)

    async def run():
        await mh.send_msg_handler(SimpleNamespace(self_id="900"), _event(), _short_nodes(60), max_messages=0)
        await mh.send_msg_handler(SimpleNamespace(self_id="900"), _event(), [_node("甲" * 100)], max_messages=0)

    asyncio.run(run())
    assert sent == []

    cfg.merge_forward_send = 4
    monkeypatch.setattr(mh, "_is_onebot_v11_bot", lambda _b: True)
    bot = _CallBot()
    asyncio.run(mh.send_msg_handler(bot, _event(), _short_nodes(60), max_messages=0))
    assert bot.calls == []

    cfg.merge_forward_send = 2
    monkeypatch.setattr(mh, "GroupMessageEvent", ())
    bot = _CallBot()
    asyncio.run(mh.send_msg_handler(bot, _event(), [_node("甲" * 1500), _node("乙" * 1500), _node("丙" * 1500)], max_messages=0))
    assert bot.calls == []


def test_max_messages_does_not_suppress_pagination_menu(monkeypatch):
    """限流只针对战报分片：分页菜单仍按原样走 MD 模板，不能被 max_messages=0 吞掉。"""
    cfg = _Config(merge_forward_send=1, markdown_status=True)
    cfg.markdown_id = "tpl_md"
    _patch_dispatch(monkeypatch, cfg)
    sent = _capture_send2(monkeypatch)
    md_calls = []

    async def fake_md(bot, event, msg, **kwargs):
        md_calls.append((str(msg), kwargs))

    monkeypatch.setattr(mh, "handle_send_md", fake_md)

    async def run():
        await mh.send_msg_handler(
            SimpleNamespace(self_id="900"), _event(), "背包", "10001", ["甲", "乙"], title="【背包】\n", page=2, max_messages=0
        )

    asyncio.run(run())
    assert len(md_calls) == 1
    assert sent == []


def test_mode1_absurdly_long_title_does_not_explode_fragments(monkeypatch):
    """标题本身远超 3500 时只做预算兜底，不能把整篇战报炸成海量 1 字符分片去刷接口。"""
    cfg = _Config(merge_forward_send=1, markdown_status=False)
    _patch_dispatch(monkeypatch, cfg)
    sent = _capture_send2(monkeypatch)
    huge_title = "【超长标题】" * 700
    assert len(huge_title) > 3500

    asyncio.run(mh.send_msg_handler(SimpleNamespace(self_id="900"), _event(), _short_nodes(60), title=huge_title))

    assert len(sent) <= 4
    assert [n for s in sent for n in _markers(s)] == list(range(60))
    assert all(s.strip() and len(s) <= 3500 for s in sent)
    assert "".join(sent).startswith(huge_title + "第0段")


@pytest.mark.parametrize("size", [1751, 3499, 3500, 3501])
def test_long_title_uses_first_budget_only_and_preserves_text(monkeypatch, size):
    cfg = _Config()
    _patch_dispatch(monkeypatch, cfg)
    sent = _capture_send2(monkeypatch)
    title, body = "标" * size, "甲" * 7000
    asyncio.run(mh.send_msg_handler(_CallBot(), _event(), [_node(body)], title=title))
    assert all(s.strip() and len(s) <= 3500 for s in sent)
    assert len(sent) == (size + len(body) + 3499) // 3500
    assert "".join(sent) == title + body


@pytest.mark.parametrize("size", [3500, 7000])
def test_mode1_group_optimization_newline_counts_in_every_chunk(monkeypatch, size):
    cfg = _Config()
    cfg.message_optimization = True
    _patch_dispatch(monkeypatch, cfg)
    sent = _capture_send2(monkeypatch)
    text = "甲" * size
    asyncio.run(mh.send_msg_handler(_CallBot(), _event(), [_node(text)]))
    assert all(s.startswith("\n") and len(s) <= 3500 for s in sent)
    assert "".join(s[1:] for s in sent) == text


@pytest.mark.parametrize("mode", [1, 4])
@pytest.mark.parametrize("optimization", [False, True])
def test_long_node_keeps_boundary_spaces_and_line_breaks(monkeypatch, mode, optimization):
    cfg = _Config(merge_forward_send=mode)
    cfg.message_optimization = optimization
    _patch_dispatch(monkeypatch, cfg, onebot=True)
    sent = _capture_send2(monkeypatch)
    bot = _CallBot()
    body = "甲" * 3497 + "  \n\t 缩进" + "乙" * 3490 + "   丙尾"
    asyncio.run(mh.send_msg_handler(bot, _event(), [_node(body)], title="题"))
    pieces = bot.contents() if mode == 4 else sent
    assert all(piece.strip() and len(piece) <= 3500 for piece in pieces)
    prefix = "\n" if optimization and mode == 1 else ""
    assert "".join(piece.removeprefix(prefix) for piece in pieces) == "题" + body
