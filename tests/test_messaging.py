from __future__ import annotations

import ast
import unittest
import json
import importlib
import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import nonebot

nonebot.init()

from nonebot_plugin_xiuxian_2.adapters.nonebot.message_records import (
    extract_result_message_id,
    extract_result_reference_id,
)
from nonebot_plugin_xiuxian_2.adapters.nonebot.message_sender import send_private_message
from nonebot_plugin_xiuxian_2.adapters.nonebot.keyboards import (
    ButtonSpec,
    KeyboardSpec,
    keyboard_plain_text,
)
from nonebot_plugin_xiuxian_2.core.messaging import SendRequest, SendResult
from nonebot_plugin_xiuxian_2.infrastructure.messaging.delivery import (
    _send_result_from_raw,
)
from nonebot_plugin_xiuxian_2.infrastructure.messaging.delivery_exports import (
    DeliveryError,
    MessageDeliveryService,
    MarkdownTemplateRegistry,
    escape_qq_markdown,
    render_markdown_template,
)
from nonebot_plugin_xiuxian_2.infrastructure.runtime_services import RuntimeMetrics
from nonebot_plugin_xiuxian_2.adapters.nonebot.qq import (
    BotSelector,
    QQCapabilities,
    QQCapabilityRegistry,
)
from nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport import (
    NoneBotMessageTransport,
    configure_default_delivery_transport,
)
from nonebot_plugin_xiuxian_2.adapters.nonebot.markdown import (
    build_help_native_markdown,
    generate_command,
)
from nonebot_plugin_xiuxian_2.adapters.nonebot.message_helpers import (
    build_native_page_text,
    generate_page_param,
)

configure_default_delivery_transport()


def _read_stripped_string_assignment(relative_path: str, name: str) -> str:
    root = Path(__file__).resolve().parents[1]
    tree = ast.parse((root / relative_path).read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if not isinstance(node, ast.Assign):
            continue
        if not any(isinstance(target, ast.Name) and target.id == name for target in node.targets):
            continue
        value = node.value
        if isinstance(value, ast.Call) and isinstance(value.func, ast.Attribute) and value.func.attr == "strip":
            value = value.func.value
        result = ast.literal_eval(value)
        if isinstance(result, str):
            return result.strip()
    raise AssertionError(f"string assignment not found: {relative_path}:{name}")


def test_delivery_facade_defers_message_delivery_service_construction() -> None:
    delivery = importlib.import_module(
        "nonebot_plugin_xiuxian_2.infrastructure.messaging.delivery"
    )
    assert delivery._delivery_service_instance is None


def test_delivery_facade_uses_lazy_proxy_compatibility_boundary() -> None:
    source = Path(
        "nonebot_plugin_xiuxian_2/infrastructure/messaging/delivery.py"
    ).read_text(encoding="utf-8")
    assert "_delivery_service_instance: MessageDeliveryService | None = None" in source
    assert "def _delivery_service()" in source
    assert "class _LazyDeliveryService" in source
    assert "delivery_service = _LazyDeliveryService()" in source
    assert "delivery_service = MessageDeliveryService(" not in source


class MessageResultTests(unittest.TestCase):
    def test_legacy_page_links_encode_the_complete_command(self) -> None:
        fragment = generate_command(
            "查看",
            status="end",
            command="我的背包 2&筛选=稀有",
        )
        self.assertIn(
            "command=%E6%88%91%E7%9A%84%E8%83%8C%E5%8C%85%202%26%E7%AD%9B%E9%80%89%3D%E7%A8%80%E6%9C%89",
            fragment,
        )
        self.assertNotIn("command=我的背包 2&筛选", fragment)

    def test_template_and_native_page_paths_keep_encoded_commands(self) -> None:
        page = ["查看", "我的背包 2&筛选=稀有", "下一页", "传承祈愿 67"]
        template = generate_page_param(page)
        native = build_native_page_text(page)
        for rendered in (str(template), native):
            self.assertIn("%E6%88%91%E7%9A%84%E8%83%8C%E5%8C%85%202%26", rendered)
            self.assertIn("%E4%BC%A0%E6%89%BF%E7%A5%88%E6%84%BF%2067", rendered)
            self.assertNotIn("command=我的背包 2&筛选", rendered)

    def test_page_links_preserve_host_command_prefix_without_inventing_one(self) -> None:
        for command, encoded in (("/状态", "%2F%E7%8A%B6%E6%80%81"), ("状态", "%E7%8A%B6%E6%80%81")):
            with self.subTest(command=command):
                rendered = build_native_page_text(["查看", command])
                self.assertIn(f"command={encoded}", rendered)

    def test_delivery_error_accepts_traceback_assignment(self) -> None:
        error = DeliveryError("retryable", True, TimeoutError("send timeout"))
        try:
            raise error
        except DeliveryError as raised:
            self.assertIsNotNone(raised.__traceback__)
            self.assertEqual(raised.kind, "retryable")

    def test_extractors_support_nested_and_list_results(self) -> None:
        result = [
            {"ignored": True},
            {"data": {"msg_id": "message-1", "ext_info": {"ref_idx": "ref-1"}}},
        ]
        self.assertEqual(extract_result_message_id(result), "message-1")
        self.assertEqual(extract_result_reference_id(result), "ref-1")

    def test_reference_id_supports_message_scene_ext(self) -> None:
        result = SimpleNamespace(message_scene=SimpleNamespace(ext=["a=1&msg_idx=REF%3A123"]))
        self.assertEqual(extract_result_reference_id(result), "REF:123")

        nested = {"data": {"message_scene": {"ext": "msg_idx=REFIDX%2F456"}}}
        self.assertEqual(extract_result_reference_id(nested), "REFIDX/456")

    def test_send_result_preserves_raw_response(self) -> None:
        raw = {"id": "message-1", "msg_idx": "ref-1"}
        result = _send_result_from_raw(
            raw, NoneBotMessageTransport(QQCapabilityRegistry())
        )
        self.assertEqual(result.message_id, "message-1")
        self.assertEqual(result.reference_id, "ref-1")
        self.assertIs(result.raw, raw)

    def test_keyboard_spec_and_markdown_template_are_validated(self) -> None:
        spec = KeyboardSpec(
            rows=((ButtonSpec("状态", "/状态"), ButtonSpec("官网", "https://example.invalid")),)
        )
        self.assertEqual(keyboard_plain_text(spec), "状态 | 官网")
        with self.assertRaises(ValueError):
            ButtonSpec("错误", "javascript:alert(1)").validate()

        self.assertEqual(escape_qq_markdown("[道友]*"), r"\[道友\]\*")
        self.assertEqual(
            render_markdown_template("欢迎 {name}", {"name": "[道友]"}),
            r"欢迎 \[道友\]",
        )

    def test_capabilities_can_be_overridden_per_bot(self) -> None:
        registry = QQCapabilityRegistry({"bot-1": {"keyboard": False}})
        self.assertFalse(registry.get("bot-1").keyboard)
        self.assertTrue(registry.get(SimpleNamespace(self_id="bot-2")).keyboard)
        self.assertFalse(QQCapabilities.from_mapping({"markdown": "false"}).markdown)
        self.assertEqual(QQCapabilities.from_mapping(None), QQCapabilities())

        configured = QQCapabilityRegistry.from_config(
            SimpleNamespace(
                xiuxian_qq_capabilities=json.dumps(
                    {
                        "default": {"keyboard": False},
                        "bots": {"app-1": {"markdown": False, "keyboard": True}},
                    }
                )
            )
        )
        self.assertFalse(configured.get("app-1").markdown)
        self.assertTrue(configured.get("app-1").keyboard)
        self.assertFalse(configured.get("app-2").keyboard)

    def test_bot_selector_is_stable_and_filters_adapter(self) -> None:
        def bot(bot_id, adapter):
            return SimpleNamespace(
                self_id=bot_id,
                adapter=SimpleNamespace(get_name=lambda: adapter),
            )

        bots = {
            "qq-2": bot("qq-2", "QQ"),
            "ob-1": bot("ob-1", "OneBot V11"),
            "qq-1": bot("qq-1", "QQ"),
        }
        selector = BotSelector(lambda: bots, preferred_ids=("qq-2",))
        self.assertEqual(selector.select(adapter="QQ").self_id, "qq-2")
        self.assertEqual(selector.select(app_id="qq-1").self_id, "qq-1")
        self.assertEqual(selector.select(adapter="ob11").self_id, "ob-1")
        self.assertIsNone(selector.select(adapter="Unknown"))

    def test_markdown_templates_reload_only_after_file_change(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "templates.json"
            path.write_text(json.dumps({"welcome": "欢迎 {name}"}), encoding="utf-8")
            registry = MarkdownTemplateRegistry(path)
            self.assertEqual(registry.render("welcome", {"name": "[道友]"}), r"欢迎 \[道友\]")
            self.assertFalse(registry.reload_if_changed())

            path.write_text(
                json.dumps({"welcome": "道友 {name} 已上线"}),
                encoding="utf-8",
            )
            self.assertEqual(
                registry.render("welcome", {"name": "*甲*"}),
                r"道友 \*甲\* 已上线",
            )

    def test_player_help_templates_keep_heading_and_list_hierarchy(self) -> None:
        cases = (
            (
                'nonebot_plugin_xiuxian_2/features/puppet/presentation/puppet_commands.py',
                "__puppet_help__",
                "傀儡帮助",
                [("购买", "购买灵田傀儡"), ("开启", "灵田傀儡开启"), ("灵田", "我的灵田")],
                "[购买灵田傀儡](mqqapi://aio/inlinecmd?",
            ),
            (
                'nonebot_plugin_xiuxian_2/features/title/presentation/title_commands.py',
                "__title_help__",
                "称号帮助",
                [("我的称号", "我的称号"), ("检查称号", "检查称号"), ("关系", "关系帮助"), ("存档", "我的修仙信息")],
                "[我的称号](mqqapi://aio/inlinecmd?",
            ),
        )
        for path, name, heading, buttons, linked_command in cases:
            with self.subTest(name=name):
                template = _read_stripped_string_assignment(path, name)
                rendered = build_help_native_markdown(template, buttons)
                self.assertIn(f"**{heading}**", rendered)
                self.assertIn(linked_command, rendered)
                self.assertNotRegex(template, r"(?m)^[ \t]*(?:>|#{1,6}[ \t]+|---+[ \t]*$)")
                self.assertNotIn("\n> ", rendered)
                self.assertEqual(rendered.count("\n---\n"), 1)

        trade_source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade/presentation/trade_help.py'
        ).read_text(encoding="utf-8")
        self.assertNotRegex(trade_source, r"(?m)^[ \t]*(?:>|---+[ \t]*$)")

    def test_help_formatter_markdown_snapshot(self) -> None:
        text = "**交易帮助**\n\n**分类**\n- 仙肆帮助：全服交易市场"
        rendered = build_help_native_markdown(text, [("鬼市", "鬼市帮助")])
        self.assertEqual(
            rendered,
            "**交易帮助**\n\n**分类**\n"
            "- [仙肆帮助](mqqapi://aio/inlinecmd?command=%E4%BB%99%E8%82%86%E5%B8%AE%E5%8A%A9&enter=false&reply=false)：全服交易市场\n\n"
            "---\n"
            "[鬼市](mqqapi://aio/inlinecmd?command=%E9%AC%BC%E5%B8%82%E5%B8%AE%E5%8A%A9&enter=false&reply=false)",
        )


class DeliveryServiceTests(unittest.IsolatedAsyncioTestCase):
    async def test_help_markdown_uses_qq_markdown_keyboard_segment(self) -> None:
        service = MessageDeliveryService()
        bot = SimpleNamespace(self_id="bot-1")
        event = object()
        markdown = "**傀儡帮助**\n- 购买灵田傀儡：消耗 1000 万灵石"
        keyboard_rows = [[("购买", "购买灵田傀儡")]]
        markdown_segment = object()
        with (
            patch(
                "nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.is_qq_bot",
                return_value=True,
            ),
            patch(
                "nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.MessageSegment.markdown_keyboard",
                return_value=markdown_segment,
            ) as build_segment,
            patch.object(
                service,
                "reply",
                new=AsyncMock(return_value=SendResult("message-help", None, {})),
            ) as reply,
        ):
            await service.reply_enhanced(
                bot,
                event,
                markdown=markdown,
                fallback_text="傀儡帮助\n- 购买灵田傀儡：消耗 1000 万灵石",
                keyboard_rows=keyboard_rows,
            )

        build_segment.assert_called_once_with(bot, markdown, keyboard_rows)
        reply.assert_awaited_once_with(
            bot,
            event,
            markdown_segment,
            include_reference=False,
        )

    async def test_keyboard_duplicate_targets_preserve_inline_links_without_buttons(self) -> None:
        service = MessageDeliveryService()
        bot = SimpleNamespace(self_id="bot-1")
        event = object()
        markdown_segment = object()
        markdown = (
            "详情\r\r"
            "[查看](mqqapi://aio/inlinecmd?command=%E6%88%91%E7%9A%84%E8%83%8C%E5%8C%85%202&enter=false&reply=false) | "
            "[下一页](mqqapi://aio/inlinecmd?command=%E4%B8%8B%E4%B8%80%E9%A1%B5&enter=false&reply=false)"
        )
        with (
            patch(
                "nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.is_qq_bot",
                return_value=True,
            ),
            patch(
                "nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.MessageSegment.markdown_keyboard",
                return_value=markdown_segment,
            ) as build_segment,
            patch(
                "nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.MessageSegment.markdown",
                return_value=markdown_segment,
            ) as build_markdown,
            patch.object(
                service,
                "reply",
                new=AsyncMock(return_value=SendResult("message-help", None, {})),
            ),
        ):
            await service.reply_enhanced(
                bot,
                event,
                markdown=markdown,
                fallback_text="详情\n查看 | 下一页",
                keyboard_rows=[[('查看', '我的背包 2'), ('下一页', '下一页')]],
            )

        build_segment.assert_not_called()
        build_markdown.assert_called_once_with(bot, markdown, "")

    async def test_keyboard_build_failure_falls_back_to_plain_text(self) -> None:
        registry = QQCapabilityRegistry({"bot-1": {"keyboard": True}})
        service = MessageDeliveryService(
            transport=NoneBotMessageTransport(registry)
        )
        bot = SimpleNamespace(self_id="bot-1")
        event = object()
        with (
            patch(
                "nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.is_qq_bot",
                return_value=True,
            ),
            patch(
                "nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.MessageSegment.markdown_keyboard",
                side_effect=RuntimeError("keyboard unavailable"),
            ),
            patch.object(
                service,
                "reply",
                new=AsyncMock(return_value=SendResult("message-fallback", None, {})),
            ) as reply,
        ):
            await service.reply_enhanced(
                bot,
                event,
                markdown="**状态**",
                fallback_text="状态",
                keyboard_rows=[[('查看', '/状态')]],
            )

        reply.assert_awaited_once_with(bot, event, "状态", include_reference=False)

    async def test_qq_sender_maps_source_message_to_adapter_reply_id(self) -> None:
        bot = SimpleNamespace(
            send_to_c2c=AsyncMock(return_value={"id": "message-0"})
        )
        with (
            patch(
                "nonebot_plugin_xiuxian_2.adapters.nonebot.message_sender.is_qq_bot",
                return_value=True,
            ),
            patch(
                "nonebot_plugin_xiuxian_2.adapters.nonebot.message_sender._record_send"
            ) as record,
        ):
            await send_private_message(
                bot,
                user_id="user-0",
                message="reply",
                source_message_id="source-0",
                msg_seq=7,
            )

        bot.send_to_c2c.assert_awaited_once_with(
            openid="user-0",
            message="reply",
            msg_seq=7,
            msg_id="source-0",
        )
        record.assert_called_once_with(
            bot,
            scene="private",
            message="reply",
            result={"id": "message-0"},
            user_id="user-0",
            source_message_id="source-0",
            revoke_time=0,
        )

    async def test_group_delivery_reuses_existing_sender(self) -> None:
        service = MessageDeliveryService()
        with patch(
            "nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.send_group_message",
            new=AsyncMock(return_value={"msg_id": "message-1"}),
        ) as sender:
            result = await service.send(
                object(),
                SendRequest(
                    "group",
                    "group-1",
                    "hello",
                    reference_id="ref-1",
                    revoke_after=5,
                ),
            )

        self.assertEqual(result.message_id, "message-1")
        sender.assert_awaited_once_with(
            unittest.mock.ANY,
            group_id="group-1",
            message="hello",
            message_reference_id="ref-1",
            revoke_after=5,
        )

    async def test_qq_delivery_retries_msg_seq_conflict(self) -> None:
        metrics = RuntimeMetrics()
        service = MessageDeliveryService(max_msg_seq_retries=2, metrics=metrics)

        class MsgSeqConflict(RuntimeError):
            code = 40054005

        sender = AsyncMock(
            side_effect=[MsgSeqConflict("消息被去重"), {"id": "message-retried"}]
        )
        with (
            patch(
                "nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.is_qq_bot",
                return_value=True,
            ),
            patch(
                "nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.send_group_message",
                new=sender,
            ),
            patch.object(
                service._transport(),
                "next_message_sequence",
                side_effect=[101, 102],
            ),
        ):
            result = await service.send(
                SimpleNamespace(self_id="bot-1"),
                SendRequest("group", "group-1", "hello"),
            )

        self.assertEqual(result.message_id, "message-retried")
        self.assertEqual(sender.await_count, 2)
        self.assertEqual(sender.await_args_list[0].kwargs["msg_seq"], 101)
        self.assertEqual(sender.await_args_list[1].kwargs["msg_seq"], 102)
        self.assertEqual(metrics.get("delivery.retry.msg_seq_conflict"), 1)

    async def test_explicit_msg_seq_is_preserved_without_retry_generation(self) -> None:
        service = MessageDeliveryService()
        with (
            patch(
                "nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.is_qq_bot",
                return_value=True,
            ),
            patch(
                "nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.send_private_message",
                new=AsyncMock(return_value={"id": "message-explicit"}),
            ) as sender,
            patch.object(service._transport(), "next_message_sequence") as next_sequence,
        ):
            await service.send(
                SimpleNamespace(self_id="bot-1"),
                SendRequest("private", "user-1", "hello"),
                msg_seq=77,
            )

        next_sequence.assert_not_called()
        sender.assert_awaited_once_with(
            unittest.mock.ANY,
            user_id="user-1",
            message="hello",
            msg_seq=77,
        )

    async def test_audit_exception_returns_pending_result(self) -> None:
        metrics = RuntimeMetrics()
        service = MessageDeliveryService(metrics=metrics)

        class AuditException(RuntimeError):
            audit_id = "audit-1"

        with patch(
            "nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.send_group_message",
            new=AsyncMock(side_effect=AuditException()),
        ):
            result = await service.send(
                object(),
                SendRequest("group", "group-1", "hello"),
            )

        self.assertEqual(result.status, "pending_audit")
        self.assertEqual(result.audit_id, "audit-1")
        self.assertIsNone(result.message_id)
        self.assertEqual(metrics.get("delivery.audit.pending"), 1)

    async def test_audit_timeout_is_reported(self) -> None:
        metrics = RuntimeMetrics()
        service = MessageDeliveryService(metrics=metrics)

        class AuditException(RuntimeError):
            audit_id = "audit-timeout"

            async def get_audit_result(self, timeout):
                raise TimeoutError(f"audit timeout after {timeout}")

        with patch(
            "nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.send_group_message",
            new=AsyncMock(side_effect=AuditException()),
        ):
            with self.assertRaises(DeliveryError):
                await service.send(
                    object(),
                    SendRequest("group", "group-1", "hello", audit_timeout=0.1),
                )

        self.assertEqual(metrics.get("delivery.audit.timeout"), 1)

    async def test_rate_limit_error_is_classified_as_retryable(self) -> None:
        service = MessageDeliveryService()

        class RateLimitException(RuntimeError):
            status_code = 429

        with patch(
            "nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.send_group_message",
            new=AsyncMock(side_effect=RateLimitException("rate limit")),
        ):
            with self.assertRaises(DeliveryError) as raised:
                await service.send(
                    object(),
                    SendRequest("group", "group-1", "hello"),
                )

        self.assertEqual(raised.exception.kind, "rate_limited")
        self.assertTrue(raised.exception.retryable)

    async def test_enhanced_reply_falls_back_when_markdown_is_disabled(self) -> None:
        registry = QQCapabilityRegistry({"bot-1": {"markdown": False}})
        service = MessageDeliveryService(
            transport=NoneBotMessageTransport(registry)
        )
        bot = SimpleNamespace(self_id="bot-1")
        event = object()
        with (
            patch(
                "nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.is_qq_bot",
                return_value=True,
            ),
            patch.object(
                service,
                "reply",
                new=AsyncMock(return_value=SendResult("message-6", None, {})),
            ) as reply,
        ):
            await service.reply_enhanced(
                bot,
                event,
                markdown="**状态**",
                fallback_text="状态",
                keyboard_rows=[[('查看', '/状态')]],
            )

        reply.assert_awaited_once_with(
            bot,
            event,
            "状态",
            include_reference=False,
        )

    async def test_enhanced_reply_drops_keyboard_when_capability_is_disabled(self) -> None:
        registry = QQCapabilityRegistry({"bot-1": {"keyboard": False}})
        service = MessageDeliveryService(
            transport=NoneBotMessageTransport(registry)
        )
        bot = SimpleNamespace(self_id="bot-1")
        event = object()
        markdown_message = object()
        with (
            patch(
                "nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.is_qq_bot",
                return_value=True,
            ),
            patch(
                "nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.MessageSegment.markdown",
                return_value=markdown_message,
            ) as markdown,
            patch(
                "nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.MessageSegment.markdown_keyboard"
            ) as keyboard,
            patch.object(
                service,
                "reply",
                new=AsyncMock(return_value=SendResult("message-7", None, {})),
            ) as reply,
        ):
            await service.reply_enhanced(
                bot,
                event,
                markdown="**状态**",
                fallback_text="状态",
                keyboard_rows=[[('查看', '/状态')]],
                button_id="keyboard-template",
            )

        keyboard.assert_not_called()
        markdown.assert_called_once_with(bot, "**状态**", "")
        reply.assert_awaited_once_with(
            bot,
            event,
            markdown_message,
            include_reference=False,
        )

    async def test_reply_source_is_forwarded_for_recording(self) -> None:
        service = MessageDeliveryService()
        with patch(
            "nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.send_private_message",
            new=AsyncMock(return_value={"id": "message-2", "ref_idx": "ref-2"}),
        ) as sender:
            result = await service.send(
                object(),
                SendRequest(
                    "private",
                    "user-1",
                    "reply",
                    source_message_id="source-1",
                ),
            )

        self.assertEqual(result.reference_id, "ref-2")
        sender.assert_awaited_once_with(
            unittest.mock.ANY,
            user_id="user-1",
            message="reply",
            source_message_id="source-1",
        )

    async def test_channel_delivery_uses_adapter_and_records_result(self) -> None:
        service = MessageDeliveryService()
        bot = SimpleNamespace(
            send_to_channel=AsyncMock(return_value={"message_id": "message-3"})
        )
        with patch(
            "nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.record_send_message"
        ) as record:
            result = await service.send(
                bot,
                SendRequest(
                    "channel_group",
                    "channel-1",
                    "hello",
                    source_message_id="source-2",
                ),
                msg_seq=123,
            )

        self.assertEqual(result.message_id, "message-3")
        bot.send_to_channel.assert_awaited_once_with(
            channel_id="channel-1",
            message="hello",
            msg_id="source-2",
        )
        record.assert_called_once_with(
            bot,
            scene="channel_group",
            message="hello",
            message_id="message-3",
            source_message_id="source-2",
            group_id="channel-1",
            raw_result={"message_id": "message-3"},
        )

    async def test_reply_routes_event_context_through_delivery_request(self) -> None:
        service = MessageDeliveryService()
        event = SimpleNamespace(message_id="source-3")
        with (
            patch(
                "nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.get_chat_scene",
                return_value="group",
            ),
            patch(
                "nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.get_group_id",
                return_value="group-2",
            ),
            patch(
                "nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.get_message_reference_id",
                return_value="ref-3",
            ),
            patch.object(
                service,
                "send",
                new=AsyncMock(return_value=SendResult("message-4", None, {})),
            ) as send,
        ):
            result = await service.reply(object(), event, "status")

        self.assertEqual(result.message_id, "message-4")
        request = send.await_args.args[1]
        self.assertEqual(request.scene, "group")
        self.assertEqual(request.target_id, "group-2")
        self.assertEqual(request.reference_id, "ref-3")
        self.assertEqual(request.source_message_id, "source-3")

    async def test_reply_can_disable_reference_without_losing_source(self) -> None:
        service = MessageDeliveryService()
        event = SimpleNamespace(id="source-4")
        with (
            patch(
                "nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.get_chat_scene",
                return_value="private",
            ),
            patch(
                "nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.get_user_id",
                return_value="user-2",
            ),
            patch(
                "nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.get_message_reference_id"
            ) as get_reference,
            patch.object(
                service,
                "send",
                new=AsyncMock(return_value=SendResult("message-5", None, {})),
            ) as send,
        ):
            await service.reply(
                object(),
                event,
                "help",
                include_reference=False,
            )

        get_reference.assert_not_called()
        request = send.await_args.args[1]
        self.assertIsNone(request.reference_id)
        self.assertEqual(request.source_message_id, "source-4")

    async def test_send_to_group_uses_group_scene_request(self) -> None:
        service = MessageDeliveryService()
        with patch.object(
            service,
            "send",
            new=AsyncMock(return_value=SendResult("message-group", None, {})),
        ) as send:
            result = await service.send_to_group(object(), "group-9", "boss notice")

        self.assertEqual(result.message_id, "message-group")
        request = send.await_args.args[1]
        self.assertEqual(request.scene, "group")
        self.assertEqual(request.target_id, "group-9")
        self.assertEqual(request.message, "boss notice")

    async def test_send_to_user_uses_private_scene_request(self) -> None:
        service = MessageDeliveryService()
        with patch.object(
            service,
            "send",
            new=AsyncMock(return_value=SendResult("message-user", None, {})),
        ) as send:
            result = await service.send_to_user(object(), "user-9", "invite")

        self.assertEqual(result.message_id, "message-user")
        request = send.await_args.args[1]
        self.assertEqual(request.scene, "private")
        self.assertEqual(request.target_id, "user-9")
        self.assertEqual(request.message, "invite")


if __name__ == "__main__":
    unittest.main()
