from __future__ import annotations

import __future__
import ast
import asyncio
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch
from urllib.parse import unquote

import tests  # Establish isolated paths before importing plugin modules.
import pytest
from nonebot.dependencies.utils import get_typed_signature
from nonebot.exception import FinishedException, PausedException, StopPropagation

from nonebot_plugin_xiuxian_2.adapters.nonebot.command_guard import guard_command
from nonebot_plugin_xiuxian_2.adapters.nonebot.event_bridge import Bot, GroupMessageEvent, PrivateMessageEvent
from nonebot_plugin_xiuxian_2.adapters.nonebot.markdown import build_md_command_link, strip_md_command_links
from nonebot_plugin_xiuxian_2.core.errors import ConflictError, DomainError
from nonebot_plugin_xiuxian_2.features.beg.application import BegApplication
from nonebot_plugin_xiuxian_2.features.beg.command_application import BegCommandApplication
from nonebot_plugin_xiuxian_2.features.beg.command_replies import render_beg_reply
from nonebot_plugin_xiuxian_2.features.beg.command_repository import BegCommandRepository
from nonebot_plugin_xiuxian_2.features.beg.repository import BegRepository
from nonebot_plugin_xiuxian_2.infrastructure.config.item_catalog import Items
from nonebot_plugin_xiuxian_2.infrastructure.messaging.delivery import MessageDeliveryService
from tests import test_beg_application as beg_fixtures
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


FACADE = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/beg/presentation/beg_commands.py'
CREATED = datetime(2026, 9, 12, 8, 30)
REPLAY = "\u4e0d\u4f1a\u91cd\u590d\u9886\u53d6"
DAILY_SUCCESS = "\u4f60\u83b7\u5f97\u4e86"
GIFT_SUCCESS = "\u9886\u53d6\u6210\u529f"
LEVELS = ("\u7ec3\u6c14\u5883\u521d\u671f", "\u7ec3\u6c14\u5883\u4e2d\u671f", "\u7b51\u57fa\u5883\u521d\u671f")
ACTIONS = {
    "daily_settle": ("beg_stone_", "beg-daily", "beg_daily_reward_operations", DAILY_SUCCESS),
    "novice_claim": ("novice_", "novice-gift", "novice_gift_claim_operations", GIFT_SUCCESS),
}


def _query(database, sql, parameters=()):
    with sqlite3.connect(f"{database.resolve().as_uri()}?mode=ro", uri=True) as connection:
        return connection.execute(sql, parameters).fetchall()


def _context(tmp_path, *, now=None, failure_hook=None, initialize=True):
    database = beg_fixtures.BegApplicationTest._database(str(tmp_path)) if initialize else tmp_path / "missing.db"
    config = SimpleNamespace(beg_max_days=7, beg_max_level=LEVELS[-1],
                             beg_lingshi_lower_limit=20, beg_lingshi_upper_limit=30, max_goods_num=1000)
    config_provider = Mock(return_value=config)
    levels_provider = Mock(return_value=dict.fromkeys(LEVELS, {}))
    gift_provider = Mock(return_value={
        "name_1": "\u7075\u77f3", "amount_1": 500,
        "name_2": "Sword", "amount_2": 1, "type_2": "\u6cd5\u5668", "buff_2": 101,
        "name_3": "Manual", "amount_3": 2, "type_3": "\u529f\u6cd5", "buff_3": 102,
    })
    clock = SimpleNamespace(now=Mock(return_value=now or (CREATED + timedelta(days=1)).astimezone(timezone.utc)))
    rng = SimpleNamespace(randint=Mock(return_value=25))
    repository = BegCommandRepository(database)
    writer = BegApplication(database, repository=BegRepository(failure_hook=failure_hook))
    application = BegCommandApplication(database, config_provider, levels_provider, gift_provider,
                                        clock=clock, rng=rng, repository=repository, application=writer)
    return SimpleNamespace(database=database, config=config, config_provider=config_provider,
                           levels_provider=levels_provider, gift_provider=gift_provider,
                           clock=clock, rng=rng, repository=repository, writer=writer, application=application)


def _assets(context):
    return (
        _query(context.database, "SELECT * FROM user_xiuxian ORDER BY user_id"),
        _query(context.database, "SELECT * FROM back ORDER BY user_id,goods_id"),
        _query(context.database, "SELECT * FROM beg_daily_reward_operations ORDER BY operation_id"),
        _query(context.database, "SELECT * FROM novice_gift_claim_operations ORDER BY operation_id"),
    )


def _state(context):
    return _assets(context), _query(context.database, "SELECT * FROM operation_ledger ORDER BY operation_id,action")


def _block_current_inputs(context):
    context.repository.profile = Mock()
    context.writer.execute = Mock()
    readers = (context.repository.profile, context.writer.execute, context.config_provider,
               context.levels_provider, context.gift_provider, context.clock.now, context.rng.randint)
    for reader in readers:
        reader.reset_mock()
        reader.side_effect = AssertionError("receipt must precede current inputs and writes")
    return readers


class _Finished(FinishedException):
    pass


def _handler(context):
    messages, help_messages = [], []
    ids = SimpleNamespace(new_id=Mock(return_value="fresh-id"))

    async def assign_bot(**kwargs):
        return kwargs["bot"], None

    async def send(bot, event, message, **kwargs):
        messages.append((message, kwargs))

    async def send_help(bot, event, message, **kwargs):
        help_messages.append((message, kwargs))

    async def finish():
        raise _Finished

    namespace = {
        # Extracted handlers need the same annotation globals as their source module.
        "Bot": Bot, "GroupMessageEvent": GroupMessageEvent, "PrivateMessageEvent": PrivateMessageEvent,
        "assign_bot": assign_bot, "check_user": Mock(return_value=(True, {"user_id": "u"}, "")),
        "handle_send": send, "send_help_message": send_help,
        "Items": Mock(return_value=SimpleNamespace(get_data_by_item_name=Mock(return_value=(None, None)))),
        "get_chat_scene": Mock(return_value="group"),
        "build_md_command_link": build_md_command_link, "strip_md_command_links": strip_md_command_links,
        "beg_command_application": context.application, "render_beg_reply": render_beg_reply,
        "runtime_ids": ids, "ConflictError": ConflictError, "logger": Mock(),
        "guard_command": guard_command,
        **{name: SimpleNamespace(finish=finish) for name in ("beg_stone", "novice", "beg_help")},
    }
    tree = ast.parse(FACADE.read_text(encoding="utf-8"))
    handlers = [node for node in tree.body if isinstance(node, ast.AsyncFunctionDef)
                and node.name in {"beg_stone_", "novice_", "beg_help_"}]
    assert len(handlers) == 3
    for handler in handlers:
        handler.decorator_list = [decorator for decorator in handler.decorator_list
                                 if isinstance(decorator, ast.Call)
                                 and isinstance(decorator.func, ast.Name)
                                 and decorator.func.id == "guard_command"]
    helpers = [node for node in tree.body if isinstance(node, ast.FunctionDef)]
    exec(compile(ast.Module(body=helpers + handlers, type_ignores=[]), str(FACADE), "exec",
                 flags=__future__.annotations.compiler_flag), namespace)

    def run(action, *, event_id="event", fallback_id=""):
        messages.clear()
        help_messages.clear()
        event = SimpleNamespace(message_id=event_id, id=fallback_id, get_user_id=lambda: "u")
        name = "beg_help_" if action == "help" else ACTIONS[action][0]
        try:
            asyncio.run(namespace[name](SimpleNamespace(self_id="bot"), event))
        except _Finished:
            pass
        assert len(messages) + len(help_messages) == 1
        return (messages or help_messages)[0][0]

    return SimpleNamespace(run=run, namespace=namespace, messages=messages, help_messages=help_messages, ids=ids)


def test_novice_gift_links_only_the_seven_catalog_names_and_preserves_navigation(tmp_path):
    context = _context(tmp_path)
    context.gift_provider.return_value = Items().get_data_by_item_id("18052")
    handler = _handler(context)
    handler.namespace["Items"] = Items
    message = unquote(handler.run("novice_claim"))
    options = handler.messages[0][1]
    assert options.get("native_markdown") is True and not options.get("md_type")
    plain = options["fallback_msg"]
    assert plain.startswith("新手礼包\n----------\n领取成功\n获得灵石 10000000 枚\n")
    assert "mqqapi://" not in plain
    for name in ("渡厄丹", "阴磷甲", "辟邪惊雷尺", "五毒摄魂阵", "真长生诀", "长生诀", "易名符"):
        amount = 20 if name == "渡厄丹" else 1
        assert f"获得 [{name}](mqqapi://aio/inlinecmd?command=查看效果 {name}&enter=false&reply=false) x{amount}" in message.splitlines()
        assert f"获得 {name} x{amount}" in plain.splitlines()
    assert message.count("查看效果 ") == 7
    for label, command in (("签到", "修仙签到"), ("日常", "日常"), ("悬赏", "悬赏令查看"), ("帮助", "修仙帮助")):
        assert message.count(f"[{label}](mqqapi://aio/inlinecmd?command={command}&") == 1


def test_novice_mixed_rewards_only_link_identifiable_ordinary_items(tmp_path):
    context = _context(tmp_path)
    handler = _handler(context)
    handler.namespace["get_chat_scene"].return_value = "private"
    catalog = {}
    gift = {"name_1": "灵石", "amount_1": 500}
    for index, (name, kind, item_type) in enumerate((
        ("玉佩", "饰品", "饰品"), ("手镯", "装备", "饰品"), ("戒指", "饰品", "法器"),
        ("未知物品", "药材", "药材"), ("无", "药材", "药材"), ("123", "药材", "药材"),
        ("修为", "药材", "药材"), ("活动积分", "药材", "药材"), ("旧名", "药材", "药材"),
        ("占位", "不明", "药材"), ("未分类", "药材", "不明"), ("错行\n名", "药材", "药材"),
        ("[旧丹](mqqapi://aio/inlinecmd?command=bad)", "丹药", "丹药"),
        ("mqqapi://broken", "丹药", "丹药"), ("查找失败", "药材", "药材"),
        ("[旧记录", "丹药", "丹药"), ("灵草&水/火", "药材", "药材"),
    ), 2):
        gift.update({f"name_{index}": name, f"type_{index}": kind, f"buff_{index}": index})
        catalog[name] = (999 if name == "旧名" else index, {"name": name, "item_type": item_type})

    def lookup(name):
        if name == "查找失败":
            raise RuntimeError("catalog unavailable")
        return catalog.get(name, (None, None))

    context.gift_provider.return_value = gift
    handler.namespace["Items"].return_value.get_data_by_item_name.side_effect = lookup
    message = handler.run("novice_claim")
    assert GIFT_SUCCESS in message
    assert message.count("mqqapi://") == 5  # 一个物品，四个导航
    assert "[灵草&水/火](mqqapi://aio/inlinecmd?command=%E6%9F%A5%E7%9C%8B%E6%95%88%E6%9E%9C%20%E7%81%B5%E8%8D%89%26%E6%B0%B4%2F%E7%81%AB&" in message
    plain = handler.messages[0][1]["fallback_msg"]
    assert "mqqapi://" not in plain and "获得 灵草&水/火 x1" in plain
    assert "获得 灵草&水/火 x1" in strip_md_command_links(message).splitlines()
    for name in ("玉佩", "手镯", "戒指", "旧名", "旧丹", "查找失败", "未分类", "活动积分"):
        assert f"获得 {name} x1" in message and f"获得 {name} x1" in plain


@pytest.mark.parametrize("mode", ["disabled", "onebot", "channel_group", "channel_private", "send_error", "unsupported", "keyboard"])
def test_novice_delivery_keeps_item_in_body_and_urls_out_of_plain_text(tmp_path, monkeypatch, mode):
    from nonebot_plugin_xiuxian_2.adapters.nonebot import message_helpers as delivery

    handler = _handler(_context(tmp_path))
    scene = mode if mode.startswith("channel_") else "group"
    handler.namespace["get_chat_scene"].return_value = scene
    handler.namespace["Items"].return_value.get_data_by_item_name.side_effect = lambda name: (
        (101, {"name": "Sword", "item_type": "法器"}) if name == "Sword" else (None, None)
    )
    message = handler.run("novice_claim")
    options = handler.messages[0][1]
    if mode.startswith("channel_"):
        assert options["md_type"] == "修仙" and "mqqapi://" not in message

    config = SimpleNamespace(markdown_status=mode != "disabled", markdown_button_status=True,
                             markdown_id2="", at_sender=False, img=False, message_optimization=True)
    transport = Mock()
    transport.supports.return_value = mode != "unsupported"
    transport.prepare_markdown.side_effect = lambda body, rows: (body, rows)
    transport.build_markdown_keyboard.return_value = "keyboard-payload"
    service = MessageDeliveryService(transport=transport)
    service.reply = AsyncMock(side_effect=[RuntimeError("send failed"), None] if mode == "send_error" else None)
    monkeypatch.setattr(delivery, "delivery_service", service)
    monkeypatch.setattr(delivery, "XiuConfig", lambda: config)
    monkeypatch.setattr(delivery, "get_chat_scene", lambda event: scene)
    monkeypatch.setattr(delivery, "get_real_id_async", AsyncMock(return_value="u"))
    bot = SimpleNamespace(adapter=SimpleNamespace(get_name=lambda: "OneBot V11" if mode == "onebot" else "QQ"))
    asyncio.run(delivery.handle_send(bot, SimpleNamespace(get_user_id=lambda: "u"), message, **options))
    sent = service.reply.await_args.args[2]
    if mode == "keyboard":
        assert sent == "keyboard-payload"
        _, body, rows = transport.build_markdown_keyboard.call_args.args
        assert "获得 [Sword](mqqapi://" in body and body.count("mqqapi://") == 1
        assert [label for row in rows for label, _ in row] == ["签到", "日常", "悬赏", "帮助"]
    else:
        assert "mqqapi://" not in sent and "获得 Sword x1" in sent and "获得 Manual x2" in sent
        assert "获得灵石 500 枚" in sent
        assert service.reply.await_count == (2 if mode == "send_error" else 1)


@pytest.mark.parametrize("full", [False, True])
def test_novice_replay_and_rejections_never_rebuild_item_links(tmp_path, full):
    context = _context(tmp_path)
    handler = _handler(context)
    if full:
        context.config.max_goods_num = 1
    first = handler.run("novice_claim")
    before = _state(context)
    handler.namespace["Items"].reset_mock()
    repeated = handler.run("novice_claim")
    assert _state(context) == before
    if full:
        assert repeated == first == "背包空间不足，无法领取新手礼包。"
    else:
        assert GIFT_SUCCESS in first
        assert "已发放\n获得灵石 500 枚" in repeated and REPLAY in repeated and "Sword" not in repeated
        assert handler.run("novice_claim", event_id="new") == "您已经领取过新手礼包了！"
    handler.namespace["Items"].assert_not_called()
    assert "mqqapi://" not in repeated


@pytest.mark.parametrize("action", ["help", *ACTIONS])
def test_extracted_handler_preserves_real_nonebot_injection_annotations(tmp_path, action):
    handler = _handler(_context(tmp_path, initialize=False))
    name = "beg_help_" if action == "help" else ACTIONS[action][0]
    with patch("nonebot.dependencies.utils.logger") as dependency_log:
        signature = get_typed_signature(handler.namespace[name])
    assert list(signature.parameters) == ["bot", "event"]
    assert signature.parameters["bot"].annotation is Bot
    assert signature.parameters["event"].annotation == GroupMessageEvent | PrivateMessageEvent
    dependency_log.opt.assert_not_called()


@pytest.mark.parametrize("action", ACTIONS)
@pytest.mark.parametrize("event_id,fallback_id,identity", [("event", "", "event"), (None, "fallback", "fallback"), (None, "", "fresh-id")])
def test_real_handler_settles_assets_once_and_replays_before_all_current_inputs(tmp_path, action, event_id, fallback_id, identity):
    context = _context(tmp_path)
    handler = _handler(context)
    _, prefix, table, success = ACTIONS[action]
    message = handler.run(action, event_id=event_id, fallback_id=fallback_id)
    assert success in message
    expected_user = (125, 1, 0) if action == "daily_settle" else (600, 0, 1)
    assert _query(context.database, "SELECT stone,is_beg,is_novice FROM user_xiuxian") == [expected_user]
    expected_items = [] if action == "daily_settle" else [
        (101, "\u88c5\u5907", 1, 1), (102, "\u6280\u80fd", 2, 2),
    ]
    assert _query(context.database, "SELECT goods_id,goods_type,goods_num,bind_num FROM back ORDER BY goods_id") == expected_items
    operation_id = f"{prefix}:{identity}:u"
    assert _query(context.database, f"SELECT operation_id FROM {table}") == [(operation_id,)]
    assert _query(context.database, "SELECT operation_id,action,status FROM operation_ledger") == [(operation_id, f"beg.{action}", "applied")]
    if action == "novice_claim":
        assert "Sword x1" in message and "Manual x2" in message
        assert handler.messages[0][1]["v4"] == "\u4fee\u4ed9\u5e2e\u52a9"
    else:
        context.rng.randint.assert_called_once_with(20, 30)
    before = _state(context)
    readers = _block_current_inputs(context)
    assert REPLAY in handler.run(action, event_id=event_id, fallback_id=fallback_id)
    for reader in readers:
        reader.assert_not_called()
    assert _state(context) == before
    assert handler.ids.new_id.call_count == (2 if identity == "fresh-id" else 0)


@pytest.mark.parametrize("action", ACTIONS)
@pytest.mark.parametrize("changed", ["user", "action"])
def test_receipt_identity_conflict_is_not_reported_as_success(tmp_path, action, changed):
    context = _context(tmp_path)
    assert ACTIONS[action][3] in _handler(context).run(action)
    before = _state(context)
    readers = _block_current_inputs(context)
    result = context.application.execute(
        operation_id=f"{ACTIONS[action][1]}:event:u", user_id="other" if changed == "user" else "u",
        action=next(kind for kind in ACTIONS if kind != action) if changed == "action" else action,
    )
    assert result["status"] == "operation_conflict"
    message = render_beg_reply(result)
    assert message == render_beg_reply({"action": action, "status": "operation_conflict"})
    assert DAILY_SUCCESS not in message and GIFT_SUCCESS not in message
    for reader in readers:
        reader.assert_not_called()
    assert _state(context) == before


@pytest.mark.parametrize("action", ACTIONS)
@pytest.mark.parametrize("reader", ["receipt", "profile"])
def test_read_failure_never_reaches_transactional_writer(tmp_path, action, reader):
    context = _context(tmp_path)
    before = _state(context)
    with patch.object(context.repository, reader, side_effect=sqlite3.OperationalError("unavailable")), \
            patch.object(context.writer, "execute", side_effect=AssertionError("write after read failure")) as write:
        message = _handler(context).run(action)
        write.assert_not_called()
    assert DAILY_SUCCESS not in message and GIFT_SUCCESS not in message
    assert _state(context) == before


@pytest.mark.parametrize("action", ACTIONS)
@pytest.mark.parametrize("payload,amount,valid", [
    ('["u"]', 500, True), ('["other"]', 500, False), ("not-json", 500, False),
    ("[]", 500, False), ('["u"]', -1, False),
])
def test_legacy_receipts_are_replayed_or_rejected_without_profile_or_writer(tmp_path, action, payload, amount, valid):
    context = _context(tmp_path)
    _, prefix, table, _ = ACTIONS[action]
    with DatabaseUnitOfWork(context.database) as uow:
        if action == "daily_settle":
            uow.execute(f"INSERT INTO {table}(operation_id,payload,stone_reward,stone) VALUES(?,?,25,?)",
                        (f"{prefix}:legacy:u", payload, amount))
        else:
            uow.execute(f"INSERT INTO {table}(operation_id,payload,stone) VALUES(?,?,?)",
                        (f"{prefix}:legacy:u", payload, amount))
        uow.execute("DROP TABLE operation_ledger")
    before = _assets(context)
    readers = _block_current_inputs(context)
    message = _handler(context).run(action, event_id="legacy")
    if valid:
        assert REPLAY in message
    else:
        assert DAILY_SUCCESS not in message and GIFT_SUCCESS not in message
        assert message in {
            render_beg_reply({"action": action, "status": status})
            for status in ("operation_conflict", "receipt_invalid")
        }
    for reader in readers:
        reader.assert_not_called()
    assert _assets(context) == before
    assert _query(context.database, "SELECT name FROM sqlite_master WHERE name='operation_ledger'") == []


@pytest.mark.parametrize("action,age,allowed", [
    ("daily_settle", timedelta(days=7, seconds=1), True),
    ("daily_settle", timedelta(days=8), False),
    ("novice_claim", timedelta(days=2), True),
    ("novice_claim", timedelta(days=7), True),
    ("novice_claim", timedelta(days=7, seconds=1), False),
])
def test_aware_clock_and_legacy_naive_creation_preserve_each_age_boundary(tmp_path, action, age, allowed):
    context = _context(tmp_path, now=(CREATED + age).astimezone(timezone.utc))
    message = _handler(context).run(action)
    assert (ACTIONS[action][3] in message) is allowed
    expected = (125, 1, 0) if allowed and action == "daily_settle" else (600, 0, 1) if allowed else (100, 0, 0)
    assert _query(context.database, "SELECT stone,is_beg,is_novice FROM user_xiuxian") == [expected]
    if not allowed:
        assert _query(context.database, "SELECT * FROM back") == []


def test_daily_reset_flag_does_not_introduce_a_24_hour_cooldown(tmp_path):
    context = _context(tmp_path)
    handler = _handler(context)
    assert DAILY_SUCCESS in handler.run("daily_settle")
    with DatabaseUnitOfWork(context.database) as uow:
        uow.execute("UPDATE user_xiuxian SET is_beg=0 WHERE user_id='u'")
    assert DAILY_SUCCESS in handler.run("daily_settle", event_id="after-reset")
    assert _query(context.database, "SELECT stone,is_beg FROM user_xiuxian") == [(150, 1)]


def test_gift_failure_after_real_inventory_write_rolls_back_and_allows_same_event_retry(tmp_path):
    checkpoints = []

    def fail(checkpoint):
        checkpoints.append(checkpoint)
        if checkpoint == "after_rewards" and checkpoints.count(checkpoint) == 1:
            raise RuntimeError("injected gift failure")

    context = _context(tmp_path, failure_hook=fail)
    before = _assets(context)
    handler = _handler(context)
    message = handler.run("novice_claim")
    assert "after_rewards" in checkpoints
    assert GIFT_SUCCESS not in message
    assert _assets(context) == before
    assert _query(context.database, "SELECT operation_id,action,status FROM operation_ledger") == [
        ("novice-gift:event:u", "beg.novice_claim", "failed"),
    ]
    assert GIFT_SUCCESS in handler.run("novice_claim")
    assert _query(context.database, "SELECT stone,is_novice FROM user_xiuxian") == [(600, 1)]
    assert _query(context.database, "SELECT goods_id,goods_num,bind_num FROM back ORDER BY goods_id") == [(101, 1, 1), (102, 2, 2)]
    assert _query(context.database, "SELECT status FROM operation_ledger") == [("applied",)]


@pytest.mark.parametrize("action,table,event,condition,reason,subject", [
    ("daily_settle", "beg_daily_reward_operations", "INSERT", "1",
     "beg_daily_receipt_write_rejected", "receipt"),
    ("novice_claim", "novice_gift_claim_operations", "INSERT", "1",
     "novice_receipt_write_rejected", "receipt"),
    ("novice_claim", "back", "INSERT", "NEW.goods_id=102",
     "novice_reward_write_rejected", "item:102"),
    ("novice_claim", "back", "UPDATE", "NEW.goods_id=102",
     "novice_reward_write_rejected", "item:102"),
])
def test_ignored_reward_or_receipt_write_rolls_back_and_same_event_can_retry(
    tmp_path, action, table, event, condition, reason, subject,
):
    context = _context(tmp_path)
    with DatabaseUnitOfWork(context.database) as uow:
        if event == "UPDATE":
            uow.execute("INSERT INTO back VALUES ('u',102,'Old manual','skill',3,NULL,NULL,1)")
        uow.execute(f"CREATE TRIGGER refuse_write BEFORE {event} ON {table} "
                    f"WHEN {condition} BEGIN SELECT RAISE(IGNORE); END")
    before = _state(context)
    operation_id = f"{ACTIONS[action][1]}:refused:u"
    with pytest.raises(DomainError) as caught:
        context.application.execute(operation_id=operation_id, user_id="u", action=action)
    assert caught.value.code == reason
    assert caught.value.details == {"reason": reason, "subject": subject}
    assert _state(context) == before
    handler = _handler(context)
    message = handler.run(action, event_id="refused")
    assert "\u5df2\u64a4\u9500" in message and ACTIONS[action][3] not in message
    assert _state(context) == before
    with DatabaseUnitOfWork(context.database) as uow:
        uow.execute("DROP TRIGGER refuse_write")
    assert ACTIONS[action][3] in handler.run(action, event_id="refused")
    after = _state(context)
    assert REPLAY in handler.run(action, event_id="refused")
    assert _state(context) == after


@pytest.mark.parametrize("action", ACTIONS)
def test_unregistered_user_stops_before_command_application(tmp_path, action):
    context = _context(tmp_path, initialize=False)
    handler = _handler(context)
    handler.namespace["check_user"].return_value = (False, None, "register-first")
    with patch.object(context.application, "execute", side_effect=AssertionError("unregistered command")) as execute:
        assert handler.run(action) == "register-first"
        execute.assert_not_called()
    assert handler.messages[0][1]["md_type"] == "\u6211\u8981\u4fee\u4ed9"
    assert not context.database.exists()


def test_help_reads_live_configuration_and_clock_without_database_or_user_lookup(tmp_path):
    context = _context(tmp_path, initialize=False)
    handler = _handler(context)
    handler.namespace["check_user"].side_effect = AssertionError("help must not require a player")
    with patch.object(context.repository, "receipt", side_effect=AssertionError("help receipt read")) as receipt, \
            patch.object(context.repository, "profile", side_effect=AssertionError("help profile read")) as profile, \
            patch.object(context.writer, "execute", side_effect=AssertionError("help write")) as write:
        first = handler.run("help")
        assert "7\u5929" in first and LEVELS[-1] in first
        context.config.beg_max_days = 9
        context.config.beg_max_level = "NewMaxLevel"
        context.clock.now.return_value += timedelta(hours=1)
        second = handler.run("help")
        assert "9\u5929" in second and "NewMaxLevel" in second and second != first
        receipt.assert_not_called()
        profile.assert_not_called()
        write.assert_not_called()
    assert handler.help_messages[0][1]["v2"] == "\u65b0\u624b\u793c\u5305"
    context.gift_provider.assert_not_called()
    context.rng.randint.assert_not_called()
    assert not context.database.exists()


@pytest.mark.parametrize("action", ["help", *ACTIONS])
def test_unknown_handler_failure_logs_traceback_and_safe_reference(tmp_path, action):
    from nonebot_plugin_xiuxian_2.adapters.nonebot import command_guard

    context = _context(tmp_path)
    handler = _handler(context)
    before = _state(context)
    error = RuntimeError("private SQL detail /secret/path")
    with patch.object(context.application, "execute", side_effect=error), \
            patch.object(command_guard, "logger") as log:
        reply = handler.run(action)
    import re

    reference = re.search(r"\u5b9a\u4f4d\u53f7\uff1a([0-9a-f]{12})", reply)
    assert reference and "private SQL" not in reply and "/secret/path" not in reply
    log.opt.assert_called_once_with(exception=error)
    assert reference.group(1) in log.opt.return_value.error.call_args.args[0]
    assert _state(context) == before


@pytest.mark.parametrize("action", ["help", *ACTIONS])
@pytest.mark.parametrize("exception_type", [PausedException, StopPropagation])
def test_handler_preserves_nonebot_flow_exceptions(tmp_path, action, exception_type):
    context = _context(tmp_path)
    handler = _handler(context)
    with patch.object(context.application, "execute", side_effect=exception_type):
        with pytest.raises(exception_type):
            handler.run(action)
    assert handler.messages == [] and handler.help_messages == []
