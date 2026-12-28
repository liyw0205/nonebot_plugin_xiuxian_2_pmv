from __future__ import annotations

import __future__
import ast
import asyncio
import json
import sqlite3
import traceback
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest

import tests  # Establish isolated data paths before plugin imports.

from nonebot_plugin_xiuxian_2.adapters.nonebot.markdown import build_md_command_link, strip_md_command_links
from nonebot_plugin_xiuxian_2.core.errors import ConflictError
from nonebot_plugin_xiuxian_2.core.quantity import parse_quantity
from nonebot_plugin_xiuxian_2.features.boss.application import BossApplication
from nonebot_plugin_xiuxian_2.features.boss.purchase_command_application import BossPurchaseCommandApplication
from nonebot_plugin_xiuxian_2.features.boss.purchase_command_replies import render_boss_purchase_reply
from nonebot_plugin_xiuxian_2.features.boss.purchase_command_repository import (
    BossPurchaseCommandRepository,
    BossPurchaseCommandSchemaError,
)
from nonebot_plugin_xiuxian_2.features.boss.repository import BossPurchaseSqlRepository
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger


FACADE = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/boss/presentation/boss_commands.py'
TODAY = date(2026, 10, 7)
ITEM_ID = 1
ITEM_NAME = "灵草"
ITEM_TYPE = "药材"
SUCCESS = "成功兑换获得"
REPLAY = "已完成"
CONFLICT = "另一笔兑换"


def _query(database, sql, parameters=()):
    with sqlite3.connect(f"{database.resolve().as_uri()}?mode=ro", uri=True) as connection:
        return connection.execute(sql, parameters).fetchall()


def _context(tmp_path, *, weekly=8, integral=100):
    game = tmp_path / "game.db"
    player = tmp_path / "player.db"
    with DatabaseUnitOfWork(game) as uow:
        uow.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,stone INTEGER)")
        uow.execute("INSERT INTO user_xiuxian VALUES('u',0)")
        uow.execute(
            "CREATE TABLE back(user_id TEXT,goods_id INTEGER,goods_name TEXT,goods_type TEXT,"
            "goods_num INTEGER,create_time TEXT,update_time TEXT,bind_num INTEGER,"
            "UNIQUE(user_id,goods_id))"
        )
        uow.execute(
            "CREATE TABLE boss_purchase_operations(operation_id TEXT PRIMARY KEY,payload TEXT NOT NULL,"
            "quantity INTEGER NOT NULL,cost INTEGER NOT NULL,integral INTEGER NOT NULL,"
            "purchased INTEGER NOT NULL,inventory INTEGER NOT NULL,status TEXT NOT NULL DEFAULT 'applied')"
        )
        uow.execute("CREATE TABLE isolated_effect(value TEXT)")
        OperationLedger().ensure_schema(uow)
    with DatabaseUnitOfWork(player) as uow:
        uow.execute("CREATE TABLE boss_limit(user_id TEXT PRIMARY KEY,integral INTEGER)")
        uow.execute("INSERT INTO boss_limit VALUES('u',?)", (integral,))
        uow.execute("CREATE TABLE isolated_effect(value TEXT)")
        uow.execute("CREATE TABLE boss(user_id TEXT PRIMARY KEY,weekly_purchases TEXT)")
        uow.execute(
            "INSERT INTO boss VALUES('u',?)",
            (json.dumps({"_last_reset": TODAY.isoformat(), str(ITEM_ID): weekly}),),
        )

    config = SimpleNamespace(世界积分商品={str(ITEM_ID): {"cost": 10, "weekly_limit": 10}})
    config_provider = Mock(return_value=config)
    item_provider = Mock(return_value={"name": ITEM_NAME, "type": ITEM_TYPE})
    clock = SimpleNamespace(now=Mock(return_value=SimpleNamespace(date=lambda: TODAY)))
    def current_integral(_user_id):
        return SimpleNamespace(status="ok", integral=int(_query(player, "SELECT integral FROM boss_limit")[0][0]))

    integral = SimpleNamespace(get_integral=Mock(side_effect=current_integral))
    writer_repository = BossPurchaseSqlRepository(game, player, clock=clock)
    writer = BossApplication(game, player, repository=writer_repository, clock=clock)
    reader = BossPurchaseCommandRepository(game)
    application = BossPurchaseCommandApplication(
        game, player, config_provider, item_provider,
        application=writer, repository=reader, integral=integral,
        max_goods_num_provider=lambda: 99, clock=clock,
    )
    return SimpleNamespace(
        game=game, player=player, config=config, config_provider=config_provider,
        item_provider=item_provider, clock=clock, integral=integral,
        writer_repository=writer_repository, writer=writer, reader=reader,
        application=application,
    )


def _state(context):
    return (
        _query(context.player, "SELECT integral FROM boss_limit"),
        _query(context.player, "SELECT weekly_purchases FROM boss"),
        _query(context.game, "SELECT goods_num,bind_num FROM back"),
        _query(context.game, "SELECT operation_id,quantity,cost,status FROM boss_purchase_operations"),
        _query(context.game, "SELECT operation_id,action,status FROM operation_ledger"),
    )


class _Finished(Exception):
    pass


class _Args:
    def __init__(self, text):
        self.text = text

    def extract_plain_text(self):
        return self.text


def _handler(context):
    messages = []
    ids = SimpleNamespace(new_id=Mock(return_value="fresh-id"))

    async def assign_bot(**kwargs):
        return kwargs["bot"], None

    async def send(bot, event, message, **kwargs):
        messages.append((message, kwargs))

    async def finish():
        raise _Finished

    namespace = {
        "XiuConfig": lambda: SimpleNamespace(max_goods_num=99),
        "parse_quantity": parse_quantity,
        "assign_bot": assign_bot,
        "check_user": Mock(return_value=(True, {"user_id": "u"}, "")),
        "handle_send": send,
        "boss_purchase_command_application": context.application,
        "render_boss_purchase_reply": render_boss_purchase_reply,
        "runtime_ids": ids,
        "boss_ids": ids,
        "ConflictError": ConflictError,
        "DatabaseUnitOfWork": DatabaseUnitOfWork,
        "logger": Mock(),
        "boss_integral_use": SimpleNamespace(finish=finish),
        "re": __import__("re"),
    }
    tree = ast.parse(FACADE.read_text(encoding="utf-8"))
    handler = next(node for node in tree.body if isinstance(node, ast.AsyncFunctionDef) and node.name == "boss_integral_use_")
    handler.decorator_list = []
    handler.args.defaults = []
    exec(compile(ast.Module(body=[handler], type_ignores=[]), str(FACADE), "exec",
                 flags=__future__.annotations.compiler_flag), namespace)

    def run(raw, *, event_id="event", fallback_id=""):
        messages.clear()
        event = SimpleNamespace(message_id=event_id, id=fallback_id)
        try:
            asyncio.run(namespace["boss_integral_use_"](SimpleNamespace(self_id="bot"), event, _Args(raw)))
        except _Finished:
            pass
        assert len(messages) == 1
        return messages[0][0]

    return SimpleNamespace(run=run, namespace=namespace, messages=messages, ids=ids)


def test_real_handler_clips_first_quantity_and_replays_original_request_before_live_reads(tmp_path):
    context = _context(tmp_path, weekly=8)
    handler = _handler(context)
    message = handler.run("1 5")
    link = build_md_command_link("灵草", "查看效果 灵草")
    assert message == f"道友成功兑换获得：{link}2个"
    assert strip_md_command_links(message) == "道友成功兑换获得：灵草2个"
    assert _query(context.player, "SELECT integral FROM boss_limit") == [(80,)]
    assert _query(context.player, "SELECT weekly_purchases FROM boss") == [
        (json.dumps({"_last_reset": TODAY.isoformat(), "1": 10}),)
    ]
    assert _query(context.game, "SELECT goods_num,bind_num FROM back") == [(2, 2)]
    before = _state(context)
    context.config_provider.side_effect = AssertionError("replay config")
    context.item_provider.side_effect = AssertionError("replay item")
    context.application.weekly_purchases = Mock(side_effect=AssertionError("replay weekly"))
    context.integral.get_integral.side_effect = AssertionError("replay integral")
    context.writer.purchase = Mock(side_effect=AssertionError("replay writer"))
    replay = handler.run("1 5")
    assert REPLAY in replay and f"{link}2个" in replay
    assert _state(context) == before


def test_unknown_purchase_reward_stays_plain():
    result = dict(status="duplicate", item_id=1, item_name="未知物品", quantity=2)
    assert render_boss_purchase_reply(result).startswith("道友成功兑换获得：未知物品2个")


@pytest.mark.parametrize("raw", ["", "1 0", "1 -1", "1 100", "1 999999", "0 1", "1.5", "1 2 3", "9" * 100])
def test_invalid_command_arguments_do_not_read_or_write(tmp_path, raw):
    context = _context(tmp_path)
    handler = _handler(context)
    with patch.object(context.application, "execute", side_effect=AssertionError("invalid input reached app")) as execute:
        message = handler.run(raw)
        execute.assert_not_called()
    assert "成功兑换" not in message
    assert _state(context)[0:1] == ([(100,)],)


def test_user_conflict_and_quantity_conflict_are_not_success(tmp_path):
    context = _context(tmp_path, weekly=0)
    handler = _handler(context)
    assert SUCCESS in handler.run("1 1")
    before = _state(context)
    other = context.application.execute(
        operation_id="boss-purchase:event:u", user_id="other", item_id=ITEM_ID, quantity=1,
    )
    assert other["status"] == "operation_conflict"
    changed = context.application.execute(
        operation_id="boss-purchase:event:u", user_id="u", item_id=ITEM_ID, quantity=2,
    )
    assert changed["status"] == "operation_conflict"
    assert CONFLICT in render_boss_purchase_reply(other)
    assert CONFLICT in render_boss_purchase_reply(changed)
    assert _state(context) == before


def test_operation_action_conflict_is_rejected_before_live_reads(tmp_path):
    context = _context(tmp_path, weekly=0)
    with DatabaseUnitOfWork(context.game) as uow:
        uow.execute(
            "INSERT INTO operation_ledger(operation_id,action,request_hash,status,result_json,created_at,updated_at) "
            "VALUES('boss-purchase:event:u','boss.settle','bad','applied',?,'now','now')",
            ("{}",),
        )
    handler = _handler(context)
    context.config_provider.side_effect = AssertionError("action conflict read")
    assert CONFLICT in handler.run("1 1")
    assert _query(context.game, "SELECT COUNT(*) FROM boss_purchase_operations") == [(0,)]


@pytest.mark.parametrize("status", ["integral_insufficient", "limit_reached", "inventory_full"])
def test_legacy_rejected_receipt_never_renders_success(tmp_path, status):
    context = _context(tmp_path, weekly=0)
    payload = json.dumps(["u", ITEM_ID, ITEM_NAME, ITEM_TYPE, 1, 10, 10, 99], separators=(",", ":"))
    with DatabaseUnitOfWork(context.game) as uow:
        uow.execute("DROP TABLE operation_ledger")
        uow.execute(
            "INSERT INTO boss_purchase_operations(operation_id,payload,quantity,cost,integral,purchased,inventory,status) "
            "VALUES(?,?,?,?,?,?,?,?)",
            ("boss-purchase:event:u", payload, 0, 0, 100, 0, 0, status),
        )
    handler = _handler(context)
    context.config_provider.side_effect = AssertionError("legacy receipt must precede config")
    message = handler.run("1 1")
    assert "成功兑换" not in message
    assert status.replace("_", " ") not in message or status == "integral_insufficient"


def test_legacy_receipt_missing_status_is_invalid(tmp_path):
    context = _context(tmp_path, weekly=0)
    payload = json.dumps(["u", ITEM_ID, ITEM_NAME, ITEM_TYPE, 1, 10, 10, 99], separators=(",", ":"))
    with DatabaseUnitOfWork(context.game) as uow:
        uow.execute("DROP TABLE operation_ledger")
        uow.execute("ALTER TABLE boss_purchase_operations RENAME TO old_purchase")
        uow.execute(
            "CREATE TABLE boss_purchase_operations(operation_id TEXT PRIMARY KEY,payload TEXT NOT NULL,"
            "quantity INTEGER NOT NULL,cost INTEGER NOT NULL,integral INTEGER NOT NULL,purchased INTEGER NOT NULL,inventory INTEGER NOT NULL)"
        )
        uow.execute(
            "INSERT INTO boss_purchase_operations VALUES(?,?,?,?,?,?,?)",
            ("boss-purchase:event:u", payload, 0, 0, 100, 0, 0),
        )
    message = _handler(context).run("1 1")
    assert "成功兑换" not in message and "记录有误" in message


@pytest.mark.parametrize("reader_name", ["receipt", "profile"])
def test_read_failure_never_reaches_purchase_writer(tmp_path, reader_name):
    context = _context(tmp_path)
    handler = _handler(context)
    before = _state(context)
    with patch.object(context.reader, reader_name, side_effect=sqlite3.OperationalError("reader unavailable")), \
            patch.object(context.writer, "purchase", side_effect=AssertionError("writer after receipt failure")) as purchase:
        message = handler.run("1 1")
        purchase.assert_not_called()
    assert "成功兑换" not in message and "异常" in message
    assert _state(context) == before


def test_sql_failure_rolls_back_assets_and_same_operation_retries(tmp_path):
    context = _context(tmp_path, weekly=0)
    with DatabaseUnitOfWork(context.game) as uow:
        uow.execute(
            "CREATE TRIGGER fail_purchase_back AFTER INSERT ON back "
            "BEGIN SELECT RAISE(ABORT, 'injected purchase failure'); END"
        )
    handler = _handler(context)
    before = _state(context)
    assert "异常" in handler.run("1 1")
    assert _state(context)[0:3] == before[0:3]
    assert _query(context.game, "SELECT status FROM operation_ledger") == [("failed",)]
    with DatabaseUnitOfWork(context.game) as uow:
        uow.execute("DROP TRIGGER fail_purchase_back")
    assert SUCCESS in handler.run("1 1")
    assert _query(context.player, "SELECT integral FROM boss_limit") == [(90,)]
    assert _query(context.game, "SELECT goods_num,bind_num FROM back") == [(1, 1)]
    assert _query(context.game, "SELECT status FROM operation_ledger") == [("applied",)]


def test_known_integral_write_rejection_releases_started_request_for_same_message_retry(tmp_path):
    context = _context(tmp_path, weekly=0)
    with DatabaseUnitOfWork(context.player) as uow:
        uow.execute("CREATE TRIGGER refuse_boss_integral BEFORE UPDATE OF integral ON boss_limit "
                    "BEGIN INSERT INTO isolated_effect VALUES('trigger side effect'); SELECT RAISE(IGNORE); END")
    handler = _handler(context)
    before = _state(context)
    first_reply = handler.run("1 1")
    after_rejection = _state(context)
    effect_after_rejection = _query(context.player, "SELECT * FROM isolated_effect")
    ledger_after_rejection = _query(context.game, "SELECT status FROM operation_ledger")
    with DatabaseUnitOfWork(context.player) as uow:
        uow.execute("DROP TRIGGER refuse_boss_integral")
    retry_reply = handler.run("1 1")
    result = {
        "reason_reached_player": "积分扣除结果保存失败" in first_reply,
        "assets_rolled_back": after_rejection[:3] == before[:3],
        "trigger_rolled_back": effect_after_rejection == [],
        "known_failure_not_left_started": ledger_after_rejection != [("started",)],
        "retry_succeeded": SUCCESS in retry_reply,
        "final_integral": _query(context.player, "SELECT integral FROM boss_limit"),
        "final_inventory": _query(context.game, "SELECT goods_num,bind_num FROM back"),
        "ledger_after_retry": _query(context.game, "SELECT status FROM operation_ledger"),
    }
    assert result == {
        "reason_reached_player": True,
        "assets_rolled_back": True,
        "trigger_rolled_back": True,
        "known_failure_not_left_started": True,
        "retry_succeeded": True,
        "final_integral": [(90,)],
        "final_inventory": [(1, 1)],
        "ledger_after_retry": [("applied",)],
    }, {"result": result, "first_reply": first_reply, "retry_reply": retry_reply}


@pytest.mark.parametrize("stage", ["weekly", "inventory", "receipt"])
def test_ignored_purchase_write_is_rejected_rolled_back_and_retryable(tmp_path, stage):
    context = _context(tmp_path, weekly=0)
    if stage == "weekly":
        database = context.player
        trigger = (
            "CREATE TRIGGER refuse_purchase BEFORE UPDATE OF weekly_purchases ON boss "
            "BEGIN INSERT INTO isolated_effect VALUES('weekly side effect'); SELECT RAISE(IGNORE); END"
        )
        expected = "周限购记录保存失败"
    elif stage == "inventory":
        database = context.game
        trigger = (
            "CREATE TRIGGER refuse_purchase BEFORE INSERT ON back "
            "BEGIN INSERT INTO isolated_effect VALUES('inventory side effect'); SELECT RAISE(IGNORE); END"
        )
        expected = "兑换物品未能保存到背包"
    else:
        database = context.game
        trigger = (
            "CREATE TRIGGER refuse_purchase BEFORE INSERT ON boss_purchase_operations "
            "BEGIN INSERT INTO isolated_effect VALUES('receipt side effect'); SELECT RAISE(IGNORE); END"
        )
        expected = "兑换记录保存失败"

    with DatabaseUnitOfWork(database) as uow:
        uow.execute(trigger)
    handler = _handler(context)
    before = _state(context)
    first_reply = handler.run("1 1")
    after_rejection = _state(context)
    effects = _query(database, "SELECT value FROM isolated_effect")

    assert expected in first_reply, {"stage": stage, "reply": first_reply, "state": after_rejection}
    assert after_rejection[:4] == before[:4]
    assert effects == []
    assert after_rejection[4] == []

    with DatabaseUnitOfWork(database) as uow:
        uow.execute("DROP TRIGGER refuse_purchase")
    retry_reply = handler.run("1 1")
    assert SUCCESS in retry_reply
    assert _query(context.player, "SELECT integral FROM boss_limit") == [(90,)]
    assert _query(context.player, "SELECT weekly_purchases FROM boss") == [
        (json.dumps({"_last_reset": TODAY.isoformat(), "1": 1}),)
    ]
    assert _query(context.game, "SELECT goods_num,bind_num FROM back") == [(1, 1)]
    assert _query(context.game, "SELECT status FROM operation_ledger") == [("applied",)]


def test_ignored_operation_ledger_finish_never_reports_success_or_strands_retry(tmp_path):
    context = _context(tmp_path, weekly=0)
    with DatabaseUnitOfWork(context.game) as uow:
        uow.execute("ALTER TABLE boss_purchase_operations DROP COLUMN status")
        uow.execute("CREATE TRIGGER refuse_purchase_finish BEFORE UPDATE OF status ON operation_ledger "
                    "WHEN NEW.status='applied' BEGIN SELECT RAISE(IGNORE); END")
    handler = _handler(context)
    reply = handler.run("1 1")
    assert "暂时无法确认结果" in reply and SUCCESS not in reply
    assert _query(context.player, "SELECT integral FROM boss_limit") == [(90,)]
    assert _query(context.game, "SELECT goods_num,bind_num FROM back") == [(1, 1)]
    assert _query(context.game, "SELECT quantity FROM boss_purchase_operations") == [(1,)]
    assert _query(context.game, "SELECT status FROM operation_ledger") == [("failed",)]

    with DatabaseUnitOfWork(context.game) as uow:
        uow.execute("DROP TRIGGER refuse_purchase_finish")
    retry = handler.run("1 1")
    assert "已完成" in retry and "兑换请求正在处理中" not in retry
    assert _query(context.player, "SELECT integral FROM boss_limit") == [(90,)]
    assert _query(context.game, "SELECT COUNT(*) FROM boss_purchase_operations") == [(1,)]
    assert _query(context.game, "SELECT status FROM operation_ledger") == [("applied",)]


def test_handler_preserves_world_boss_buttons_and_identity_fallback(tmp_path):
    context = _context(tmp_path, weekly=0)
    handler = _handler(context)
    assert SUCCESS in handler.run("1", event_id=None, fallback_id="fallback")
    assert handler.messages[0][1]["md_type"] == "世界BOSS"
    assert handler.messages[0][1]["v1"] == "世界BOSS兑换"
    assert handler.messages[0][1]["v2"] == "世界BOSS商店"
    assert handler.messages[0][1]["v3"] == "世界BOSS信息"
    handler.ids.new_id.assert_not_called()
    assert SUCCESS in handler.run("1", event_id=None, fallback_id="")
    handler.ids.new_id.assert_called_once_with()


@pytest.mark.parametrize(
    "reply_kind,onebot,markdown,send_fails",
    [
        (kind, onebot, markdown, send_fails)
        for kind in ("known_rejection", "uncertain")
        for onebot, markdown, send_fails in (
            (True, True, False), (False, False, False),
            (False, True, False), (False, True, True),
        )
    ],
)
def test_purchase_reply_is_preserved_by_onebot_qq_markdown_and_fallback(
    tmp_path, reply_kind, onebot, markdown, send_fails
):
    context = _context(tmp_path, weekly=0)
    if reply_kind == "known_rejection":
        with DatabaseUnitOfWork(context.player) as uow:
            uow.execute(
                "CREATE TRIGGER refuse_weekly BEFORE UPDATE OF weekly_purchases ON boss "
                "BEGIN SELECT RAISE(IGNORE); END"
            )
        reply = _handler(context).run("1 1")
        assert "世界BOSS周限购记录保存失败" in reply and "主体：" not in reply
    else:
        with DatabaseUnitOfWork(context.game) as uow:
            uow.execute(
                "CREATE TRIGGER abort_inventory BEFORE INSERT ON back "
                "BEGIN SELECT RAISE(ABORT,'isolated purchase abort'); END"
            )
        reply = _handler(context).run("1 1")
        assert "暂时无法确认结果" in reply
        assert "isolated purchase abort" not in reply

    from nonebot_plugin_xiuxian_2.adapters.nonebot import message_helpers as utils

    bot = SimpleNamespace(adapter=SimpleNamespace(get_name=lambda: "OneBot V11" if onebot else "QQ"))
    event = SimpleNamespace(get_user_id=lambda: "u")
    config = SimpleNamespace(
        markdown_status=markdown, markdown_id="", markdown_id2="", markdown_button_status=False,
        at_sender=False, message_optimization=False, img=False,
    )
    plain = AsyncMock()
    md = AsyncMock(side_effect=RuntimeError("isolated QQ delivery failure") if send_fails else None)
    with patch.object(utils, "XiuConfig", return_value=config), \
            patch.object(utils, "get_chat_scene", return_value="group"), \
            patch.object(utils, "is_group_event", return_value=True), \
            patch.object(utils, "get_real_id_async", new=AsyncMock(return_value="")), \
            patch.object(utils, "_send_event_message", plain), \
            patch.object(utils, "_send_markdown_or_keyboard", md):
        asyncio.run(utils.handle_send(
            bot, event, reply, md_type="世界BOSS", k1="兑换", v1="世界BOSS兑换",
            k2="商店", v2="世界BOSS商店",
        ))
    if onebot or not markdown or send_fails:
        plain.assert_awaited_once()
        assert plain.call_args.kwargs["message"] == reply
    else:
        md.assert_awaited_once()
        normalize_newlines = lambda value: value.replace("\r\n", "\n").replace("\r", "\n")
        assert normalize_newlines(reply) in normalize_newlines(md.call_args.args[2])


def test_real_handler_reuses_one_idle_connection_per_database_and_closes_on_exit(tmp_path):
    from nonebot_plugin_xiuxian_2.infrastructure.database import uow as uow_module

    context = _context(tmp_path, weekly=0)
    handler = _handler(context)
    real_connect = uow_module.sqlite3.connect
    opened = []

    def connect(*args, **kwargs):
        connection = real_connect(*args, **kwargs)
        # The integral stub reads through the test-only _query helper, whose
        # sqlite3 context manager commits but never closes; track only
        # production connections opened by the handler path.
        if not any(frame.name == "_query" for frame in traceback.extract_stack()):
            opened.append((Path(str(args[0]).split("?")[0]).name, connection))
        return connection

    with patch.object(uow_module.sqlite3, "connect", side_effect=connect):
        message = handler.run("1 1", event_id="scoped-event")
    assert SUCCESS in message
    names = [name for name, _ in opened]
    # Unscoped baseline measured 5 game.db + 2 player.db connections.
    assert names.count("game.db") <= 2 and names.count("player.db") <= 2
    for _, connection in opened:
        with pytest.raises(sqlite3.ProgrammingError):
            connection.execute("SELECT 1")
    assert _query(context.player, "SELECT integral FROM boss_limit") == [(90,)]
    assert _query(context.game, "SELECT goods_num,bind_num FROM back") == [(1, 1)]
    assert _query(context.game, "SELECT status FROM operation_ledger") == [("applied",)]
    replay = handler.run("1 1", event_id="scoped-event")
    assert REPLAY in replay
    assert _query(context.player, "SELECT integral FROM boss_limit") == [(90,)]


def test_receipt_reads_legacy_row_once_and_reuses_warm_structure_metadata(tmp_path, monkeypatch):
    from nonebot_plugin_xiuxian_2.infrastructure.cache.shared_read_cache import process_read_cache

    context = _context(tmp_path, weekly=0)
    process_read_cache.clear()
    statements = []
    execute = DatabaseUnitOfWork.execute

    def record(uow, sql, params=()):
        statements.append(sql)
        return execute(uow, sql, params)

    monkeypatch.setattr(DatabaseUnitOfWork, "execute", record)
    for _ in range(2):
        statements.clear()
        assert context.reader.receipt("missing", "u", item_id=ITEM_ID, quantity=1) is None
        assert statements.count('SELECT * FROM "boss_purchase_operations" WHERE operation_id=?') == 1
    assert not any("table_info" in sql or "sqlite_master" in sql for sql in statements)


@pytest.mark.parametrize("table,column,profile", [
    ("operation_ledger", "request_hash", False),
    ("boss_purchase_operations", "payload", False),
    ("operation_audit", "audit_id", False),
    ("user_xiuxian", "user_id", True),
])
def test_warm_command_metadata_rejects_changed_schema_and_recovers(tmp_path, table, column, profile):
    context = _context(tmp_path, weekly=0)

    def read():
        return context.reader.profile("u") if profile else context.reader.receipt("missing", "u")

    original = read()
    with DatabaseUnitOfWork(context.game) as uow:
        uow.execute(f'ALTER TABLE "{table}" RENAME COLUMN "{column}" TO missing_column')
    with pytest.raises(BossPurchaseCommandSchemaError):
        read()
    with DatabaseUnitOfWork(context.game) as uow:
        uow.execute(f'ALTER TABLE "{table}" RENAME COLUMN missing_column TO "{column}"')
    assert read() == original


def test_warm_profile_rejects_view_and_keeps_player_values_live(tmp_path):
    context = _context(tmp_path, weekly=0)
    assert context.reader.profile("u")["stone"] == 0
    with DatabaseUnitOfWork(context.game) as uow:
        uow.execute("UPDATE user_xiuxian SET stone=17 WHERE user_id='u'")
    assert context.reader.profile("u")["stone"] == 17
    with DatabaseUnitOfWork(context.game) as uow:
        uow.execute("ALTER TABLE user_xiuxian RENAME TO saved_player")
        uow.execute("CREATE VIEW user_xiuxian AS SELECT * FROM saved_player")
    with pytest.raises(BossPurchaseCommandSchemaError):
        context.reader.profile("u")
