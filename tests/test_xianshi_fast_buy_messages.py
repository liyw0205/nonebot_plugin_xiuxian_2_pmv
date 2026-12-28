from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from nonebot.exception import FinishedException

from tests.test_guishi_schedule import trade


def listing(index, name="离火梧桐芝", price=4_100_000):
    return {"id": index, "user_id": "seller", "name": name, "price": price, "quantity": 1}


def purchase_result(status, item):
    return SimpleNamespace(
        ok=status == "purchased", replayed=False, code=status, status=status,
        data=dict(status=status, total_cost=item["price"], name=item["name"], seller_id="seller",
                  goods_id=1, goods_type="药材", listing_id=item["id"], quantity=1),
    )


def run_buy(text, items, statuses):
    bot = SimpleNamespace(self_id="bot")
    event = SimpleNamespace(message_id="fast-buy", get_user_id=lambda: "buyer")
    args = SimpleNamespace(extract_plain_text=lambda: text)
    send = AsyncMock()
    with patch.object(trade, "assign_bot", new=AsyncMock(return_value=(bot, None))), \
            patch.object(trade, "check_user", return_value=(True, {"user_id": "buyer"}, "")), \
            patch.object(trade, "_sql_message"), patch.object(trade, "record_trade_event"), \
            patch.object(trade.trade_application, "xianshi_fast_plan", return_value=items) as plan, \
            patch.object(trade.trade_application, "purchase", side_effect=lambda **kw: purchase_result(
                statuses[kw["listing_id"]], items[kw["listing_id"]])) as purchase, \
            patch.object(trade, "handle_send", send):
        try:
            asyncio.run(trade.xianshi_fast_buy_(bot, event, args))
        except FinishedException:
            pass
    send.assert_awaited_once()
    return send.call_args.args[2], plan, purchase


@pytest.mark.parametrize("count,successes,offers", [(999, 58, 100), (2, 0, 2)])
def test_fast_buy_does_not_repeat_insufficient_funds(count, successes, offers):
    reply, _, purchase = run_buy(
        f"离火梧桐芝 {count}", [listing(i) for i in range(offers)],
        ["purchased"] * successes + ["stone_insufficient"] * (offers - successes),
    )
    assert reply.count("灵石不足") == 1 and "库存不足" not in reply
    assert "410万" in reply and purchase.call_count == successes + 1
    if successes:
        assert "离火梧桐芝×58" in reply and "总计花费：2.38亿灵石" in reply
        assert reply.split("购买失败：\n")[1].splitlines() == ["离火梧桐芝×941：仙肆购买：灵石不足！需要 410万 灵石"]


@pytest.mark.parametrize("text", ["离火梧桐芝 999999", "甲,甲 500,500", "甲,乙 999", "甲 0", "甲 -1",
                                  "甲 1.5", "甲 1,2", "甲 " + "9" * 5000], ids=[
    "screenshot", "duplicate-total", "implicit-total", "zero", "negative", "decimal", "extra", "long"])
def test_invalid_request_never_creates_a_plan(text):
    reply, plan, purchase = run_buy(text, [], [])
    assert "数量" in reply and len(reply.splitlines()) == 1
    plan.assert_not_called()
    purchase.assert_not_called()


def test_fast_buy_moves_past_sold_listings_and_continues_with_cheaper_items():
    items = [listing(0, "甲"), listing(1, "甲"), listing(2, "乙", 600000), listing(3, "乙", 700000)]
    reply, _, purchase = run_buy("甲,乙 2", items, ["stone_insufficient", "stone_insufficient", "listing_missing", "purchased"])
    assert [call.kwargs["listing_id"] for call in purchase.call_args_list] == [0, 2, 3]
    assert "乙×1" in reply and "总计花费：70万" in reply
    assert "灵石不足" in reply and "库存不足" not in reply


@pytest.mark.parametrize("status,reason", [("inventory_full", "数量上限"), ("stamina_insufficient", "体力不足")])
def test_fast_buy_stops_at_non_listing_failures(status, reason):
    reply, _, purchase = run_buy("甲 3", [listing(i, "甲") for i in range(3)], [status] * 3)
    assert purchase.call_count == 1 and reply.count(reason) == 1 and "库存不足" not in reply


def test_fast_buy_gives_one_failure_per_name_and_skips_used_listings():
    reply, _, purchase = run_buy("甲,甲,甲,乙,乙", [listing(0, "甲")], ["purchased"])
    assert purchase.call_count == 1 and "甲×1" in reply
    assert reply.split("购买失败：\n")[1].splitlines() == ["甲×2：库存不足", "乙×2：库存不足"]


def test_fast_buy_five_names_never_lists_individual_failed_offers():
    names = "甲乙丙丁戊"
    items = [listing(i, names[i % 5]) for i in range(100)]
    reply, _, purchase = run_buy(",".join(names), items, ["stone_insufficient"] * 100)
    assert purchase.call_count == 5
    assert len(reply.splitlines()) == 6
    assert all(f"{name}×1：" in reply for name in names)


@pytest.mark.parametrize("raw,expected", [("", -1), ("-1", -1), ("999", 999), ("-2", None), ("0", None), ("1000", None)])
def test_system_listing_preserves_high_price_and_only_explicit_unlimited_sentinel(raw, expected):
    price = 10**25 + 1
    args = SimpleNamespace(extract_plain_text=lambda: f"灵草 {price} {raw}")
    event = SimpleNamespace(message_id="listing", get_user_id=lambda: "admin")
    bot = SimpleNamespace(self_id="bot")
    with (
        patch.object(trade, "assign_bot", AsyncMock(return_value=(bot, None))),
        patch.object(trade, "SUPERUSER", AsyncMock(return_value=True)),
        patch.object(trade.items, "get_data_by_item_name", return_value=(1, {"type": "药材"})),
        patch.object(trade, "get_trade_forbid_reason", return_value=""),
        patch.object(trade.trade_application, "xianshi_list_system_item", return_value=SimpleNamespace(succeeded=True)) as write,
        patch.object(trade, "handle_send", AsyncMock()) as send,
        pytest.raises(FinishedException),
    ):
        asyncio.run(trade.xian_shop_added_by_admin_(bot, event, args))
    send.assert_awaited_once()
    if expected is None:
        write.assert_not_called()
        assert "数量" in send.call_args.args[2]
    else:
        assert write.call_args.kwargs["quantity"] == expected
        assert write.call_args.kwargs["price"] == price
        assert "成功上架" in send.call_args.args[2]
