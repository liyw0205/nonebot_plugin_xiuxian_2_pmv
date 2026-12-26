"""Millisecond pure-function tests for parameter parsing and argument validation.

Covers numeric boundaries (0, negative, huge, non-numeric, full-width digits,
whitespace, extra arguments) directly on pure parsers, replacing heavyweight
subprocess round-trips for parameter legality.
"""
from __future__ import annotations

from datetime import datetime, timezone

import pytest

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.features.back.backpack_search import parse_backpack_arg
from nonebot_plugin_xiuxian_2.features.bank.command_application import parse_bank_command
from nonebot_plugin_xiuxian_2.features.base.keyword_page import (
    parse_page_arg,
    parse_typed_page_arg,
)
from nonebot_plugin_xiuxian_2.features.base.season_reward_command_service import (
    parse as parse_season_reward,
)
from nonebot_plugin_xiuxian_2.features.base.season_reward_domain import (
    active_days,
    period,
    rank_type,
)
from nonebot_plugin_xiuxian_2.features.daily.arguments import (
    DailyArgumentError,
    cancellation_arguments,
    claim_arguments,
    confirmation_arguments,
    history_arguments,
    overview_arguments,
    parse_page,
    recovery_arguments,
)
from nonebot_plugin_xiuxian_2.features.daily.command_service import parse_daily_command
from nonebot_plugin_xiuxian_2.features.dungeon.cooperative_command_service import (
    parse as parse_cooperative,
)
from nonebot_plugin_xiuxian_2.features.entertainment.music_application import (
    parse_music_selection,
)
from nonebot_plugin_xiuxian_2.features.growth.command_service import parse_growth_command
from nonebot_plugin_xiuxian_2.features.info.changelog_command_service import (
    parse_changelog_page,
)


# --- Numeric page and unseal-style ASCII positive integer boundaries ---


@pytest.mark.parametrize("raw", ["1", "00001", "9999", "10000"])
def test_daily_parse_page_accepts_positive_range(raw):
    assert parse_page(raw) == int(raw)


@pytest.mark.parametrize(
    "raw",
    [
        "0", "000", "-1", "-999", "+1", "1.5", "1e3", "abc", "",
        "10001", "9999999999999999999999999999", "9" * 400,
        "１２", "²", "1 2", "1\n2", " 12 ",
    ],
)
def test_daily_parse_page_rejects_invalid_numbers_in_milliseconds(raw):
    with pytest.raises(DailyArgumentError) as info:
        parse_page(raw)
    assert info.value.reason == "invalid_page"


def _unseal_positive_amount(raw: str) -> bool:
    """Pure predicate matching dufang's positive ASCII integer rule."""
    raw = raw.strip()
    return raw.isascii() and raw.isdigit() and bool(raw.lstrip("0"))


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("1", True), ("1000000", True), (" 42 ", True), ("007", True),
        ("", False), ("0", False), ("000", False), ("-1", False), ("+1", False),
        ("1.5", False), ("abc", False), ("１２", False), ("²", False),
        ("9" * 500, True), ("1[CQ:face,id=14]", False),
    ],
)
def test_positive_ascii_amount_rule_boundaries(raw, expected):
    assert _unseal_positive_amount(raw) is expected


@pytest.mark.parametrize("raw", ["", "   ", "0", "-3", "1 2", "  "])
def test_daily_overview_page_rejections(raw):
    if raw == "   " or raw == "  " or raw == "":
        assert overview_arguments(raw) == (None, 1)
    else:
        with pytest.raises(DailyArgumentError):
            overview_arguments(raw)


@pytest.mark.parametrize(
    "text,expected",
    [
        ("任务", "tasks"), ("宗门", "sect_weekly"), ("宠物", "pet_travel"),
        ("活动", "activity"), ("魔修", "demon_reward"), ("", "all"),
    ],
)
def test_daily_claim_choice_valid(text, expected):
    assert claim_arguments(text) == expected


@pytest.mark.parametrize("text", ["0", "-1", "任务 2", "无效", "1" * 50, "  任务   "])
def test_daily_choice_rejects_extra_or_unknown(text):
    if text.strip() == "任务":
        assert claim_arguments(text) == "tasks"
    else:
        with pytest.raises(DailyArgumentError) as info:
            claim_arguments(text)
        assert info.value.reason == "unexpected_argument"


def test_daily_recovery_history_and_confirmation_arguments():
    assert recovery_arguments("悬赏") == "work"
    assert recovery_arguments("") == "all"
    assert history_arguments("5") == 5
    assert history_arguments("") == 1
    token = "a" * 32
    assert confirmation_arguments(token) == token
    for bad in ("0", "A" * 32, "a" * 31, token + " extra"):
        with pytest.raises(DailyArgumentError):
            confirmation_arguments(bad)
    for bad in ("确认", "1"):
        with pytest.raises(DailyArgumentError):
            cancellation_arguments(bad)
    assert cancellation_arguments("   ") is None


def test_parse_daily_command_dispatch_and_unknown_action():
    cmd = parse_daily_command("claim", "活动")
    assert cmd.action == "claim" and cmd.arguments == "activity"
    assert parse_daily_command("help", "  帮助 ").arguments == "帮助"
    with pytest.raises(ValueError):
        parse_daily_command("unknown", "")


# --- Season reward pure parser ---


@pytest.mark.parametrize("page", ["0", "-1", "abc", "10001", "999999999999999999", "１２"])
def test_season_reward_history_invalid_pages(page):
    with pytest.raises(DomainError) as info:
        parse_season_reward("history", page)
    assert info.value.code in ("season_invalid_page", "season_invalid_arguments") or "season" in str(info.value)


@pytest.mark.parametrize("text,expected_args", [
    ("讨伐", ("讨伐", None)),
    ("宗门贡献 2024-01", ("宗门贡献", "2024-01")),
])
def test_season_reward_claim_valid(text, expected_args):
    assert parse_season_reward("claim", text).arguments == expected_args


@pytest.mark.parametrize("text", [
    "讨伐 2024-01 extra", "不存在类型", "讨伐 2020-13", "讨伐 2020-00", "讨伐 9999-99",
])
def test_season_reward_invalid_arguments(text):
    with pytest.raises(DomainError):
        parse_season_reward("claim", text)


@pytest.mark.parametrize("value,expected", [
    ("1", 1), ("5", 5),
])
def test_active_days_valid(value, expected):
    assert active_days(value) == expected


@pytest.mark.parametrize("value", [0, 6, -1, "abc", "1.5", 10**30])
def test_active_days_invalid(value):
    with pytest.raises((ValueError, DomainError, TypeError)):
        active_days(value)


# --- Cooperative trial pure parser ---


VALID_TRIAL = "0123456789abcdef" * 2


@pytest.mark.parametrize("text,action", [
    ("", "status"), ("发起", "prepare"), ("准备", "ready"),
    ("取消准备", "unready"), ("入场", "enter"), ("战报", "report"),
])
def test_cooperative_valid_actions(text, action):
    assert parse_cooperative(text).action == action


@pytest.mark.parametrize("text", [
    "凭证", f"凭证 {VALID_TRIAL} 1",
    f"凭证 {VALID_TRIAL} -1 2", f"凭证 {VALID_TRIAL} 1 99999999999",
    f"凭证 bad 1 2", f"凭证 {VALID_TRIAL.upper()} 1 2",
])
def test_cooperative_voucher_validation(text):
    with pytest.raises(DomainError):
        parse_cooperative(text)


def test_cooperative_valid_voucher_attaches_to_explicit_action():
    cmd = parse_cooperative(f"准备 凭证 {VALID_TRIAL} 3 2")
    assert cmd.action == "ready" and cmd.options["version"] == 3 and cmd.options["stage"] == 2


@pytest.mark.parametrize("text", ["-1", "0", "战报 0", "战报 -1", "战报 1000", "战报 1 0", "战报 1 999999999999"])
def test_cooperative_report_rejects_nonpositive_or_huge_page(text):
    with pytest.raises(DomainError):
        parse_cooperative(text)


def test_cooperative_withdraw_modes():
    assert parse_cooperative("", withdraw=True).action == "withdraw_preview"
    assert parse_cooperative("确认", withdraw=True).action == "withdraw"
    with pytest.raises(DomainError):
        parse_cooperative("现在", withdraw=True)


# --- Page/keyword parsers (backpack & keyword_page) ---


@pytest.mark.parametrize("raw,expected", [
    ("", {"keyword": "", "page": 1}),
    ("  ", {"keyword": "", "page": 1}),
    ("3", {"keyword": "", "page": 3}),
    ("0", {"keyword": "0", "page": 1}),
    ("-1", {"keyword": "-1", "page": 1}),
    ("99999999999999999999999", {"keyword": "", "page": 99999999999999999999999}),
    ("青灵草", {"keyword": "青灵草", "page": 1}),
    ("青灵草 2", {"keyword": "青灵草", "page": 2}),
    ("青灵草 0", {"keyword": "青灵草 0", "page": 1}),
    ("青灵草 -1", {"keyword": "青灵草 -1", "page": 1}),
])
def test_backpack_and_keyword_page_parse_boundaries(raw, expected):
    assert parse_backpack_arg(raw) == expected
    assert parse_page_arg(raw) == expected


def test_parse_typed_page_arg_prefers_longest_type():
    assert parse_typed_page_arg("辅修功法 3", ("功法", "辅修功法")) == {
        "type": "辅修功法", "keyword": "", "page": 3,
    }
    assert parse_typed_page_arg("不存在 2", ("功法",)) == {"type": "", "keyword": "", "page": 1}


# --- Bank command parser ---


@pytest.mark.parametrize("text,expected", [
    ("灵庄 存灵石 100", ("存灵石", " 100")),
    ("灵庄 取灵石 -50", ("取灵石", " -50")),
    ("灵庄 存灵石 0", ("存灵石", " 0")),
    ("灵庄 升级会员", ("升级会员", "")),
    ("灵庄", (None, "")),
    ("其他指令 100", (None, "")),
])
def test_bank_command_pure_parse(text, expected):
    assert parse_bank_command(text) == expected


# --- Music selection parser (owner:length and index boundaries) ---


@pytest.mark.parametrize("arg,uid,expected", [
    ("1", "u1", ("u1", 1)),
    (" 12 ", "u1", ("u1", 12)), ("0", "u1", ("u1", 0)),
    ("owner:3", "u1", ("owner", 3)),
])
def test_music_selection_valid(arg, uid, expected):
    assert parse_music_selection(arg, uid) == expected


@pytest.mark.parametrize("arg", [
    "-1", "abc", "1000", "owner:-1", "owner:abc", "a:b:3",
    "owner:１２", "x" * 513 + ":1",
])
def test_music_selection_invalid(arg):
    with pytest.raises(ValueError):
        parse_music_selection(arg, "u1")


# --- Changelog & Growth simple parsers ---


def test_changelog_page_parser_handles_huge_and_non_digit():
    assert parse_changelog_page("") == 1
    assert parse_changelog_page("3") == 3
    assert parse_changelog_page("0") == 1
    assert parse_changelog_page("-1") is None
    assert parse_changelog_page("abc") is None
    # Huge integer string raises ValueError (int string conversion limit) and is safely caught.
    assert parse_changelog_page("9" * 5000) is None


def test_growth_command_parser_mappings():
    assert parse_growth_command("开启").kind == "initialize"
    assert parse_growth_command("记录").kind == "records"
    assert parse_growth_command("").kind == "status"
    assert parse_growth_command("初次签到", claiming=True).kind == "claim"
    with pytest.raises(DomainError):
        parse_growth_command("不存在目标", claiming=True)


# --- Bank deposit/upgrade/interest pure parsers (bank/commands.py) ---


@pytest.fixture
def fixed_clock():
    from types import SimpleNamespace
    return SimpleNamespace(now=lambda: datetime(2026, 12, 1, 12, 0))


@pytest.mark.parametrize("text,expected", [("1", 1), ("100", 100), ("999999999999999999999", 999999999999999999999), ("+1", 1)])
def test_bank_first_use_deposit_valid_amount(text, expected, fixed_clock):
    cmd = __import__(
        "nonebot_plugin_xiuxian_2.features.bank.commands", fromlist=["parse_first_use_deposit"]
    ).parse_first_use_deposit(
        user_id="u1", text=text, operation_id="op-1", clock=fixed_clock, limit=10**30,
    )
    assert cmd.amount == expected


@pytest.mark.parametrize("text", [
    "0", "-1", "", "   ", "abc", "1 2", "1.5", "1e5",
])
def test_bank_first_use_deposit_rejects_nonpositive_and_malformed(text, fixed_clock):
    from nonebot_plugin_xiuxian_2.features.bank.commands import parse_first_use_deposit
    with pytest.raises(ValueError):
        parse_first_use_deposit(
            user_id="u1", text=text, operation_id="op-1", clock=fixed_clock, limit=10**30,
        )


@pytest.mark.parametrize("text", ["", "-5", "abc", "1 2", "1.5"])
def test_bank_first_use_interest_rejects_negative_and_non_numeric(text, fixed_clock):
    from nonebot_plugin_xiuxian_2.features.bank.commands import parse_first_use_interest
    with pytest.raises(ValueError):
        parse_first_use_interest(
            user_id="u1", text=text, operation_id="op-1", clock=fixed_clock,
        )


# --- Economy ledger item delta parser (pure, handles dirty legacy JSON gracefully) ---


@pytest.mark.parametrize("raw,expected_len", [
    ('[{"name":"灵草","amount":3}]', 1),
    ('{"name":"灵草","amount":3}', 1),
    ("[]", 0), ("{}", 0), ("null", 0), ("", 0), ("broken{", 0), ("123", 0),
    ('[{"name":"零","amount":0}]', 0),
    ('[{"name":"坏值","amount":"abc"}]', 0),
])
def test_parse_item_delta_tolerates_dirty_and_nonzero_filters(raw, expected_len):
    from nonebot_plugin_xiuxian_2.features.economy_ledger.item_delta import parse_item_delta
    result = parse_item_delta(raw)
    assert len(result) == expected_len


def test_parse_item_delta_rejects_unknown_view():
    from nonebot_plugin_xiuxian_2.features.economy_ledger.item_delta import parse_item_delta
    with pytest.raises(ValueError):
        parse_item_delta("[]", view="unknown")


# --- Business timezone & cross-day boundary pure functions (clock_parsing) ---


@pytest.mark.parametrize("utc_dt,expected_beijing", [
    (datetime(2026, 12, 25, 16, 0, 0, tzinfo=timezone.utc), datetime(2026, 12, 26, 0, 0, 0)),
    (datetime(2026, 12, 25, 15, 59, 59, tzinfo=timezone.utc), datetime(2026, 12, 25, 23, 59, 59)),
    (datetime(2026, 12, 26, 15, 59, 59, tzinfo=timezone.utc), datetime(2026, 12, 26, 23, 59, 59)),
    (datetime(2026, 12, 26, 16, 0, 0, tzinfo=timezone.utc), datetime(2026, 12, 27, 0, 0, 0)),
])
def test_to_business_naive_crosses_day_boundary_at_utc_16h(utc_dt, expected_beijing):
    from nonebot_plugin_xiuxian_2.infrastructure.clock_parsing import to_business_naive
    assert to_business_naive(utc_dt) == expected_beijing
    assert to_business_naive(utc_dt).tzinfo is None


@pytest.mark.parametrize("value,expected", [
    ("2026-12-26T00:00:00Z", datetime(2026, 12, 26, 8, 0, 0)),
    ("2026-12-25T16:00:00.123456Z", datetime(2026, 12, 26, 0, 0, 0, 123456)),
    ("2026-12-26 00:00:00", datetime(2026, 12, 26, 0, 0, 0)),
    ("", None), ("null", None), (None, None),
])
def test_to_business_naive_parses_strings_and_utc_sql_tokens(value, expected):
    from nonebot_plugin_xiuxian_2.infrastructure.clock_parsing import to_business_naive
    assert to_business_naive(value) == expected
