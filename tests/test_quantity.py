from nonebot_plugin_xiuxian_2.core.quantity import parse_quantity


def test_parse_quantity_accepts_only_positive_bounded_decimal_counts():
    assert parse_quantity("1", 1000) == 1
    assert parse_quantity("0010", 1000) == 10
    assert parse_quantity("1000", 1000) == 1000
    for raw in ("", "0", "000", "-1", "+1", "1.0", "1e3", "1001", "9" * 5000, "１"):
        assert parse_quantity(raw, 1000) is None, raw[:20]


def test_parse_quantity_supports_explicit_bounded_minimum():
    assert parse_quantity("2", 10, minimum=2) == 2
    assert parse_quantity("1", 10, minimum=2) is None
    assert parse_quantity("11", 10, minimum=2) is None
