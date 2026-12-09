from __future__ import annotations

import re


def boolean(value):
    if type(value) is bool:
        return value
    if type(value) is str and value.strip().lower() in {"true", "false"}:
        return value.strip().lower() == "true"
    raise ValueError("expected a boolean")


def exact_integer(value):
    if type(value) is str and re.fullmatch(r"[0-9]{1,1024}", value):
        value = int(value)
    if type(value) is not int or value < 0 or len(str(value)) > 1024:
        raise ValueError("expected a nonnegative exact integer")
    return value


def rate(value):
    result = exact_integer(value)
    if result > 10000:
        raise ValueError("daily recovery rate must be from 0 to 10000")
    return result


def preview_seconds(value):
    result = exact_integer(value)
    if not 60 <= result <= 300:
        raise ValueError("daily recovery preview lifetime must be from 60 to 300 seconds")
    return result
