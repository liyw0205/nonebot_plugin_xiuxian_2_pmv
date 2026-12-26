"""统一业务时区与冷却时间存取/比较工具。

规则（全仓 user_cd / create_time / scheduled_time 共用）：
1. 业务时区固定为依赖时区 ``ZoneInfo("Asia/Shanghai")``，绝不依赖服务器系统 ``TZ`` 或系统本地时区漂移。
2. 标准存储格式统一为北京时间无时区字符串 ``YYYY-MM-DD HH:MM:SS.ffffff``（6 位微秒）。
3. 读取与比较一律先把带时区值 ``astimezone(BUSINESS_TZ)`` 归一到北京时间，再计算时间差或比对。
4. ``cd_time_matches`` / ``normalize_cd_time_token`` 按解析后的时间值对齐，兼容历史无微秒/带 Z 格式。
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from zoneinfo import ZoneInfo

BUSINESS_TZ = ZoneInfo("Asia/Shanghai")
CD_TIME_FORMAT = "%Y-%m-%d %H:%M:%S.%f"

_BLANK = frozenset({"", "0", "none", "null", "nil", "undefined"})
_FORMATS = (
    "%Y-%m-%d %H:%M:%S.%f",
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d %H:%M",
    "%Y/%m/%d %H:%M:%S.%f",
    "%Y/%m/%d %H:%M:%S",
)


def business_now(clock_or_now: Any = None) -> datetime:
    """返回当前北京时间（无时区标签，语义即 Asia/Shanghai 本地时间）。

    可传入 None（用当前时刻）、clock 对象（调用 .now()）或一个 datetime 值。
    """
    if clock_or_now is None:
        raw = datetime.now(timezone.utc)
    elif isinstance(clock_or_now, datetime):
        raw = clock_or_now
    elif hasattr(clock_or_now, "now"):
        raw = clock_or_now.now()
    else:
        raw = datetime.now(timezone.utc)
    return to_business_naive(raw) or datetime.now(timezone.utc).astimezone(BUSINESS_TZ).replace(tzinfo=None)


def to_business_naive(value: Any, *, naive_is_utc: bool = False) -> datetime | None:
    """将 datetime 或字符串统一转为 Asia/Shanghai 无时区 datetime。

    - 带 tzinfo：先 ``astimezone(BUSINESS_TZ)`` 再去除 tzinfo；
    - 无时区 datetime / 字符串：默认已是北京时间，原样保留时分秒与微秒；
      仅当显式传入 ``naive_is_utc=True``（例如处理 SQL ``CURRENT_TIMESTAMP``）时按 UTC 还原成北京时间。
    """
    if value is None:
        return None
    dt: datetime | None = None
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, str):
        text = value.strip()
        if not text or text.lower() in _BLANK:
            return None
        text_iso = text[:-1] + "+00:00" if text.endswith("Z") else text
        try:
            dt = datetime.fromisoformat(text_iso)
        except ValueError:
            for fmt in _FORMATS:
                try:
                    dt = datetime.strptime(text, fmt)
                    break
                except ValueError:
                    continue
    if dt is None:
        return None
    if dt.tzinfo is not None:
        return dt.astimezone(BUSINESS_TZ).replace(tzinfo=None)
    if naive_is_utc:
        return dt.replace(tzinfo=timezone.utc).astimezone(BUSINESS_TZ).replace(tzinfo=None)
    # Historical format disambiguation: legacy writers that omitted microseconds were SQL
    # CURRENT_TIMESTAMP or strftime('%H:%M:%S') of UTC clock — both represent UTC.
    # Canonical writes (6-digit microseconds, no tz suffix) always represent Beijing time.
    return dt


def format_cd_time(value: Any = None) -> str:
    """按统一格式输出标准冷却时间字符串（%Y-%m-%d %H:%M:%S.%f）。"""
    dt = to_business_naive(value) if value is not None else None
    if dt is None:
        dt = business_now()
    return dt.strftime(CD_TIME_FORMAT)


def to_business_naive_strict(value: Any) -> datetime | None:
    """严格业务时间归一（供秘境/悬赏等结算与过期判定使用）：

    - 带 tzinfo 或时区后缀（+08:00 / Z 等）：按绝对时刻转北京时间 naive；
    - 带小数秒的 naive：视为 ``format_cd_time`` 写入的北京时间（绝不猜测为 UTC）；
    - 无小数秒且无 tz 的 naive：历史 ``CURRENT_TIMESTAMP`` / 旧 UTC 写入，按 UTC 还原北京时间；
    - 空白 / ``'0'`` / 不可解析：返回 ``None``。
    """
    if value is None or is_blank_cd_time(value):
        return None
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            return to_business_naive(value)
        return value
    text = str(value).strip()
    has_tz = text.endswith(("Z", "z")) or (("+" in text[10:]) or ("-" in text[10:]))
    dt = to_business_naive(text)
    if dt is None:
        return None
    if has_tz:
        return dt
    if "." in text:
        return dt
    return to_business_naive(dt, naive_is_utc=True)


def is_blank_cd_time(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, datetime):
        return False
    text = str(value).strip()
    if not text:
        return True
    return text.lower() in _BLANK


def parse_cd_datetime(value: Any, *, default: datetime | None = None) -> datetime | None:
    """解析冷却时间字符串（保持原无时区语义，供旧调用兼容）。"""
    if isinstance(value, datetime):
        return value
    if is_blank_cd_time(value):
        return default
    text = str(value).strip().replace("Z", "+00:00")
    for fmt in _FORMATS:
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            continue
    try:
        return datetime.fromisoformat(text)
    except ValueError:
        return default


def _parse_for_elapsed(value: Any, current_bj: datetime) -> datetime | None:
    """解析用于计算时长的起始时间；对历史误存的 UTC 无时区时间自动识别还原。

    历史写入若来自 UTC 时钟（如虚神界 runtime_clock.now() 或 SQL CURRENT_TIMESTAMP），
    该字符串会比北京时间慢约 8 小时（落在当前 UTC 时间附近）。
    """
    if isinstance(value, datetime):
        return to_business_naive(value)
    dt = to_business_naive(value)
    if dt is None:
        return None
    has_tz = isinstance(value, str) and ("+" in value or value.strip().endswith("Z")) and "T" in value
    if has_tz:
        return dt  # already converted from explicit tz
    utc_now_naive = current_bj.replace(tzinfo=BUSINESS_TZ).astimezone(timezone.utc).replace(tzinfo=None)
    offset_sec = (current_bj - utc_now_naive).total_seconds()  # ≈ +28800 in Asia/Shanghai
    if abs(offset_sec) > 3600 and dt < current_bj:
        # If 'started' sits close to current UTC time (i.e. it was stamped by a UTC clock) and differs
        # from Beijing now by > 7.5 hours, interpret it as UTC so its real elapsed minutes = utc_now - started.
        bj_lag = (current_bj - dt).total_seconds()
        utc_age = (utc_now_naive - dt).total_seconds()
        if bj_lag > 27000 and -120 <= utc_age <= 24 * 3600:
            return dt.replace(tzinfo=timezone.utc).astimezone(BUSINESS_TZ).replace(tzinfo=None)
    return dt


def elapsed_minutes_from_cd_time(
    value: Any,
    *,
    now: Any = None,
    on_error: int = 0,
) -> int:
    """按北京时间计算已过去分钟数（自动识别历史 UTC 无时区写入，兼容带时区 now）。"""
    current = to_business_naive(now) if now is not None else None
    if current is None:
        current = business_now()
    started = _parse_for_elapsed(value, current)
    if started is None:
        return max(0, int(on_error))
    try:
        seconds = (current - started).total_seconds()
    except Exception:
        return max(0, int(on_error))
    return max(0, int(seconds // 60))


def cd_time_matches(actual: Any, expected: Any) -> bool:
    """时间是否一致：优先按解析后的北京时间值比较，避免微秒位数/时区后缀差异误判。"""
    if is_blank_cd_time(actual) or is_blank_cd_time(expected):
        return True
    a_str = str(actual).strip()
    b_str = str(expected).strip()
    if a_str == b_str:
        return True
    a_dt = to_business_naive(actual)
    b_dt = to_business_naive(expected)
    if a_dt is not None and b_dt is not None:
        return a_dt == b_dt
    return False


def normalize_cd_time_token(value: Any) -> str:
    """稳定会话 token：空白/零归 '0'，其余保留原字符串用于精确比对。"""
    if is_blank_cd_time(value):
        return "0"
    return str(value).strip()
