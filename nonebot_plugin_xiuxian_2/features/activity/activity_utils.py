def _as_int(value, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _as_float(value, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _clean_text(value, default: str = "") -> str:
    text = str(value if value is not None else "").strip()
    return text or default


def is_placeholder_activity_text(value) -> bool:
    """判断活动名称/标题是否仍是后台模板里的 ``XX`` 占位文本。"""
    text = str(value or "").strip()
    if not text:
        return True
    lowered = text.lower()
    return "xx" in lowered or "占位" in text


def sanitize_activity_display_config(config: dict) -> dict:
    """返回供玩家展示的清洗副本，把历史模板遗留的 ``XX节日`` 占位与开发提示词替换为正常文案。

    只作用于读路径展示副本，不改动数据库里的原始配置与版本号。
    """
    if not isinstance(config, dict):
        return config
    cleaned = dict(config)
    raw_festival = config.get("festival_name")
    festival_name = (
        "节日庆典" if is_placeholder_activity_text(raw_festival) else str(raw_festival).strip()
    )
    cleaned["festival_name"] = festival_name

    raw_name = config.get("name")
    cleaned["name"] = (
        f"{festival_name}活动" if is_placeholder_activity_text(raw_name) else str(raw_name).strip()
    )

    description = str(config.get("description") or "").strip()
    if "extensions" in description or "继续补充" in description:
        description = "节日期间每日签到领取奖励，完成活动日常与周常目标可获得额外补给。"
    elif is_placeholder_activity_text(description) and "xx" in description.lower():
        description = "节日期间每日签到领取奖励，完成活动日常与周常目标可获得额外补给。"
    cleaned["description"] = description
    return cleaned


def _normalize_activity_key(value, fallback: str) -> str:
    text = _clean_text(value)
    if not text:
        text = fallback
    cleaned = "".join(ch if ch.isalnum() or ch in ("_", "-") else "_" for ch in text)
    return cleaned.strip("_") or fallback


def _drop_rate(value, default: float = 0.35) -> float:
    rate = _as_float(value, default)
    if rate > 1:
        rate = rate / 100
    return min(max(rate, 0.0), 1.0)
