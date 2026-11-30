from loguru import logger
from ...core.errors import DomainError
from ..admin.impersonation_state import (get_impersonating_target)
from ...infrastructure.database.player_data_access import (_player_data_manager)


def get_statistics_data(user_id: str, key: str = None, *, raise_errors=False):
    """
    获取用户的统计数据

    参数:
        user_id: 用户ID
        key: 可选参数，指定要获取的统计项键名

    返回:
        如果指定key，返回该键对应的值（不存在则返回None）
        如果不指定key，返回整个统计数据字典
    """
    try:
        original_user_id = user_id
        user_id_for_stats = original_user_id
        if (impersonated_id := get_impersonating_target(original_user_id)) is not None:
            user_id_for_stats = impersonated_id
            logger.warning(f"用户 {original_user_id} 正在伪装 {user_id_for_stats}")
        manager = _player_data_manager()
        if key:
            return manager.get_field_data(str(user_id_for_stats), "statistics", key)

        stats_data = manager.get_fields(
            str(user_id_for_stats), "statistics", raise_errors=raise_errors
        )
        if stats_data is None:
            return {}
        stats_data.pop("user_id", None)
        return stats_data
    except Exception as e:
        if raise_errors:
            logger.opt(exception=e).error("修仙数据统计表读取失败 subject=statistics")
            raise DomainError(
                "statistics_read_failed",
                "statistics data could not be read",
                {"reason": "statistics_read_failed", "subject": "statistics"},
            ) from e
        return {}

def update_statistics_values(user_id: str, increments: dict) -> None:
    """Record one trade event's counters without repeated row reads/commits."""
    if not any(increments.values()):
        return
    try:
        original_user_id = str(user_id)
        impersonated_id = get_impersonating_target(original_user_id)
        user_id_for_stats = original_user_id if impersonated_id is None else impersonated_id
        if impersonated_id is not None:
            logger.warning(f"用户 {original_user_id} 正在伪装 {user_id_for_stats}")
        _player_data_manager().increment_statistics(str(user_id_for_stats), increments)
    except Exception as e:
        logger.error(f"更新统计数据失败: {e}")

def update_statistics_value(user_id: str, key: str, value: int = None, increment: int = 1) -> dict:
    """
    更新统计数据的参数值
    """
    try:
        original_user_id = str(user_id)
        user_id_for_stats = original_user_id

        if (impersonated_id := get_impersonating_target(original_user_id)) is not None:
            user_id_for_stats = impersonated_id
            logger.warning(f"用户 {original_user_id} 正在伪装 {user_id_for_stats}")

        stats_data = _player_data_manager().get_fields(str(user_id_for_stats), "statistics")
        if not stats_data:
            stats_data = {}

        if value is not None:
            _player_data_manager().update_or_write_data(
                str(user_id_for_stats), "statistics", key, int(value), data_type="INTEGER"
            )
        else:
            current_value = stats_data.get(key, 0)
            if current_value is None:
                current_value = 0

            try:
                current_value = int(current_value)
            except (TypeError, ValueError):
                current_value = 0

            _player_data_manager().update_or_write_data(
                str(user_id_for_stats), "statistics", key, current_value + int(increment), data_type="INTEGER"
            )

    except Exception as e:
        logger.error(f"更新统计数据失败: {e}")
