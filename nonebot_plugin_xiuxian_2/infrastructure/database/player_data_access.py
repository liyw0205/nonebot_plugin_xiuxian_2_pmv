_sql_message_instance = None

_player_data_manager_instance = None

def _sql_message():
    global _sql_message_instance
    if _sql_message_instance is None:
        from .game_storage import XiuxianDateManage

        _sql_message_instance = XiuxianDateManage()
    return _sql_message_instance

def _player_data_manager():
    global _player_data_manager_instance
    if _player_data_manager_instance is None:
        from .game_storage import PlayerDataManager

        _player_data_manager_instance = PlayerDataManager()
    return _player_data_manager_instance

def invalidate_player_data_cache(table_name: str, fields) -> None:
    """Invalidate process-local projections after feature-owned SQL writes."""
    manager = _player_data_manager_instance
    if manager is None:
        return
    for field in fields:
        manager.invalidate_field_list_cache(table_name, str(field))

class _LazyPlayerDataManager:
    def __getattr__(self, name):
        return getattr(_player_data_manager(), name)

player_data_manager = _LazyPlayerDataManager()
