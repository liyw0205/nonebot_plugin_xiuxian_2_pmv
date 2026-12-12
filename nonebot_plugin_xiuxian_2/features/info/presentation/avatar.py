from ....adapters.nonebot.player_checks import get_user_profile
from ..avatar_application import PlayerAvatarApplication
from ....paths import get_paths
from ....infrastructure.clock import SystemClock
from ....infrastructure.random_source import SystemRandom
from ....infrastructure.ids import UUIDGenerator
from ....adapters.nonebot.avatar_identity import (
    avatar_switch_cmd, avatar_switch_cmd_, my_id_cmd, my_id_cmd_,
)

runtime_clock = SystemClock()
runtime_random = SystemRandom()
runtime_ids = UUIDGenerator()
_player_avatar_application_instance = None


def _player_avatar_application():
    global _player_avatar_application_instance
    if _player_avatar_application_instance is None:
        _player_avatar_application_instance = PlayerAvatarApplication(get_paths().player_db)
    return _player_avatar_application_instance


def _generate_unique_avatar_id() -> str:
    """生成不与现有修仙用户冲突的化身ID"""
    while True:
        new_id = str(runtime_random.randint(10_000_000, 9_999_999_999))
        if not get_user_profile(new_id):
            return new_id


def get_active_user_id(user_id: str) -> str:
    """获取当前激活ID（本号或化身）"""
    return _player_avatar_application().get_active_user_id(str(user_id))


def get_avatar_info(user_id: str) -> dict:
    """获取玩家化身信息（以本号ID为键）"""
    return _player_avatar_application().get_avatar_info(str(user_id))


def init_avatar_if_needed(main_id: str, *, operation_id: str | None = None) -> dict:
    """初始化化身信息（首次使用时创建）"""
    main_id = str(main_id)
    info = get_avatar_info(main_id)
    if info and info.get("avatar_id"):
        return info

    op = operation_id or f"info:avatar-init:{main_id}"
    for _ in range(16):
        result = _player_avatar_application().initialize(
            operation_id=op,
            user_id=main_id,
            proposed_avatar_id=_generate_unique_avatar_id(),
            proposed_create_time=runtime_clock.now().strftime("%Y-%m-%d %H:%M:%S"),
        )
        if result.status == "avatar_id_conflict":
            continue
        info = get_avatar_info(main_id)
        if not result.ok:
            info["operation_status"] = result.status
            info["operation_reason"] = result.reason
            info["operation_subject"] = result.subject
            return info
        if not info:
            return {
                "user_id": main_id,
                "main_id": main_id,
                "avatar_id": result.avatar_id,
                "active_id": result.active_id,
                "create_time": result.create_time,
            }
        return info
    info = get_avatar_info(main_id)
    info["operation_status"] = "avatar_id_conflict"
    info["operation_reason"] = "avatar_id_conflict"
    info["operation_subject"] = "avatar_id"
    return info


def toggle_avatar(main_id: str, *, operation_id: str | None = None) -> tuple[str | None, dict]:
    """切换本号/化身，返回(当前激活身份, info)"""
    info = init_avatar_if_needed(main_id, operation_id=operation_id)
    if info.get("operation_status"):
        return None, info
    main_id = str(info.get("main_id") or main_id)
    avatar_id = str(info.get("avatar_id") or "")
    active_id = str(info.get("active_id") or info.get("main_id") or main_id)
    if not avatar_id:
        info["operation_status"] = "avatar_missing"
        return None, info

    result = _player_avatar_application().toggle_active(
        operation_id=operation_id or f"info:avatar-toggle:{main_id}:{runtime_ids.new_id()}",
        user_id=main_id,
        expected_active_id=active_id,
    )
    if not result.ok:
        info["operation_status"] = result.status
        info["operation_reason"] = result.reason
        info["operation_subject"] = result.subject
        return None, info
    info["active_id"] = result.active_id
    return str(result.role), info


__all__ = [
    "avatar_switch_cmd",
    "avatar_switch_cmd_",
    "get_active_user_id",
    "get_avatar_info",
    "init_avatar_if_needed",
    "my_id_cmd",
    "my_id_cmd_",
    "toggle_avatar",
]
