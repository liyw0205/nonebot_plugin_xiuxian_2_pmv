import random
from nonebot.log import logger
from ...paths import get_paths
from ...features.info.avatar_application import PlayerAvatarApplication
from ...features.info.profile_application import PlayerProfileApplication
from ...features.info.activity_application import PlayerActivityApplication
from ...features.info.attribute_application import PlayerAttributeApplication
from ...features.base.stamina_application import PlayerStaminaApplication
from typing import Union, Any
from .event_bridge import GroupMessageEvent, PrivateMessageEvent
from ...features.admin.impersonation_state import (get_impersonating_target)
from ...infrastructure.database.player_data_access import (_sql_message)


_player_profile_application: PlayerProfileApplication | None = None

_player_avatar_application: PlayerAvatarApplication | None = None

_player_activity_application: PlayerActivityApplication | None = None

_player_attribute_application: PlayerAttributeApplication | None = None

_player_stamina_application: PlayerStaminaApplication | None = None

def configure_player_profile_application(application: PlayerProfileApplication) -> None:
    """Bind the lifecycle-owned read boundary used by ``check_user``."""
    global _player_profile_application
    _player_profile_application = application

def configure_player_avatar_application(application: PlayerAvatarApplication) -> None:
    global _player_avatar_application
    _player_avatar_application = application

def _player_avatar() -> PlayerAvatarApplication:
    global _player_avatar_application
    if _player_avatar_application is None:
        _player_avatar_application = PlayerAvatarApplication(get_paths().player_db)
    return _player_avatar_application

def get_active_user_id(user_id: int | str) -> str:
    """Keep the historical utility import as a thin avatar read adapter."""
    return _player_avatar().get_active_user_id(str(user_id))

def _player_profile():
    global _player_profile_application
    if _player_profile_application is None:
        _player_profile_application = PlayerProfileApplication(get_paths().game_db)
    return _player_profile_application

def get_user_profile(user_id: int | str, *, raise_errors: bool = False):
    if raise_errors:
        return _player_profile().get_user_profile(user_id, raise_errors=True)
    return _player_profile().get_user_profile(user_id)

def get_user_display_profiles_by_ids(user_ids):
    return _player_profile().get_user_display_profiles_by_ids(user_ids)

def get_user_profile_by_name(user_name: str):
    return _player_profile().get_user_profile_by_name(user_name)

def get_target_profile(*, mentioned_id=None, name=None, priority="mention", known_profile=None):
    """Resolve once, preserving each command's target precedence and raw ID."""
    if priority not in {"mention", "name"}:
        raise ValueError("unsupported target priority")
    if name and (priority == "name" or not mentioned_id):
        return _player_profile().get_user_profile_by_name(name)
    if mentioned_id:
        if known_profile is not None and str(known_profile["user_id"]) == str(mentioned_id):
            return known_profile
        return _player_profile().get_user_profile(mentioned_id)
    return None

def search_users(query: str):
    return _player_profile().search_users(query)

def configure_player_attribute_application(application: PlayerAttributeApplication) -> None:
    """Bind the lifecycle-owned dynamic attribute read boundary."""
    global _player_attribute_application
    _player_attribute_application = application

def _player_attributes() -> PlayerAttributeApplication:
    global _player_attribute_application
    if _player_attribute_application is None:
        _player_attribute_application = PlayerAttributeApplication()
    return _player_attribute_application

def get_player_attributes(
    user_id: int | str,
    *,
    ratio: float = 1.0,
    include_current: bool = True,
    **providers: Any,
):
    return _player_attributes().get_final_attributes(
        user_id,
        ratio=ratio,
        include_current=include_current,
        **providers,
    )

def configure_player_activity_application(application: PlayerActivityApplication) -> None:
    """Bind the lifecycle-owned information-view activity boundary."""
    global _player_activity_application
    _player_activity_application = application

def _player_activity() -> PlayerActivityApplication:
    global _player_activity_application
    if _player_activity_application is None:
        _player_activity_application = PlayerActivityApplication(get_paths().game_db)
    return _player_activity_application

def update_last_check_info_time(user_id: int | str) -> int:
    return _player_activity().update_last_check_info_time(user_id)

def get_last_check_info_time(user_id: int | str):
    return _player_activity().get_last_check_info_time(user_id)

def configure_player_stamina_application(application: PlayerStaminaApplication) -> None:
    """Bind the lifecycle-owned stamina write boundary used by Cooldown."""
    global _player_stamina_application
    _player_stamina_application = application

def _player_stamina() -> PlayerStaminaApplication:
    global _player_stamina_application
    if _player_stamina_application is None:
        _player_stamina_application = PlayerStaminaApplication(get_paths().game_db)
    return _player_stamina_application

def get_player_stamina_receipt(user_id: int | str, amount: int, *, operation_id: str):
    return _player_stamina().get_receipt(str(user_id), int(amount), operation_id=operation_id)

def consume_player_stamina(
    user_id: int | str,
    amount: int,
    *,
    expected_stamina: int | None = None,
    operation_id: str | None = None,
):
    return _player_stamina().consume(
        str(user_id),
        int(amount),
        expected_stamina=expected_stamina,
        operation_id=operation_id,
    )

def recover_player_stamina(
    max_stamina: int,
    points: int,
    *,
    batch_size: int = 1000,
):
    return _player_stamina().recover(
        max_stamina,
        points,
        batch_size=batch_size,
    )

def restore_player_stamina(
    user_id: int | str,
    points: int,
    max_stamina: int,
):
    return _player_stamina().restore(str(user_id), int(points), int(max_stamina))

def check_user_type(user_id, need_type):
    """
    :说明: `check_user_type`
    > 匹配用户状态，返回是否状态一致
    :返回参数:
      * `isType: 是否一致
      * `msg: 消息体
    """
    isType = False
    msg = ""

    # 先转字符串，避免int/str混用
    actual_user_id = str(user_id)

    # 先读取身外化身当前激活ID（如果没配置则返回本号）
    user_id_to_check = _player_avatar().get_active_user_id(actual_user_id)

    # 兼容管理员伪装逻辑（优先级高于化身）
    if (impersonated_id := get_impersonating_target(actual_user_id)) is not None:
        user_id_to_check = impersonated_id
        logger.warning(f"用户 {actual_user_id} 正在伪装 {user_id_to_check}")

    user_cd_message = _sql_message().get_user_cd(user_id_to_check)
    if user_cd_message is None:
        user_type = 0
    else:
        user_type = user_cd_message["type"]

    if user_type == need_type:  # 状态一致
        isType = True
    else:
        if user_type == 1:
            msg_list = [
                "道友现在在闭关呢，小心走火入魔！",
                "闭关中，请勿打扰！",
                "道友正在潜心修炼，稍后再来吧~",
                "洞府紧闭，道友正在闭关突破！",
                "修炼要紧，道友请稍候片刻！"
            ]
            msg = random.choice(msg_list)

        elif user_type == 2:
            msg_list = [
                "道友现在在做悬赏令呢，小心走火入魔！",
                "悬赏任务进行中，道友请耐心等待！",
                "道友正在执行悬赏，归来后再叙~",
                "悬赏令完成前，道友不便分心！"
            ]
            msg = random.choice(msg_list)

        elif user_type == 3:
            msg_list = [
                "道友现在在秘境中，分身乏术！",
                "秘境探索中，生死未卜，请等待！",
                "道友深陷秘境，暂时无法回应！",
                "秘境险恶，道友正在艰难前行！",
                "探索秘境的关键时刻，请勿打扰！"
            ]
            msg = random.choice(msg_list)

        elif user_type == 4:
            msg_list = [
                "道友现在在虚神界闭关呢，小心走火入魔！",
                "虚神界修炼中，神识离体，请等待！",
                "道友神魂游虚神界，暂时无法回应！",
                "虚神界参悟大道，道友请勿打扰！"
            ]
            msg = random.choice(msg_list)

        elif user_type == 5:
            msg_list = [
                "道友现在在修炼呢，小心走火入魔！",
                "修炼关键时刻，请勿打扰！",
                "道友正在运功调息，稍后再来！",
                "真气运行中，道友请耐心等待！"
            ]
            msg = random.choice(msg_list)

        elif user_type == 0:
            msg_list = [
                "道友现在什么都没干呢~",
                "闲来无事，道友有何指教？",
                "当前状态：游手好闲中~",
                "道友此刻正悠闲自在呢！",
                "无所事事，等待道友吩咐~"
            ]
            msg = random.choice(msg_list)

    return isType, msg

def check_user(
    event_or_user_id: Union[GroupMessageEvent, PrivateMessageEvent, str],
    *,
    raise_profile_errors: bool = False,
):
    """
    判断用户信息是否存在 + 是否被关小黑屋
    参数:
        event_or_user_id: 可以是 MessageEvent 对象或用户QQ号字符串
    返回: (isUser: bool, user_info: dict, msg: str)
    """
    isUser = False
    original_user_id = None
    user_id_to_check = None

    if isinstance(event_or_user_id, (GroupMessageEvent, PrivateMessageEvent)):
        original_user_id = str(event_or_user_id.get_user_id())

        # 先走身外化身 active_id（没有则本号）
        user_id_to_check = _player_avatar().get_active_user_id(original_user_id)

        # 兼容管理员伪装（优先级高于化身）
        if (impersonated_id := get_impersonating_target(original_user_id)) is not None:
            user_id_to_check = impersonated_id
            logger.warning(f"管理员 {original_user_id} 正在伪装用户 {user_id_to_check} 执行命令")

    elif isinstance(event_or_user_id, str):
        # 传入字符串时，也支持化身映射
        original_user_id = str(event_or_user_id)
        user_id_to_check = _player_avatar().get_active_user_id(original_user_id)

        # 字符串场景也兼容伪装
        if (impersonated_id := get_impersonating_target(original_user_id)) is not None:
            user_id_to_check = impersonated_id
            logger.warning(f"用户 {original_user_id} 正在伪装用户 {user_id_to_check} 执行命令")
    else:
        return False, None, "传入参数类型错误！请提供event对象或用户QQ号字符串。"

    if raise_profile_errors:
        user_info = get_user_profile(user_id_to_check, raise_errors=True)
    else:
        user_info = get_user_profile(user_id_to_check)

    if user_info is None:
        msg = "修仙界没有道友的信息，请输入【我要修仙】加入！"
        return isUser, user_info, msg

    isUser = True

    # 检查是否被关小黑屋（全局名单优先，兼容旧 is_ban）
    try:
        from .blackhouse import is_users_blackhoused
    except ImportError:
        # Keep isolated legacy consumers that only expose the single-ID API.
        from .blackhouse import is_user_blackhoused

        def is_users_blackhoused(user_ids):
            return {
                str(user_id): is_user_blackhoused(user_id)
                for user_id in user_ids
            }

    blackhouse_statuses = is_users_blackhoused(
        (user_id_to_check, original_user_id)
        if user_id_to_check != original_user_id
        else (user_id_to_check,)
    )
    if (
        blackhouse_statuses.get(user_id_to_check, False)
        or (
            user_id_to_check != original_user_id
            and blackhouse_statuses.get(original_user_id, False)
        )
        or user_info.get('is_ban', 0) == 1
    ):
        msg = "道友已被关入小黑屋，期间无法使用任何指令（含娱乐）！\n请等待管理员处理或联系管理员申诉。"
        return False, user_info, msg

    # 确保后续逻辑使用当前生效ID（本号/化身/伪装）
    user_info['user_id'] = user_id_to_check

    return isUser, user_info, ""
