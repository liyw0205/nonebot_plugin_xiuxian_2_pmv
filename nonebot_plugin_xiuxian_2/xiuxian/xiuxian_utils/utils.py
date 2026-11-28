import asyncio
import datetime
import io
import json
import math
import requests
import os
import random
import re
import time
import unicodedata
from functools import lru_cache
from decimal import Decimal, InvalidOperation, localcontext
from nonebot.log import logger
from ...paths import get_paths
from ...features.admin.impersonation_application import AdminImpersonationApplication
from ...features.info.avatar_application import PlayerAvatarApplication
from ...features.info.profile_application import PlayerProfileApplication
from ...features.info.activity_application import PlayerActivityApplication
from ...features.info.attribute_application import PlayerAttributeApplication
from ...features.base.stamina_application import PlayerStaminaApplication
from ...core.errors import DomainError
from base64 import b64encode
from io import BytesIO
from pathlib import Path
from datetime import datetime, timedelta
from typing import List, Union, Dict, Any, TypeVar
from ..adapter_compat import (
    Bot,
    GROUP,
    Message,
    MessageEvent,
    GroupMessageEvent,
    PrivateMessageEvent,
    is_channel_event,
    is_group_event,
    get_chat_scene,
    MessageSegment,
)
from ..messaging import delivery_service
from ..messaging.reliability import is_bot_not_group_member
from nonebot.params import Depends
from PIL import Image, ImageDraw, ImageFont
from wcwidth import wcwidth

from ..xiuxian_config import XiuConfig
from .data_source import jsondata
from .message_markdown import (
    generate_command,
    build_md_command_link,
    escape_markdown_text,
    strip_md_command_links,
    enhance_markdown_bracket_lines,
    enhance_markdown_display,
    warmup_help_command_cache,
    _const_str,
    _collect_str_constants,
    _get_known_help_commands,
    _looks_like_help_command,
    _command_candidates_from_help_text,
    _match_known_help_command,
    _link_single_help_command,
    _link_help_command_part,
    build_help_native_markdown,
)
from .external_api import (
    call_upload_api,
    call_upload_api_async,
    get_real_id,
    get_real_id_async,
)
from .xiuxian2_handle import XiuxianDateManage, PlayerDataManager
from nonebot.internal.adapter import Message
from urllib.parse import quote, unquote

_sql_message_instance = None
_player_data_manager_instance = None
_player_profile_application: PlayerProfileApplication | None = None
_player_avatar_application: PlayerAvatarApplication | None = None
_player_activity_application: PlayerActivityApplication | None = None
_player_attribute_application: PlayerAttributeApplication | None = None
_player_stamina_application: PlayerStaminaApplication | None = None
boss_img_path = get_paths().data / "boss_img"
PLAYERSDATA = get_paths().players


def _sql_message():
    global _sql_message_instance
    if _sql_message_instance is None:
        _sql_message_instance = XiuxianDateManage()
    return _sql_message_instance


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


def _player_data_manager():
    global _player_data_manager_instance
    if _player_data_manager_instance is None:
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


def _is_onebot_v11_bot(bot: Any) -> bool:
    """按适配器名称判断 OneBot V11，避免硬导入适配器类。"""
    try:
        adapter = getattr(bot, "adapter", None)
        get_name = getattr(adapter, "get_name", None)
        if callable(get_name):
            name = str(get_name()).strip().lower()
            return name in {"onebot v11", "ob11"}
    except Exception:
        pass
    return False

impersonation_application = AdminImpersonationApplication()
# 保留旧 mapping 接口，不复制 feature 的进程内状态。
_impersonating_users = impersonation_application.mapping

class MyEncoder(json.JSONEncoder):
    def default(self, obj):
        if isinstance(obj, datetime.datetime):
            return obj.strftime("%Y-%m-%d %H:%M:%S")
        if isinstance(obj, bytes):
            return str(obj, encoding="utf-8")
        if isinstance(obj, int):
            return int(obj)
        elif isinstance(obj, float):
            return float(obj)
        else:
            return super(MyEncoder, self).default(obj)


def _draw_rectangle_border(draw, rect, width: int, outline):
    for i in range(width):
        draw.rectangle(
            (rect[0] + i, rect[1] + i, rect[2] - i, rect[3] - i),
            outline=outline,
        )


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
        from ..blackhouse import is_users_blackhoused
    except ImportError:
        # Keep isolated legacy consumers that only expose the single-ID API.
        from ..blackhouse import is_user_blackhoused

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
        blackhouse_statuses.get(user_id_to_check, True)
        or (
            user_id_to_check != original_user_id
            and blackhouse_statuses.get(original_user_id, True)
        )
        or user_info.get('is_ban', 0) == 1
    ):
        msg = "道友已被关入小黑屋，期间无法使用任何指令（含娱乐）！\n请等待管理员处理或联系管理员申诉。"
        return False, user_info, msg

    # 确保后续逻辑使用当前生效ID（本号/化身/伪装）
    user_info['user_id'] = user_id_to_check

    return isUser, user_info, ""

def get_impersonating_target(user_id: str) -> str | None:
    """
    获取管理员当前伪装目标ID
    :param user_id: 管理员真实ID
    :return: 被伪装ID，若未伪装则返回None
    """
    return impersonation_application.get_target(str(user_id))

class Txt2Img:
    """文字转图片"""

    def __init__(self, size=32):
        self.font = str(jsondata.FONT_FILE)
        self.font_size = int(size)
        self.use_font = ImageFont.truetype(font=self.font, size=self.font_size)
        self.upper_size = 30
        self.below_size = 30
        self.left_size = 40
        self.right_size = 55
        self.padding = 12
        self.img_width = 780
        self.black_clor = (255, 255, 255)
        self.line_num = 0

        self.user_font_size = int(size * 1.5)
        self.lrc_font_size = int(size)
        self.font_family = str(jsondata.FONT_FILE)
        self.share_img_width = 1080
        self.line_space = int(size)
        self.lrc_line_space = int(size / 2)

    # 预处理
    def prepare(self, text, scale):
        text = unicodedata.normalize("NFKC", text)
        if scale:
            max_text_len = self.img_width - self.left_size - self.right_size
        else:
            max_text_len = 1080 - self.left_size - self.right_size
        use_font = self.use_font
        line_num = self.line_num
        text_len = 0
        text_new = ""
        for x in text:
            text_new += x
            text_len += use_font.getlength(x)
            if x == "\n":
                text_len = 0
            if text_len >= max_text_len:
                text_len = 0
                text_new += "\n"
        text_new = text_new.replace("\n\n", "\n")
        text_new = text_new.rstrip()
        line_num = line_num + text_new.count("\n")
        return text_new, line_num

    def sync_draw_to(self, text, boss_name="", scale=True):
        font_size = self.font_size
        black_clor = self.black_clor
        upper_size = self.upper_size
        below_size = self.below_size
        left_size = self.left_size
        padding = self.padding
        img_width = self.img_width
        use_font = self.use_font
        text, line_num = self.prepare(text=text, scale=scale)
        if scale:
            if line_num < 5:
                blank_space = int(5 - line_num)
                line_num = 5
                text += "\n"
                for k in range(blank_space):
                    text += "(^ ᵕ ^)\n"
            else:
                line_num = line_num
        else:
            img_width = 1080
            line_num = line_num
        img_hight = int(
            upper_size + below_size + font_size * (line_num + 1) + padding * line_num
        )
        out_img = Image.new(mode="RGB", size=(img_width, img_hight), color=black_clor)
        draw = ImageDraw.Draw(out_img, "RGBA")

        # 设置
        banner_size = 12
        border_color = (220, 211, 196)
        out_padding = 15
        mi_img = Image.open(jsondata.BACKGROUND_FILE)
        mi_banner = Image.open(jsondata.BANNER_FILE).resize(
            (banner_size, banner_size), resample=3
        )

        # 添加背景
        for x in range(int(math.ceil(img_hight / 100))):
            out_img.paste(mi_img, (0, x * 100))

        # 添加边框
        _draw_rectangle_border(
            draw,
            (
                out_padding,
                out_padding,
                img_width - out_padding,
                img_hight - out_padding,
            ),
            2,
            border_color,
        )

        # 添加banner
        out_img.paste(mi_banner, (out_padding, out_padding))
        out_img.paste(
            mi_banner.transpose(Image.FLIP_TOP_BOTTOM),
            (out_padding, img_hight - out_padding - banner_size + 1),
        )
        out_img.paste(
            mi_banner.transpose(Image.FLIP_LEFT_RIGHT),
            (img_width - out_padding - banner_size + 1, out_padding),
        )
        out_img.paste(
            mi_banner.transpose(Image.FLIP_LEFT_RIGHT).transpose(Image.FLIP_TOP_BOTTOM),
            (
                img_width - out_padding - banner_size + 1,
                img_hight - out_padding - banner_size + 1,
            ),
        )

        # 绘制文字
        draw.text(
            (left_size, upper_size),
            text,
            font=use_font,
            fill=(125, 101, 89),
            spacing=padding,
        )
        # 贴boss图
        if boss_name:
            boss_img_path = jsondata.BOSS_IMG / f"{boss_name}.png"
            if os.path.exists(boss_img_path):
                boss_img = Image.open(boss_img_path)
                base_cc = boss_img.height / img_hight
                boss_img_w = int(boss_img.width / base_cc)
                boss_img_h = int(boss_img.height / base_cc)
                boss_img = boss_img.resize(
                    (int(boss_img_w), int(boss_img_h)), Image.Resampling.LANCZOS
                )
                out_img.paste(
                    boss_img,
                    (int(img_width - boss_img_w), int(img_hight - boss_img_h)),
                    boss_img,
                )
        if XiuConfig().img_send_type == "io":
            return out_img
        elif XiuConfig().img_send_type == "base64":
            return self.img2b64(out_img)

    def img2b64(self, out_img) -> str:
        """将图片转换为base64"""
        buf = BytesIO()
        out_img.save(buf, format="PNG")
        base64_str = "base64://" + b64encode(buf.getvalue()).decode()
        return base64_str

    async def io_draw_to(self, text, boss_name="", scale=True):
        loop = asyncio.get_running_loop()
        out_img = await loop.run_in_executor(
            None, self.sync_draw_to, text, boss_name, scale
        )
        return await loop.run_in_executor(
            None, self.save_image_with_compression, out_img
        )

    async def save(self, title, lrc):
        """保存图片,涉及title时使用"""
        border_color = (220, 211, 196)
        text_color = (125, 101, 89)

        out_padding = 30
        padding = 45
        banner_size = 20

        user_font = ImageFont.truetype(self.font_family, self.user_font_size)
        lyric_font = ImageFont.truetype(self.font_family, self.lrc_font_size)

        if title == " ":
            title = ""

        lrc = self.wrap(lrc)

        if lrc.find("\n") > -1:
            lrc_rows = len(lrc.split("\n"))
        else:
            lrc_rows = 1

        w = self.share_img_width

        if title:
            inner_h = (
                padding * 2
                + self.user_font_size
                + self.line_space
                + self.lrc_font_size * lrc_rows
                + (lrc_rows - 1) * (self.lrc_line_space)
            )
        else:
            inner_h = (
                padding * 2
                + self.lrc_font_size * lrc_rows
                + (lrc_rows - 1) * (self.lrc_line_space)
            )

        h = out_padding * 2 + inner_h

        out_img = Image.new(mode="RGB", size=(w, h), color=(255, 255, 255))
        draw = ImageDraw.Draw(out_img)

        mi_img = Image.open(jsondata.BACKGROUND_FILE)
        mi_banner = Image.open(jsondata.BANNER_FILE).resize(
            (banner_size, banner_size), resample=3
        )

        # add background
        for x in range(int(math.ceil(h / 100))):
            out_img.paste(mi_img, (0, x * 100))

        # add border
        _draw_rectangle_border(
            draw, (out_padding, out_padding, w - out_padding, h - out_padding), 2, border_color
        )

        # add banner
        out_img.paste(mi_banner, (out_padding, out_padding))
        out_img.paste(
            mi_banner.transpose(Image.FLIP_TOP_BOTTOM),
            (out_padding, h - out_padding - banner_size + 1),
        )
        out_img.paste(
            mi_banner.transpose(Image.FLIP_LEFT_RIGHT),
            (w - out_padding - banner_size + 1, out_padding),
        )
        out_img.paste(
            mi_banner.transpose(Image.FLIP_LEFT_RIGHT).transpose(Image.FLIP_TOP_BOTTOM),
            (w - out_padding - banner_size + 1, h - out_padding - banner_size + 1),
        )

        if title:
            tmp_img = Image.new("RGB", (1, 1))
            tmp_draw = ImageDraw.Draw(tmp_img)
            user_bbox = tmp_draw.textbbox(
                (0, 0), title, font=user_font, spacing=self.line_space
            )
            # 四元组(left, top, right, bottom)
            user_w = user_bbox[2] - user_bbox[0]
            user_h = user_bbox[3] - user_bbox[1]
            draw.text(
                ((w - user_w) // 2, out_padding + padding),
                title,
                font=user_font,
                fill=text_color,
                spacing=self.line_space,
            )
            draw.text(
                (
                    out_padding + padding,
                    out_padding + padding + self.user_font_size + self.line_space,
                ),
                lrc,
                font=lyric_font,
                fill=text_color,
                spacing=self.lrc_line_space,
            )
        else:
            draw.text(
                (out_padding + padding, out_padding + padding),
                lrc,
                font=lyric_font,
                fill=text_color,
                spacing=self.lrc_line_space,
            )
        if XiuConfig().img_send_type == "io":
            buf = BytesIO()
            image_type = str(XiuConfig().img_type).strip().lower()
            image_format = {"png": "PNG", "jpeg": "JPEG", "jpg": "JPEG"}.get(
                image_type, "WEBP"
            )
            try:
                out_img.save(buf, format=image_format)
            except (OSError, ValueError, KeyError):
                if image_format != "WEBP":
                    raise
                buf = BytesIO()
                out_img.convert("RGB").save(buf, format="JPEG")
            buf.seek(0)
            return buf
        elif XiuConfig().img_send_type == "base64":
            return self.img2b64(out_img)

    def save_image_with_compression(self, out_img):
        """对传入图片进行压缩"""
        img_byte_arr = io.BytesIO()
        compression_quality = max(
            1, min(100, 100 - XiuConfig().img_compression_limit)
        )

        if not (0 <= XiuConfig().img_compression_limit <= 100):
            compression_quality = 50

        # 转换为 RGB
        if out_img.mode in ("RGBA", "P"):
            out_img = out_img.convert("RGB")

        try:
            image_type = str(XiuConfig().img_type).strip().lower()
            if image_type == "png":
                out_img.save(img_byte_arr, format="PNG")
            elif image_type == "webp":
                out_img.save(img_byte_arr, format="WebP", quality=compression_quality)
            elif image_type in {"jpeg", "jpg"}:
                out_img.save(img_byte_arr, format="JPEG", quality=compression_quality)
            else:
                out_img.save(img_byte_arr, format="WebP", quality=compression_quality)
        except Exception:
            # 尝试降级为 JPEG
            img_byte_arr = io.BytesIO()
            out_img.save(img_byte_arr, format="JPEG", quality=compression_quality)

        img_byte_arr.seek(0)
        return img_byte_arr

    def wrap(self, string):
        max_width = int(1850 / self.lrc_font_size)
        temp_len = 0
        result = ""
        for ch in string:
            result += ch
            temp_len += wcwidth(ch)
            if ch == "\n":
                temp_len = 0
            if temp_len >= max_width:
                temp_len = 0
                result += "\n"
        result = result.rstrip()
        return result


async def get_msg_pic(msg, boss_name="", scale=True):
    img = Txt2Img()
    if XiuConfig().img_send_type == "io":
        pic = await img.io_draw_to(msg, boss_name, scale)
    elif XiuConfig().img_send_type == "base64":
        pic = await asyncio.to_thread(img.sync_draw_to, msg, boss_name, scale)
    return pic

def format_number(num):
    """核心格式化逻辑：处理小数和单位"""
    if num < 10000:
        # 无单位时直接返回整数（丢弃小数）
        return str(int(num))
    else:
        # 有单位时保留1位小数，并去除末尾的".0"
        formatted = f"{num:.1f}"
        if formatted.endswith(".0"):
            formatted = formatted[:-2]
        return formatted

def number_to(num):
    """带中文单位的格式化（精确到小数点后2位）"""
    units = [
        "",
        "万",
        "亿",
        "兆",
        "京",
        "垓",
        "秭",
        "穰",
        "沟",
        "涧",
        "正",
        "载",
        "极",
        "恒河沙",
        "阿僧祗",
        "那由他",
        "不思议",
        "无量大",
        "万无量大",
        "亿无量大",
        "兆无量大",
        "京无量大",
        "垓无量大",
        "秭无量大",
        "穰无量大",
        "沟无量大",
        "涧无量大",
        "正无量大",
        "载无量大",
        "极无量大",
    ]
    
    try:
        num = Decimal(str(num))
        if not num.is_finite():
            num = Decimal(0)
    except (InvalidOperation, TypeError, ValueError):
        num = Decimal(0)

    # 处理负数
    is_negative = False
    if num < 0:
        is_negative = True
        num = num.copy_abs()

    def convert(n, level):
        if level >= len(units) - 1 or n < 10000:
            return n, level
        return convert(n / 10000, level + 1)

    with localcontext() as context:
        context.prec = max(28, len(num.as_tuple().digits))
        num, level = convert(num, 0)

        # 特殊处理：当小数部分为0时显示整数，否则保留1-2位小数
        if num == int(num):
            formatted_num = str(int(num))
        else:
            temp = round(num, 1)
            if temp == int(temp):
                formatted_num = str(int(temp))
            else:
                formatted_num = "{0:.2f}".format(num).rstrip('0').rstrip('.')
    
    result = f"{formatted_num}{units[level]}"
    
    # 如果是负数，添加负号
    if is_negative:
        result = f"-{result}"
    
    return result

async def pic_msg_format(msg, event):
    user_name = event.sender.card if event.sender.card else event.sender.nickname
    result = "@" + user_name + "\n" + msg
    return result
            
def append_draw_card_node(bot: Bot, list_tp: list, summary: str, content):
    """添加节点进转发消息

    Args:
        list_tp (list): 要制作的转发消息列表
        summary (str): 转发消息的标题
        content (_type_): 转发消息的内容
    """
    list_tp.append(
        {
            "type": "node",
            "data": {
                "name": summary,
                "uin": bot.self_id,
                "content": content,
            },
        }
    )

async def handle_pagination(
    item_list: List[str],
    current_page: int = 1,
    per_page: int = 31,
    title: str = None,
    empty_msg: str = "空空如也"
) -> Union[List[str], str]:
    """
    通用分页处理函数（返回消息内容版）
    
    参数:
        item_list: 要分页的物品列表
        current_page: 当前页码，默认为1
        per_page: 每页显示的物品数量，默认为31
        title: 可选标题，如"修仙界物品列表"、"我的背包"等
        empty_msg: 列表为空时返回的消息，默认为"空空如也"
        
    返回:
        分页后的消息列表或空提示消息
    """
    if not item_list:
        return empty_msg

    total_items = len(item_list)
    total_pages = (total_items + per_page - 1) // per_page
    
    if current_page < 1 or current_page > total_pages:
        return f"页码错误，有效范围为1~{total_pages}页！"
    
    start_index = (current_page - 1) * per_page
    end_index = start_index + per_page
    paged_items = item_list[start_index:end_index]
    
    final_msg = []
    if title:
        final_msg.append(f"{title}（第{current_page}/{total_pages}页）")
    
    final_msg.extend(paged_items)
    
    final_msg.append(f"提示：发送 命令+页码 查看其他页（共{total_pages}页）")
    
    return final_msg

# 定义一个泛型，用于处理输入和输出类型对应
T = TypeVar('T', str, List[str])

def optimize_message(msg: Union[Message, str, List[Union[Message, str]]], is_group: bool) -> Union[str, List[str]]:
    """
    优化消息格式，支持单个消息或消息列表。
    """
    if msg is None:
        return " "

    def _process(m: Union[Message, str]) -> str:
        if not m:
            return " "
        
        # 转换为字符串并处理开头的换行
        m_text = str(m)
        m_text = m_text.lstrip()
        if m_text.startswith('\n') or m_text.startswith('\r'):
            m_text = m_text[1:]            
            
        # 群聊逻辑：确保以换行开头
        if is_group and not m_text.startswith('\n'):
            m_text = '\n' + m_text
        
        # Markdown 状态处理
        if XiuConfig().markdown_status:
            m_text = m_text.replace('\n', '\r')

        m_text = m_text.rstrip()
        if m_text.endswith('\n') or m_text.endswith('\r'):
            m_text = m_text[:-1]

        return m_text

    if isinstance(msg, list):
        return [_process(item) for item in msg]
    else:
        return _process(msg)


def optimize_md(msg: Union[Message, str, List[Union[Message, str]]]) -> Union[str, List[str]]:
    """
    优化 Markdown 消息格式，支持单个消息或消息列表。
    """
    if msg is None:
        return " "

    def _process(m: Union[Message, str]) -> str:
        if not m:
            return " "
            
        m_text = str(m)
        m_text = m_text.lstrip()
        if m_text.startswith('\n') or m_text.startswith('\r'):
            m_text = m_text[1:]

        m_text = m_text.rstrip()
        if m_text.endswith('\n') or m_text.endswith('\r'):
            m_text = m_text[:-1]

        # MD 特殊字符替换
        m_text = m_text.replace('\n', '\r')
        m_text = m_text.replace('[', '')
        m_text = m_text.replace(']', '')
        # 【标题】说明 / 命令 - 说明 等 → 引用小字
        m_text = enhance_markdown_display(m_text)
        
        return m_text

    if isinstance(msg, list):
        return [_process(item) for item in msg]
    else:
        return _process(msg)

async def send_msg_handler(bot, event, *args, title=None, page=None, page_param=None, button_id=None):
    """
    统一消息发送处理器
    :param bot: 机器人实例
    :param event: 事件对象
    :param args:
        - (name, uin, msgs) 或
        - ([forward_nodes],)
    :param title: 标题
    :param page/page_param: 分页参数
    """
    is_group = is_group_event(event)
    scene = get_chat_scene(event)  # group/private/channel_group/channel_private
    MAX_LEN = 3800

    # OneBot 不走 markdown
    if _is_onebot_v11_bot(bot):
        markdown_status = False
    else:
        markdown_status = XiuConfig().markdown_status

    def split_to_groups(messages):
        """将消息列表分组，每组总字符数不超过限制"""
        groups, current, current_len = [], [], 0
        for msg in messages:
            content = msg.get("data", {}).get("content", "")
            msg_len = len(content)
            if current_len + msg_len > MAX_LEN and current:
                groups.append(current)
                current = [msg]
                current_len = msg_len
            else:
                current.append(msg)
                current_len += msg_len
        if current:
            groups.append(current)
        return groups

    def merge_args_to_text(_args):
        """把两种入参统一成纯文本"""
        if len(_args) == 3:
            _name, _uin, _msgs = _args
            return "\n".join(_msgs)
        elif len(_args) == 1 and isinstance(_args[0], list):
            merged_contents = [str(m.get("data", {}).get("content", "")) for m in _args[0]]
            return "\n\n".join(merged_contents)
        else:
            raise ValueError("参数数量或类型不匹配")

    # 渠道能力判定：
    # - 频道(channel_group/channel_private): 仅模板MD
    # - 普通群/私聊(group/private): 模板MD优先，其次原生MD
    allow_native_md = scene in ("group", "private")
    allow_md_template = True  # 频道和频道私信支持模板MD

    merge_forward_send = XiuConfig().merge_forward_send
    if _should_reference_reply(bot, event):
        merge_forward_send = 1
    elif merge_forward_send in (2, 4) and not _is_onebot_v11_bot(bot):
        merge_forward_send = 1

    # markdown 开启时，优先文本聚合发送（避免 forward 与 markdown 逻辑冲突）
    if markdown_status:
        merge_forward_send = 1

    # ========== 1) 长文本直发模式 ==========
    if merge_forward_send == 1:
        msg = merge_args_to_text(args)

        # Markdown 路径
        if markdown_status:
            # 先模板MD（频道也可）
            if allow_md_template and XiuConfig().markdown_id:
                try:
                    await handle_send_md(
                        bot, event, msg,
                        markdown_id=XiuConfig().markdown_id,
                        title=title, page=page, page_param=page_param,
                        shell=True, button_id=button_id
                    )
                    return
                except Exception as e:
                    logger.warning(f"send_msg_handler: 模板MD发送失败，降级: {e}")

            # 模板不可用时，普通群/私聊才用原生MD
            if allow_native_md:
                try:
                    await handle_send_markdown(
                        bot, event, msg,
                        title=title, page=page, page_param=page_param,
                        shell=True, button_id=button_id
                    )
                    return
                except Exception as e:
                    logger.warning(f"send_msg_handler: 原生MD发送失败，降级: {e}")

        # 普通文本兜底
        if XiuConfig().message_optimization:
            msg = optimize_message(msg, is_group)        
        if title:
            msg = title + msg
        await handle_send2(bot, event, msg)
        return

    # ========== 2) 合并转发 ==========
    elif merge_forward_send == 2:
        if len(args) == 3:
            name, uin, msgs = args
            messages = [
                {"type": "node", "data": {"name": name, "uin": uin, "content": msg}}
                for msg in msgs
            ]
            if isinstance(event, GroupMessageEvent):
                await bot.call_api("send_group_forward_msg", group_id=event.group_id, messages=messages)
            else:
                await bot.call_api("send_private_forward_msg", user_id=event.get_user_id(), messages=messages)
            return

        elif len(args) == 1 and isinstance(args[0], list):
            for messages in split_to_groups(args[0]):
                if isinstance(event, GroupMessageEvent):
                    await bot.call_api("send_group_forward_msg", group_id=event.group_id, messages=messages)
                else:
                    await bot.call_api("send_private_forward_msg", user_id=event.get_user_id(), messages=messages)
            return

        else:
            raise ValueError("参数数量或类型不匹配")

    # ========== 3) 转图片发送 ==========
    elif merge_forward_send == 3:
        if len(args) == 3:
            _name, _uin, msgs = args
            merged = "\n".join(msgs)
        elif len(args) == 1 and isinstance(args[0], list):
            merged = "\n".join([str(msg["data"]["content"]) for msg in args[0]])
        else:
            raise ValueError("参数数量或类型不匹配")

        img = Txt2Img()
        if XiuConfig().img_send_type == "io":
            img_data = await img.io_draw_to(merged)
        else:
            img_data = await asyncio.to_thread(img.sync_draw_to, merged)

        await _send_event_message(event=event, bot=bot, message=MessageSegment.image(bot, img_data))
        return

    # ========== 4) 长文本转单节点合并 ==========
    elif merge_forward_send == 4:
        if len(args) == 3:
            name, uin, msgs = args
            merged_content = "\n".join(msgs)
        elif len(args) == 1 and isinstance(args[0], list):
            merged_contents = [msg["data"]["content"] for msg in args[0]]
            merged_content = "\n\n".join(merged_contents)
            first_msg = args[0][0] if args[0] else None
            name = first_msg["data"]["name"] if first_msg else "系统"
            uin = first_msg["data"]["uin"] if first_msg else int(bot.self_id)
        else:
            raise ValueError("参数数量或类型不匹配")

        if XiuConfig().message_optimization:
            merged_content = optimize_message(merged_content, is_group)
        if merged_content.startswith('\n'):
            merged_content = merged_content[1:]

        messages = [{"type": "node", "data": {"name": name, "uin": uin, "content": merged_content}}]
        if is_group:
            await bot.call_api("send_group_forward_msg", group_id=event.group_id, messages=messages)
        else:
            await bot.call_api("send_private_forward_msg", user_id=event.get_user_id(), messages=messages)
        return

def _allow_native_markdown(event) -> bool:
    """
    原生MD仅允许普通群聊/普通私聊
    频道公域(channel_group)/频道私信(channel_private)不允许
    """
    scene = get_chat_scene(event)
    return scene in ("group", "private")

def _markdown_buttons_enabled() -> bool:
    return bool(getattr(XiuConfig(), "markdown_button_status", False))

def _reference_reply_enabled() -> bool:
    if bool(getattr(XiuConfig(), "markdown_status", False)):
        return False
    return bool(getattr(XiuConfig(), "reference_reply", False))

def _should_reference_reply(bot, event) -> bool:
    if not _reference_reply_enabled() or _is_onebot_v11_bot(bot):
        return False

    return get_chat_scene(event) in ("group", "private")

async def _send_event_message(bot, event, message, **kwargs):
    try:
        if _should_reference_reply(bot, event):
            try:
                return await delivery_service.reply(
                    bot,
                    event,
                    message,
                    include_reference=True,
                    **kwargs,
                )
            except Exception as e:
                if is_bot_not_group_member(e):
                    logger.warning(f"消息发送跳过：机器人非群成员: {e}")
                    return None
                logger.warning(f"引用回复发送失败，降级普通发送: {e}")

        return await delivery_service.reply(
            bot,
            event,
            message,
            include_reference=False,
            **kwargs,
        )
    except Exception as e:
        # 11293：bot 不在群，重试/抛 Matcher ERROR 无意义
        if is_bot_not_group_member(e):
            logger.warning(f"消息发送跳过：机器人非群成员: {e}")
            return None
        raise

def _has_button_id(button_id) -> bool:
    return bool(str(button_id or "").strip())

def parse_page_arg(text, default: int = 1) -> int:
    match = re.search(r"\d+", str(text or ""))
    if not match:
        return default
    return max(int(match.group()), 1)

def _normalize_button_pair(label, command) -> tuple[str, str] | None:
    label_text = str(label or "").replace("\r", " ").replace("\n", " ").strip()
    command_text = str(command or "").replace("\r", " ").replace("\n", " ").strip()
    if not label_text or label_text == " " or not command_text or command_text == " ":
        return None
    return label_text, command_text

def _build_keyboard_rows(buttons: list[tuple[str, str]], row_size: int = 3) -> list[list[tuple[str, str]]]:
    rows = []
    current = []
    for label, command in buttons:
        pair = _normalize_button_pair(label, command)
        if not pair:
            continue
        current.append(pair)
        if len(current) >= row_size:
            rows.append(current)
            current = []
    if current:
        rows.append(current)
    return rows

def paginate_text_blocks(msg: str, current_page: int = 1, per_page: int = 4) -> tuple[str, int, int]:
    text = str(msg or "").strip()
    if not text:
        return " ", 1, 1

    lines = text.splitlines()
    title = lines[0].strip() if lines else ""
    body = "\n".join(lines[1:]).strip()
    blocks = [block.strip() for block in re.split(r"\n\s*\n", body) if block.strip()]
    if not blocks:
        return text, 1, 1

    total_pages = max(math.ceil(len(blocks) / max(per_page, 1)), 1)
    current_page = min(max(current_page, 1), total_pages)
    start = (current_page - 1) * per_page
    page_blocks = blocks[start:start + per_page]
    page_text = f"{title}（第{current_page}/{total_pages}页）\n\n" + "\n\n".join(page_blocks)
    return page_text, current_page, total_pages

def build_pagination_buttons(
    command: str,
    current_page: int,
    total_pages: int,
    extras: list[tuple[str, str]] | None = None,
    max_buttons: int = 4,
) -> dict[str, str]:
    buttons: list[tuple[str, str]] = []
    if current_page > 1:
        buttons.append(("上一页", f"{command} {current_page - 1}"))
    if current_page < total_pages:
        buttons.append(("下一页", f"{command} {current_page + 1}"))

    for label, value in extras or []:
        pair = _normalize_button_pair(label, value)
        if pair:
            buttons.append(pair)

    result = {}
    for index, (label, value) in enumerate(buttons[:max_buttons], 1):
        result[f"k{index}"] = label
        result[f"v{index}"] = value
    return result

async def handle_send(
    bot,
    event,
    msg: str,
    title=None,
    md_type=None,
    k1=None,
    v1=None,
    k2=None,
    v2=None,
    k3=None,
    v3=None,
    k4=None,
    v4=None,
    button_id=None,
    native_markdown: bool = False,
    fallback_msg: str = None,
    keyboard_rows: list[list[tuple[str, str]]] | None = None,
    at_msg: bool = True,
    allow_plain_fallback: bool = True,
):
    """统一消息入口：
    1) 优先MD体系
    2) MD失败自动降级普通消息
    3) 频道只走MD模板，不走原生MD

    allow_plain_fallback:
      - True（默认）：原生 MD 失败时剥语法降级纯文本
      - False：原生 MD 失败抛错/返回 False，不剥 []（图集请用 False）
    """
    if _is_onebot_v11_bot(bot):
        markdown_status = False
    else:
        markdown_status = XiuConfig().markdown_status

    # 强制原生 Markdown：保留 []()、图片等原生语法，不走模板和 optimize_md。
    if native_markdown:
        if markdown_status and _allow_native_markdown(event):
            return await handle_send_native_markdown(
                bot,
                event,
                msg,
                button_id=button_id,
                fallback_msg=fallback_msg,
                keyboard_rows=keyboard_rows,
                at_msg=at_msg,
                allow_plain_fallback=allow_plain_fallback,
            )
        if allow_plain_fallback:
            await handle_send2(bot, event, fallback_msg if fallback_msg is not None else msg)
            return False
        raise RuntimeError("原生 Markdown 不可用（开关关闭或非群/私聊场景）")

    # 开启MD体系
    if markdown_status:
        try:
            # 有 md_type 走 type 风格
            if md_type:
                if _markdown_buttons_enabled() and _allow_native_markdown(event) and not _has_button_id(button_id):
                    await handle_send_markdown_type(
                        bot, event, msg, md_type, k1, v1, k2, v2, k3, v3, k4, v4, button_id=button_id
                    )
                    return

                # 优先模板（频道也支持）
                if XiuConfig().markdown_id2:
                    await handle_send_md_type(bot, event, msg, md_type, k1, v1, k2, v2, k3, v3, k4, v4, button_id=button_id)
                    return
                # 无模板时，只有普通群/私聊允许原生MD
                if _allow_native_markdown(event):
                    await handle_send_markdown_type(bot, event, msg, md_type, k1, v1, k2, v2, k3, v3, k4, v4, button_id=button_id)
                    return
                # 频道无模板 -> 降级普通
                await handle_send2(bot, event, msg)
                return

            # 无 md_type 的普通消息
            if XiuConfig().markdown_id:
                # 模板MD（频道可用）
                await handle_send_md(bot, event, msg, markdown_id=XiuConfig().markdown_id, title=title, button_id=button_id)
                return

            # 无模板时，仅普通群/私聊用原生MD
            if _allow_native_markdown(event):
                await handle_send_markdown(bot, event, msg, title=title, button_id=button_id)
                return

            # 频道无模板 -> 普通消息
            await handle_send2(bot, event, msg)
            return

        except Exception as e:
            logger.warning(f"MD发送失败，降级普通消息: {e}")
            await handle_send2(bot, event, msg)
            return

    # 未开启MD
    is_group = is_group_event(event)
    if XiuConfig().message_optimization:
        msg = optimize_message(msg, is_group)
    await handle_send2(bot, event, msg)

async def handle_send2(bot, event, msg: str):
    """处理文本，根据配置发送文本或者图片消息"""
    if msg == " ":
        return
    is_group = is_group_event(event)
    if XiuConfig().img:
        # 处理昵称为空的情况
        # 使用 event.sender.card 或 event.sender.nickname 来获取昵称
        sender_name = event.sender.card if event.sender.card else event.sender.nickname
        pic_msg = f"@{sender_name}\n{msg}" if sender_name else msg
        pic = await get_msg_pic(pic_msg)
        await _send_event_message(
            bot=bot, event=event, message=MessageSegment.image(bot, pic)
        )
    else:
        if is_group:
            if XiuConfig().at_sender:
                await _send_event_message(
                    bot=bot,
                    event=event,
                    message=MessageSegment.at(bot, event.get_user_id()) + msg,
                )
            else:
                await _send_event_message(bot=bot, event=event, message=msg)
        else:
            await _send_event_message(bot=bot, event=event, message=msg)

def generate_page_param(page_list: list) -> dict:
    buttons, page_tail = _page_action_pairs(page_list)
    values = []

    # 最多取 9 组（18个参数）
    MAX_BUTTON_PAIRS = 9
    display_buttons = buttons[:MAX_BUTTON_PAIRS]

    # 每3对一组
    for group_idx in range(0, len(display_buttons), 3):
        group = display_buttons[group_idx:group_idx+3]

        for j, (text, cmd) in enumerate(group):
            if j == len(group) - 1 and group_idx + 3 >= len(display_buttons):
                status = "end"
                msg2 = "\r"
            else:
                status = "start"
                msg2 = " " if j < 2 else "\r"

            cmd_str = generate_command(text, command=cmd, status=status, msg2=msg2)
            values.append(cmd_str)

    # 永远把页码文字放在最后（即使被截断了也要显示）
    if len(page_list) % 2 == 1:
        values.append(generate_command(page_tail))

    result = {"key": "t2", "values": values}
    
    return result

def _page_action_pairs(page_list: list[str]) -> tuple[list[tuple[str, str]], str]:
    """Drop a next-page action when a numbered list is already on its last page."""
    page_tail = ""
    n = len(page_list)
    if n % 2 == 1:
        page_tail = str(page_list[-1])
        n -= 1

    buttons = [
        (str(page_list[i]), str(page_list[i + 1]))
        for i in range(0, min(n, 18), 2)
    ]
    match = re.fullmatch(r"\s*(\d+)\s*/\s*(\d+)\s*", page_tail)
    if match and int(match.group(1)) >= int(match.group(2)):
        buttons = [pair for pair in buttons if pair[0] not in {"翻页", "下一页"}]
    return buttons, page_tail


def build_native_page_text(page_list: list[str]) -> str:
    # page_list: [k1,v1,k2,v2,...,page_text]
    buttons, page_tail = _page_action_pairs(page_list)
    links = []
    for label, command in buttons:
        encoded = quote(command, safe="")
        links.append(f"[{label}](mqqapi://aio/inlinecmd?command={encoded}&enter=false&reply=false)")

    text = " | ".join(links)
    if page_tail:
        text += f"\r{page_tail}"
    return text

def build_native_page_rows(page_list: list[str]) -> tuple[list[list[tuple[str, str]]], str]:
    buttons, page_tail = _page_action_pairs(page_list)
    return _build_keyboard_rows(buttons), page_tail

def _extract_markdown_keyboard_buttons(md_text: str) -> tuple[str, list[list[tuple[str, str]]]]:
    """
    将 Markdown 中的 QQ inlinecmd 蓝字链接抽取为 keyboard rows。

    只抽取常见的整行按钮区，避免把正文中的说明性链接误移到键盘。
    """
    rows = []
    content_lines = []
    link_re = re.compile(
        r"\[([^\]\r\n]+)\]\(mqqapi://aio/inlinecmd\?command=([^)&\r\n]+)"
        r"(?:&enter=(?:true|false))?(?:&reply=(?:true|false))?\)"
    )

    for line in str(md_text or " ").split("\r"):
        matches = list(link_re.finditer(line))
        if not matches:
            content_lines.append(line)
            continue

        leftover = link_re.sub("", line)
        leftover = leftover.replace("|", "").replace("---", "").strip()
        if leftover:
            content_lines.append(line)
            continue

        row = []
        for match in matches:
            label = match.group(1)
            command = unquote(match.group(2))
            pair = _normalize_button_pair(label, command)
            if pair:
                row.append(pair)
        if row:
            rows.append(row)

    if rows:
        while content_lines and not content_lines[-1].strip():
            content_lines.pop()
        while content_lines and content_lines[-1].strip() == "---":
            content_lines.pop()
            while content_lines and not content_lines[-1].strip():
                content_lines.pop()

    content = "\r".join(content_lines).strip("\r") or " "
    return content, rows

async def _send_markdown_or_keyboard(
    bot,
    event,
    md_text: str,
    *,
    button_id=None,
    rows: list[list[tuple[str, str]]] | None = None,
    fallback_md_text: str | None = None,
    log_prefix: str = "Markdown按钮",
    allow_plain_fallback: bool = True,
):
    rows = [] if _has_button_id(button_id) else (rows or [])
    fallback = fallback_md_text if fallback_md_text is not None else md_text
    await delivery_service.reply_enhanced(
        bot,
        event,
        markdown=md_text or " ",
        fallback_text=strip_md_command_links(fallback or " "),
        keyboard_rows=rows,
        button_id=str(button_id or ""),
        allow_plain_fallback=allow_plain_fallback,
    )

async def handle_send_md(bot, event, msg: str, markdown_id=None, shell=None, title=None, page=None, page_param=None, title_param=None, msg_param=None, button_id=None, at_msg=True):
    """发送md模板消息（频道可用），失败降级普通消息"""
    if not markdown_id:
        if msg:
            await handle_send2(bot, event, msg)
        return

    raw_plain = msg or " "
    if not title:
        title = " "
    if not msg:
        msg = " "
    msg = optimize_md(msg)
    title = optimize_md(title)
    scene = get_chat_scene(event)
    is_normal_group = (scene == "group")  # 仅普通群可@

    open_id = await get_real_id_async(event.get_user_id())
    if not open_id:
        open_id = event.get_user_id()

    if not page:
        if page_param:
            page_param = optimize_md(page_param)
            page = MessageSegment.markdown_param("t2", page_param)
        else:
            page = MessageSegment.markdown_param("t2", " ")
    else:
        page = generate_page_param(page)

    if shell:
        shell_param = MessageSegment.markdown_param("s1", "python\r" + msg)
        msg_param = page
    else:
        shell_param = MessageSegment.markdown_param("s1", " ")
        original_user_id = event.get_user_id()
        if open_id and is_normal_group and XiuConfig().at_sender and at_msg:
            if (target_user_id := get_impersonating_target(original_user_id)) is not None:
                target_user_info = _sql_message().get_user_info_with_id(target_user_id)
                target_user_name = target_user_info['user_name'] if target_user_info else f"QQ:{target_user_id}"
                title = f"<@{open_id}>\r(伪装[{target_user_name}])\r{title}"
            else:
                title = f"<@{open_id}>\r{title}"

    if not title_param:
        title = optimize_md(title)
        title_param = MessageSegment.markdown_param("t1", title)
    if not msg_param:
        msg = optimize_md(msg)
        msg_param = MessageSegment.markdown_param("t2", msg)
    
    param = [title_param, msg_param, shell_param]
    
    try:
        md_msg = MessageSegment.markdown_template(bot, markdown_id, param, button_id)
        await _send_event_message(bot=bot, event=event, message=md_msg)
    except Exception as e:
        logger.warning(f"md模板发送失败，降级普通消息: {e}\n\n内容：{param}")
        await handle_send2(bot, event, raw_plain)

async def handle_send_markdown(
    bot, event, msg: str,
    shell=None, title=None, page=None, page_param=None,
    title_param=None, msg_param=None, button_id=None, keyboard_rows=None, at_msg=True
):
    """发送原生md消息（仅普通群/私聊），失败降级普通消息"""
    if not _allow_native_markdown(event):
        await handle_send2(bot, event, strip_md_command_links(msg or " "))
        return

    raw_plain = strip_md_command_links(msg or " ")
    msg = optimize_md(msg) if msg else " "
    title = optimize_md(title) if title else " "
    page_param = optimize_md(page_param) if page_param else " "

    scene = get_chat_scene(event)
    is_normal_group = (scene == "group")

    open_id = await get_real_id_async(event.get_user_id()) or event.get_user_id()
    original_user_id = event.get_user_id()

    if not title:
        title = " "

    if open_id and is_normal_group and XiuConfig().at_sender and at_msg:
        if (target_user_id := get_impersonating_target(original_user_id)) is not None:
            target_user_info = _sql_message().get_user_info_with_id(target_user_id)
            target_user_name = target_user_info['user_name'] if target_user_info else f"ID:{target_user_id}"
            title = f"<@{open_id}>\r(伪装[{target_user_name}])\r{title}"
        else:
            title = f"<@{open_id}>\r{title}"

    page_rows = []
    page_text = " "
    fallback_page_text = None
    if page:
        if _markdown_buttons_enabled():
            page_rows, page_text = build_native_page_rows(page)
            page_text = page_text or " "
            fallback_page_text = build_native_page_text(page)
        else:
            page_text = build_native_page_text(page)
    elif page_param:
        page_text = page_param

    blocks = []
    if title_param is not None:
        blocks.append(str(title_param))
    elif title and title.strip():
        blocks.append(str(title))

    if shell:
        body = msg_param if msg_param is not None else msg
        body = body if body else " "
        blocks.append(f"\r```python\r{body}\r```\r")
    else:
        body = msg_param if msg_param is not None else msg
        body = body if body else " "
        blocks.append(str(body))

    if page_text.strip():
        blocks.append(str(page_text))

    md_text = "\r\r".join(blocks).rstrip()

    if XiuConfig().message_optimization:
        md_text = optimize_message(md_text, False)
    try:
        rows = keyboard_rows or page_rows
        fallback_md_text = md_text
        if fallback_page_text:
            fallback_blocks = blocks.copy()
            if page_text.strip():
                fallback_blocks[-1] = fallback_page_text
            else:
                fallback_blocks.append(fallback_page_text)
            fallback_md_text = "\r\r".join(fallback_blocks).rstrip()
            if XiuConfig().message_optimization:
                fallback_md_text = optimize_message(fallback_md_text, False)
        if _markdown_buttons_enabled():
            extracted_text, extracted_rows = _extract_markdown_keyboard_buttons(md_text)
            md_text = extracted_text
            if extracted_rows and not rows:
                rows = extracted_rows

        await _send_markdown_or_keyboard(
            bot,
            event,
            md_text,
            button_id=button_id,
            rows=rows,
            fallback_md_text=fallback_md_text,
            log_prefix="原生md按钮",
        )
    except Exception as e:
        logger.warning(f"原生md发送失败，降级普通消息: {e}")
        await handle_send2(bot, event, raw_plain)


async def handle_send_native_markdown(
    bot,
    event,
    msg: str,
    button_id=None,
    fallback_msg: str = None,
    keyboard_rows: list[list[tuple[str, str]]] | None = None,
    at_msg: bool = True,
    allow_plain_fallback: bool = True,
) -> bool:
    """
    发送原生 Markdown。

    与 handle_send_markdown 不同，这里不会调用 optimize_md，
    避免破坏 [文本](链接)、图片等原生 Markdown 语法。

    返回 True 表示原生 MD 段已成功发出；False 表示已/将降级。
    allow_plain_fallback=False 时失败抛错，不剥 [] 发纯文本。
    """
    raw_plain = strip_md_command_links(fallback_msg if fallback_msg is not None else (msg or " "))
    if not _allow_native_markdown(event):
        if allow_plain_fallback:
            await handle_send2(bot, event, raw_plain)
            return False
        raise RuntimeError("当前场景不允许原生 Markdown")

    md_text = str(msg) if msg else " "
    # 原生 MD 不走 optimize_md，这里单独做展示优化
    md_text = enhance_markdown_display(md_text)
    md_text = md_text.replace("\n", "\r")

    scene = get_chat_scene(event)
    is_normal_group = (scene == "group")
    open_id = await get_real_id_async(event.get_user_id()) or event.get_user_id()
    original_user_id = event.get_user_id()

    if open_id and is_normal_group and XiuConfig().at_sender and at_msg:
        if (target_user_id := get_impersonating_target(original_user_id)) is not None:
            target_user_info = _sql_message().get_user_info_with_id(target_user_id)
            target_user_name = target_user_info['user_name'] if target_user_info else f"QQ:{target_user_id}"
            md_text = f"<@{open_id}>\r(伪装[{target_user_name}])\r{md_text}"
        else:
            md_text = f"<@{open_id}>\r{md_text}"

    if XiuConfig().message_optimization:
        md_text = optimize_message(md_text, False)

    try:
        rows = keyboard_rows or []
        fallback_md_text = md_text
        if _markdown_buttons_enabled():
            extracted_text, extracted_rows = _extract_markdown_keyboard_buttons(md_text)
            md_text = extracted_text
            if extracted_rows and not rows:
                rows = extracted_rows

        await _send_markdown_or_keyboard(
            bot,
            event,
            md_text,
            button_id=button_id,
            rows=rows,
            fallback_md_text=fallback_md_text,
            log_prefix="原生Markdown按钮",
            allow_plain_fallback=allow_plain_fallback,
        )
        return True
    except Exception as e:
        logger.warning(f"原生 Markdown 发送失败: {e}")
        if not allow_plain_fallback:
            raise
        await handle_send2(bot, event, raw_plain)
        return False


async def send_help_message(
    bot,
    event,
    msg: str,
    k1=None,
    v1=None,
    k2=None,
    v2=None,
    k3=None,
    v3=None,
    k4=None,
    v4=None,
    button_id=None,
    at_msg: bool = True,
    **_,
):
    """发送帮助文本：Markdown 开启时自动生成蓝字命令，关闭时保持纯文本。"""
    buttons = ((k1, v1), (k2, v2), (k3, v3), (k4, v4))
    has_button_id = _has_button_id(button_id)
    md_msg, fallback_msg, cached_rows = _cached_help_message_payload(str(msg or " "), buttons, has_button_id)
    rows = [list(row) for row in cached_rows] if _markdown_buttons_enabled() and not has_button_id else None
    await handle_send(
        bot,
        event,
        md_msg,
        native_markdown=True,
        fallback_msg=fallback_msg,
        button_id=button_id,
        keyboard_rows=rows,
        at_msg=at_msg,
    )


@lru_cache(maxsize=512)
def _cached_help_message_payload(
    msg: str,
    buttons: tuple[tuple[Any, Any], ...],
    has_button_id: bool,
) -> tuple[str, str, list[list[tuple[str, str]]]]:
    """缓存静态帮助文本的 Markdown 化、降级文本和按钮行。"""
    md_msg = build_help_native_markdown(msg, list(buttons), append_buttons=not has_button_id)
    fallback_msg = strip_md_command_links(msg)
    rows = _build_keyboard_rows(list(buttons)) if not has_button_id else []
    return md_msg, fallback_msg, rows


def check_user_md_type(md_type, event):
    original_user_id = event.get_user_id()
    user_id_to_check = original_user_id
    if (impersonated_id := get_impersonating_target(original_user_id)) is not None:
        user_id_to_check = impersonated_id
        logger.warning(f"用户 {original_user_id} 正在伪装 {user_id_to_check}")

    md_type = int(md_type)
    user_cd_message = _sql_message().get_user_cd(user_id_to_check)
    if user_cd_message is None:
        user_type = 0
    else:
        user_type = int(user_cd_message["type"])
    
    k1, v1 = " ", " "
    if user_type == 0 or md_type == user_type:
        k1 = "信息"
        v1 = "我的修仙信息"
    elif user_type == 1:
        k1 = "出关"
        v1 = "出关"
    elif user_type == 2:
        k1 = "悬赏令结算"
        v1 = "悬赏令结算"
    elif user_type == 3:
        k1 = "秘境结算"
        v1 = "秘境结算"
    elif user_type == 4:
        k1 = "虚神界出关"
        v1 = "虚神界出关"
    elif user_type == 5:
        k1 = "重置修炼状态"
        v1 = "重置修炼状态"
    
    return k1, v1

async def handle_send_md_type(bot, event, msg: str, md_type, k1, v1, k2, v2, k3, v3, k4, v4, button_id=None):
    """
    发送md模板消息（type）（频道可用），失败降级普通消息
    """
    raw_plain = msg or " "

    k2 = k2 if k2 is not None else "帮助"
    v2 = v2 if v2 is not None else "修仙帮助"
    k3 = k3 if k3 is not None else "存档"
    v3 = v3 if v3 is not None else "我的修仙信息"

    if md_type in ["0", "1", "2", "3", "4", "5"]:
        _k1, _v1 = check_user_md_type(md_type, event)
        k1 = k1 if k1 is not None and k1 != " " else _k1
        v1 = v1 if v1 is not None and v1 != " " else _v1
    elif md_type == "我要修仙":
        k1 = "我要修仙"
        v1 = "我要修仙"
        k2 = "帮助"
        v2 = "修仙帮助"
        k3 = "官群"
        v3 = f"{XiuConfig().qqq}"

    scene = get_chat_scene(event)
    is_normal_group = (scene == "group")
    open_id = await get_real_id_async(event.get_user_id()) or event.get_user_id()

    original_user_id = event.get_user_id()
    if open_id and is_normal_group and XiuConfig().at_sender:
        if (target_user_id := get_impersonating_target(original_user_id)) is not None:
            target_user_info = _sql_message().get_user_info_with_id(target_user_id)
            target_user_name = target_user_info['user_name'] if target_user_info else f"QQ:{target_user_id}"
            msg = f"<@{open_id}>\r(伪装[{target_user_name}])\r{msg}"
        else:
            msg = f"<@{open_id}>\r{msg}"

    if XiuConfig().message_optimization:
        msg = optimize_message(msg, False)

    if not msg:
        msg = " "
    msg = optimize_md(msg)
    param = [
        MessageSegment.markdown_param("t1", msg + '\r\r---\r\r'),
        MessageSegment.markdown_param("button_text_1", v1),
        MessageSegment.markdown_param("button_show_1", k1),
        MessageSegment.markdown_param("button_text_2", v2),
        MessageSegment.markdown_param("button_show_2", k2),
        MessageSegment.markdown_param("button_text_3", v3),
        MessageSegment.markdown_param("button_show_3", k3),
    ]

    if k4 and v4:
        param = [
            MessageSegment.markdown_param("t1", msg + '\r\r---\r\r'),
            MessageSegment.markdown_param("button_text_1", v1),
            MessageSegment.markdown_param("button_show_1", k1),
            MessageSegment.markdown_param("button_text_2", v2),
            MessageSegment.markdown_param("button_show_2", k2),
            MessageSegment.markdown_param("button_text_3", v3),
            {"key": "button_show_3",
             "values": [f"{k3}\" reference=\"false\" />\r<qqbot-cmd-input text=\"{v4}\" show=\"{k4}"]}
        ]

    try:
        md_msg = MessageSegment.markdown_template(bot, XiuConfig().markdown_id2, param, button_id)
        await _send_event_message(bot=bot, event=event, message=md_msg)
    except Exception as e:
        logger.warning(f"md模板(type)发送失败，降级普通消息: {e}")
        await handle_send2(bot, event, raw_plain)

async def handle_send_markdown_type(bot, event, msg: str, md_type, k1, v1, k2, v2, k3, v3, k4, v4, button_id=None):
    """
    发送原生md(type)（仅普通群/私聊），失败降级普通消息
    """
    if not _allow_native_markdown(event):
        await handle_send2(bot, event, msg or " ")
        return

    raw_plain = msg or " "

    k2 = k2 if k2 is not None else "帮助"
    v2 = v2 if v2 is not None else "修仙帮助"
    k3 = k3 if k3 is not None else "存档"
    v3 = v3 if v3 is not None else "我的修仙信息"

    if md_type in ["0", "1", "2", "3", "4", "5"]:
        _k1, _v1 = check_user_md_type(md_type, event)
        k1 = k1 if k1 is not None and k1 != " " else _k1
        v1 = v1 if v1 is not None and v1 != " " else _v1
    elif md_type == "我要修仙":
        k1 = "我要修仙"
        v1 = "我要修仙"
        k2 = "帮助"
        v2 = "修仙帮助"
        k3 = "官群"
        v3 = f"{XiuConfig().qqq}"

    scene = get_chat_scene(event)
    is_normal_group = (scene == "group")
    open_id = await get_real_id_async(event.get_user_id()) or event.get_user_id()
    original_user_id = event.get_user_id()

    if open_id and is_normal_group and XiuConfig().at_sender:
        if (target_user_id := get_impersonating_target(original_user_id)) is not None:
            target_user_info = _sql_message().get_user_info_with_id(target_user_id)
            target_user_name = target_user_info['user_name'] if target_user_info else f"QQ:{target_user_id}"
            msg = f"<@{open_id}>\r(伪装[{target_user_name}])\r{msg}"
        else:
            msg = f"<@{open_id}>\r{msg}"

    if XiuConfig().message_optimization:
        msg = optimize_message(msg, False)

    msg = optimize_md(msg)

    md_text = f"{msg}\r\r---\r\r[{k1}](mqqapi://aio/inlinecmd?command={v1}&enter=false&reply=false) | [{k2}](mqqapi://aio/inlinecmd?command={v2}&enter=false&reply=false) | [{k3}](mqqapi://aio/inlinecmd?command={v3}&enter=false&reply=false)"
    if k4 and v4:
        md_text = f"{msg}\r\r---\r\r[{k1}](mqqapi://aio/inlinecmd?command={v1}&enter=false&reply=false) | [{k2}](mqqapi://aio/inlinecmd?command={v2}&enter=false&reply=false) | [{k3}](mqqapi://aio/inlinecmd?command={v3}&enter=false&reply=false) | [{k4}](mqqapi://aio/inlinecmd?command={v4}&enter=false&reply=false)"
    if _has_button_id(button_id):
        md_text = msg

    try:
        rows = []
        fallback_md_text = md_text
        if _markdown_buttons_enabled():
            extracted_text, extracted_rows = _extract_markdown_keyboard_buttons(md_text)
            md_text = extracted_text
            rows = extracted_rows

        await _send_markdown_or_keyboard(
            bot,
            event,
            md_text,
            button_id=button_id,
            rows=rows,
            fallback_md_text=fallback_md_text,
            log_prefix="原生md(type)按钮",
        )
    except Exception as e:
        logger.warning(f"原生md(type)发送失败，降级普通消息: {e}")
        await handle_send2(bot, event, raw_plain)


async def handle_pic_send(bot, event, imgpath: Union[str, Path, BytesIO, Image.Image] = None):
    """
    图片发送函数
    """
    try:
        seg = MessageSegment.image(bot, imgpath)
        await _send_event_message(bot=bot, event=event, message=seg)

    except Exception as e:
        logger.error(f"发送图片失败: {e}")
        await _send_event_message(bot=bot, event=event, message=f"发送图片失败: {e}")


async def handle_pic_msg_send(
    bot,
    event,
    imgpath: Union[str, Path, BytesIO, Image.Image] = None,
    text: str = None,
):
    """
    增强版图片发送处理器，支持图文混合发送

    参数:
        bot: 机器人实例
        event: 事件对象
        imgpath: 图片路径/对象，支持以下类型:
            - str: 图片文件路径 或 图片URL
            - Path: 图片Path对象
            - BytesIO: 内存中的图片数据
            - Image.Image: PIL图片对象
            - None: 仅发送文字
        text: 要发送的文字内容(可选)
    """
    try:
        message_parts = []

        # 先处理文本
        if text:
            original_user_id = event.get_user_id()
            if (target_user_id := get_impersonating_target(original_user_id)) is not None:
                target_user_info = _sql_message().get_user_info_with_id(target_user_id)
                target_user_name = (
                    target_user_info["user_name"]
                    if target_user_info
                    else f"QQ:{target_user_id}"
                )
                text = f"(伪装[{target_user_name}])\n{text}"

            message_parts.append(MessageSegment.text(bot, "\n" + text))

        # 再处理图片（交给适配层自动判断 URL / 本地）
        if imgpath is not None:
            # PIL 图片先转 bytes，其他类型直接交给 CompatMessageSegment
            if isinstance(imgpath, Image.Image):
                img_buf = BytesIO()
                imgpath.save(img_buf, format="PNG")
                img_buf.seek(0)
                image_input = img_buf
            else:
                image_input = imgpath

            message_parts.append(MessageSegment.image(bot, image_input))

        # 都没有就不发
        if not message_parts:
            return

        # 图文一起发（MessageSegment 支持相加）
        msg = message_parts[0]
        is_group = is_group_event(event)
        if XiuConfig().message_optimization:
            msg = optimize_message(msg, is_group)
        for part in message_parts[1:]:
            msg = msg + part
        if is_group:
            if XiuConfig().at_sender:
                await _send_event_message(
                    bot=bot,
                    event=event,
                    message=MessageSegment.at(bot, event.get_user_id()) + msg,
                )
            else:
                await _send_event_message(bot=bot, event=event, message=msg)
        else:
            await _send_event_message(bot=bot, event=event, message=msg)

    except Exception as e:
        logger.error(f"发送图文消息失败: {e}")
        await _send_event_message(bot=bot, event=event, message=f"发送消息失败: {e}")

def log_message(user_id: str, msg: str):
    """
    记录用户日志
    
    参数:
        user_id: 用户ID
        msg: 要记录的日志消息
    """
    clean_old_logs()
    try:
        original_user_id = user_id
        if (impersonated_id := get_impersonating_target(original_user_id)) is not None:
            user_id = impersonated_id
            logger.warning(f"用户 {original_user_id} 正在伪装 {user_id}")
        # 确保用户文件夹存在
        user_dir = PLAYERSDATA / str(user_id)
        if not user_dir.exists():
            os.makedirs(user_dir)
        
        # 创建logs文件夹
        logs_dir = user_dir / "logs"
        if not logs_dir.exists():
            os.makedirs(logs_dir)
        
        # 获取当前日期(格式: 年月日，如250820)
        today = datetime.now().strftime("%y%m%d")
        log_file = logs_dir / f"{today}.log"
        
        # 准备日志数据
        log_data = {
            "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "message": msg
        }
        
        # 如果文件不存在，创建新文件并写入第一条日志
        if not log_file.exists():
            logs = [log_data]
            with open(log_file, "w", encoding="utf-8") as f:
                json.dump(logs, f, ensure_ascii=False, indent=4)
        else:
            # 读取现有日志，将新日志添加到开头
            with open(log_file, "r", encoding="utf-8") as f:
                existing_logs = json.load(f)
            
            existing_logs.insert(0, log_data)
            
            # 写入更新后的日志
            with open(log_file, "w", encoding="utf-8") as f:
                json.dump(existing_logs, f, ensure_ascii=False, indent=4)
                
    except Exception as e:
        logger.error(f"记录日志失败: {e}")

def get_logs(user_id: str, date_str: str = None, page: int = 1, per_page: int = 10) -> dict:
    """
    获取用户日志（增强版）- 支持自动查找最近日志和智能分页
    
    参数:
        user_id: 用户ID
        date_str: 日期字符串(格式: 年月日，如250820)，不传则自动查找最近有日志的日期
        page: 当前页码，默认为1，超出范围自动调整为最后一页
        per_page: 每页显示的日志数量，默认为10
        
    返回:
        增强后的日志信息字典
    """
    def find_recent_log_date(user_id_for_log):
        """查找用户最近有日志记录的日期"""
        try:
            logs_dir = PLAYERSDATA / str(user_id_for_log) / "logs"
            if not logs_dir.exists():
                return None
                
            # 获取所有日志文件并按日期排序（最新的在前）
            log_files = sorted(logs_dir.glob("*.log"), key=lambda x: x.stem, reverse=True)
            return log_files[0].stem if log_files else None
        except Exception:
            return None
    
    try:
        original_user_id = user_id
        user_id_for_log_query = original_user_id
        if (impersonated_id := get_impersonating_target(original_user_id)) is not None:
            user_id_for_log_query = impersonated_id
            logger.warning(f"用户 {original_user_id} 正在伪装 {user_id_for_log_query}")

        # 确定日期：优先使用指定日期，否则查找最近有日志的日期
        target_date = date_str
        if target_date is None:
            target_date = find_recent_log_date(user_id_for_log_query)
            if target_date is None:
                return {
                    "logs": [],
                    "total": 0,
                    "total_pages": 0,
                    "current_page": 1,
                    "message": "暂无任何日志记录",
                    "available_dates": []
                }
        
        # 验证日期格式
        if target_date:
            try:
                datetime.strptime(target_date, "%y%m%d")
            except ValueError:
                return {
                    "logs": [],
                    "total": 0,
                    "total_pages": 0,
                    "current_page": page,
                    "error": "日期格式错误，请使用6位数字格式(yymmdd)，例如250822表示2025年8月22日"
                }
        
        # 构建日志文件路径
        log_file = PLAYERSDATA / str(user_id_for_log_query) / "logs" / f"{target_date}.log"
        
        # 如果指定日期的文件不存在，尝试查找可用的日志日期
        if not log_file.exists():
            available_dates = []
            logs_dir = PLAYERSDATA / str(user_id_for_log_query) / "logs"
            if logs_dir.exists():
                available_dates = sorted([f.stem for f in logs_dir.glob("*.log")], reverse=True)
            
            if available_dates:
                # 自动使用最近的可用日期
                recent_date = available_dates[0]
                log_file = PLAYERSDATA / str(user_id_for_log_query) / "logs" / f"{recent_date}.log"
                if log_file.exists():
                    target_date = recent_date
                    date_str = None
                else:
                    return {
                        "logs": [],
                        "total": 0,
                        "total_pages": 0,
                        "current_page": 1,
                        "message": f"指定日期{target_date}无日志，发现以下可用日期：{', '.join(available_dates[:5])}",
                        "available_dates": available_dates
                    }
            else:
                return {
                    "logs": [],
                    "total": 0,
                    "total_pages": 0,
                    "current_page": 1,
                    "message": "暂无任何日志记录",
                    "available_dates": []
                }
        
        # 读取日志文件
        with open(log_file, "r", encoding="utf-8") as f:
            all_logs = json.load(f)
        
        total_logs = len(all_logs)
        total_pages = max(1, (total_logs + per_page - 1) // per_page)
        
        # 智能页码调整：超出范围自动跳到最后一页
        adjusted_page = page
        if page < 1:
            adjusted_page = 1
        elif page > total_pages:
            adjusted_page = total_pages
        
        # 计算分页范围
        start_index = (adjusted_page - 1) * per_page
        end_index = start_index + per_page
        paged_logs = all_logs[start_index:end_index]
        
        # 获取所有可用日期（用于前端显示）
        available_dates = []
        logs_dir = PLAYERSDATA / str(user_id_for_log_query) / "logs"
        if logs_dir.exists():
            available_dates = sorted([f.stem for f in logs_dir.glob("*.log")], reverse=True)
        
        result = {
            "logs": paged_logs,
            "total": total_logs,
            "total_pages": total_pages,
            "current_page": adjusted_page,
            "date": target_date,
            "available_dates": available_dates
        }
        
        # 添加提示信息
        if adjusted_page != page:
            result["page_adjusted"] = f"页码已从{page}自动调整为{adjusted_page}"
        
        if date_str is None and target_date != datetime.now().strftime("%y%m%d"):
            result["date_auto_selected"] = f"已自动选择最近日志日期：{target_date}"
        
        return result
        
    except Exception as e:
        logger.error(f"获取日志失败: {e}")
        return {
            "logs": [],
            "total": 0,
            "total_pages": 0,
            "current_page": page,
            "error": f"获取日志失败: {str(e)}"
        }

def clean_old_logs(keep_days=10, *, players_dir=None):
    """
    清理旧日志文件，保留指定天数内的日志
    """
    try:
        current_time = datetime.now()
        log_root = Path(players_dir) if players_dir is not None else PLAYERSDATA
        log_dirs = log_root.rglob("*/logs")

        for log_dir in log_dirs:
            log_files = list(log_dir.glob("*.log"))
            for log_file in log_files:
                try:
                    # 从文件名中提取日期
                    date_str = log_file.stem
                    if len(date_str) != 6:
                        logger.warning(f"日志文件名格式不正确，跳过: {log_file.name}")
                        continue
                    file_date = datetime.strptime(date_str, "%y%m%d")
                    
                    # 计算文件的年龄
                    age_days = (current_time - file_date).days
                    if age_days > keep_days:
                        log_file.unlink()
                        logger.info(f"清理旧日志: {log_file.name} (已保存 {age_days} 天)")
                except ValueError:
                    # 如果文件名格式不匹配，跳过这个文件
                    logger.warning(f"日志文件名格式不正确，跳过: {log_file.name}")
                except Exception as e:
                    logger.error(f"删除日志文件 {log_file.name} 时出错: {e}")
    except Exception as e:
        logger.error(f"清理旧日志时出错: {e}")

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
