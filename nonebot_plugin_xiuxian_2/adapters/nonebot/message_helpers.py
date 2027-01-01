import asyncio
import datetime
import json
import math
import re
from functools import lru_cache
from nonebot.log import logger
from io import BytesIO
from pathlib import Path
from datetime import datetime
from typing import List, Union, Any, TypeVar
from .event_bridge import Bot, Message, GroupMessageEvent, is_group_event, get_chat_scene, MessageSegment
from ...infrastructure.messaging.delivery_exports import delivery_service
from .delivery_errors import is_qq_bot_not_group_member
from PIL import Image
from ...infrastructure.config.main import XiuConfig
from .markdown import generate_command, strip_md_command_links, enhance_markdown_display, build_help_native_markdown
from ...infrastructure.http.external_api import get_real_id_async
from nonebot.internal.adapter import Message
from urllib.parse import quote, unquote
from .player_checks import (_player_activity, _player_activity_application, _player_attribute_application, _player_attributes, _player_avatar, _player_avatar_application, _player_profile, _player_profile_application, _player_stamina, _player_stamina_application, check_user, check_user_type, configure_player_activity_application, configure_player_attribute_application, configure_player_avatar_application, configure_player_profile_application, configure_player_stamina_application, consume_player_stamina, get_active_user_id, get_last_check_info_time, get_player_attributes, get_target_profile, get_user_display_profiles_by_ids, get_user_profile, get_user_profile_by_name, recover_player_stamina, restore_player_stamina, search_users, update_last_check_info_time)
from ...core.number_format import (format_number, number_to)
from ...features.admin.impersonation_state import (_impersonating_users, get_impersonating_target, impersonation_application)
from ...features.info.statistics_service import (get_statistics_data, update_statistics_value, update_statistics_values)
from ...infrastructure.database.player_data_access import (_LazyPlayerDataManager, _player_data_manager, _player_data_manager_instance, _sql_message, _sql_message_instance, invalidate_player_data_cache, player_data_manager)
from ...infrastructure.messaging.text_image import (Txt2Img, _draw_rectangle_border, boss_img_path, get_msg_pic)
from ...infrastructure.observability.player_logs import (PLAYERSDATA, clean_old_logs, get_logs, log_message)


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

async def send_msg_handler(bot, event, *args, title=None, page=None, page_param=None, button_id=None, max_messages=None):
    """
    统一消息发送处理器
    :param bot: 机器人实例
    :param event: 事件对象
    :param args:
        - (name, uin, msgs) 或
        - ([forward_nodes],)
    :param title: 标题
    :param page/page_param: 分页参数
    :param max_messages: 主代理限流；模式 1/2/4 分片循环最多发送前 N 片，None/负数不限制，0 不发分片
    """
    is_group = is_group_event(event)
    scene = get_chat_scene(event)  # group/private/channel_group/channel_private
    MAX_LEN = 3800
    if _send_msg_handler_empty_input(args):
        return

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
        if not msg or not msg.strip():
            return
        if await _send_msg_handler_mode1_fragments(
            bot, event, args, is_group, title, page, page_param, button_id, max_messages
        ):
            return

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
        # 纯文本回退前把蓝字语法降级掉，删空的内容按「空白不发」丢弃
        msg = _send_msg_handler_plain_text(msg)
        if not msg.strip():
            return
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
            for messages in _send_msg_handler_limit(split_to_groups(args[0]), max_messages):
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
            if not args[0]:
                return
            merged_contents = [msg["data"]["content"] for msg in args[0]]
            merged_content = "\n\n".join(merged_contents)
            first_msg = args[0][0] if args[0] else None
            name = first_msg["data"]["name"] if first_msg else "系统"
            uin = first_msg["data"]["uin"] if first_msg else int(bot.self_id)
        else:
            raise ValueError("参数数量或类型不匹配")

        if not str(merged_content).strip():
            return
        if XiuConfig().message_optimization:
            merged_content = optimize_message(merged_content, is_group)
        if merged_content.startswith('\n'):
            merged_content = merged_content[1:]

        if not merged_content.strip():
            return
        forward_fragments = _send_msg_handler_forward_fragments(args, merged_content, 3500, 25, is_group)
        for index, chunk in enumerate(_send_msg_handler_limit(forward_fragments, max_messages)):
            if index:
                await asyncio.sleep(0.2)
            messages = [{"type": "node", "data": {"name": name, "uin": uin, "content": chunk}}]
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
                if is_qq_bot_not_group_member(e):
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
        if is_qq_bot_not_group_member(e):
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
    # Keep inline Markdown links in ordinary native Markdown messages. The
    # legacy optimizer strips square brackets and breaks mqqapi inlinecmd
    # links into visible raw URLs (the type-style path has the same guard).
    if msg:
        msg = optimize_message(msg, False) if XiuConfig().message_optimization else str(msg).replace("\n", "\r")
    else:
        msg = " "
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
        # Keep Markdown links in the body intact. ``optimize_md`` is a
        # legacy template sanitizer which strips square brackets; applying it
        # here turns ``[节点](mqqapi://...)`` into visible raw URLs in QQ.
        msg = optimize_message(msg, False)
    else:
        msg = str(msg or " ")
        msg = msg.replace("\n", "\r")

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


def _send_msg_handler_empty_input(args) -> bool:
    """战报为空时直接早退，避免发送空文本或空节点。"""
    if not args:
        return True
    if len(args) == 1 and isinstance(args[0], (list, tuple)) and not args[0]:
        return True
    if len(args) == 3 and isinstance(args[2], (list, tuple)) and not args[2]:
        return True
    return False


def _send_msg_handler_text_chunks(text: str, max_chars: int = 3500) -> list[str]:
    """把长文本按字符数切块，优先在换行处断开且绝不产生空白块。"""
    text = str(text or "")
    if not text.strip():
        return []
    chunks = []
    start = 0
    total = len(text)
    while start < total:
        end = min(start + max_chars, total)
        if end < total:
            break_at = text.rfind("\n", start + max_chars // 2, end)
            if break_at > start:
                end = break_at
        piece = text[start:end].strip()
        if piece:
            chunks.append(piece)
        start = end
        while start < total and text[start] in "\r\n ":
            start += 1
    return chunks


def _send_msg_handler_node_text_chunks(args, max_chars: int = 3500, max_nodes: int = 25, title=None) -> list[str]:
    """把战报节点按「字符 ≤max_chars（含标题与节点分隔符）+ 源节点 ≤max_nodes」聚合为纯文本分片。"""
    if len(args) == 1 and isinstance(args[0], (list, tuple)):
        items = [str(m.get("data", {}).get("content", "")) for m in args[0]]
        sep = "\n\n"
    elif len(args) == 3:
        items = [str(m) for m in args[2]]
        sep = "\n"
    else:
        return _send_msg_handler_text_chunks(_send_msg_handler_plain_text("\n\n".join(str(a) for a in args)), max_chars)

    # 标题会被拼在第 1 片最前面（见 _send_msg_handler_plain_chunks），所以首片预算先扣掉标题长度，
    # 否则「正文刚好打满 3500 + 标题」这种纯文本回退会超上限。标题自身异常长时最多只扣一半预算，
    # 避免把整篇战报炸成成千上万个 1 字符分片去刷接口。
    prefix_len = min(len(str(title or "")), max_chars // 2)
    first_budget = max(max_chars - prefix_len, 1)

    chunks: list[str] = []
    current: list[str] = []
    current_len = 0

    def flush():
        nonlocal current, current_len
        if current:
            text = sep.join(current).strip()
            if text:
                chunks.append(text)
        current, current_len = [], 0

    for item in items:
        pieces = _send_msg_handler_text_chunks(_send_msg_handler_plain_text(item), first_budget)
        for piece in pieces:
            limit_chars = first_budget if not chunks else max_chars
            if current and (len(current) >= max_nodes or current_len + len(sep) + len(piece) > limit_chars):
                flush()
            current.append(piece)
            current_len += len(piece) if current_len == 0 else len(sep) + len(piece)
    flush()
    return chunks


async def _send_msg_handler_plain_chunks(bot, event, chunks, is_group: bool, title, reference_reply: bool) -> None:
    """分片发送长文本（用于模式 1），避免 MD 单条超长并保持纯文本可读。"""
    total = len(chunks)
    for index, chunk in enumerate(chunks, start=1):
        if index > 1:
            await asyncio.sleep(0.2)
        piece = f"{title}{chunk}" if (title and index == 1) else chunk
        if XiuConfig().message_optimization and not reference_reply:
            piece = optimize_message(piece, is_group)
        await handle_send2(bot, event, piece)


# 蓝字语法被截断时也可能只剩裸串（"mqqapi://aio/inlinecmd?command=…"），所以裸链接一并清掉
_BARE_INLINE_CMD_RE = re.compile(r"mqqapi://[^\s)\]]+")


def _send_msg_handler_plain_text(text) -> str:
    """纯文本或转发节点发送前，把 QQ 蓝字语法降级成可读标签（AGENTS.override 红线：不泄漏 mqqapi://）。

    同时覆盖 ``[标签](mqqapi://...)`` 与裸 ``mqqapi://`` 两种写法；降级后只剩空白的内容返回空串，
    由调用方按「空白不发」丢弃，不会发出空白消息。
    """
    content = str(text or "")
    if "mqqapi://" not in content:
        return content
    content = strip_md_command_links(content)
    content = _BARE_INLINE_CMD_RE.sub("", content)
    if "mqqapi://" in content:
        content = content.replace("mqqapi://", "")
    return content if content.strip() else ""


def _send_msg_handler_limit(items, max_messages) -> list:
    """主代理限流：正整数只发前 N 片，0 一片都不发，None 或负数保持现有全量发送行为。"""
    chunks = list(items)
    if max_messages is None or isinstance(max_messages, bool):
        return chunks
    try:
        cap = int(max_messages)
    except (TypeError, ValueError):
        return chunks
    if cap < 0 or len(chunks) <= cap:
        return chunks
    logger.warning(f"send_msg_handler: 战报共 {len(chunks)} 片，max_messages={cap}，只发送前 {cap} 片")
    return chunks[:cap]


def _send_msg_handler_is_pagination_menu(page, page_param, button_id) -> bool:
    """普通分页菜单的页码与按钮靠 MD 模板渲染，不能套用战报分片，否则按钮会被整条丢掉。"""
    if page is not None:
        return True
    if str(page_param or "").strip():
        return True
    return _has_button_id(button_id)


async def _send_msg_handler_mode1_fragments(bot, event, args, is_group, title, page, page_param, button_id, max_messages) -> bool:
    """模式 1 的战报分片发送；返回 True 表示本轮已按分片处理完（含被限流后一片都不发）。

    普通分页菜单的页码与按钮由 MD/模板渲染，标题在那里是独立字段，所以正文没超出单条预算时
    原样交回 MD 路径；只有正文本身也超预算的菜单才退回分片纯文本保底送达（不受 max_messages 影响，
    菜单不是战报）。战报按「字符 ≤3500（含标题与分隔符）+ 源节点 ≤25」双限分片。
    """
    is_menu = _send_msg_handler_is_pagination_menu(page, page_param, button_id)
    if is_menu and len(_send_msg_handler_node_text_chunks(args, 3500, 25)) <= 1:
        return False
    chunks = _send_msg_handler_node_text_chunks(args, 3500, 25, title=title)
    limited = chunks if is_menu else _send_msg_handler_limit(chunks, max_messages)
    if len(chunks) <= 1 and len(limited) == len(chunks):
        return False  # 未超双限也没被限流：保留原有 MD/模板与纯文本回退路径
    await _send_msg_handler_plain_chunks(
        bot, event, limited, is_group, title, _should_reference_reply(bot, event)
    )
    return True


def _send_msg_handler_forward_contents(args):
    """还原模式 4 的源节点正文与合并分隔符；入参形状不认识时返回 None，交回整段字符切分。"""
    if len(args) == 1 and isinstance(args[0], (list, tuple)):
        contents = []
        for item in args[0]:
            if not isinstance(item, dict) or "content" not in (item.get("data") or {}):
                return None
            contents.append(str(item["data"]["content"]))
        return contents, "\n\n"
    if len(args) == 3 and isinstance(args[2], (list, tuple)):
        return [str(m) for m in args[2]], "\n"
    return None


def _send_msg_handler_forward_fragments(args, merged_content, max_chars: int = 3500, max_nodes: int = 25, is_group: bool = False) -> list[str]:
    """模式 4：按「字符 ≤max_chars（含节点分隔符）+ 源节点 ≤max_nodes」把战报节点合并成分片正文。

    超长单节点继续按字符切分且不丢字；空白分片直接丢弃（空白不发）；源节点结构还原不了时退回
    merged_content 的整段切分，保证纯文本回退仍然可用；转发节点是纯文本，蓝字语法在这里先降级。
    """
    parsed = _send_msg_handler_forward_contents(args)
    if parsed is None:
        return _send_msg_handler_text_chunks(_send_msg_handler_plain_text(merged_content), max_chars)

    contents, sep = parsed
    chunks: list[str] = []
    current: list[str] = []
    current_len = 0
    node_count = 0

    def flush():
        nonlocal current, current_len, node_count
        if current:
            text = sep.join(current).strip()
            if text:
                chunks.append(text)
        current, current_len, node_count = [], 0, 0

    for content in contents:
        if XiuConfig().message_optimization:
            content = optimize_message(content, is_group)
        pieces = _send_msg_handler_text_chunks(_send_msg_handler_plain_text(content), max_chars)
        for piece in pieces:
            if current and (node_count >= max_nodes or current_len + len(sep) + len(piece) > max_chars):
                flush()
            current.append(piece)
            current_len += len(piece) if current_len == 0 else len(sep) + len(piece)
            node_count += 1
    flush()
    return chunks
