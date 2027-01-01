from ..command import *
from .....adapters.nonebot.framework import Command
from ...music_sources import MusicSourceError
from ...music_application import music_selection_command, parse_music_selection
from .music_utils import (
    build_song_list_page_text,
    build_music_selection_scope,
    send_song_rich,
    get_platform_display_name,
)

music_search_cmd = on_command(
    "点歌",
    aliases={
        "QQ点歌", "网易点歌", "网易云点歌", "酷我点歌",
        "百度点歌", "一听点歌", "咪咕点歌", "荔枝点歌", "蜻蜓点歌",
        "喜马点歌", "5sing原创", "5sing翻唱", "全民K歌"
    },
    priority=5,
    block=True
)

music_select_cmd = on_command(
    "选歌",
    aliases={"播放歌曲", "点歌选择"},
    priority=5,
    block=True
)

music_config_cmd = on_command(
    "点歌配置",
    aliases={"音乐配置"},
    priority=5,
    permission=SUPERUSER,
    block=True
)

music_help_cmd = on_command(
    "点歌帮助",
    aliases={"音乐帮助", "点歌说明"},
    priority=5,
    block=True
)

music_page_cmd = on_command(
    "点歌翻页",
    aliases={"点歌下一页", "点歌上一页"},
    priority=5,
    block=True
)


@music_help_cmd.handle(parameterless=[Cooldown(cd_time=2)])
async def music_help_cmd_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    msg = (
        "**点歌帮助**\n\n"
        "**基础用法**\n"
        "- `点歌 歌名`\n"
        "- `选歌 序号`\n"
        "- `选歌 用户ID:序号`（选择同一会话内该用户的列表）\n"
        "- `点歌下一页` / `点歌上一页` / `点歌翻页 第3页`\n\n"
        "**平台点歌**\n"
        "- `网易点歌 晴天`\n"
        "- `QQ点歌 夜曲`\n\n"
        "> 搜索到多首歌时，先返回列表，再用 `选歌 1` 播放。\n"
        "> 本人也可用 `选歌1`；同群其他用户可点击蓝色歌曲条目选歌，列表超时后需重新搜索。\n"
        "> QQ音乐和网易云音乐会自动尝试备用接口；付费或版权受限歌曲可能无法播放。"
    )
    await send_help_message(
        bot, event,
        msg,
        k1="点歌示例", v1="点歌 稻香",
        k2="下一页", v2="点歌下一页",
        k3="娱乐帮助", v3="娱乐帮助"
    )
    await music_help_cmd.finish()


@music_search_cmd.handle(parameterless=[Cooldown(cd_time=3)])
async def music_search_cmd_(
    bot: Bot, event: GroupMessageEvent | PrivateMessageEvent,
    args: Message = CommandArg(), command: tuple[str, ...] = Command(),
):
    cmd = command[-1]
    keyword = args.extract_plain_text().strip()
    if not keyword:
        await handle_send(
            bot, event,
            "【点歌】\n"
            "用法：点歌 歌名\n"
            "例如：点歌 稻香",
            md_type="娱乐",
            k1="示例1", v1=quote("点歌 稻香", safe=""),
            k2="示例2", v2=quote("网易点歌 晴天", safe=""),
            k3="帮助", v3=quote("点歌帮助", safe="")
        )
        await music_search_cmd.finish()

    cfg = entertainment_application.music.load_config()
    platform = entertainment_application.music.detect_platform(
        cmd, fallback=cfg["default_platform"]
    )
    platform_name = get_platform_display_name(platform)

    try:
        songs = await run_blocking_io(
            entertainment_application.music.search,
            keyword,
            platform,
            timeout=25,
        )
    except Exception as e:
        logger.warning(f"点歌 stage=search error_type={type(e).__name__}")
        error_text = str(e) if isinstance(e, (MusicSourceError, ValueError)) else "音乐接口暂时不可用，请稍后重试"
        await handle_send(
            bot, event,
            f"点歌搜索失败：{error_text}",
            md_type="娱乐",
            k1="重试", v1=quote(f"{cmd} {keyword}", safe=""),
            k2="随机语音", v2=quote("随机语音", safe=""),
            k3="点歌帮助", v3=quote("点歌帮助", safe="")
        )
        await music_search_cmd.finish()

    if not songs:
        await handle_send(
            bot, event,
            f"搜索【{keyword}】无结果",
            md_type="娱乐",
            k1="重试", v1=quote(f"{cmd} {keyword}", safe=""),
            k2="换个关键词", v2=quote("点歌 周杰伦", safe=""),
            k3="帮助", v3=quote("点歌帮助", safe="")
        )
        await music_search_cmd.finish()

    # 只有一首时直接发送（模板MD/原生MD/普通图文 + 音频）
    if len(songs) == 1:
        ok, tip = await _resolve_and_send(bot, event, songs[0])
        if not ok:
            await handle_send(
                bot, event,
                tip,
                md_type="娱乐",
                k1="再试一次", v1=quote(f"{cmd} {keyword}", safe=""),
                k2="换首歌", v2=quote("点歌 晴天", safe=""),
                k3="帮助", v3=quote("点歌帮助", safe="")
            )
        await music_search_cmd.finish()

    user_id = str(event.get_user_id())
    scope = await _music_selection_scope(bot, event, music_search_cmd)
    page_size = int(cfg["page_size"])
    entertainment_application.music.save_selection(user_id, songs, platform, scope=scope)

    text_msg, _ = build_song_list_page_text(
        platform_name, songs, page=1, page_size=page_size, markdown=True, owner_id=user_id
    )
    fallback_msg, _ = build_song_list_page_text(
        platform_name, songs, page=1, page_size=page_size, markdown=False, owner_id=user_id
    )

    await handle_send(
        bot, event,
        text_msg,
        native_markdown=True,
        fallback_msg=fallback_msg,
        keyboard_rows=[
            [("选歌1", music_selection_command(user_id, 1)), ("下一页", "点歌下一页"), ("点歌帮助", "点歌帮助")]
        ],
    )
    await music_search_cmd.finish()


@music_page_cmd.handle(parameterless=[Cooldown(cd_time=2)])
async def music_page_cmd_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    import re

    raw_msg = str(event.get_message()).strip()
    user_id = str(event.get_user_id())
    scope = await _music_selection_scope(bot, event, music_page_cmd)
    session_data = entertainment_application.music.get_selection(user_id, scope=scope)

    if not session_data:
        await handle_send(
            bot, event,
            "当前没有可翻页的点歌结果，请先点歌。",
            md_type="娱乐",
            k1="去点歌", v1=quote("点歌 稻香", safe=""),
            k2="点歌帮助", v2=quote("点歌帮助", safe=""),
            k3="娱乐帮助", v3=quote("娱乐帮助", safe="")
        )
        await music_page_cmd.finish()

    songs = session_data["songs"]
    platform = session_data["platform"]
    page = int(session_data.get("page", 1))
    page_size = int(session_data.get("page_size", 5))

    total_pages = max(1, (len(songs) + page_size - 1) // page_size)

    if "下一页" in raw_msg:
        page += 1
    elif "上一页" in raw_msg:
        page -= 1
    else:
        m = re.search(r"第\s*(\d+)\s*页", raw_msg)
        if m:
            page = int(m.group(1))

    page = max(1, min(page, total_pages))
    session_data = entertainment_application.music.set_selection_page(user_id, page, scope=scope)
    if session_data is None:
        await music_page_cmd.finish()

    platform_name = get_platform_display_name(platform)
    text_msg, _ = build_song_list_page_text(
        platform_name, songs, page, page_size, markdown=True, owner_id=user_id
    )
    fallback_msg, _ = build_song_list_page_text(
        platform_name, songs, page, page_size, markdown=False, owner_id=user_id
    )

    await handle_send(
        bot, event,
        text_msg,
        native_markdown=True,
        fallback_msg=fallback_msg,
        keyboard_rows=[
            [("上一页", "点歌上一页"), ("下一页", "点歌下一页"), ("点歌帮助", "点歌帮助")]
        ],
    )
    await music_page_cmd.finish()


@music_select_cmd.handle(parameterless=[Cooldown(cd_time=2)])
async def music_select_cmd_(
    bot: Bot, event: GroupMessageEvent | PrivateMessageEvent,
    args: Message = CommandArg(),
):
    # CommandArg handles command prefixes, aliases, mentions and compact 选歌1.
    argument = args.extract_plain_text()

    if not argument.strip():
        await handle_send(
            bot, event,
            "【选歌】\n"
            "用法：选歌 序号 或 选歌 用户ID:序号\n"
            "例如：选歌 1",
            md_type="娱乐",
            k1="示例", v1=quote("选歌 1", safe=""),
            k2="重新点歌", v2=quote("点歌 稻香", safe=""),
            k3="帮助", v3=quote("点歌帮助", safe="")
        )
        await music_select_cmd.finish()

    user_id = str(event.get_user_id())
    try:
        owner_id, index = parse_music_selection(argument, user_id)
    except ValueError:
        await handle_send(
            bot, event,
            "【选歌】\n"
            "格式错误，请发送：选歌 序号 或 选歌 用户ID:序号\n"
            "例如：选歌 1",
            md_type="娱乐",
            k1="示例", v1=quote("选歌 1", safe=""),
            k2="点歌帮助", v2=quote("点歌帮助", safe=""),
            k3="重新点歌", v3=quote("点歌 稻香", safe="")
        )
        await music_select_cmd.finish()

    scope = await _music_selection_scope(bot, event, music_select_cmd)
    session_data = entertainment_application.music.get_selection(owner_id, scope=scope)
    if not session_data:
        await handle_send(
            bot, event,
            "当前会话没有待选择的歌曲列表或已超时，请重新点歌。",
            md_type="娱乐",
            k1="重新点歌", v1=quote("点歌 稻香", safe=""),
            k2="网易点歌", v2=quote("网易点歌 晴天", safe=""),
            k3="帮助", v3=quote("点歌帮助", safe="")
        )
        await music_select_cmd.finish()

    songs = session_data["songs"]
    if index < 1 or index > len(songs):
        await handle_send(
            bot, event,
            f"序号超出范围，请输入 1~{len(songs)}",
            md_type="娱乐",
            k1="选歌1", v1=quote(music_selection_command(owner_id, 1), safe=""),
            k2="选歌2", v2=quote(music_selection_command(owner_id, min(2, len(songs))), safe=""),
            k3="点歌帮助", v3=quote("点歌帮助", safe="")
        )
        await music_select_cmd.finish()

    selected_song = entertainment_application.music.select_song(
        user_id, index, scope=scope, owner_id=owner_id,
    )
    if selected_song is None:
        await handle_send(bot, event, "当前会话的歌曲列表已超时，请重新点歌。", md_type="娱乐")
        await music_select_cmd.finish()

    ok, tip = await _resolve_and_send(bot, event, selected_song)
    if not ok:
        await handle_send(
            bot, event,
            tip,
            md_type="娱乐",
            k1="重新点歌", v1=quote(f"点歌 {selected_song.get('name', '')}", safe=""),
            k2="随机语音", v2=quote("随机语音", safe=""),
            k3="帮助", v3=quote("点歌帮助", safe="")
        )

    await music_select_cmd.finish()


async def _music_selection_scope(bot, event, matcher):
    try:
        return build_music_selection_scope(bot, event)
    except ValueError:
        await handle_send(bot, event, "无法识别当前点歌会话，请在群聊或私聊中重新点歌。", md_type="娱乐")
        await matcher.finish()


async def _resolve_and_send(bot, event, song):
    try:
        resolved = await run_blocking_io(
            entertainment_application.music.resolve_song, song, timeout=22,
        )
    except MusicSourceError as exc:
        return False, str(exc)
    except Exception as exc:
        logger.warning(f"点歌 stage=resolve error_type={type(exc).__name__}")
        return False, "音乐接口暂时不可用，请稍后重试"
    # Transport/permission failures are delivery failures, never source retries.
    return await send_song_rich(bot, event, resolved)


@music_config_cmd.handle(parameterless=[Cooldown(cd_time=2)])
async def music_config_cmd_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    raw_msg = str(event.get_message()).strip()
    parts = raw_msg.split()

    if len(parts) == 1 or (len(parts) >= 2 and parts[1] == "查看"):
        cfg = entertainment_application.music.load_config()
        msg = (
            "【点歌配置】\n"
            f"default_platform: {cfg['default_platform']}\n"
            f"song_limit: {cfg['song_limit']}\n"
            f"select_timeout: {cfg['select_timeout']}\n"
            f"page_size: {cfg.get('page_size', 5)}\n"
            f"api_base: {cfg['api_base']}"
        )
        await handle_send(
            bot, event,
            msg,
            md_type="娱乐",
            k1="设置数量", v1=quote("点歌配置 设置 song_limit 10", safe=""),
            k2="设置平台", v2=quote("点歌配置 设置 default_platform netease", safe=""),
            k3="设置分页", v3=quote("点歌配置 设置 page_size 5", safe="")
        )
        await music_config_cmd.finish()

    if len(parts) >= 4 and parts[1] == "设置":
        key = parts[2]
        value = " ".join(parts[3:])
        ok, tip = entertainment_application.music.set_config(key, value)
        await handle_send(
            bot, event,
            tip,
            md_type="娱乐",
            k1="查看配置", v1=quote("点歌配置 查看", safe=""),
            k2="测试点歌", v2=quote("点歌 稻香", safe=""),
            k3="帮助", v3=quote("点歌帮助", safe="")
        )
        await music_config_cmd.finish()

    await handle_send(
        bot, event,
        "【点歌配置用法】\n"
        "1. 点歌配置 查看\n"
        "2. 点歌配置 设置 song_limit 10\n"
        "3. 点歌配置 设置 default_platform netease\n"
        "4. 点歌配置 设置 page_size 5",
        md_type="娱乐",
        k1="查看", v1=quote("点歌配置 查看", safe=""),
        k2="设置示例", v2=quote("点歌配置 设置 song_limit 10", safe=""),
        k3="帮助", v3=quote("点歌帮助", safe="")
    )
    await music_config_cmd.finish()
