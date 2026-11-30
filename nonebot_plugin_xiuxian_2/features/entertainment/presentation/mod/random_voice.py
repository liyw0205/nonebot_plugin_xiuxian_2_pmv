from ..command import *
from .....infrastructure.random_source import SystemRandom

runtime_random = SystemRandom()

random_voice_cmd = on_command(
    "随机语音",
    aliases={"语音", "随机绿茶语音", "随机御姐撒娇语音", "绿茶语音", "御姐语音", "怼人语音"},
    priority=5,
    block=True
)


@random_voice_cmd.handle(parameterless=[Cooldown(cd_time=5)])
async def random_voice_cmd_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """随机语音（绿茶/御姐/怼人）"""

    voice_type = runtime_random.choice(["绿茶", "御姐", "怼人"])
    if voice_type == "绿茶":
        api_url = "https://api.pearapi.ai/api/greentea/"
    elif voice_type == "御姐":
        api_url = "https://api.pearapi.ai/api/yujie/"
    else:
        api_url = "https://api.pearapi.ai/api/duiren/"

    try:
        result = await get_json_api(api_url, params={"type": "mp3"}, timeout=15)
    except Exception as e:
        await handle_send(
            bot, event,
            f"获取随机语音失败：{e}",
            md_type="娱乐",
            k1="再试一次", v1="随机语音",
            k2="随机点歌", v2="随机点歌",
            k3="帮助", v3="娱乐帮助"
        )
        await random_voice_cmd.finish()

    audiopath = normalize_api_text(result.get("audiopath"))
    msg = extract_api_message(result)

    if not api_code_success(result) or not audiopath:
        await handle_send(
            bot, event,
            f"获取随机语音失败：{msg}",
            md_type="娱乐",
            k1="再试一次", v1="随机语音",
            k2="随机点歌", v2="随机点歌",
            k3="帮助", v3="娱乐帮助"
        )
        await random_voice_cmd.finish()

    try:
        await handle_audio_send(bot, event, audiopath)
    except Exception as e:
        logger.warning(f"随机语音 发送失败：{e}")
        await handle_send(
            bot, event,
            f"随机语音发送失败：{e}",
            md_type="娱乐",
            k1="再试一次", v1="随机语音",
            k2="随机点歌", v2="随机点歌",
            k3="帮助", v3="娱乐帮助"
        )

    await random_voice_cmd.finish()
