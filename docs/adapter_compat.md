# NoneBot 跨适配器兼容层与消息模块

本文档对应 `nonebot_plugin_xiuxian_2/adapters/nonebot/event_bridge.py` 及其配套消息模块，说明本项目在 OneBot v11 与 QQ 官方适配器之间使用的统一接口。

兼容层位于 `adapters/nonebot/event_bridge.py`，只负责适配器差异：类型别名、消息段构造、事件字段补齐、会话语义和事件上下文发送。主动群聊/私聊发送、消息记录、撤回调度、Web 面板消息接口、广播等功能放在独立模块中。

项目内大量模块直接依赖该兼容层：业务代码主要使用统一导出的 `Bot`、`Message`、`MessageSegment`、`GroupMessageEvent`、`PrivateMessageEvent`、`MessageEvent`，避免在每个功能模块里重复判断适配器类型。

## 支持范围

- OneBot v11：普通群聊、普通私聊、事件回复发送、主动群聊/私聊发送、消息记录钩子。
- QQ 官方适配器：普通群、C2C 私聊、频道公域消息、频道私信、事件回复发送、主动群聊/C2C 发送、Markdown、自定义键盘、媒体上传、消息序列重试。
- 频道公域消息在业务语义中归入“群聊”，频道私信归入“私聊”。
- 未安装某个适配器时，兼容层会回退到可用类型，不阻塞插件加载。

## 统一导出

```python
from nonebot_plugin_xiuxian_2.adapters.nonebot.event_bridge import (
    Bot,
    GROUP,
    Message,
    MessageSegment,
    CompatSender,
    GroupMessageEvent,
    PrivateMessageEvent,
    MessageEvent,
    is_group_event,
    is_private_event,
    is_channel_event,
    get_chat_scene,
    get_user_id,
    get_group_id,
    get_message_reference_id,
    build_reference_reply,
    send_reference_reply,
    patch_bot_inplace,
    patch_event_inplace,
    patch_context,
)
```

`Bot` 是 `nonebot.adapters.Bot` 的统一别名；事件类型会根据当前安装的适配器动态组合。项目里的 handler 可以继续写成：

```python
async def handle(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, event = patch_context(bot, event)
```

## 消息段

`MessageSegment` 实际导出的是 `CompatMessageSegment`。它会根据 `bot` 类型构造对应适配器消息段。

常用方法：

- `text(bot, text)`：文本。
- `image(bot, file)`：图片，支持 URL、`bytes`、`BytesIO`、`Path`。
- `audio(bot, file)` / `video(bot, file)` / `file(bot, file)`：媒体和文件。
- `at(bot, user_id)`：OneBot v11 返回 at 段；QQ 官方适配器返回空文本，避免错误 at。
- `markdown(bot, content, button_id="")`：Markdown 内容。
- `markdown_template(bot, md_id, msg_body, button_id="")`：Markdown 模板。
- `markdown_param(key, value)`：模板参数构造器。
- `markdown_keyboard(bot, content, keyboard)`：QQ Markdown + 自定义键盘。
- `reference(bot, message_id, ignore_error=True)`：QQ 引用回复段。
- `upload_image_and_get_url(...)`：QQ 图片上传并返回可用于 Markdown 的 URL。

示例：

```python
msg = MessageSegment.markdown_keyboard(
    bot,
    " ",
    [[("查看背包", "我的背包"), ("修仙帮助", "修仙帮助")]],
)
await bot.send(event=event, message=msg)
```

## 事件语义

兼容层用 `get_chat_scene(event)` 统一会话类型：

| 返回值 | 含义 |
|:--|:--|
| `group` | OneBot v11 群聊或 QQ 普通群 |
| `private` | OneBot v11 私聊或 QQ C2C 私聊 |
| `channel_group` | QQ 频道公域消息，业务上按群聊处理 |
| `channel_private` | QQ 频道私信，业务上按私聊处理 |
| `unknown` | 无法识别的事件 |

相关辅助函数：

```python
is_group_event(event)
is_private_event(event)
is_channel_event(event)
get_user_id(event)
get_group_id(event)
```

`GROUP` 权限等价于“群语义事件”，因此包含 OneBot v11 群聊、QQ 普通群、QQ 频道公域消息。

## patch_context

推荐在 handler 开头调用：

```python
bot, event = patch_context(bot, event)
```

它会依次执行：

- `patch_bot_inplace(bot)`
- `patch_event_inplace(event, bot)`

这样业务代码可以稳定访问 `event.user_id`、`event.group_id`、`event.message_type`、`event.sender`、`event.raw_message`、`event.to_me` 等常用字段。

## patch_event_inplace

对 QQ 官方适配器事件补齐 OneBot v11 风格字段：

- `message_type`：`group` / `private`。
- `user_id`：用户 openid 或频道用户 id。
- `group_id`：普通群 openid 或频道 id。
- `message_id`：当前事件消息 id。
- `raw_message` / `plaintext`：纯文本缓存。
- `sender`：统一的 `CompatSender`，支持属性访问、`dict()`、`model_dump()`。
- `to_me`：QQ 群消息会结合 at、reply、mention 数据判断是否指向当前 bot。
- `message_reference_id` / `reference_id`：QQ 普通群与 C2C 会从 `message_scene.ext` 提取可引用的 `REFIDX`。

补丁会设置 `__compat_patched__ = True`，重复调用不会重复处理。

## patch_bot_inplace

对 bot 包装事件上下文发送能力。

OneBot v11：

- 包装适配器已有的 `send`、`send_group_msg`、`send_private_msg`、`call_api`。
- 记录发送消息到本地 SQLite 文件 `message.db`。
- 支持 `revoke_time` / `revoke_after` 自动撤回。

QQ 官方适配器：

- `bot.send(event, message, **kwargs)` 会按事件类型分发到 `send_to_group`、`send_to_c2c`、`send_to_channel`、`send_to_dms`。
- 普通 QQ 群与 C2C 可传 `auto_reference=True`，或使用 `send_reference_reply(...)`，以当前事件的 `REFIDX` 做引用回复。
- 显式引用可传 `reference_id`、`message_reference_id`、`reference_message_id`、`quote_message_id`、`message_reference` 或 `msg_ref_id`。
- 内置 `msg_seq` 分配与 `40054005` 去重冲突重试。
- 不再向 QQ bot 注入 `send_group_msg`、`send_private_msg`、`delete_msg` 这类 OneBot 风格主动接口；主动发送和撤回应使用专职模块。

## 主动发送

主动群聊/私聊发送位于 `adapters/nonebot/message_sender.py`：

```python
from nonebot_plugin_xiuxian_2.adapters.nonebot.message_sender import send_group_message, send_private_message

await send_group_message(bot, group_id=group_id, message="通知内容")
await send_private_message(bot, user_id=user_id, message="私聊内容")
```

行为约定：

- OneBot v11：调用 `bot.call_api("send_group_msg" / "send_private_msg", ...)`。
- QQ 官方适配器：调用 `send_to_group` / `send_to_c2c`。
- 会写入发送消息记录，并支持 `revoke_time` / `revoke_after`。
- QQ 普通群/C2C 支持 `reference_id`、`msg_ref_id` 等引用参数。
- 新业务代码不要再直接依赖 `bot.send_group_msg(...)` / `bot.send_private_msg(...)` 作为跨适配器接口。

## 统一消息投递门面

新增业务和 Web 面板发送优先使用 `messaging.delivery_service`。该门面复用现有
`adapters/nonebot/message_sender.py`、`adapters/nonebot/message_actions.py` 和
`adapters/nonebot/message_records.py`，不直接实现第二套 Adapter 发送逻辑：

```python
from .messaging import SendRequest, delivery_service

result = await delivery_service.send(
    bot,
    SendRequest(
        scene="group",
        target_id=group_id,
        message="通知内容",
        reference_id=reference_id,
        source_message_id=source_message_id,
    ),
)
```

当前支持 `group`、`private`、`channel_group` 和 `channel_private`。返回值统一为
`SendResult`，包含 `message_id`、`reference_id` 和原始 Adapter 响应。Web 消息发送
与撤回，以及帮助、状态等 Presenter 的普通文本出口已经接入该门面；Markdown、
keyboard 仍由能力适配层构建后交给该出口发送，OneBot 合并转发继续作为平台特有
能力保留专用路径。

`source_message_id` 用于 QQ 回复窗口和消息记录回复计数，`reference_id` 用于引用
回复。两者语义不同，不应互相替代。

QQ 普通群和 C2C 的 `msg_seq` 默认由投递门面按 Bot、场景和目标生成；发生平台
去重冲突时会在门面内换号重试。调用方显式传入 `msg_seq` 时保持原值且不自动换号。
发送错误统一包装为 `DeliveryError` 并标记是否可重试；触发消息审核时
`SendResult.status` 为 `pending_audit`，可通过 `audit_id` 继续跟踪。需要同步等待审核
结果时，在 `SendRequest.audit_timeout` 中设置正数超时。

`delivery_service.reply_enhanced()` 统一执行 Markdown/keyboard capability 检测。
Markdown 不可用时直接发送纯文本；keyboard 不可用时移除键盘并保留 Markdown；
构造或投递增强消息失败时再次降级纯文本。普通业务发送必须进入投递门面；直接 Adapter 调用仅保留在投递后端、兼容层、合并转发、撤回和 interaction ACK 等明确的平台专有实现中。

QQ `INTERACTION_CREATE` 已接入全局事件生命周期：事件进入时启动 ACK 超时兜底，
Matcher 异常或事件处理完成时立即确认。`InteractionAcknowledger` 按 interaction ID
保证 exactly-once，重复回调即使再次进入处理链也不会重复调用平台 ACK。

QQ 好友、C2C 和群生命周期事件已接入 `LifecycleStateRegistry`。群状态按 AppID 和
`group_openid` 隔离，记录 Bot 是否仍在群内、群消息接收能力以及各 action 的事件
计数。预处理结果会放入事件的 `xiuxian_lifecycle_context` 和
`xiuxian_lifecycle_result` 属性；成员离群时后者的 `member_left` 为 `True`，业务可据此
执行邀请等关联状态清理。生命周期事件不会进入普通消息命令限流链路。

运行时提供 `background_jobs` 和 `critical_jobs` 两类有界任务队列。非关键统计、缓存、
日志和清理任务可通过 `submit_background_job()` 提交并允许容量满时丢弃；经济变更、
奖励和交易等关键任务必须同步等待，或通过 `submit_critical_job()` 提交，后者即使队列
已满也会等待容量，不能静默丢失。队列的 size、drop、retry、success/failure，QQ 事件
去重命中，以及消息序号重试和审核 pending/timeout/rejected 均记录在
`infrastructure.runtime_metrics` 中。

QQ Markdown、keyboard、interaction 和全量消息能力可通过
`xiuxian_qq_capabilities` 按 AppID 配置；支持直接映射或 JSON 字符串，结构为
`{"default": {...}, "bots": {"AppID": {...}}}`。Web 和新增多 Bot 调用统一使用
`adapters.nonebot.qq.BotSelector`，可按 AppID、Adapter 和显式优先级稳定选择在线 Bot。
`MarkdownTemplateRegistry` 仅从指定 JSON 文件按 mtime 有限热加载，并限制模板数量、
名称和长度；变量始终经过 Markdown 转义。

媒体发送使用 `messaging.MediaInput` 和 `MediaResolver` 统一 URL、bytes、本地路径及
二进制 stream。解析器实施大小、超时和 SSRF 边界，以 SHA-256 内容键缓存并支持 TTL
清理；构造消息段继续复用 Adapter 的 `MessageSegment.image/audio/video/file` 能力。
娱乐模块通过原有 `run_media_send` 控制并发和超时，再调用
`delivery_service.reply_media()`，未建立第二套发送运行时或官方上传客户端。

## 引用回复

QQ 官方普通群与 C2C 的引用回复必须使用平台返回的 `REFIDX`，不是普通消息 ID。兼容层会在 `patch_event_inplace()` 时把它补到 `event.message_reference_id` / `event.reference_id`。通用业务发送可通过配置 `reference_reply=True` 走 `send_reference_reply(...)`；开启后 `send_msg_handler` 会避开合并转发 API，改走普通消息发送。底层仍支持显式传 `auto_reference=True` 或引用参数。

常用接口：

```python
from nonebot_plugin_xiuxian_2.adapters.nonebot.event_bridge import (
    build_reference_reply,
    get_message_reference_id,
    send_reference_reply,
)

ref_id = get_message_reference_id(event)
msg = build_reference_reply(bot, "已处理", ref_id)
await bot.send(event=event, message=msg, msg_ref_id=ref_id)

await send_reference_reply(bot, event, "已处理")
```

主动发送或 Web 面板发送时，应优先使用专职发送模块或对应适配器的实际接口，并传入已记录的 `reference_id`：

```python
from nonebot_plugin_xiuxian_2.adapters.nonebot.message_sender import send_group_message

await send_group_message(
    bot,
    group_id=group_openid,
    message="已处理",
    reference_id=source_reference_id,
)
```

如果消息本身已经带 `MessageSegment.reference(...)`，兼容层不会重复插入引用段；`msg_ref_id` 仍会传给底层适配器，用于把非 `REFIDX` 的引用段修正为官方可用的 `REFIDX`。

## 模块边界

当前相关模块按职责拆分：

- `adapters/nonebot/event_bridge.py`：跨适配器核心兼容层，业务 handler 优先从这里导入 `Bot`、`MessageSegment`、事件类型、`patch_context` 等。
- `adapters/nonebot/message_records.py`：消息展示文本抽取、`message.db` 收发记录、Web 主动发送记录、回复计数、`bot_id` 和发送结果消息 ID 提取。
- `adapters/nonebot/message_actions.py`：通用撤回和定时撤回调度。
- `adapters/nonebot/message_sender.py`：主动群聊和私聊发送入口，按适配器调用 OneBot `call_api` 或 QQ 官方 `send_to_*`。
- `adapters/nonebot/broadcast.py`：广播任务生命周期、广播目标记忆、不同适配器的广播发送策略。

记录、撤回、主动发送、广播等专职能力不通过 `event_bridge.py` 兼容导出，业务代码应直接依赖对应模块。

## 消息记录

消息记录能力位于 `adapters/nonebot/message_records.py`：

- 默认逻辑库：本地 SQLite 文件 `message.db`。
- 接收消息：`patch_event_inplace` 后会记录 recv。
- 发送消息：包装后的事件发送和 `message_sender.py` 会记录 send。
- Web 主动发送：使用 `record_web_send_message(...)`。
- 回复计数：使用 `increase_recv_reply_used_count(...)`。

常用公共接口：

```python
from nonebot_plugin_xiuxian_2.adapters.nonebot.message_records import (
    extract_result_message_id,
    extract_result_reference_id,
    get_bot_id,
    get_message_db_path,
    increase_recv_reply_used_count,
    init_message_db,
    record_web_send_message,
)
```

消息清理配置来自 NoneBot 配置或修仙配置对象：

- `message_db_max_size_mb`
- `message_group_keep_days`
- `message_private_keep_days`

## 撤回调度

撤回能力位于 `adapters/nonebot/message_actions.py`：

```python
from nonebot_plugin_xiuxian_2.adapters.nonebot.message_actions import delete_message_compat, schedule_delete_message
```

`delete_message_compat(...)` 根据 `scene` 调用 OneBot v11 或 QQ 官方适配器对应的撤回接口；`schedule_delete_message(...)` 只负责按 `revoke_time` 延迟调用撤回。

撤回接口直接从 `adapters/nonebot/message_actions.py` 导入。

## Web 与广播

`adapters/web/messages.py` 以及 `adapters/nonebot/` 下的 `message_records.py`、`message_actions.py`、`message_sender.py` 和 `broadcast.py` 会复用兼容层的适配器语义：

- Web 消息列表按 `adapter`、`bot_id`、`scene`、`group_id`、`user_id` 记录会话。
- OneBot v11 广播通过 `call_api` 主动发送。
- QQ 官方适配器广播默认通过会话事件补发，避免依赖主动消息授权。
- Web 主动发送会按 `scene` 选择 QQ 群、C2C、频道、公域私信的实际接口。

## 与 matchers.py 的关系

`adapters/nonebot/event_bridge.py` 统一事件语义、消息段和事件上下文发送；`adapters/nonebot/matchers.py` 处理本项目大量空前缀 `on_command` matcher 的路由压力。

当前项目存在大量（当前源码不少于 600 个）`on_command` matcher，且默认配置示例使用：

```dotenv
COMMAND_START = [""]
```

因此 `matchers.py` 会为修仙模块创建命令索引，只让可能命中的 matcher 进入后续规则检查；带明确字面前缀的 `on_regex` 会进入前缀索引，无法安全提取前缀的正则和 `on_message` 会保留通用 matcher 语义，避免误过滤。

## 使用范式

```python
from nonebot_plugin_xiuxian_2.adapters.nonebot.event_bridge import MessageSegment, get_chat_scene, patch_context
from nonebot_plugin_xiuxian_2.adapters.nonebot.message_sender import send_group_message
from nonebot_plugin_xiuxian_2.adapters.nonebot.matchers import on_command

help_cmd = on_command("修仙帮助", priority=12, block=True)

@help_cmd.handle()
async def _(bot, event):
    bot, event = patch_context(bot, event)
    scene = get_chat_scene(event)
    await bot.send(event, MessageSegment.text(bot, f"当前会话: {scene}"))

async def notify_group(bot, group_id: str):
    await send_group_message(bot, group_id=group_id, message="主动通知")
```

## 内置适配器来源

当前内置 `adapter-qq 1.7.1` 与 `adapter-onebot 2.4.6`，来源分别为
<https://github.com/nonebot/adapter-qq> 和 <https://github.com/nonebot/adapter-onebot>，均使用 MIT 许可证。
版本、来源和本地修改记录见 `adapters/nonebot/transport/vendor/` 下各适配器的 `UPSTREAM` 与 `LICENSE`。
内置版本与外部版本的选择和诊断见 [适配器说明](../nonebot_plugin_xiuxian_2/adapters/nonebot/transport/README.md)。

## 注意事项

1. QQ 官方适配器的 at、Markdown、键盘、主动消息授权与 OneBot v11 行为不同，业务代码应优先通过 `MessageSegment` 和 `patch_context` 访问。
2. `MessageSegment.file()` 在 OneBot v11 下可能按图片兼容处理，具体能力取决于协议端。
3. QQ `msg_seq` 冲突会自动重试，但业务侧仍应避免短时间大量重复发送。
4. `patch_bot_inplace` 会替换或包装 bot 的事件发送方法；如果外部也包装发送接口，需要注意加载顺序。
