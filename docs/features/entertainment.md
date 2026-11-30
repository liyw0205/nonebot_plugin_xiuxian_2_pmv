# Entertainment

## 用户流程

通过下列命令或接口使用本功能。

点歌可直接使用 `QQ点歌 歌名` 或 `网易点歌 歌名`，无需 Key、Cookie 或登录。
多首结果用 `选歌 序号` 播放，支持翻页。QQ音乐和网易云音乐会自动尝试各自的备用接口，
仅播放所选歌曲；接口不可用、付费或版权限制会明确提示。
接口提供有效时长时，歌曲卡片会在歌名、歌手下显示固定的时间进度条样式；不表示实时播放进度。

`点歌 歌名` 默认使用网易云。管理员可用 `点歌配置 设置 default_platform qq` 切换默认平台，
仅本次运行生效。酷狗入口已移除，旧 `kugou` 默认值自动回退网易云。
原 `api_base` 自定义接口仍可优先尝试，其故障不会阻止 QQ、网易的内置备用源。

## 命令与别名

可用入口见下方清单；未列聊天命令的功能通过 Web 面板使用。

## Web API

无新增独立 HTTP 接口，历史 Web URL 保持兼容。

## 定时任务

NewAPI scheduled batches report per-account exceptions, request failures, explicit remote rejections,
unconfirmed responses and failed local history writes as scheduler errors. Successful and already-signed
accounts continue through the remaining bounded pages. `ScheduledAutoCheckinError` retains completed
counts, local account IDs, reason codes, diagnostic details and the original exception chain; its log
message excludes credentials and arbitrary remote text. Partial failure does not roll back remote
check-ins or successful history rows, and the worker never retries a remote POST to repair local history.

## 配置项

`entertainment_enabled`

## Manifest 清单

- `command: 60S读世界`
- `alias: 60秒读世界`
- `alias: 每日60S`
- `command: Steam喜加一`
- `alias: 喜加一`
- `command: newapi信息`
- `command: newapi删除`
- `alias: newapi解绑`
- `command: newapi帮助`
- `alias: newapi`
- `command: newapi查看`
- `alias: newapi列表`
- `alias: newapi绑定列表`
- `command: newapi签到`
- `command: newapi签到历史`
- `alias: newapi签到记录`
- `command: newapi绑定`
- `command: newapi自动签到`
- `command: webdav信息`
- `alias: 网盘信息`
- `command: webdav列表`
- `alias: 网盘列表`
- `command: webdav删除`
- `alias: webdav解绑`
- `alias: 网盘删除`
- `alias: 网盘解绑`
- `command: webdav帮助`
- `alias: 网盘帮助`
- `command: webdav文件`
- `alias: 网盘文件`
- `command: webdav查看`
- `alias: 网盘查看`
- `command: webdav绑定`
- `alias: 网盘绑定`
- `command: webdav链接`
- `alias: 网盘链接`
- `command: 二次元帮助`
- `alias: 动漫互动帮助`
- `alias: 随机二次元帮助`
- `command: 五子棋帮助`
- `command: 今日番剧`
- `alias: 每日番剧`
- `alias: 番剧日历`
- `command: 今日老婆`
- `command: 今日超能力`
- `command: 加入五子棋`
- `command: 加入十点半`
- `command: 动漫互动`
- `command: 十点半信息`
- `command: 十点半帮助`
- `command: 历史上的今天`
- `command: 哈基米`
- `alias: 哈基米音乐`
- `alias: 随机哈基米`
- `alias: 随机哈基米音乐`
- `command: 娱乐帮助`
- `alias: 娱乐功能`
- `alias: 娱乐菜单`
- `command: 宝可梦图鉴`
- `alias: 宝可梦`
- `alias: 查宝可梦`
- `alias: 精灵图鉴`
- `command: 宝可梦帮助`
- `alias: 宝可梦盲盒帮助`
- `command: 宝可梦盲盒`
- `alias: 今日宝可梦`
- `alias: 随机宝可梦`
- `command: 小游戏帮助`
- `alias: 小游戏菜单`
- `alias: 游戏帮助`
- `alias: 游戏菜单`
- `command: 开始五子棋`
- `command: 开始十点半`
- `command: 开始单人五子棋`
- `command: 开始扫雷`
- `command: 开始猜数字`
- `command: 开始猜数谜`
- `alias: 开始猜数迷`
- `command: 弱智吧问答`
- `alias: 弱智吧`
- `command: 扫雷信息`
- `command: 扫雷帮助`
- `command: 搞笑段子`
- `alias: 随机段子`
- `command: 摸鱼日报`
- `alias: 今日摸鱼`
- `alias: 摸鱼人日历`
- `alias: 摸鱼日历`
- `command: 标记`
- `command: 棋局信息`
- `command: 每日60S图片`
- `alias: 60S图片`
- `command: 每日Bing图`
- `command: 点歌`
- `alias: 5sing原创`
- `alias: 5sing翻唱`
- `alias: QQ点歌`
- `alias: 一听点歌`
- `alias: 全民K歌`
- `alias: 咪咕点歌`
- `alias: 喜马点歌`
- `alias: 百度点歌`
- `alias: 网易云点歌`
- `alias: 网易点歌`
- `alias: 荔枝点歌`
- `alias: 蜻蜓点歌`
- `alias: 酷我点歌`
- `command: 点歌帮助`
- `alias: 点歌说明`
- `alias: 音乐帮助`
- `command: 点歌翻页`
- `alias: 点歌上一页`
- `alias: 点歌下一页`
- `command: 点歌配置`
- `alias: 音乐配置`
- `command: 热榜图片`
- `alias: 微博热榜图片`
- `alias: 百度热榜图片`
- `command: 猜`
- `alias: 猜数字`
- `command: 猜数字信息`
- `command: 猜数字帮助`
- `command: 猜数谜`
- `alias: 猜数迷`
- `command: 猜数谜帮助`
- `alias: 猜数迷帮助`
- `command: 猫猫帮助`
- `alias: 猫图帮助`
- `alias: 猫猫说帮助`
- `command: 猫猫说`
- `alias: 猫猫说话`
- `alias: 猫说`
- `command: 番剧周表`
- `alias: 每周番剧`
- `alias: 番剧总表`
- `command: 番剧盲盒`
- `alias: 动漫盲盒`
- `alias: 随机动漫`
- `alias: 随机番剧`
- `command: 番剧盲盒帮助`
- `alias: 随机番剧帮助`
- `command: 答案之书`
- `alias: 答案书`
- `alias: 问答案之书`
- `alias: 问答案书`
- `command: 结束扫雷`
- `command: 结束猜数字`
- `command: 结算十点半`
- `command: 翻开`
- `command: 肯德基文案`
- `alias: KFC文案`
- `alias: 疯狂星期四`
- `command: 脑筋急转弯`
- `command: 舔狗日记`
- `command: 落子`
- `command: 认输`
- `command: 退出五子棋`
- `command: 退出十点半`
- `command: 选歌`
- `alias: 播放歌曲`
- `alias: 点歌选择`
- `command: 链接解析`
- `alias: 流媒体解析`
- `alias: 视频解析`
- `alias: 解析视频`
- `alias: 解析链接`
- `command: 随机一言`
- `command: 随机二次元`
- `alias: 二次元图`
- `alias: 猫娘图`
- `alias: 随机狐娘`
- `alias: 随机猫娘`
- `alias: 随机老公`
- `alias: 随机老婆`
- `command: 随机小姐姐`
- `alias: 小姐姐`
- `alias: 随机美女视频`
- `command: 随机点歌`
- `command: 随机猫猫`
- `alias: 猫图`
- `alias: 猫猫`
- `alias: 随机猫图`
- `command: 随机语音`
- `alias: 御姐语音`
- `alias: 怼人语音`
- `alias: 绿茶语音`
- `alias: 语音`
- `alias: 随机御姐撒娇语音`
- `alias: 随机绿茶语音`
