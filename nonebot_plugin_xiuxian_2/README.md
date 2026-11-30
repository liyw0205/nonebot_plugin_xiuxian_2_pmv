# 插件目录说明

面向部署与查阅的模块索引。主配置入口：`infrastructure/config/main.py`。
命令入口位于各玩法的 `presentation/<玩法名>_commands.py`。
运行数据默认仍位于仓库的 `data/xiuxian`，可通过 `XIUXIAN_DATA_DIR` 指定。

## 基础与运维

| 目录 / 文件 | 说明 |
|:------------|:-----|
| `infrastructure/config/main.py` | 主配置 |
| `core` / `infrastructure` / `paths.py` | 通用规则、存储、消息基础设施与路径 |
| `bootstrap` / `plugin.py` | 启动、生命周期与任务组合 |
| `adapters/web` | Web 管理面板（含定时任务页） |
| `features/admin` | 管理员指令 |
| `features/scheduler` | 定时任务注册与覆盖 |
| `features/status` | Bot / 系统信息 |
| `features/compensation` | 补偿 / 礼包 / 兑换码 / 邀请 |
| `adapters/nonebot/transport` | 适配器 vendor（QQ / OneBot）与选择 |
| `adapters/nonebot` | 跨适配器事件、消息发送与命令匹配 |
| `resources/messages` | 随包消息及按钮模板 |

## 核心玩法

| 目录 | 说明 |
|:-----|:-----|
| `features/base` | 签到 / 突破 / 渡劫 / 送灵石 / 送仙缘 |
| `features/beg` | 新手礼包 / 仙途奇缘 |
| `features/info` | 修仙信息查询 |
| `features/back` | 背包 |
| `features/bank` | 灵庄 |
| `features/buff` | 双修 / 修炼 / 闭关 / 切磋 / 洞天福地等 |
| `features/work` | 悬赏令 |
| `features/map` | 地图探索 |
| `features/rift` | 秘境（含秘藏令额外进入） |
| `features/boss` | 世界 BOSS |
| `features/sect` | 宗门 |
| `features/trade` | 交易 / 鬼市 / 拍卖 |
| `features/dongfu` | 洞府 |
| `features/puppet` | 灵田傀儡（自动收取定时任务） |
| `features/dungeon` | 组队 / 副本 |
| `features/mixelixir` | 炼丹 |
| `features/impart` | 传承 |
| `features/impart_pk` | 虚神界 |
| `features/title` | 称号 |
| `features/tower` | 通天塔 |
| `features/pet` | 宠物 |
| `features/fusion` | 合成 |
| `features/illusion` | 幻境寻心 |
| `features/natal_treasure` | 本命法宝 |
| `features/past_life` | 前尘往事 |
| `features/tianti` | 炼体 |
| `features/training` | 历练 |
| `features/lunhui` | 轮回重修 |
| `features/world_events` | 世界事件（魔修 / 灵脉等） |
| `features/activity` / `features/tasks` | 活动与任务 |

## 娱乐

| 目录 | 说明 |
|:-----|:-----|
| `features/entertainment` | 娱乐总模块：小游戏、番剧、NewAPI、WebDAV 等 |
| `features/entertainment/presentation/media_parser` | **链接解析**（B 站 / 抖音 / 快手 / 微博 / 小红书 / 小黑盒 / X / TikTok / IG / YouTube 等） |

用户向说明见仓库根目录：

- [README.md](../README.md)
- [docs/media_parser.md](../docs/media_parser.md)
- [docs/web_panel.md](../docs/web_panel.md)
- [docs/gameplay_notes.md](../docs/gameplay_notes.md)
