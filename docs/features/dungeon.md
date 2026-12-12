# 副本探索与兑换

## 用户流程

通过下列命令或接口使用本功能。

## 命令与别名

- `副本兑换`：兑换副本商店物品。
- `探索副本`：发起副本探索。
- `副本信息`（别名 `今日副本`）：查看今日副本；跨日会同步当天副本。
- `副本商店`：查看商品与灵石价格。
- `我的副本状态`（别名 `副本状态`、`我的副本信息`）：查看本人进度，当日无记录或跨日时初始化状态。
- `查看队伍`（别名 `队伍信息`、`我的队伍`）：查看当前队伍或未过期邀请。
- `队伍帮助`（别名 `组队帮助`、`组队指令`）与 `副本帮助`（别名 `副本指令`）：查看对应命令。帮助、信息与商店不要求已有修仙角色。
- `仙途共闯`（别名 `协作试炼`）：道友各选职责，商议破关之法，共闯三关。完整规则见[仙途共闯](cooperative_trial.md)。
- `退出共闯`（别名 `退出协作`）：预览并确认离队。`仙途共闯帮助`（别名 `协作试炼帮助`）：查看职责、入境及议策规则。

- `创建队伍 [队伍名]`（别名 `新建队伍`）：仅群聊可创建，空名称使用道号加“的队伍”。

## Web API

- `POST /api/v1/dungeon/purchase`，权限 `user`，支持 `Idempotency-Key`。
- `POST /api/v1/dungeon/explore/replay`、`intent`、`prepare`、`settle`，权限 `user`，支持 `Idempotency-Key`，优先于请求体的 `operation_id`。

## 定时任务

每日副本重置由兼容生命周期统一调度。
`dungeon.cooperative` 每分钟恢复仙途共闯的议策、战斗与整队结算，单次最多20局。

## 配置项

`dungeon_enabled`（`XIUXIAN_DUNGEON_ENABLED`）控制新边界，默认启用。
共闯开关为 `cooperative_trial_enabled`，默认关闭；费用和奖励分别为 `cooperative_entry_stone`、
`cooperative_clear_stone`，准备与投票时限分别为 `cooperative_prepare_seconds`、`cooperative_vote_seconds`。
默认值、范围和本局冻结规则见[仙途共闯管理配置](cooperative_trial.md#管理配置)。

## 待处理组队邀请面板

- 有未过期邀请时，显示队伍名、邀请人道号、发起群与剩余分钟，
  并提示回复 `同意组队` 或 `拒绝组队`；快捷按钮为同意/拒绝/队伍帮助。
- 无有效邀请时显示“你不在任何队伍中”与创建队伍提示。空名称显示未知队伍或未知用户，过期邀请不可接受。

## 个人副本探索记录

`我的副本记录`（别名 `副本记录`、`副本探索记录`）查看本人近 7 天已完成结算的探索次数、通关次数、最高层与战斗场数，以及最近 10 次层数、结果和摘要。拒绝或未完成探索不计入；无记录时明确提示。

## 灰度开关、回滚和已知限制

重复探索消息按原计划与结果恢复，不重新抽取遭遇或重复发奖。队伍、资源或物品状态已变化时明确拒绝。回退到旧版并产生写入后，再升级须停机核验组队数据；历史跨队重叠按最小队伍 ID 选择。

## Manifest 清单

- `command: 查看队伍`
- `alias: 队伍信息`
- `alias: 我的队伍`
- `command: 队伍帮助`
- `alias: 组队帮助`
- `alias: 组队指令`
- `command: 副本信息`
- `alias: 今日副本`
- `command: 副本商店`
- `command: 我的副本状态`
- `alias: 副本状态`
- `alias: 我的副本信息`
- `command: 副本帮助`
- `alias: 副本指令`
- `command: 我的副本记录`
- `alias: 副本记录`
- `alias: 副本探索记录`
- `route: POST /api/v1/dungeon/purchase`
- `route: POST /api/v1/dungeon/explore/replay`
- `route: POST /api/v1/dungeon/explore/intent`
- `route: POST /api/v1/dungeon/explore/prepare`
- `route: POST /api/v1/dungeon/explore/settle`
