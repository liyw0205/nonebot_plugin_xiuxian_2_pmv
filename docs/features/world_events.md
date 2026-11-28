# 世界事件魔修奖励

## 用户流程

通过下列命令或接口使用本功能。

## 命令与别名

- `领取魔修奖励`

## Web API

`POST /api/v1/world-events/demon/claim`，权限为 `user`，支持 `Idempotency-Key` 或请求体 `operation_id`。请求体包含 `event_key`、`event_id`、`user_id`、`expected_claimed`、`stone`、`exp`、`items` 和 `max_goods_num`。响应使用统一 API envelope，成功时返回奖励摘要；状态冲突、重复领取、背包满和用户不存在返回可重试/拒绝状态。

## 个人战功面板

`魔修入侵` 状态页在“本境界本波贡献排行”之后显示【你的战功】：

- 汇总本人全部波次的 `attacks` 与 `damage`，显示“本期出手/真实伤害”。
- 当前境界与波次内按 `damage` 倒序计算本人名次 `R/T` 与本波伤害占比；即使不在前五名
  榜单中也会显示自己的名次。
- 奖励状态按 `claimed` 与记录 `reward_ready` 显示：`本期已领取`、`可领取（发送
  【领取魔修奖励】）`、进行中`本期结束后按贡献结算`、已结束未领取`本期未领取`、
  无记录`本期尚未参与讨伐`。
- 查看不改变讨伐、领奖状态或奖励。

## 定时任务

无独立定时任务。

## 配置项

- `world_events_enabled` / `XIUXIAN_WORLD_EVENTS_ENABLED`：默认启用，可关闭新组合根接入。
