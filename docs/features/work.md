# 悬赏令接取与结算

## 用户流程

用户先刷新悬赏令，再执行接取编号。接取只改变当前悬赏状态，不消耗刷新次数；完成后结算会按固定的工作快照发放修为和额外物品。刷新次数、悬赏快照、用户冷却状态和结算奖励在各自事务中校验。

## 命令与别名

- `悬赏令接取`（旧入口使用 `悬赏令接取 1`）
- `悬赏令结算`
- `悬赏令`

## Web API

`POST /api/v1/work/claim`，权限为 `user`，请求体包含 `operation_id`、`user_id`、`expected_count`、`expected_offer`、`task_index` 和 `started_at`。支持 `Idempotency-Key`；成功响应返回任务名、开始时间和剩余刷新次数。

`POST /api/v1/work/settle`，权限为 `user`，请求体包含工作快照、修为增量、可选物品、等级上限和背包上限。支持 `Idempotency-Key`；成功响应返回实际修为、奖励类型和任务名。

## 定时任务

无独立定时任务。

## 配置项

- `work_claim_enabled` / `XIUXIAN_WORK_CLAIM_ENABLED`：默认启用，可关闭新应用接入。

## 灰度开关、回滚和已知限制

关闭 `work_claim_enabled` 可恢复兼容接取与结算入口。回退版本前备份任务状态、资产和回执，并核对未完成任务。
