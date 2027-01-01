# 地图战斗结算

## 用户流程

地图战斗完成后，旧地图流程生成战斗快照；结算应用读取快照并一次性更新灵石、背包和每日次数，成功后清空快照。背包已满、每日次数耗尽或快照过期时保持原状态，玩家可稍后重试。

## 命令与别名

`节点战斗结算`：领取已经完成的节点战斗结果。

## Web API

`POST /api/v1/combat/settle`，权限 `user`，写请求需要 CSRF。请求体包含 `operation_id`、`user_id`、`expected_daily`、`snapshot`、`daily_limit`、`stone`、`items` 和 `max_goods_num`；也可使用 `Idempotency-Key` 请求头。响应使用统一 API envelope，拒绝返回 HTTP 409。

## 定时任务

无。战斗结算由用户动作触发，不运行后台补发任务。

## 配置项

`combat_settlement_enabled`、`XIUXIAN_COMBAT_SETTLEMENT_ENABLED`

共享战斗引擎使用进程内队列。调整下列设置后重启机器人生效。

| 配置项 | 环境变量 | 默认值 | 说明 |
| --- | --- | ---: | --- |
| `battle_max_concurrent` | `XIUXIAN_BATTLE_MAX_CONCURRENT` | 2 | 同时计算的场次，至少 1 场 |
| `battle_max_queue` | `XIUXIAN_BATTLE_MAX_QUEUE` | 16 | 等待场次上限，0 表示没有空位时直接提示繁忙 |
| `battle_wait_timeout` | `XIUXIAN_BATTLE_WAIT_TIMEOUT` | 5 | 最长等待秒数，不能小于 0 |
| `battle_compute_timeout` | `XIUXIAN_BATTLE_COMPUTE_TIMEOUT` | 30 | 计算超时秒数，必须大于 0 |

同一角色同时最多参与一场计算，并可等待一场。多人战斗需要所有参战角色空闲。连爬每层重新排队，让其他玩家也有机会出手。取消或超时后，尚在执行的计算会继续占用名额直到线程结束，迟到的结果不会进入结算。仙途共闯保留独立的子进程隔离。
