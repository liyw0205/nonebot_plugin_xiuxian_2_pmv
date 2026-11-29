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
