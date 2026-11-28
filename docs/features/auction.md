# 拍卖竞价

## 用户流程

玩家参与竞价，场次结束后结算拍品、卖家收入与败者退款。重复成功请求返回原结果，不重复扣款、退款或发物。

## 命令与别名

`拍卖竞拍`、`竞拍`。可通过拍卖历史查看成交和待领取状态。

## Web API

`POST /api/v1/auction/bids`，权限 `user`，需要 CSRF，支持 `Idempotency-Key`。字段为 `auction_id`、`bidder_id`、`bid_price`、`expected_price`、`expected_bids`、`bid_time`；截止窗口以服务端时间为准。

`POST /api/v1/auction/settle`，权限 `admin`，需要 CSRF，支持 `Idempotency-Key`。可提供 `end_time`、`fee_rate` 和 `item_types` 人工重试当前场次收尾。

## 物品投递与领取

背包可容纳时拍品直接入包；该物品数量已达上限时寄存为“待领取”，不丢弃物品，也不阻断其余拍品、卖家收入或退款。满包成交仍显示成交价及待领取状态。

物品类型无法解析、买卖方账号缺失或结算写入失败时，整场结算撤销并明确原因；故障解除后可按原请求恢复。成功结果重放不重复发放。领取失败撤销本次领取，释放背包空间后应使用新请求领取此前因满包受阻的物品。

发送回复失败可能发生在业务提交之后，不能据此判断业务未提交。

## 定时任务

收尾任务 `auction.settle` 沿用交易调度，见 [交易与拍卖](trade.md)。

## 配置项

`XIUXIAN_AUCTION_ENABLED` 默认开启。
