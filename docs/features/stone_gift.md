# 灵石赠送

## 用户流程

用户通过 `送灵石 道号 数量` 转移灵石。发送方按总额扣除，接收方获得扣除手续费后的净额；发送方和接收方不能相同，双方资产必须在同一事务中更新。

## 命令与别名

- `送灵石`
- `我的赠送流水`（别名 `赠送流水`、`灵石赠送流水`）：只读展示本人近 7 天送出/收到的灵石笔数、
  金额、手续费、主要对象与最近 5 笔；`user_id` 只取会话身份，不接受参数查询他人。

## Web API

`POST /api/v1/stone-gift`，权限为 `user`，写请求需要 CSRF。请求体字段：`sender_id`、`recipient_id`、`gross_amount`，可选 `fee_rate`、`transfer_date`、`send_limit`、`receive_limit`；推荐通过 `Idempotency-Key` 指定操作号。响应使用统一 API envelope，并返回 `consumed`、`granted`、`before`、`after` 和审计类别。

## 定时任务

无独立定时任务。

## 配置项

- `XIUXIAN_STONE_GIFT_ENABLED`：新实现灰度开关，默认开启。
- `stone_gift_fee_rate`（`XIUXIAN_STONE_GIFT_FEE_RATE`）：手续费率，默认 `0.1`。

## 灰度开关、回滚和已知限制

关闭 `XIUXIAN_STONE_GIFT_ENABLED` 后保留兼容赠送入口；备份恢复须保留双方资产、当日额度与历史回执。
