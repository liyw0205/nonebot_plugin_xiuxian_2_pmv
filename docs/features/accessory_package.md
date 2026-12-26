# 饰品礼包

## 用户流程

开启礼包会扣除礼包及所需灵石，发放普通物品与饰品。同一条开启指令再次送达时只返回原结果，不会重复扣除或发放。

## 命令与别名

`使用饰品礼包`、`开启饰品礼包`。

## Web API

`POST /api/v1/accessory-package`，权限 `user`，需要 CSRF。请求使用 `Idempotency-Key` 或 `operation_id`，字段包括 `user_id`、`package_id`、`quantity`、`rewards`、`accessories`、`max_goods_num` 和 `accessory_limit`。

## 定时任务

无新增任务。outbox 事件由统一对账入口处理。

## 配置项

`accessory_package_enabled`（`XIUXIAN_ACCESSORY_PACKAGE_ENABLED`）控制灰度；默认开启。
