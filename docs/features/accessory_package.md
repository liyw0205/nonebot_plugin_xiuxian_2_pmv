# 饰品礼包

## 用户流程

命令适配器解析礼包和已生成的饰品实例。应用层先在 `game_db` 提交礼包、灵石和普通物品变更，再通过 outbox 在 `player_db` 幂等写入饰品，最后标记操作完成。

## 命令与别名

`使用饰品礼包`、`开启饰品礼包`。

## Web API

`POST /api/v1/accessory-package`，权限 `user`，需要 CSRF。请求使用 `Idempotency-Key` 或 `operation_id`，字段包括 `user_id`、`package_id`、`quantity`、`rewards`、`accessories`、`max_goods_num` 和 `accessory_limit`。

## 定时任务

无新增任务。outbox 事件由统一对账入口处理。

## 配置项

`accessory_package_enabled`（`XIUXIAN_ACCESSORY_PACKAGE_ENABLED`）控制灰度；默认开启。
