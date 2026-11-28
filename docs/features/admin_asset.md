# 管理员资产调整

## 用户流程

管理员提交目标玩家的灵石或修为快照和增减数量，或提交物品数量快照和发放数量。应用在同一事务中重新校验快照、更新资产并记录经济审计；并发修改会被拒绝，不会覆盖玩家最新状态。

## 命令与别名

`神秘力量`（别名 `管理员灵石`）、`修为调整`、`创造力量`、`毁灭力量`、`修仙适配`、`重置新手礼包`。全服发放或扣除使用 `all`。全服批次固定开始时的目标，进程中断后可续跑，已完成玩家不重复处理；新玩家不会加入已开始批次。

## Web API

`POST /api/v1/admin/assets/stone`，权限 `admin`，需要 CSRF 和 `Idempotency-Key`（或请求体 `operation_id`）。请求字段：`operator_id`、`user_id`、`expected_stone`、`requested_delta`、可选 `target_name`。余额不足时旧规则仍将余额下限限制为 0；统一响应包含操作号和前后余额。

`POST /api/v1/admin/assets/item` 同样要求 `admin`、CSRF 和幂等键，请求字段为 `operator_id`、`user_id`、`item_id`、`item_name`、`item_type`、`quantity`、`expected_quantity`、`max_goods_num` 和可选 `target_name`。统一响应包含操作号、前后数量和实际发放量。

旧 Flask `POST /execute_command` 继续由原登录/CSRF 中间件保护，并返回 `{success,message}` 或 `{success,error}`。它不是新的 v1 JSON adapter；页面和指令参数名保留，业务写入转交 feature application。管理页发送 `request_id` 并在收到 JSON 响应前将其保存到 session storage；相同表单的网络重试复用同一 operation ID，收到响应后清除。外部调用方可提交同一字段，省略时仍按每次请求生成随机 operation ID。其全服修为 UPDATE 与 `.013` receipt 在同一 game DB transaction 提交，事务整体重放不会重复应用；这保持旧 SQL 可扣为负值的算术语义。

## 定时任务

无独立定时任务。

## 配置项

`admin_asset_enabled`、`XIUXIAN_ADMIN_ASSET_ENABLED`

## 灰度开关、回滚和已知限制

全服批次目标、进度和回执是持久恢复资料，不可按缓存清理。旧 Web 全服修为调整保留允许负值的算术语义；单人灵石/修为/传承石扣减封顶至 0。备份恢复须覆盖相关数据库，详见数据运维说明。
