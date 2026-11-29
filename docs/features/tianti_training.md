# 炼体进阶

## 用户流程

通过下列命令或接口使用本功能。

## 命令与 Web API

- `POST /api/v1/tianti/train`：`user_id`、`requested_stone`。
- `POST /api/v1/tianti/bath`：`user_id`、`consume_plan`、`effect`、`slot_name`、`started_at`、`duration_minutes`，可选 `sect_fairyland_level`。
- `POST /api/v1/tianti/breakthrough`：`user_id`、`cultivation_rank`、`roll_success`。
- `POST /api/v1/tianti/qiaoxue`：`user_id`、`roll`。

响应使用统一 operation envelope；业务拒绝返回 HTTP 409，输入错误返回 validation error。

## 命令与别名

命令为 `灵石炼体`、`炼体药浴`（别名 `药浴`）、`炼体突破`、`冲窍`。

## Web API

接口为 `/api/v1/tianti/train`、`bath`、`breakthrough`、`qiaoxue`，权限 `user`，需要 CSRF 和幂等键。

## 定时任务

四个动作均由用户触发，无新增后台任务。

## 配置项

`tianti_training_enabled` / `XIUXIAN_TIANTI_TRAINING_ENABLED` 控制灰度。

## 灰度开关、回滚和已知限制

关闭开关后保留旧命令；状态查询和结算神物仍属于兼容读路径。
