# 每日运势

## 用户流程

用户每天调用一次“今日运势”，应用层以 `user_id + 日期` 保证每日一次。请求可通过 `operation_id` 重试，重复请求返回首次结果。

## 命令与别名

`今日运势`、`运势`，权限为 `user`。旧入口通过 `compatibility.commands.forward_daily_fortune` 转发。

## Web API

`GET/POST /api/v1/daily-fortune?user_id=<id>`，可选 `Idempotency-Key` 请求头；POST 必须通过 CSRF；响应使用统一 `{ok, data, request_id}` 格式。

## 定时任务

无后台任务。

## 配置项

`daily_fortune_enabled`（`XIUXIAN_DAILY_FORTUNE_ENABLED`）控制新实现灰度，默认开启。

## Manifest 清单

- `alias: 占卜`
- `alias: 卜卦`
- `alias: 求签`
- `alias: 算命`
- `route: GET /api/v1/daily-fortune`
