# 裂隙世界

## 用户流程

通过下列命令或接口使用本功能。

## 命令与别名

`裂隙`、`进入裂隙`、`裂隙探索`。

## Web API

`POST /api/v1/rift/{generate,enter,terminate,event_settle,speedup,settle}`，权限 `user`。

## 定时任务

世界生成继续由兼容 scheduler 触发。

## 配置项

`rift_enabled`。

## 灰度开关、回滚和已知限制

关闭开关回退旧裂隙入口；生成计划仍由旧配置提供。

## Manifest 清单

- `route: POST /api/v1/rift/generate`
- `route: POST /api/v1/rift/enter`
- `route: POST /api/v1/rift/terminate`
- `route: POST /api/v1/rift/event_settle`
- `route: POST /api/v1/rift/speedup`
- `route: POST /api/v1/rift/settle`
