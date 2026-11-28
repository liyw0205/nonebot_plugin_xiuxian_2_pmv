# 宗门炼体堂修行

## 用户流程

通过下列命令或接口使用本功能。

## 命令与别名

- `宗门淬体修行`
- `淬体修行`
- `宗门炼体堂修行`
- `炼体堂修行`
- `宗门炼体堂领取`

命令权限为普通用户；事件上下文负责提供用户、宗门、日期、境界和修行时长。

## Web API

`POST /api/v1/sect/fairyland/claim`，权限为 `user`，请求体至少包含：

```json
{
  "operation_id": "fairy-20260912-u1",
  "user_id": "u1",
  "sect_id": "sect-1",
  "day": "2026-09-12",
  "level": 2,
  "minutes": 30
}
```

成功响应使用统一 API envelope，`data` 包含 `status`、`sect_id` 和 `detail`；`operation_id` 是幂等键。参数错误、权限失败、重复领取和状态变更均返回结构化错误或拒绝结果，不暴露数据库异常。

## 定时任务

无新增定时任务。旧调度仍由兼容生命周期管理。

## 配置项

`sect_fairyland_enabled`、`XIUXIAN_SECT_FAIRYLAND_ENABLED`

## 灰度开关、回滚和已知限制

回退版本前先备份 player DB，保留已有表、历史列和领取回执。
