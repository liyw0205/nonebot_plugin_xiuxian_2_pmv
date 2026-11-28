# 功法与洞天福地

## 用户流程

购买、开垦、改名、闭关和结算操作都通过应用服务提交。

## 命令与别名

`功法`、`洞天福地购买`、`洞天福地查看`。

## Web API

`POST /api/v1/buff/{open,upgrade_field,rename,training_start,training_complete,stone_training,pvp_settle}`，权限 `user`，要求幂等键。

## 定时任务

无。

## 配置项

`buff_enabled`。

## 灰度开关、回滚和已知限制

关闭 `buff_enabled` 后保留兼容功法入口；已提交的双修、切磋和闭关结算不会撤销。

## Manifest 清单

- `route: POST /api/v1/buff/open`
- `route: POST /api/v1/buff/upgrade_field`
- `route: POST /api/v1/buff/rename`
- `route: POST /api/v1/buff/training_start`
- `route: POST /api/v1/buff/training_complete`
- `route: POST /api/v1/buff/stone_training`
- `route: POST /api/v1/buff/pvp_settle`
