# 本命法宝

## 用户流程

觉醒、重塑、养成、升级道纹、铭刻和遗忘均通过统一操作号提交，旧法宝数据由兼容仓储读取。
六条动作的资产变更与回执写入由 feature 仓储在单个事务内完成：觉醒写在 player DB，其余五条在
附库 player_data 的 game DB 事务内。

## 命令与别名

`本命法宝`、`觉醒本命法宝`、`重塑本命法宝`。

## Web API

`POST /api/v1/natal-treasure/{awaken,reawaken,train,upgrade,engrave,forget}`，权限 `user`，使用 `Idempotency-Key`。

## 定时任务

无。

## 配置项

`natal_treasure_enabled`。

## Manifest 清单

- `command: 本命法宝`
- `alias: 觉醒本命法宝`
- `alias: 重塑本命法宝`
- `route: POST /api/v1/natal-treasure/awaken`
- `route: POST /api/v1/natal-treasure/reawaken`
- `route: POST /api/v1/natal-treasure/train`
- `route: POST /api/v1/natal-treasure/upgrade`
- `route: POST /api/v1/natal-treasure/engrave`
- `route: POST /api/v1/natal-treasure/forget`
- `config: natal_treasure_enabled`
- `migration: natal_treasure.001`
