# 灵庄资产结算

## 用户流程

用户依次执行存入、取出、会员升级或结息，失败时余额和会员状态保持不变。

## 命令与别名

`灵庄` 加信息、存灵石、取灵石、升级或结息等子指令。`灵庄 信息`、`灵庄　存灵石　1000` 和紧贴写法等价。金额须为正整数，不接受小数、千分位逗号、单位或全角数字。

## Web API

- `POST /api/v1/bank/deposit`
- `POST /api/v1/bank/withdraw`
- `POST /api/v1/bank/upgrade`
- `POST /api/v1/bank/interest`

权限均为 `user`，支持 CSRF 与 `Idempotency-Key`。

## 定时任务

没有自动结息定时任务；用户操作可触发自动结息，也可显式执行结息。

## 配置项

`bank_enabled`、`XIUXIAN_BANK_ENABLED`、`bank_first_use_enabled`、`XIUXIAN_BANK_FIRST_USE_ENABLED`

## 灵庄流水与最近操作

`灵庄信息` 显示本人最近 5 次操作，包括时间、存取/升级/结息、金额与结果；无历史时省略，旧明细缺失时不猜测。

## 灰度开关、回滚和已知限制

关闭功能开关保留兼容入口，不删除账户或历史操作。

## Manifest 清单

- `alias: 灵庄存灵石`
- `alias: 灵庄取灵石`
- `alias: 灵庄升级会员`
- `alias: 灵庄结算`
