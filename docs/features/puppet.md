# 灵田傀儡资产操作

## 用户流程

每小时自动为已开启傀儡的玩家收取成熟灵田，发放药材、扣除当级驱动灵石并更新收取时间。灵石不足时关闭自动收取，其余未完成情况在玩家日志中显示原因。

## 命令与别名

旧命令保持不变：`购买灵田傀儡`、`购买傀儡`、`灵田傀儡购买`、`灵田傀儡升级`、`傀儡升级`、`升级傀儡`。

## Web API

- `POST /api/v1/puppet/purchase`：字段 `user_id`、`stone_cost`。
- `POST /api/v1/puppet/upgrade`：字段 `user_id`、`upgrade_costs`、`max_level`。

写接口要求 `user` 权限、CSRF 和 `Idempotency-Key`，返回统一 operation outcome；重复请求只回放首次结果。

## 定时任务

`auto_harvest` 每小时执行，合并错过的触发、单实例运行，延迟宽限 300 秒。未成熟、已关闭、缺少洞天、库存满或灵石不足时正常跳过；数据损坏或结算失败会报告调度错误，失败结算撤销。

## 配置项

`puppet_enabled`、`XIUXIAN_PUPPET_ENABLED`

## Manifest 清单

- `command: 购买灵田傀儡`
- `alias: 灵田傀儡升级`
- `route: POST /api/v1/puppet/purchase`
- `route: POST /api/v1/puppet/upgrade`
- `config: puppet_enabled`
- `migration: puppet.003`
