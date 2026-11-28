# 炼丹灵田与结算

## 用户流程

通过下列命令或接口使用本功能。

## 命令与别名

- `灵田收取`
- `灵田结算`
- `升级收取等级`：消耗炼丹经验提升灵田一次收取的药材数量（最高 3 级）。
- `升级丹药控火`：消耗炼丹经验提升炼丹产出数量（最高 2 级）。

## Web API

- `POST /api/v1/mixelixir/harvest`：提交用户、上次收取时间、收取时间、奖励快照和背包上限。
- `POST /api/v1/mixelixir/settle`：提交材料映射、丹药 ID/名称/数量和背包上限。

两者权限均为 `user`，支持 `Idempotency-Key`，使用统一 JSON envelope 和 CSRF。

## 炼丹升级（升级收取等级 / 升级丹药控火）

两条命令都消耗炼丹经验，**不扣灵石**。经验不足、状态变化或同一操作号用于不同请求时明确拒绝；重复成功请求返回首次结果，不重复扣经验。

## 灵田收取（成熟窗口 / 数量 / 抽取）

成熟时间为 `round(23 × (1 − 0.05 × 药材速度), 2)` 小时，未成熟时显示剩余小时和分钟。可收取数量为灵田数量、收取等级、传承和功法加成之和，下限为 0；随机药材按同类合并。尚无有效收取时间时按首次收取处理，重复成功请求不重复发药材。

## 定时任务

无独立定时任务。

## 配置项

`mixelixir_enabled`、`XIUXIAN_MIXELIXIR_ENABLED`

## Manifest 清单

- `command: 灵田收取`
- `alias: 灵田结算`
- `route: POST /api/v1/mixelixir/harvest`
- `route: POST /api/v1/mixelixir/settle`
- `config: mixelixir_enabled`
- `migration: mixelixir.001`
