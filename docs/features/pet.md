# 宠物资产操作

## 用户流程

通过下列命令或接口使用本功能。

## 命令与别名

- `宠物游历`、`灵宠游历`：派遣宠物。

- `领取宠物游历`、`领取游历奖励`：领取游历奖励。

- `宠物喂食`：消耗背包物品提升宠物经验。

- `砸蛋`、`砸宠物蛋`：消耗灵石孵化宠物。

- `替换宠物技能`、`确认替换宠物技能`：确认替换升星候选技能。

- `保留宠物技能`、`放弃替换宠物技能`：放弃候选技能并保留当前技能。

## Web API

- `POST /api/v1/pet/travel/start`
- `POST /api/v1/pet/travel/claim`
- `POST /api/v1/pet/feed`
- `POST /api/v1/pet/hatch`

所有接口权限为 `user`，写请求支持 `Idempotency-Key`，统一返回 `OperationOutcome`。

## 定时任务

游历到期由兼容调度器处理，任务使用稳定 ID 和幂等领取操作。

## 配置项

`pet_enabled` / `XIUXIAN_PET_ENABLED` 控制功能接入。

## 灰度开关、回滚和已知限制

`XIUXIAN_PET_ENABLED` 关闭后回到旧兼容实现；融合、放生以及查询/展示中的历史 JSON 边界仍保留显式兼容路径。
