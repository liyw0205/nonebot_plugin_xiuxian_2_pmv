# 地图探索与战斗

## 用户流程

通过下列命令或接口使用本功能。

## 命令与别名

`地图帮助` 列出当前消息端命令：

- 查询与移动：`地图 [界名/天名]`、`我的位置`、`前往 节点名/天名/界名`、`建设洞府`、`回府`。
- 论道：`附近道友`、`论道切磋 [道号]`、`论道查看 [道号]`。
- 同一条论道切磋指令只结算一次；双方战绩和结算记录一起保存。保存失败或核对不一致时会撤销双方本次记录并返回具体原因，同一条消息可在服务恢复后重试。
- 资源：`钓鱼`、`挖矿`、`采集`，触发交互时分别使用 `收杆`、`落镐`、`采收`；`种子商店`、`购买种子 种子名 数量`。
- 战斗与探索：`节点战斗`（别名 `试炼挑战`、`险地挑战`）、`开始探索 [分钟]`（别名 `节点探索`）、`探索结算`。
- 委托：`地图委托`、`接取委托`、`委托完成`。洞府内操作见 `洞府帮助`。

## 探索发起

`开始探索 [分钟]` 在遗迹、情报、宫殿节点使用；省略分钟或输入非整数时取节点配置时长，低于 5 分钟的输入按 5 分钟处理，高于节点上限的输入钳制到 `max_duration_min`。确认消息和持久计划均显示实际采用时长。发起前检查角色、探索节点、体力、每日探索结算额度、30 秒发起冷却和已有进行中状态；`explore_count` 在探索结算时递增，不在发起时递增。

## Web API

`POST /api/v1/map/{move,return_home,interactive_start,interactive_finish,combat_start,combat_settle,explore_start,explore_settle,resource_reward,mission_claim,purchase_seed,build_dongfu}`，权限 `user`。

## 定时任务

无。

## 配置项

`map_enabled`。

## 灰度开关、回滚和已知限制

回退版本前先备份，保留已经建立的地图表与数据，不手工删除迁移数据。

## Manifest 清单

- `route: POST /api/v1/map/move`
- `route: POST /api/v1/map/return_home`
- `route: POST /api/v1/map/interactive_start`
- `route: POST /api/v1/map/interactive_finish`
- `route: POST /api/v1/map/combat_start`
- `route: POST /api/v1/map/combat_settle`
- `route: POST /api/v1/map/explore_start`
- `route: POST /api/v1/map/explore_settle`
- `route: POST /api/v1/map/resource_reward`
- `route: POST /api/v1/map/mission_claim`
- `route: POST /api/v1/map/purchase_seed`
- `route: POST /api/v1/map/build_dongfu`
