# 流派预设（build_preset）

保存整套「主功法 / 辅修功法 / 法器 / 防具 + 手镯 / 戒指 / 手环 / 项链」搭配，切换前可只读对比，确认后在同一事务内跨 `game.db` 与 `player.db` 原子切换。切换失败、写后回读不符或触发器中断都会整体回滚，不会半套切换，也不会复制物品或饰品。

## 用户流程

1. 配好当前穿戴后发送 `流派预设 保存 剑修`，系统读取当前 `BuffInfo` 四列与 `player_accessory.equipped` 的饰品 uid 存入预设。
2. 发送 `流派预设` 或 `流派预设 列表` 查看全部已保存预设；`流派预设 查看 剑修` 查看明细。
3. 发送 `流派预设 对比 剑修`（或 `预览 剑修`）进行**纯只读**预览：展示当前穿戴与预设的名称对照、变更槽位列表，以及属性计算回调返回的属性差值。预览不写入任何数据库。
4. 发送 `流派预设 切换 剑修` 执行切换。事务内用 `BEGIN IMMEDIATE` 串行化，并做 CAS 校验：
   - 当前 `BuffInfo` 四列与预读 `expected_buffs` 不一致时返回 `reason=state_changed`，`subject` 为具体槽位名（如 `main_buff`）。
   - 饰品 `equipped` 的 uid 与预读 `expected_equipped` 不一致时同样返回 `reason=state_changed` 与对应部位。
   - 目标功法/装备不在本人 `back`（`goods_num>0`）且当前未装备时返回 `reason=build_item_missing`。
   - 目标饰品 uid 不在本人饰品背包 `bag`（或已被穿戴在其它饰品部位导致冲突）时返回 `reason=build_accessory_missing` / `build_accessory_slot_mismatch`，`subject` 为目标饰品部位。
5. 切换饰品时会把背包中命中的饰品移入 `equipped`，并把该部位原饰品放回 `bag`，因此**不会复制饰品**。
6. **饰品 None 语义**：预设 `accessories` 中某部位为 `None` 表示「**切换时保持不变**」，绝不主动卸下玩家现有饰品，避免误卸装备。

### 幂等与回执

- 所有写操作以 `operation_id` 为幂等键，回执表 `build_preset_operations` 存放在 **`game.db`**（`build_presets` 同样存放在 `game.db`）。
- 相同 `operation_id` 且参数哈希一致：返回 `status="duplicate"`（首次结果原样回放，不重复执行切换）。
- 相同 `operation_id` 但参数不同：返回 `status="rejected"`、`reason="operation_conflict"`、`subject="operation_id"`。

### reason 键一览

| reason | subject | 含义 |
| --- | --- | --- |
| `preset_not_found` | 预设名 | 预设不存在 |
| `state_changed` | 变化的 BuffInfo 列或饰品部位 | 预读状态过期（CAS 未通过） |
| `build_item_missing` | BuffInfo 槽位名（如 `main_buff`） | 物品未持有且未装备 |
| `build_accessory_missing` | 饰品部位（如 `手镯`） | 饰品 uid 不在背包/已穿戴中 |
| `build_accessory_slot_mismatch` | 饰品部位 | 饰品部位与槽位不符，或已在其它部位穿戴 |
| `profile_missing` | `BuffInfo:<user_id>` | 玩家缺少 BuffInfo 行 |
| `user_missing` | 玩家 ID | 玩家未注册 |
| `operation_conflict` | `operation_id` | 幂等键被不同请求复用 |
| `build_preset_invalid_name` / `build_preset_invalid_content` | 名称 | 名称或内容非法 |
| `build_preset_write_failed` | 表名或部位 | 写入行数或回读核验失败（已整库回滚） |

## 命令与别名

- 主命令：**流派预设**
- 推荐别名（已在 `manifest.py` 对齐 `搭配预设`、`BD预设`，另推荐 `流派搭配`、`build预设` 供主代理核对）
- 子命令：
  - `流派预设` / `流派预设 列表`：列出全部预设并附简要帮助
  - `流派预设 保存 <名字>`：保存当前整套搭配
  - `流派预设 查看 <名字>`：查看预设明细（`查看` 不带名字等价于列表）
  - `流派预设 对比 <名字>`（别名子命令：`预览`、`compare`）：切换前只读对比
  - `流派预设 切换 <名字>`（别名子命令：`应用`）：直接原子切换（事务内 CAS 防并发）
  - `流派预设 删除 <名字>`：删除预设
  - `流派预设 帮助`：显示帮助文本

## Web API

当前切片未直接声明 Flask / NoneBot 路由（`web.py` 由主代理统一接入权限与蓝图）。建议的公共层接口：

- `GET /api/features/build_preset?user_id=...`：列出该玩家预设（只读）。
- `GET /api/features/build_preset/preview?user_id=...&name=...`：返回 `changes` 与 `attr_changes`（只读预览，不写库）。
- `POST /api/features/build_preset/save` / `apply` / `delete`：需登录与本人操作权限，请求体携带 `operation_id`、`user_id`、`name`；返回与指令一致的 `ok/status/reason/subject/message` 结构。

Python 调用入口：

- `BuildPresetApplication(game_db, player_db).save/list/view/preview/apply/delete`
- 模块级便捷函数：`execute_build_preset(user_id: str, raw_args: str, operation_id: str) -> dict`，固定返回 `{"ok", "status", "reason", "subject", "message", "text"}`（纯文本，无 `mqqapi://`）。

## 定时任务

本功能无定时任务（`jobs.py` 无业务调度）。预设不会定时自动切换或清理。

## 配置项

- `build_preset_enabled`（bool，默认 `True`，可热重载）：是否开启流派预设功能，由适配器层检查。
- 无额外经济或概率参数；所有校验与回滚不依赖配置开关。

### 迁移注册（供主代理 `plugin.py` 使用）

两个迁移均建在 **`game.db`**：

- `Migration("build_preset.001", "build_presets", apply_build_presets)`
- `Migration("build_preset.002", "build_preset_operations", apply_build_preset_operations)`

两个函数均为幂等 `CREATE TABLE IF NOT EXISTS`，不会改写已发布迁移。`player.db` 只在切换事务中通过 `AttachedDatabaseUnitOfWork` 的 `player_data` 附件名读写 `player_data.player_accessory`。
