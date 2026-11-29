# 启动期存储整理

## 用户流程

启动日志显示本批转换、跳过、失败与进度、总览用时，以及数据库文件的真实字节变化。空间回收状态为 `reclaimed`、`no_free_pages`、`no_backup`、`no_headroom`、`failed` 或 `already_done`。未回收时文件大小不变，保留待重试状态。

## 命令与别名

无独立聊天命令，运维通过启动日志观测。

## Web API

无独立接口；进度保存在 `data/maintenance/receipt_compaction.json` 与 `data/maintenance/reset_target_retention.json`。

## 定时任务

整理在启动期执行。每日重置明细保留 30 天，只清理日期规范、父操作已完成且本行已完成或正常跳过的旧明细。待处理、未知状态、无父操作或异常日期一律保留，支持中断续跑。父操作回执永不删除，不修改玩家状态。

## 配置项

`xiuxian_startup_database_maintenance` 控制启动整理。空间回收须已有 `data/backups/db_backup` 下的 `.zip` 快照，且满足磁盘余量预检（2.2 倍、至少 256 MB）。无备份或余量不足时跳过并待重试。

回收在后台任务启动前执行；失败记录具体原因，不阻断启动。
