# 数据库备份与恢复

## 用户流程

管理员在 Web 控制台对 SQLite 业务库做整包备份、查看本地与云端备份列表、把本地备份同步到 WebDAV、或选择部分库从备份恢复。可选库固定为四个：`xiuxian.db`、`xiuxian_impart.db`、`player.db`、`trade.db`，别名（如 `player`）与文件名（`player.db`）都接受；任何其它名称在打开压缩包之前被拒绝。恢复按“暂存—落盘”两段执行，逐库覆盖后统一回报。

## 命令与别名

可用入口见下方清单；未列聊天命令的功能通过 Web 面板使用。

## Web API

均需管理员会话，写请求需要 CSRF。恢复前检查归档成员、路径和可选库，拒绝路径穿越及非法归档。文件级多库恢复不保证整体原子性，完成后须对账；中途失败不能据此推断所有库均未变化。

- `POST /manual_db_backup`

- `GET /get_db_backups`

- `POST /restore_db_backup`

- `GET /get_cloud_db_backups`

- `POST /sync_cloud_db_backup`

- `POST /cloud_restore_db_backup`

- `POST /batch_delete_db_backups`

- `POST /batch_sync_cloud_db_backups`

- `POST /batch_delete_cloud_db_backups`

## 定时任务

每 4 小时的第 10 分钟自动备份数据库；保留期清理随备份执行。

## 配置项

云备份开关、WebDAV 参数和 `local_backup_keep_days` 由插件配置管理。
