# 配置文件备份

## 用户流程

管理员可导出全部或部分配置、生成 JSON 快照、同步到 WebDAV，或恢复历史快照。快照名为 `config_backup_<时间戳>.json`，不接受路径分隔符、`.`/`..`、空字节或超长名称。

备份正在执行时返回“正在执行”，不排队。快照校验通过后才恢复；失败保留原快照。配置文件写入不保证进程中断时原子恢复，应保留可用备份。

## 命令与别名

可用入口见下方清单；未列聊天命令的功能通过 Web 面板使用。

## Web API

均需管理员会话，写请求需要 CSRF。

- `POST /cloud_backup_config`

- `GET /get_cloud_config_backups`

- `POST /sync_cloud_config_backup`

- `POST /cloud_restore_config_backup`

- `POST /export_config`

- `POST /import_config`

- `POST /backup_config`

- `GET /get_config_backups`

- `POST /restore_config_backup`

- `POST /delete_config_backup`

## 定时任务

无独立定时任务。

## 配置项

云备份开关、WebDAV 地址与账号口令、`local_backup_keep_days` 由插件配置管理。单次本地备份不触发保留期清理，云备份等入口按既有策略清理。
