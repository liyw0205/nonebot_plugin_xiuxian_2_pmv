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

云备份开关与 WebDAV 地址、账号口令由插件配置管理。所有配置备份入口（含单次选择字段、全量与云备份）与数据库、插件采用同一策略：`cloud_backup_enabled` 开启时，先创建再上传，上传确证成功后才删除本次本地备份，随后清理超过10天的三类云端；上传失败保留本地并显示部分失败。关闭时，创建完成后统一清理超过7天的三类本地备份。临界日备份保留，旧保留天数字段不能覆盖固定策略。

更新插件时额外创建受限的临时配置恢复副本；它不是常规保留备份，不会随上传被删除，更新恢复完成或更新中止后清理。更新完成但恢复失败会真实显示部分失败。云端清理只接受同源、同备份根目录中的已知三类文件；不改变原定时与触发时机。
