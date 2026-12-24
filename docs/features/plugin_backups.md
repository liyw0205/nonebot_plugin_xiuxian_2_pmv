# 插件整包备份与恢复

## 用户流程

管理员对整个插件目录做 zip 快照、查看本地与云端快照、下载或删除单个/多个快照、把快照同步到 WebDAV，或用某个快照回滚整包（含把压缩包内的数据库落回运行目录）。创建快照时跳过备份自身、缓存、图片字体等资源目录和瞬时运行文件，只保留可部署内容。

## 命令与别名

可用入口见下方清单；未列聊天命令的功能通过 Web 面板使用。

## Web API

- `GET /get_backups`

- `GET /get_cloud_backups`

- `POST /sync_cloud_backup`

- `POST /cloud_restore_backup`

- `POST /restore_backup`

- `POST /batch_delete_backups`

- `POST /batch_sync_cloud_backups`

- `POST /batch_delete_cloud_backups`

- `GET /download_backup/<filename>`

- `POST /delete_backup`

入口需要管理员会话，写请求需要 CSRF。恢复先校验归档成员数、目标根和路径穿越，再检查磁盘预留空间；不足时不开始覆盖。逐文件恢复不保证跨文件或跨数据库整体原子性，失败后须核对状态，保留原备份用于恢复。

## 定时任务

无独立定时任务。

## 配置项

云备份开关与 WebDAV 参数由插件配置管理。插件、数据库与配置三类统一执行：`cloud_backup_enabled` 开启时，创建后上传，上传确证成功才删除本次本地备份，随后清理超过10天的三类云端；失败保留本地并显示部分失败，不做本地按龄清理。关闭时，创建完成后统一清理超过7天的三类本地备份。刚好到期的备份保留，旧保留天数字段不再覆盖固定策略。

云端清理限同源、同备份根目录中的已知三类文件，不跟随重定向或任意链接。手动组合备份串行执行并统一汇报部分失败；上传成功的本地副本在云清理前删除。定时与触发时机不变。
