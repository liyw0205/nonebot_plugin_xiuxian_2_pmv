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

云备份开关、WebDAV 参数与本地保留天数由插件配置管理。
