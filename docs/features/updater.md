# updater：版本检查与更新执行

## 用户流程

管理员在更新页检查版本或选择正式 Release。更新先校验标签与官方资产，再依次备份插件、数据库和配置，首项失败即停止；成功后须手动重启机器人。

解包按目录合并覆盖，失败不自动恢复已覆盖文件，须使用保留备份人工恢复。配置仅在更新成功后恢复，配置恢复失败会警告；多进程或多实例的并发更新须由部署侧避免。

## 命令与别名

超级用户命令：`版本查询`、`检测更新`、`版本更新`。Web 更新页要求管理员更新权限，写请求需要 CSRF。

## Web API

- `GET /check_update`

- `GET /get_releases`

- `POST /perform_update`

页面入口为 `/update`，新控制台使用 `/pages/update`。Release 列表最多返回 10 条；更新请求须提供 `release_tag`，非法标签或无有效官方资产时在备份前拒绝。

## 定时任务

无独立定时任务。

## 配置项

`cloud_backup_enabled`、`XIUXIAN_WEB_STATUS`、`XIUXIAN_WEB_PORT`、`XIUXIAN_DATA_DIR`
