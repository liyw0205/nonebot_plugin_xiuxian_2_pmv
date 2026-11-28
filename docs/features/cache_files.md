# 运行缓存文件下载

## 用户流程

Web 管理员下载运行缓存目录内的文件；路径越界、目录或不存在的文件会被拒绝。

## 命令与别名

可用入口见下方清单；未列聊天命令的功能通过 Web 面板使用。

## Web API

- `GET /download/<path:filepath>`

`GET /download_backup/<filename>` 用于插件备份下载，见 [插件整包备份](plugin_backups.md)。

## 定时任务

无独立定时任务。

## 配置项

`XIUXIAN_DATA_DIR`、`XIUXIAN_WEB_STATUS`、`XIUXIAN_WEB_PORT`
