# 表情包目录与安装

## 用户流程

管理员在“表情包”页浏览目录并安装，校验下载摘要与成员后换入，页面轮询到 `complete` 或 `error`。聊天侧没有独立贴纸命令；消息发送可使用 `<pack_id>/<file>` 指定已安装 `.webp`。目录优先使用本地与缓存，`?refresh=1` 强制刷新。

## 命令与别名

可用入口见下方清单；未列聊天命令的功能通过 Web 面板使用。

## Web API

- `GET /api/messages/stickers`

- `POST /api/messages/stickers/install`

- `GET /api/messages/stickers/install/<job_id>`

- `GET /api/messages/stickers/file/<pack_id>/<path:filename>`

所有入口要求管理员权限，安装 POST 需要 CSRF。安装进行中返回 202，否则返回 200；未知安装任务返回 404。文件响应为 `image/webp`，使用 `Cache-Control: private, max-age=86400` 并内联显示。

## 定时任务

无独立定时任务。安装进度仅保存在当前进程，重启后丢失；已安装贴纸文件不会自动过期。

## 配置项

`XIUXIAN_DATA_DIR`、`XIUXIAN_WEB_STATUS`、`XIUXIAN_WEB_PORT`
