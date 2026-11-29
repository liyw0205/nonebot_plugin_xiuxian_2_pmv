# QQ 频道图片上传

## 用户流程

本机通过 Web 上传图片，在线 QQ bot 完成上传并返回可发送的图片 URL。仅允许回环地址 `127.0.0.1`、`::1` 或 `localhost` 请求，转发头不参与放行；没有在线 QQ bot 时明确失败。此入口不提供 OneBot 上传。

## 命令与别名

可用入口见下方清单；未列聊天命令的功能通过 Web 面板使用。

## Web API

- `POST /upload_image`

## 定时任务

无独立定时任务。

## 配置项

`XIUXIAN_WEB_PORT`
