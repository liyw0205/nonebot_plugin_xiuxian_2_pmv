# terminal：Web 终端与 PTY 会话

## 用户流程

管理员通过 `GET /terminal` 进入终端，先在 `GET /terminal/confirm` 输入专用密码。授权后可查看实时输出、输入按键和查看当前目录。

授权有效期为 300 秒，过期接口返回 403 并要求重新确认。每个管理员在当前 worker 中对应一个 PTY 会话，重启后丢失，不持久保存终端内容。仅支持 Linux/Unix；未配置终端密码时不可用并返回 503。

## 命令与别名

可用入口见下方清单；未列聊天命令的功能通过 Web 面板使用。

## Web API

- `POST /terminal/confirm`

- `GET /terminal/output`

- `POST /terminal/write`

- `GET /terminal/pwd`

需要管理员登录及终端二次确认；`POST /terminal/confirm` 需要 CSRF，写入请求体的 `input` 为文本。

## 定时任务

无独立定时任务。

## 配置项

`XIUXIAN_WEB_TERMINAL_PASSWORD`、`XIUXIAN_WEB_STATUS`、`XIUXIAN_WEB_PORT`
