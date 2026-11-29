# QQ 扫码绑定

## 用户流程

管理员在配置页发起扫码绑定，服务端生成一次性任务和二维码；轮询确认后解密凭据并安全合并到环境文件，最后按运行能力决定是否提交重启。过期任务不会写配置。

## 命令与别名

可用入口见下方清单；未列聊天命令的功能通过 Web 面板使用。

## Web API

- `POST /api/config/qq-bind/start`
- `GET /api/config/qq-bind/qr/<task_id>`
- `POST /api/config/qq-bind/poll`
- `GET /api/config/qq-bind/restart-capability`
- `POST /api/config/qq-bind/restart`

使用管理员会话，写请求需要 CSRF。任务过期、字段缺失或凭据解密失败时不写配置；重启是否可用以能力查询结果为准。

## 定时任务

无独立定时任务；扫码任务有有效期，过期后须重新发起。

## 配置项

绑定结果保存到 `QQ_BOTS` 环境配置，凭据不纳入配置面板导出。
