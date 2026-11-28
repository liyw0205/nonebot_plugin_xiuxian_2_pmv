# 运维日志查询

## 用户流程

管理员打开日志页，先查询消息用户候选，再按用户和筛选条件分页查看消息；也可浏览受限日志文件目录、读取分页内容或读取增量 tail。日志读取只投影现有数据，不初始化运行库。

## 命令与别名

可用入口见下方清单；未列聊天命令的功能通过 Web 面板使用。

## Web API

- `GET /api/logs/users`

- `GET /api/logs/user_messages`

- `GET /api/logs/files`

- `GET /api/logs/read`

- `GET /api/logs/tail`

`GET /logs` 仅渲染兼容模板，不伪造第二份 application 路径；运行时 `/api/v1/logs` 是独立的系统审计接口。

## 定时任务

无独立定时任务。

## 配置项

无独立配置项。
