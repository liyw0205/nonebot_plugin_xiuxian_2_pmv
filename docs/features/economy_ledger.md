# 经济流水查询

## 用户流程

管理员在管理面板查询共享 `economy_log` 流水，可按用户、宗门、来源、动作、trace、时间和异常金额筛选，并分页查看汇总；导出沿用同一筛选条件。

## 命令与别名

可用入口见下方清单；未列聊天命令的功能通过 Web 面板使用。

## Web API

运行时 Web 适配器注册以下管理员只读接口：

- `GET /api/v1/economy-logs`

- `GET /api/v1/economy-logs/export`

旧 `/economy_logs` 和 `/economy_logs/export` 保留兼容重定向，旧页面与 CSV 参数、附件名和 14 列顺序不变。

## 定时任务

无独立定时任务。

## 配置项

无 feature 配置项或环境变量；管理员权限由 Web adapter 的既有权限解析器提供。
