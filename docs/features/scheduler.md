# scheduler：任务调度管理面

## 用户流程

管理员在任务调度页查看任务、启停、调整时间或手动运行，并查询执行状态。操作要求管理权限，写请求需要 CSRF；执行失败保留任务的具体错误。

## 命令与别名

可用入口见下方清单；未列聊天命令的功能通过 Web 面板使用。

## Web API

- `GET /api/scheduler/jobs`

- `POST /api/scheduler/jobs/<job_id>/enabled`

- `POST /api/scheduler/jobs/<job_id>/schedule`

- `POST /api/scheduler/jobs/<job_id>/run`

- `GET /api/scheduler/runs/<run_id>`

页面入口为 `/scheduler`，新控制台使用 `/pages/scheduler`。

## 定时任务

无独立定时任务。

## 配置项

`XIUXIAN_DATA_DIR`、`XIUXIAN_WEB_STATUS`、`XIUXIAN_WEB_PORT`
