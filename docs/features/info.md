# Player information

## 用户流程

通过下列命令或接口使用本功能。

## 命令与别名

可用入口见下方清单；未列聊天命令的功能通过 Web 面板使用。

## Web API

`GET /api/v1/info/users/search`，权限 `admin`，只读搜索玩家资料；历史查询 URL 保持兼容。

## 定时任务

沿用既有调度，无新增独立任务。

## 配置项

`info_enabled`

## Manifest 清单

- `command: 我的ID`
- `alias: myid`
- `command: 我的修仙信息`
- `alias: 修仙信息`
- `alias: 存档`
- `alias: 我的存档`
- `command: 我的修仙信息图片版`
- `alias: 修仙信息图片版`
- `alias: 存档图片版`
- `alias: 我的存档图片版`
- `command: 更新日志`
- `alias: 更新记录`
- `command: 身外化身`
