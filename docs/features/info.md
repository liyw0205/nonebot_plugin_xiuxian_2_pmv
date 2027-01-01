# Player information

## 用户流程

通过下列命令或接口使用本功能。

使用官方 QQ 机器人时，玩家可通过 `修仙绑定QQ号 <QQ号>` 将当前机器人下的 openid 身份绑定到真实 QQ 号。系统通过 `q.qlogo.cn/qqapp/{appid}/{openid}/0` 与 QQ 号头像接口校验头像 `Last-Modified`（排除 1990 默认头像）、原始 MD5 或解码像素内容一致性。未绑定时继续使用当前平台身份 ID；绑定后游戏数据统一使用选定的主存档 ID（默认 QQ 号），若两边都有存档则可选择保留其中一份并在二次确认后永久删除另一份。不同官方机器人的 appid 不同，绑定关系互不影响。绑定关系存储在 `game.db` 的 `info.qq_bind.001` 迁移表 `qq_identity_bindings` 中。

## 命令与别名

可用入口见下方清单；未列聊天命令的功能通过 Web 面板使用。

- `修仙绑定QQ号`（别名：`绑定QQ号`），权限 `user`：不带参数查看当前绑定状态；携带 QQ 号参数进行头像校验绑定；多存档冲突时按提示使用「选择QQ / 选择当前」与「确认删除 <口令>」二次确认后归并。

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
