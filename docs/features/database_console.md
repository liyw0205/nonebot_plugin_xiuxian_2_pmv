# database_console：数据库控制台

## 用户流程

管理员可浏览业务表、查看单行、编辑或删除记录，以及批量编辑。直接修改业务数据前应停机备份；文件级恢复后须核对相关库的一致性。

## 命令与别名

无聊天命令，使用 Web 数据库控制台。

## Web API

- `GET /database`

- `GET /table/<table_name>`

- `GET /table/<table_name>/<row_id>`
- `POST /table/<table_name>/<row_id>`

- `POST /batch_edit/<table_name>`

单行 GET 显示编辑页，POST 使用 `action=update` 或 `action=delete` 修改或删除。所有入口要求管理员权限，写请求需要 CSRF。

## 定时任务

无独立定时任务。

## 配置项

`XIUXIAN_WEB_PORT`、`XIUXIAN_WEB_STATUS`、`XIUXIAN_DATA_DIR`
