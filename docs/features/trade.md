# 交易与拍卖

## 用户流程

鬼市支持存取、求购和摆摊的创建与撤销；仙肆支持上架、撤回和购买。写操作使用操作号，重复请求返回原结果，不重复扣款或发物。

## 仙肆查看检索

`仙肆查看 类型 [关键词] [页码]` 支持按物品名或 ID 筛选，例如 `仙肆查看药材 灵芝 2`，兼容 `药材2`。翻页保留关键词，总页数按命中结果计算；无匹配与该类型无物品分别提示。

## 仙肆行情与关注

`仙肆行情 <物品名>`（别名 `仙肆价格`）查看近 7 天成交笔数、件数、最低与最高单价、加权均价和最近成交，以及当前在售件数、卖家数与最低单价。仅按物品名匹配，不区分大小写；行情不改变交易价格或手续费。

`仙肆关注`（别名 `关注仙肆物品`）无参数时查看关注列表与行情摘要；加物品名可关注，`仙肆关注 取消 <物品名>` 或 `取关` 可取消。每人最多关注 10 个；已关注不重复添加，取消不存在的关注无影响。腾出名额后可重试。

名称去首尾空白、合并内部连续空白，大小写不敏感去重；长度为 1–24，不接受非空白控制字符。资料不可用时明确提示。

## 命令与别名

`交易`、`寄售`、`鬼市`，以及上述仙肆查询与关注命令。

## Web API

`POST /api/v1/trade/{deposit,withdraw,enqueue,dequeue,purchase}` 要求 `user`；`POST /api/v1/trade/session_start` 和 `POST /api/v1/trade/session_finish` 要求 `admin`。所有写请求需 CSRF token，以及 `Idempotency-Key` 或请求体中的 `operation_id`。

- `enqueue` 接收 `item_id`、`item_name`、`start_price`、`user_name`，每人上架数由服务端限制。
- `dequeue` 接收 `item_id`、`item_type`。
- `session_start` 接收 `system_items_config`、`duration_hours`，可选 `system_item_count`（默认 5）；配置仅用于此次开场。
- `session_finish` 可接收 `end_time`、`fee_rate`、`item_types`；缺省结束时间取服务端时间，手续费率默认 0.2。

## 定时任务

场次、鬼市摆摊窗口、周末存货与灵石取回、订单到期均按调度业务时区处理，默认 `Asia/Shanghai`。摆摊窗口为本地 `[20:00, 次日08:00)`，08:00 即关闭。

自动撮合、到期取消或收尾异常会报告具体原因。背包已满时保留摊位并警告。场次与拍品不一致时须人工核查，不自动猜测重建。

## 拍卖截止与恢复

竞价窗口为服务端场次的 `[开始, 截止)`，距截止不足一秒仍有效，正好到点拒绝新竞价。客户端时间不能延长窗口。重复旧成功请求不重复扣款；收尾失败可重试，已提交结果不会因重试重算。状态展示调度时区和截止待结算状态。

## 配置项

`trade_enabled`。

## 接口清单

- `POST /api/v1/trade/deposit`
- `POST /api/v1/trade/withdraw`
- `POST /api/v1/trade/enqueue`
- `POST /api/v1/trade/dequeue`
- `POST /api/v1/trade/session_start`（admin）
- `POST /api/v1/trade/session_finish`（admin）
- `POST /api/v1/trade/purchase`
