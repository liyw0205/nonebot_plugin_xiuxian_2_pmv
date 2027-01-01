# 战报回放（battle_report）

战报模块在战斗结算后将已产生的战斗节点持久化保存。玩家回放与统计只读取数据库中已保存的记录，不会重新执行战斗，也不会改变随机种子、角色属性或资产。

## 用户流程

1. 各玩法战斗结算成功并落库后，把已生成的战斗节点写入战报存储（毫秒级本地 SQLite，不占消息发送额度），随后先向玩家发送结算摘要（附战报编号）再发送有限分片战报详情；写入时会按保留上限与保留时长同步清理旧战报。
2. 玩家通过 QQ 指令查询本人可见的战报：
   - 查看最近战报列表：`战报 列表 [玩法]`、`最近战报` 或别名 `战斗回放`。「列表」的玩法筛选只接受已登记的玩法名（如 `通天塔`、`探索副本`、`地图节点`、`竞技场`、`切磋`、`魔修入侵`、`世界BOSS`、`仙途共闯`、`虚空幻境`、`虚神界`、`炼体/天梯` 或对应英文 key），不识别任意未登记字符串（否则返回 `battle_report_gameplay_invalid`，避免错误落入 `other` 桶）。若查看者身份为空，返回 `battle_report_owner_invalid`（`subject="viewer"`）；越权查看返回 `battle_report_forbidden`；战报不存在或已淘汰返回 `battle_report_missing`（`subject` 为战报编号）。
   - 按页回放某场战斗：`战报 回放 <编号> [页码]`（`查看 <编号>` 同义），也支持简写 `战报 <编号> [页码]` 和编号 `最新`。默认每页 8 条战斗节点，页码超出范围时会提示总页数。
   - 查看战斗统计：`战报 统计 <编号>`，统计从已保存的战报文本推算，标题注明“依据战报文本推算”，按玩法实际支持的字段展示伤害来源、技能、灵宠和法宝（本命法宝）：通天塔、探索副本、竞技场、切磋、魔修入侵、世界BOSS、仙途共闯支持四类统计；地图节点支持伤害来源与技能；虚空幻境、虚神界（impart_pk）、炼体/天梯（tianti）与未归类的其他战斗仅支持伤害来源。不支持或本场未采集到数据的统计项归入 `missing`，显示“本场无此项记录（该玩法未记录）”，不以 0 冒充真实数据，也不编造数值。若某场战报在写入时因节点过多被截断（`truncated=True`），回放页会提示“战报较长，仅保留前 N 条”。
   - 查看帮助：发送 `战报`（空参数）或 `战报 帮助`。
3. 权限规则：普通玩家只能查看自己作为拥有者或参与者（`access` 为 `owner` 或 `participant`）的战报；管理员在指令通道传入 `is_admin=True` 时可查看任意战报。无权查看、战报不存在、页码越界等拒绝均保留 `reason` 与 `subject` 并返回中文友好提示。
4. 展示安全：所有聊天回复与文本回退均为纯文本，首行摘要包含玩法、胜负/结果、时间、总回合数或节点数；输出会剔除 `mqqapi://` 等链接，不泄漏跳转协议。若发送战报分片遇到官方被动回复额度上限（40034128），发送器只保留已发出的摘要并提示玩家用「战报」指令查看完整详情。

## 命令与别名

| 指令或别名 | 权限 | 说明 |
| --- | --- | --- |
| `战报` | 权限 `user` | 主命令；无参数或 `帮助` 返回帮助说明，支持 `列表 [玩法]`、`回放 <编号> [页码]`、`查看 <编号>`、`统计 <编号>`、`回放 最新` 等子参数 |
| `最近战报`（主命令别名，亦可单独作为子指令） | 权限 `user` | 直接查看最近战报列表（对应 manifest 命令别名 `最近战报`） |
| `战斗回放` | 权限 `user` | 主命令别名；后接 `回放 <编号> [页码]` 或 `查看 <编号>` 回放指定战报 |

未知参数会返回明确的用法提示，不抛异常栈。子参数分发由 `features/battle_report/commands.py` 的 `async def dispatch_battle_report(application, user_id, argument, is_admin=False, *, page_size=None) -> str` 完成。

## Web API

后台 HTTP 接口只读已保存的战报，由 `adapters/web/blueprints/battle_report.py` 注册，权限均为后台管理员登录态（普通玩家请使用 QQ 指令 `战报`）：

- `GET /api/v1/battle-report/recent` — 权限 `admin`。查询参数：`gameplay`（可选玩法过滤）、`owner_user_id`（建议传入指定角色；返回该角色可见的分页战报列表）。未传 `owner_user_id` 时若仓储提供 `recent_for_admin` 则返回全服最近列表，否则返回空列表并附带提示。
- `GET /api/v1/battle-report/detail` — 权限 `admin`。查询参数：`report_id`（必填，缺失返回 400 校验错误）、`page`（可选正整数页码，默认 1）。内部以管理员身份调用只读回放，返回已存卡片字段、当前页 `nodes`、分页信息及可用统计标记；不存在返回 404，参数或页码问题返回对应错误码。

## 定时任务

暂无自动定时任务（manifest 未声明 JobSpec，也不启动后台调度协程）。超期与超量战报在每次写入新战报时同步清理；运维或生命周期钩子如需额外清扫，可手动同步调用 `features/battle_report/jobs.py` 中的 `prune_old_reports(application, now=None) -> int`。

## 配置项

以下配置项均在 manifest 的 `config` 中声明并注册于 `bootstrap/context.py` 的 `SettingDefinition`（`reloadable=False`，修改后重启机器人生效）：

| 配置项 | 类型 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `battle_report_enabled` | bool | `True` | 是否开启战报落库与回放查询（环境变量 `XIUXIAN_BATTLE_REPORT_ENABLED`） |
| `battle_report_max_reports` | int | `200` | 每位玩家战报总保留上限条数（`XIUXIAN_BATTLE_REPORT_MAX_REPORTS`） |
| `battle_report_max_per_gameplay` | int | `50` | 每位玩家每个玩法最多保留的战报条数（`XIUXIAN_BATTLE_REPORT_MAX_PER_GAMEPLAY`） |
| `battle_report_keep_hours` | int | `168` | 战报保留小时数（168 小时即 7 天，`XIUXIAN_BATTLE_REPORT_KEEP_HOURS`） |
| `battle_report_max_nodes` | int | `1200` | 单场战报最多保存的战斗节点条数（`XIUXIAN_BATTLE_REPORT_MAX_NODES`），超出部分截断并标记 `truncated` |
