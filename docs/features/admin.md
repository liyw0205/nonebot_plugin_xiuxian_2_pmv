# Administration

## 用户流程

通过下列命令或接口使用本功能。

## 命令与别名

可用入口见下方清单；未列聊天命令的功能通过 Web 面板使用。

`指令禁用 虚空幻境` 只禁用该具体主指令及其别名、参数入口，不影响 `幻境帮助` 或 `幻境PVP`。
`指令解禁 虚空幻境` 恢复该指令；可用别名，多个指令用中英文逗号分隔，例如 `指令禁用 签到,送灵石`。
聊天不接受目录、模块或玩法分类作为批量目标；管理员指令不参与禁用。

Web「指令管理」按基础修炼、虚神界、传承等玩法分类浏览，可搜索指令、别名和玩法。
分类内批量按钮只作用于当前筛选后显示的具体指令，确认时会列出范围和数量。

## Web API

无新增独立 HTTP 接口，历史 Web URL 保持兼容。

## 定时任务

沿用既有调度，无新增独立任务。

## 配置项

`admin_enabled`

## Manifest 清单

- `command: ID交换`
- `command: ID更新`
- `command: md模板`
- `command: 传承力量`
- `command: 修为调整`
- `command: 修仙手册`
- `alias: 修仙管理`
- `command: 修仙适配`
- `command: 全局广播`
- `command: 全量申请`
- `command: 关闭进群欢迎`
- `alias: 关掉进群欢迎`
- `alias: 禁用进群欢迎`
- `command: 创造力量`
- `command: 取raw`
- `alias: 原始JSON`
- `command: 取reply`
- `alias: 原始reply`
- `alias: 取引用`
- `command: 取消广播`
- `command: 取链接`
- `alias: 提取链接`
- `alias: 获取链接`
- `command: 启用修仙功能`
- `alias: 禁用修仙功能`
- `command: 启用私聊功能`
- `alias: 禁用私聊功能`
- `command: 启用自动宗名`
- `alias: 禁用自动宗名`
- `command: 小黑屋`
- `command: 广播帮助`
- `alias: 广播指令`
- `alias: 广播说明`
- `command: 开启自动灵根`
- `alias: 关闭自动灵根`
- `command: 开启进群欢迎`
- `alias: 启用进群欢迎`
- `alias: 打开进群欢迎`
- `command: 指令列表`
- `command: 指令禁用`
- `command: 指令解禁`
- `command: 按钮测试`
- `command: 易名`
- `command: 查看小黑屋`
- `alias: 小黑屋列表`
- `command: 查看广播`
- `alias: 广播列表`
- `command: 毁灭力量`
- `command: 消息信息`
- `command: 清空仙缘`
- `command: 清空广播`
- `alias: 清除广播`
- `command: 生成秘境`
- `command: 用户伪装`
- `command: 私聊广播`
- `command: 群聊广播`
- `command: 艾特测试`
- `command: 解除小黑屋`
- `alias: 放出小黑屋`
- `alias: 解禁`
- `command: 转换QQID`
- `command: 轮回力量`
- `command: 造化力量`
- `command: 重置世界BOSS`
- `command: 重置历练`
- `command: 重置悬赏令`
- `command: 重置新手礼包`
- `command: 重置状态`
- `command: 重置通天塔`
- `command: 重载items`
