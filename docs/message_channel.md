# 消息呈现与发送回退

QQ 官方机器人支持原生 Markdown、键盘和媒体；具体语法及限制见
[QQ Markdown 参考](qq-markdown-reference.md)。OneBot 的呈现能力取决于协议端。

状态、结果、签到等回复可使用 Markdown；帮助列表、物品列表和背包也可能以代码框或纯文本发送。
代码框里的 `>`、表格和其他 Markdown 标记按普通字符展示。

`markdown_status` 是运行配置项。非 QQ Bot 或缺少 Markdown 能力时使用同一份文案的纯文本；
Markdown 构造或发送失败会记录 warning 并回退。默认纯文本和媒体回复仍使用各自发送通道。
消息发送失败不代表此前游戏操作已经回滚，重试结果以业务回执为准。
