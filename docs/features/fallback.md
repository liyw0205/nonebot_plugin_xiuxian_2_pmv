# 空消息兜底回复

## 用户流程

通过下列命令或接口使用本功能。

## 命令与别名

可用入口见下方清单；未列聊天命令的功能通过 Web 面板使用。

## Web API

无独立 HTTP 接口。

## 定时任务

无后台任务，`jobs.JOBS` 为空。

## 配置项

读取 `empty_fallback`、`empty_msg` 和 `empty_fallback_image`。配置由 `plugin_config` 统一校验和写入，本功能只消费只读快照。
