# 数据与 Web 运维

## 数据与备份

运行数据使用多个 SQLite 文件，包括游戏、玩家、交易、传承和消息库。备份与恢复须覆盖
同一时点的全部相关数据库、配置、operation ledger、审计流水和 outbox，不能只恢复跨库动作的一侧。
多文件事务不保证 WAL 模式下的跨文件崩溃原子性；出现 `needs_reconcile` 时先对账，禁止手工 SQL 静默改资产。

流水和回执默认不设 TTL、不自动删除，至少保留到对应备份过期并完成对账。
已发送 outbox、玩家投影回执、已完成批次目标与进度仍承担重放/恢复作用，不能按缓存清理。
pending/dead outbox、未完成操作和未完成批次始终保留。
归档前保留配对备份、校验清单和可重现恢复证据；容量不足时扩容或调整备份目标，不通过删除业务回执腾空间。

备份/恢复会在目标目录创建或文件替换前检查容量，预留至少 `max(64 MiB, 估算写入量的 10%)`。
容量探测失败拒绝写入；恢复先校验整份 manifest 与全部文件哈希，再检查容量。
容量预检不能消除并发写入竞态，失败后应保留日志和原备份。

## 迁移与停机

部署修改须在停机窗口执行：停止旧实例、冷备份配置/凭据/全部数据并核对哈希，
在隔离副本执行迁移 dry-run 和恢复演练，再按实际授权启动并检查 `/health/ready` 与对账结果。
没有回滚证据不宣称业务未提交。远端 hook、失败回滚和操作示例见 [远端冒烟](remote_smoke.md)。

旧命令和旧 URL 保留兼容周期；新 API 使用 `/api/v1`，已有 URL 的兼容行为仍按各接口说明。
兼容层删除前需要完整发布周期、后续正式版本、无旧入口命中的运行日志与完整恢复回执。
隔离演练和手工构造的发布号不能替代部署证据。可用以下命令记录和核验周期：

```sh
python scripts/check_compatibility_release.py --data-dir "$XIUXIAN_DATA_DIR" begin --release v1.1.0
python scripts/check_compatibility_release.py --data-dir "$XIUXIAN_DATA_DIR" status \
  --current-release v1.2.0 --log "$XIUXIAN_DATA_DIR/logs/runtime.log" \
  --evidence "$XIUXIAN_DATA_DIR/recovery-receipt.json"
```

示例版本须替换成实际正式版本；只有全部检查通过后才评审关闭周期与删除兼容层。

## Web 安全配置

以下配置可在 `nonebot_plugin_xiuxian_2/infrastructure/config/main.py` 或 Web 配置页调整：

- `web_require_csrf`：写请求 CSRF 校验，默认开启。
- `web_allowed_hosts`：Host 白名单，留空不限制。
- `web_session_cookie_secure`：HTTPS 反向代理场景开启 Secure Cookie。
- `web_session_lifetime_minutes`：登录会话有效期。

端点按只读、数据库写入、消息发送、备份、更新、调度、终端和本机上传分类授权；未声明端点默认拒绝。
终端还需二次确认。备份、下载和恢复只接受限定目录内的文件名，不接受任意目录：
整包备份位于 `data/xiuxian/backups/`，数据库备份位于其 `db_backup/`，配置备份位于 `config_backups/`。
恢复归档拒绝绝对路径、`..`、链接和设备文件。
