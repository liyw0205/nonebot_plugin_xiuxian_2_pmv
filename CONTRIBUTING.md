# 贡献指南

开发变更提交到 `develop`，以一个完整、可验证的目标为一批，同时提交必要测试。
使用 `requirements.lock` 对应的隔离开发环境，测试数据指向临时目录。
本地测试使用 `flock -w 600 /tmp/nonebot-project-validation.lock` 串行执行。

先运行直接相关的 unittest 或 pytest；提交前按影响运行架构、清单、编译与 whitespace 检查。
CI 的完整入口在 [工作流](.github/workflows/main.yml)，本地全量 unittest 使用
`scripts/run_unittest_shard.py --shard 0/2` 与 `--shard 1/2` 串行执行。
文档清理等不影响运行行为的变更可采用定向验证，性能矩阵只用于相关性能变更。

内部开发笔记、goal、进度、实现计划和验收报告统一放在仓库根 `doc/`，已由 `.gitignore`
对所有开发者默认忽略。公开 `docs/` 保留安装配置、用户玩法、API、运维及 Release 说明；
机器质量契约位于 `tests/fixtures/`，不能以文档清理为由修改冻结身份或禁用代码质量检查。

不提交运行数据、缓存、凭据或个人标识。保留用户工作树改动，只暂存本批白名单。
已发布迁移的版本、名称和 checksum 不可改写；新增行为通过新版本迁移与隔离回归交付。
推送后核对精确 SHA 的 CI，合并、发布和部署按当前任务授权执行。
