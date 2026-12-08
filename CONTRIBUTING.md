# 贡献指南

开发变更提交到 `develop`，以一个完整、可验证的目标为一批，同时提交必要测试。
使用 `requirements.lock` 对应的隔离开发环境，测试数据指向临时目录。
本地测试使用 `flock -w 600 /tmp/nonebot-project-validation.lock` 串行执行。

先用 pytest 运行直接相关的测试；提交前按影响运行架构、inventory、编译与 whitespace 检查。
服务器 CI 的入口为 [scripts/run_server_ci.py](scripts/run_server_ci.py)，使用已有
`/home/nonebot-shared-venv/bin/python`，不安装或更新共享环境。必须在现有
项目受限测试入口内调用，不另启服务或容器绕过限额。

```bash
# 轻量门：runner 契约、资源字体、编译、架构/inventory、whitespace
/home/nonebot-shared-venv/bin/python scripts/run_server_ci.py --mode light
# 一个受影响测试组；--test 可重复指定文件或 pytest node id
/home/nonebot-shared-venv/bin/python scripts/run_server_ci.py --ref <SHA> --mode affected \
  --test tests/test_installer_scripts.py::InstallerScriptTests::test_release_contract_and_proxy_fallback_are_explicit
# 只收集 pytest，输出完整 node id 清单，不执行测试体
/home/nonebot-shared-venv/bin/python scripts/run_server_ci.py --ref <SHA> --mode collect
# 完整检查：串行分批执行 pytest 全部用例一次
/home/nonebot-shared-venv/bin/python scripts/run_server_ci.py --ref <SHA> --mode full
```

`light` 默认执行 runner 契约测试，并运行资源字体、编译、架构/inventory 和提交 whitespace 检查；
`affected` 必须显式给出至少一个 pytest selector，避免无意退化成空选测。`full` 从根 `tests/`
按模块分成不重叠的串行批次，每批至多 12 个模块；参数 dispatch 和 runner 入口隔离成单独批次。
pytest 统一发现 TestCase、参数化函数和普通测试函数，每个 node id 只执行一次。`collect` 仅收集
pytest node id，并拒绝重复身份；不再另运行 unittest shard 或执行 `load_tests` 对 pytest 用例的副本。
功能回归主要位于 `tests/test_<功能>_*.py`，架构测试等也可按职责放在 `tests/` 子包；所有
`test_*.py` 都由 pytest 从整个 `tests/` 树递归发现。公共 fixture/bootstrap 位于 `tests` 包，
生产包不放测试或导入测试；写测试使用独立临时数据库，可复用的静态资源 fixture 只读共享。
`check-plan.json` 保留批次范围，各批 JSON 保留已执行状态和未执行节点；中断或失败不会续用脏 fixture。
每个检查使用独立进程及临时数据，资源不足明确失败，不自动循环重试。
源仓库须有完整 Git 历史和真实 tags，runner 将其克隆到固定 `/home/test/xiuxian`。
资源下载地址由该 SHA 的 `infrastructure/filesystem/game_resources.py` 中
`download_xiuxian_data.XIUXIAN_ZIP_URL` 通过 AST 读取（不导入插件），缓存为
`/home/test/data.zip`，每轮校验 ZIP CRC、安全路径、必需字体及 SHA-256。
直连限时失败时，仅使用同一源码 `get_proxy_list` 的首个代理回退一次，保留失败日志和
实际传输 URL；CRC 与本地摘要不替代资源发布方的签名或官方摘要。
资源包只解压一份至本轮 checkout 的 `.server-ci/resources/data`，仓库默认文件优先，
不引入资源包中的数据库或 Python 源码。真实字体检查单独使用该数据路径；业务测试沿用
原 CI 的仓库静态数据，不将下载资源放入 `data/xiuxian`，避免每个 fixture 复制大字体。
各测试的 JSON、数据库和缓存仍独立，不以硬链接或可写共享目录替代隔离。

工作区专用锁与共享验证锁阻止并发；TMPDIR、pytest tmp、缓存及测试数据库位于本轮
checkout 内。成功、失败和可捕获中断均清理拥有明确 inode/票据的工作区；强制终止后的
下一轮先核对子进程身份并回收残留。无归属或路径被替换时拒绝删除，需先人工核实。
检查前释放本轮可重建副本的文件缓存，再检查主机可用内存与 cgroup 用量；低于
768 MiB 可用内存或组内存超过 700 MiB 时停止，不提高限制或自动循环重测。
日志和 `result.json` 位于 `/home/test/results/<run-id>/`，清理不删除资源缓存或共享 venv。
失败重跑始终创建全新 checkout，不复用旧数据库。生产 Linux 安装环境仍为 `/root/myenv`。

[GitHub 工作流](.github/workflows/main.yml) 只处理 `v*.*.*` tag 或显式手动打包发布
`project.tar.gz`，普通分支和 PR 不再启动 GitHub CI。服务器检查结果须核对精确提交 SHA，
完整模式未运行时不得将快速检查记为完整 CI 通过。
文档清理等不影响运行行为的变更可采用定向验证，性能矩阵只用于相关性能变更。

内部开发笔记、goal、进度、实现计划和验收报告统一放在仓库根 `doc/`，已由 `.gitignore`
对所有开发者默认忽略。公开 `docs/` 保留安装配置、用户玩法、API、运维及 Release 说明；
机器质量契约位于 `tests/fixtures/`，不能以文档清理为由修改冻结身份或禁用代码质量检查。
Release 和安装器 source 模式共用 `git archive` 与根 `.gitattributes` 的 `export-ignore`：
`test/`、`tests/`、`docs/`、`scripts/` 及开发元数据仅从运行包排除，不从 Git 删除。
CI 使用 Git clone/checkout 保留这些输入；定向归档回归检查真实成员和运行文件完整性。

不提交运行数据、缓存、凭据或个人标识。保留用户工作树改动，只暂存本批白名单。
已发布迁移的版本、名称和 checksum 不可改写；新增行为通过新版本迁移与隔离回归交付。
推送后核对精确 SHA 的 CI，合并、发布和部署按当前任务授权执行。
