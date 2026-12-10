# 安装、更新与 QQ 连接

## 版本与下载

`project.tar.gz` 是运行安装包，不包含仓库的 `test/`、`tests/`、`docs/`、`scripts/`
及开发元数据。插件源码、静态 `data/xiuxian`、依赖清单、许可证和 Docker 构建输入仍保留。
安装器从下述仓库地址单独获取；本地 source 模式须使用完整 Git checkout 中的
`scripts/install.sh` 或 `scripts/install_termux.sh`，不能把解压的运行包当作源码 checkout。
Linux / Termux 的 source 模式同样使用 `git archive`，只将运行所需文件安装到目标目录。
项目说明和测试仍保留在 Git 中，开发记录放在默认忽略的根 `doc/`。

安装器默认下载最新正式版，资产名为 `project.tar.gz`；如需固定版本，可设置
`XIUXIAN_RELEASE_TAG=vX.Y.Z`。下载时会尝试测速通过的加速源，并校验归档；加速源不可用时
回退至 GitHub 直连，全部下载失败则停止，不覆盖数据目录。最新正式版为 [`v1.3.31`](releases/v1.3.31.md)。

安装器下载地址：
`https://github.com/liyw0205/nonebot_plugin_xiuxian_2_pmv/releases/latest/download/project.tar.gz`。
可用的加速源包括 `gh-proxy.com`、`ghfast.top`、`ghproxy.vip` 和 `gh-proxy.org`。

新部署优先使用一键脚本。项目使用本地 SQLite，无需单独安装数据库服务。

v1.3.25 将插件源码统一到新目录，主配置入口为
`nonebot_plugin_xiuxian_2/infrastructure/config/main.py`，旧源码目录 `nonebot_plugin_xiuxian_2/xiuxian` 已移除。
升级时使用新版安装器或更新入口，保留并迁移原有自定义配置；运行数据仍在 `data/xiuxian`
或 `XIUXIAN_DATA_DIR` 指定目录。更新前停机并冷备配置、凭据和全部数据，配置方法见[配置文档](configuration.md#插件配置)。

从旧版运行中的更新器升级时，旧配置可能在更新后仍被恢复到历史路径。
v1.3.26 会在读取主配置和加载 QQ 适配器前，将遗留自定义字段同步到新主配置，保留新增字段，
迁移运行态文件并移除旧源码目录。原配置、新配置及其他遗留资源的私有恢复备份位于运行数据目录的
`backups/source_layout/`。同步失败会停止插件加载并保留旧目录；不要通过删除配置或放开群响应名单绕过错误。
若已运行 v1.3.25 且新配置已变为默认值，应先使用 v1.3.26 的新版安装器保留并迁移旧配置，
或在停机、冷备后协调补丁恢复。已经加载在内存中的 v1.3.25 更新器会先替换源码目录，
不能依赖它在下一次普通更新时自动恢复被剔除的遗留配置。

## Docker

Docker 安装包包含基础运行环境和最新版插件：

```text
manifest.json
xiuxian2-base-amd64.tar.gz.part00..N
xiuxian2-plugin-latest.tar.gz
```

一键安装：

```bash
curl -fsSL https://raw.githubusercontent.com/liyw0205/nonebot_plugin_xiuxian_2_pmv/main/scripts/install_docker.sh | bash
```

自定义目录：

```bash
curl -fsSL https://raw.githubusercontent.com/liyw0205/nonebot_plugin_xiuxian_2_pmv/main/scripts/install_docker.sh \
  | bash -s -- install /root/xiuxian2-docker
```

更新：

```bash
# 智能判断 base/plugin
curl -fsSL https://raw.githubusercontent.com/liyw0205/nonebot_plugin_xiuxian_2_pmv/main/scripts/install_docker.sh \
  | bash -s -- update

# 仅插件
curl -fsSL https://raw.githubusercontent.com/liyw0205/nonebot_plugin_xiuxian_2_pmv/main/scripts/install_docker.sh \
  | bash -s -- update --plugin

# 强制 base + plugin
curl -fsSL https://raw.githubusercontent.com/liyw0205/nonebot_plugin_xiuxian_2_pmv/main/scripts/install_docker.sh \
  | bash -s -- update --full
```

管理命令需要先将脚本保存到本地：

```bash
curl -fsSLo install_docker.sh https://raw.githubusercontent.com/liyw0205/nonebot_plugin_xiuxian_2_pmv/main/scripts/install_docker.sh
chmod +x install_docker.sh
./install_docker.sh start
./install_docker.sh stop
./install_docker.sh status
./install_docker.sh logs
```

安装后修改 `config/.env.dev` 中的 `SUPERUSERS`。插件进程环境变量写入 `config/runtime.env`。

新建容器默认将 Web 映射到宿主 `127.0.0.1:5888`，只允许宿主机本地访问。
远程使用可通过 SSH 隧道 `ssh -L 5888:127.0.0.1:5888 用户@服务器`，再打开本机 `http://127.0.0.1:5888`。
需要直接远程访问时，创建前显式设置 `XIUXIAN_DOCKER_WEB_BIND=0.0.0.0`，并配置访问控制及防火墙；不默认公开面板。

| 配置 | 作用 |
| --- | --- |
| `config/runtime.env` 的 `XIUXIAN_WEB_PORT` | 容器内 Web 监听端口，默认5888，不得与 OneBot 的8080冲突 |
| 安装脚本环境变量 `XIUXIAN_DOCKER_WEB_PORT` | 宿主 Web 端口，默认与容器 Web 端口相同；多实例需独立端口/容器名/目录 |
| 安装脚本环境变量 `XIUXIAN_DOCKER_WEB_BIND` | 宿主绑定 IP，默认127.0.0.1；IPv6填写裸地址如 `::1` |
| `config/runtime.env` 的 `XIUXIAN_WEB_STATUS=false` | 新建容器时不发布 Web 端口 |

端口必须为1至65535的十进制整数，Web宿主端口不得与 `XIUXIAN_DOCKER_PORT` 冲突。
`runtime.env` 按 Docker env-file 格式使用唯一的 `KEY=value`，不要给端口加引号或内联注释，不会当作 shell 执行。
新容器创建前检查配置；已有容器只保留原映射和环境，`stop/start`、`restart` 不会重新读取 `--env-file`。
更改这些设置需要先备份数据并安排人工维护，脚本不会删除或重建已有容器。
智能更新发现 base 变化、`update --full` 或旧整包更新需要替换已有容器时会拒绝继续，提示人工维护；
仅插件更新仍保留原有重启加载行为，不改变端口/环境配置。

完整资产、手动导入和发布说明见 [`docker/README.md`](../docker/README.md)。

## Linux 一键安装

```bash
curl -fsSL https://raw.githubusercontent.com/liyw0205/nonebot_plugin_xiuxian_2_pmv/main/scripts/install.sh | bash
```

自定义目录：

```bash
curl -fsSL https://raw.githubusercontent.com/liyw0205/nonebot_plugin_xiuxian_2_pmv/main/scripts/install.sh \
  | bash -s -- install /root/xiuxian
```

更新：

```bash
curl -fsSL https://raw.githubusercontent.com/liyw0205/nonebot_plugin_xiuxian_2_pmv/main/scripts/install.sh \
  | bash -s -- update
xiu2 update
```

安装脚本与插件包分开更新。Linux 管理命令 `xiu2 update` 会自动下载最新安装器；如果直接运行已保存的 `bash /root/install.sh update`，请先从上方地址更新该脚本，也可直接使用 `curl | bash -s -- update`。

### 数据库备份失败时升级

v1.3.24 修复了更新备份和恢复连接缺少 `xiuxian_integer` 排序规则及整数函数的问题。
旧版遇到 `no such collation sequence: xiuxian_integer` 时，会在下载新版之前因备份失败退出；
反复执行游戏内 `版本更新` 或 Web 更新不能自行取得修复。这条错误本身不表示数据库损坏。

优先使用 Linux 安装器或 `xiu2 update`，它们不调用旧插件进程的数据库备份门禁。
先停机，把 `.env`、凭据、配置和全部数据冷备到新的受限目录并校验副本，保留已有备份。
随后使用上方更新命令安装 v1.3.24，再按原服务管理方式启动并确认版本。

需要保留现有安装时，也可由管理员在停机冷备后，仅同步正式 v1.3.24 中的
`nonebot_plugin_xiuxian_2/infrastructure/filesystem/game_resources.py`，校验文件后重启，
再执行游戏内更新。该源码补丁兼容 v1.3.22/v1.3.23 的对应依赖；不要只覆盖运行中的源码而不重启。
无需删除索引、跳过校验或抢救生产库。

常用管理命令：

```text
xiu2 install
xiu2 update
xiu2 uninstall --yes
xiu2 start
xiu2 stop
xiu2 restart
xiu2 status
xiu2 logs --lines 100
xiu2 login
xiu2 update-deps
xiu2 format [log_file]
```

Linux / Termux 安装器统一接受 `--source-mode release|source`、`--source PATH`、`--mirror auto|direct|accelerated|custom`、`--target PATH` 和 `--venv PATH`。自定义镜像前缀使用 `--mirror-url URL`。Linux 安装与运行固定使用 Python 3.13，默认虚拟环境为 `/root/myenv`；`XIUXIAN_VENV_PATH` 可覆盖默认，命令行 `--venv PATH` 优先于环境变量。Termux 默认仍为 `$HOME/myenv`，不使用 Linux 共享路径。已有旧版虚拟环境会在关闭确认后重建，不复用 Python 3.11/3.12。例如：

```bash
curl -fsSL https://raw.githubusercontent.com/liyw0205/nonebot_plugin_xiuxian_2_pmv/main/scripts/install.sh \
  | bash -s -- install --source-mode release --mirror accelerated \
      --target "$HOME/xiuxian"
```

需要指定其它虚拟环境路径时，可设置 `XIUXIAN_VENV_PATH=/path/to/venv`，或显式追加
`--venv /path/to/venv`，但目标环境也必须是 Python 3.13。Linux 安装器会优先查找
`/usr/local/bin/python3.13`、`XIUXIAN_PYTHON/bin/python3.13` 和 `/root` 下已有的 3.13。
系统确实没有 3.13 时，安装器只下载 python-build-standalone 预编译运行时到
`/usr/local/python313`，不会启动源码编译。Termux 先执行 `pkg upgrade` 并使用 `pkg`
提供的 Python 3.13。

checkout 模式从本地 Git `HEAD` 打包，只接受没有已跟踪未提交改动的 checkout。`uninstall` 会删除安装目录及其中的数据，需要显式 `--yes`；先备份数据和配置。`login` 输出 QQ 官方机器人绑定面板地址，OneBot 登录仍由 NapCat 等客户端完成。

Linux 与 Termux 的插件环境变量保存在项目根 `runtime.env`，Docker 保存在 `config/runtime.env`。例如关闭 Web 面板：

```dotenv
XIUXIAN_WEB_STATUS=false
```

Linux/Termux 保存后执行 `xiu2 restart`。Docker 的 `stop/start` 不重新读取 `config/runtime.env`，
请先备份并安排人工维护后重新创建容器；脚本不会自动删除重建。Windows 请设置系统环境变量 `XIUXIAN_WEB_STATUS=false` 后重新运行“启动修仙.bat”。

## Termux 原生安装

```bash
curl -fsSL https://raw.githubusercontent.com/liyw0205/nonebot_plugin_xiuxian_2_pmv/main/scripts/install_termux.sh | bash
```

自定义目录：

```bash
curl -fsSL https://raw.githubusercontent.com/liyw0205/nonebot_plugin_xiuxian_2_pmv/main/scripts/install_termux.sh \
  | bash -s -- install "$HOME/xiuxian"
```

也可显式指定共同参数：

```bash
curl -fsSL https://raw.githubusercontent.com/liyw0205/nonebot_plugin_xiuxian_2_pmv/main/scripts/install_termux.sh \
  | bash -s -- install --source-mode release --mirror accelerated \
      --target "$HOME/xiuxian" --venv "$HOME/myenv"
```

更新和依赖：

```bash
xiu2 update
xiu2 update-deps
termux-wake-lock
```

Termux 的 `xiu2 update` 会自动下载最新安装器。本机保存的 `install_termux.sh` 不会随插件包更新；手动运行前请从上方地址重新下载最新版脚本。

若使用 proot 容器，进入容器后使用 Linux 安装脚本，不要在容器中执行原生 Termux 脚本。

## Windows

一键脚本：

https://raw.githubusercontent.com/liyw0205/nonebot_plugin_xiuxian_2_pmv/main/scripts/install.bat

Windows 更新时请从上方地址重新下载最新版 `install.bat` 再运行。已保存的批处理文件不会由 `project.tar.gz` 自动更新。

需要 Python 3.13、Git 和可用的 NoneBot 环境。详细配置格式见 [配置与环境变量](configuration.md)。

## 手动安装原则

1. 创建 Python 3.13 虚拟环境。
2. 安装 `nb-cli` 和根目录 `requirements.txt`。
3. 创建启用 OneBot V11 与 QQ 适配器的 NoneBot 项目。
4. 将 `nonebot_plugin_xiuxian_2` 放入项目 `src/plugins/`。
5. 在 `pyproject.toml` 配置 `plugin_dirs = ["src/plugins"]`。
6. 配置 `.env` / `.env.dev` 后执行 `nb run`。

不要依赖临时 `PYTHONPATH` 修复插件发现问题。

## 连接 NapCat / OneBot

NoneBot 默认监听：

```text
ws://127.0.0.1:8080/onebot/v11/ws
```

NapCat WebUI 中新增并启用“WebSocket 客户端”，填入上述地址。若 NapCat 与 xiu2 不在同一主机，将 `127.0.0.1` 替换为 xiu2 主机地址，并检查防火墙。

OneBot V11 access token 为可选鉴权，默认不需要生成或配置。若启用，在 NoneBot `.env.dev` 设置 `ONEBOT_V11_ACCESS_TOKEN`，并在 NapCat WebSocket 客户端设置相同值；不启用时应限制在本机或可信网络中连接。

Web 管理面板使用独立端口 `5888`，不要与 OneBot 的 `8080` 混用。
