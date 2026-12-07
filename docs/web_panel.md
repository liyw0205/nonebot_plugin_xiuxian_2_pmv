# Web 修仙管理面板

## 面板主题

在「配置管理 → Web面板」选择主题并保存。默认使用「01 青玉工作台」，也可选择
「02 晴空控制台」「03 朱砂案台」「04 石白极简」「05 樱白轻拟物」。五种主题均为浅色，
同时调整导航布局、信息间距与配色。保存后立即应用，无需重启；未保存的预览不会影响下次访问。
配置文件中的 `web_theme` 分别对应 `jade`、`sky`、`cinnabar`、`stone`、`rose`。

浏览器运维入口，与 QQ 游戏共用 `data/xiuxian/` 数据。新 CLI 入口默认只监听 `127.0.0.1`；部署到远端时应由显式 host 配置、反向代理和防火墙共同决定公网暴露范围。

## 访问

| 项目 | 说明 |
|:-----|:-----|
| 开关 | 环境变量 `XIUXIAN_WEB_STATUS`，默认 `true`；设 `false` / `0` / `no` / `off` 后重启可关闭 |
| 地址 | `http://服务器地址:5888`（host 复用 NoneBot `HOST`，端口由 `XIUXIAN_WEB_PORT` 环境变量控制，默认 5888） |
| 登录 | 打开 `/login`，填写 `XIUXIAN_WEB_ADMIN_IDS` JSON 列表中的 ID；未配置时回退 `.env` 的 **`SUPERUSERS`** |
| 管理员配置 | 新 Web factory 始终保留权限边界；未配置 `XIUXIAN_WEB_ADMIN_IDS` 时回退 `SUPERUSERS`，两者都为空则拒绝登录 |

> NoneBot 的 `PORT`（如 8080）是 OneBot / 适配器端口；**管理面板默认 5888**，不要混用。

Docker 安装脚本新建容器默认只发布到宿主 `127.0.0.1`，远程访问需 SSH 隧道或显式绑定地址。
自定义端口、已有容器的环境/映射维护见 [安装说明](installation.md#docker)；启动已有容器不会更新映射。

远程访问时请：

1. 使用 HTTPS 反向代理或限制只允许可信内网访问
2. 使用防火墙限制来源和端口
3. 保持 CSRF、认证与 Host 白名单等安全开关开启

会话密钥：`XIUXIAN_WEB_SECRET_KEY` 环境变量优先，否则配置项，未配置时写入 `data/xiuxian/web_secret_key`。

终端二次确认：必须单独设置环境变量 `XIUXIAN_WEB_TERMINAL_PASSWORD`。该密码仅从进程环境读取，不进入配置文件、配置面板或日志；未配置时终端确认会拒绝授权。确认页 GET 只渲染页面，只有携带正确密码的 POST 才能授权。PTY 会话是单进程 worker 本地资源，多 worker 部署不会共享会话，应使用单 worker 或在外部做明确的路由粘滞与隔离。

## QQ 官方机器人扫码绑定

在管理面板 `/config` 可选择“开始扫码绑定”展示本机二维码，或点击旁边的“快捷绑定”由浏览器打开 QQ 官方 connect 页面并申请跳转 QQ。QQ 返回 `status=2` 即协议确认完成；面板会立即停止轮询、缓存完成状态并原子写入配置，避免重复查询又显示未完成。当前项目 `.env.dev` 的 `QQ_BOTS` 会被替换为本次 AppID/Secret，启用 `use_websocket=true`，并自动设置 `c2c_group_at_messages=true`、`direct_message=true`。

- 绑定任务与完成状态仅保存在进程内，10 分钟过期。
- Secret 不会返回到浏览器、写入日志或保存到插件数据目录。
- 原 `.env.dev` 会备份为 `.env.dev.bak`。
- 同 AppID 重新绑定时保留它原有的 `intent` 等扩展字段；不同 AppID 会替换原机器人列表。
- 完成后面板常驻显示“立即重启”按钮，由管理员主动点击确认。Linux/Termux 一键安装和存在可验证 `manage.sh restart` 的部署可自动重启；Docker、Windows、普通裸 `nb run` 只显示人工命令，不会结束无法自动拉起的宿主进程。
- 新生成的 Linux 管理脚本带 Bash shebang；旧版无 shebang 脚本仅在可确认为项目管理器且 Bash 可用时兼容执行，不能回退到 `/bin/sh`。不可执行/不可读/缺解释器会拒绝提交并显示原因。
- “重启任务已提交”仅代表排队，不代表重启完成。后台启动失败会记录 `Web restart launch failed [定位号]`，可据日志排查，不会伪报已重启。


| 模块 | 路径 | 说明 |
|:-----|:-----|:-----|
| 首页 | `/` | Bot / 玩家 / 资源概览 |
| 数据库 | `/database` | 浏览编辑 SQLite（受写入开关约束） |
| 指令中心 | `/commands` | Web 执行管理类指令 |
| 指令开关 | `/command-registry` 等 | 按模块批量启停命令（若已启用） |
| 活动 | `/activity` | 活动与模板 |
| 发放中心 | `/reward-center` | 奖励发放记录 |
| 配置 | `/config` | 可视化改配置、QQ 官方机器人扫码绑定（替换本地 `QQ_BOTS`，重启后仅连接本次机器人） |
| **定时任务** | `/scheduler` | 查看 / 启停 / 改计划 / 手动运行（见下） |
| 消息 | `/messages` | 会话、发送、撤回 |
| 经济流水 | `/economy_logs` | 灵石等日志 |
| 日志 | `/logs` | 运行日志 |
| 备份 | `/backups` | 本地/云端备份恢复 |
| 更新 | `/update` | GitHub Release 检查与更新（管理员权限） |
| 终端 | `/terminal` | 浏览器终端（管理员权限并需二次确认，高风险） |

关闭面板：Linux/Termux 编辑项目根 `runtime.env`，设置 `XIUXIAN_WEB_STATUS=false` 后重启。
Docker 在 `config/runtime.env` 设置同名变量，但已有容器普通重启不会重新读取该文件，需备份后安排人工维护重建；安装脚本不会自动重建。
Windows 设置同名系统环境变量后重新运行启动脚本。

## 定时任务页

路径：`/scheduler`（移动端已做卡片布局）。

### 能做什么

- 查看全部 APScheduler 任务：中文名、下次执行、当前计划  
- 启用 / 禁用  
- **改计划**：点选常用周期（每小时 / 每 2 小时 / 每天 / 每周一…）后点「保存计划」  
- 也可手写一条 cron：`分 时 日 月 周`（例：`0 * * * *` = 每小时）  
- **立即运行**一次并查看结果  

### 名称说明

页面优先显示中文标题，例如：

| 内部 id / 函数 | 显示名 |
|:---------------|:-------|
| `auto_harvest` | 灵田傀儡自动收取 |
| `backup_database_files` | 数据库备份 |
| `materialsupdate_` / `sect_materials_grant` | 发放宗门资材 |
| `limit_all_stamina_` / `recover_user_stamina` | 体力恢复 |

旧版本未写 `id=` 的任务可能以 UUID 出现在列表；只要函数名可识别，仍会显示中文名。**重启 bot** 后会换成稳定 id。

### 计划文案

| 原始 | 显示 |
|:-----|:-----|
| 时=`*/4` 分=`10` | 每 4 小时的第 10 分 |
| 时=`*` 分=`0` | 每小时 |
| 时=`0` 分=`0` | 每天 00:00 |

计划覆盖持久化在数据目录 `scheduler_overrides.json`（运行期文件，勿当源码提交）。

## 安全控制

可在配置文件或 Web 配置页调整：

| 配置 | 默认 | 说明 |
|:-----|:----:|:-----|
| `web_require_csrf` | 开 | 写请求必须携带 CSRF Token |
| `web_allowed_hosts` | 空 | Host 白名单；空表示不限制 |
| `web_session_cookie_secure` | 关 | HTTPS 反向代理场景建议开启 |
| `web_session_lifetime_minutes` | `720` | 登录会话有效期（分钟） |

每个 Flask 端点必须在 `adapters/web/access.py` 声明权限类别。数据库写入、消息发送、备份恢复、更新、定时任务和终端分别使用独立权限类别；当前管理员登录后可访问对应类别。终端还需要二次确认，未声明端点一律拒绝。

本机上传接口仅允许本地请求免登录；新 Web factory 的其它页面和 API 依赖管理员会话。`XIUXIAN_WEB_ADMIN_IDS` 为空时回退 `SUPERUSERS`，两者都为空则拒绝登录；兼容旧 Web 的本机免登录行为只在旧服务显式启用且仅适合受控调试环境。

更细的数据层与路径约定见 [database_web_governance.md](database_web_governance.md)。
