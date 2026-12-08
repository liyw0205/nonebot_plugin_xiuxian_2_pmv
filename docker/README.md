# 修仙2 Docker

预构建资产（文件仓库 Release）：  
https://github.com/liyw0205/nonebot_plugin_xiuxian_2_pmv_file/releases/tag/docker-latest

## 资产结构（v2：base + plugin）

| 文件 | 说明 |
|------|------|
| `manifest.json` | 总清单（md5 / 版本 / 分片列表） |
| `xiuxian2-base-amd64.tar.gz.part00..N` | 底座镜像分片（系统+依赖，变更少） |
| `xiuxian2-plugin-latest.tar.gz` | **仅插件**单包（日常更新只下这个） |

运行时：

- 镜像：`xiuxian2:latest`（由 base 导入）
- 插件目录挂载到容器：`DIR/plugin/nonebot_plugin_xiuxian_2` → `/app/src/plugins/nonebot_plugin_xiuxian_2`（可写，**Web 更新可直接写插件**）

> 教程与脚本以主仓库为准：  
> https://github.com/liyw0205/nonebot_plugin_xiuxian_2_pmv

## 一键安装

```bash
curl -fsSL https://raw.githubusercontent.com/liyw0205/nonebot_plugin_xiuxian_2_pmv/main/scripts/install_docker.sh | bash

# 自定义目录
curl -fsSL https://raw.githubusercontent.com/liyw0205/nonebot_plugin_xiuxian_2_pmv/main/scripts/install_docker.sh | bash -s -- install /root/xiuxian2-docker
```

## 更新

```bash
# smart：对比 manifest md5，base 不变则只下 plugin
curl -fsSL https://raw.githubusercontent.com/liyw0205/nonebot_plugin_xiuxian_2_pmv/main/scripts/install_docker.sh | bash -s -- update

# 仅插件
curl -fsSL https://raw.githubusercontent.com/liyw0205/nonebot_plugin_xiuxian_2_pmv/main/scripts/install_docker.sh | bash -s -- update --plugin

# 强制 base + plugin
curl -fsSL https://raw.githubusercontent.com/liyw0205/nonebot_plugin_xiuxian_2_pmv/main/scripts/install_docker.sh | bash -s -- update --full
```

## 管理

```bash
curl -fsSLo install_docker.sh https://raw.githubusercontent.com/liyw0205/nonebot_plugin_xiuxian_2_pmv/main/scripts/install_docker.sh
chmod +x install_docker.sh
./install_docker.sh start|stop|status|logs
```

## 运行环境变量

安装器会生成两个不同用途的配置文件：

- `config/.env.dev`：NoneBot 自身配置，例如 `SUPERUSERS`、`QQ_BOTS`、`HOST`、`PORT`。
- `config/runtime.env`：传给容器进程的插件环境变量，由 `docker run --env-file` 加载。

`runtime.env` 默认启用 `XIUXIAN_PROJECT_DIR=/app`、`XIUXIAN_WEB_STATUS=true` 和 `XIUXIAN_WEB_PORT=5888`，其余变量按需取消注释。
新建容器默认把 Web 映射到宿主 `127.0.0.1:5888`。可通过安装脚本环境变量 `XIUXIAN_DOCKER_WEB_BIND` 和
`XIUXIAN_DOCKER_WEB_PORT` 设置宿主 IP/端口，容器端口读取 `runtime.env` 中的 `XIUXIAN_WEB_PORT`。
关闭 Web 时不发布该端口。端口校验、多实例和 SSH 隧道说明见 [安装文档](../docs/installation.md#docker)。

Web 的开关/端口在 `runtime.env`，绑定 host 复用 NoneBot `HOST`；适配器来源和消息保留策略在插件 Web 配置页管理。
已有容器的环境和端口映射不会随 `stop/start` 或 `restart` 更新，需备份后安排人工维护。
安装脚本不会删除重建已有容器，涉及 base 替换的更新会停止并提示；仅插件更新保留原重启加载行为。

## 本地构建发布物

```bash
# 产出 manifest + base 分片 + plugin 包
bash scripts/build_docker_release.sh /tmp/xiuxian2-docker-split-release

# 上传到文件仓库 docker-latest（需 gh 登录）
# gh release upload docker-latest -R liyw0205/nonebot_plugin_xiuxian_2_pmv_file --clobber ...
```

## 手动（结构说明）

```bash
# base
cat xiuxian2-base-amd64.tar.gz.part* > xiuxian2-base-amd64.tar.gz
md5sum -c xiuxian2-base-amd64.tar.gz.md5
docker load -i xiuxian2-base-amd64.tar.gz

# plugin
mkdir -p plugin
tar -xzf xiuxian2-plugin-latest.tar.gz -C plugin

docker run -d --name xiuxian2 --restart unless-stopped \
  -p 8080:8080 \
  -p 127.0.0.1:5888:5888 \
  -v "$PWD/data:/app/data" \
  -v "$PWD/logs:/app/logs" \
  -v "$PWD/config/.env:/app/.env:ro" \
  -v "$PWD/config/.env.dev:/app/.env.dev:ro" \
  -v "$PWD/plugin/nonebot_plugin_xiuxian_2:/app/src/plugins/nonebot_plugin_xiuxian_2" \
  --env-file "$PWD/config/runtime.env" \
  xiuxian2:latest
```

OneBot：`ws://宿主机IP:8080/onebot/v11/ws`

上例采用默认 Web 端口5888；自定义监听端口时同步调整映射，禁用 Web 则省略对应 `-p`。
Web：宿主机访问 `http://127.0.0.1:5888`，远程访问使用 SSH 隧道或另行配置绑定地址及访问控制。
