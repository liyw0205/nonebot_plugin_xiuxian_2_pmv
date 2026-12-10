#!/bin/bash

# 颜色定义
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
PURPLE='\033[0;35m'
CYAN='\033[0;36m'
WHITE='\033[1;37m'
NC='\033[0m'

# 全局变量
REPO_OWNER="liyw0205"
REPO_NAME="nonebot_plugin_xiuxian_2_pmv"
RELEASE_TAG="${XIUXIAN_RELEASE_TAG:-latest}" # latest 或明确的 vMAJOR.MINOR.PATCH
RELEASE_ASSET="project.tar.gz" # 固定的 GitHub Release 资产名
ACCELERATED_PROXIES=(
    "https://gh-proxy.com/"
    "https://ghfast.top/"
    "https://ghproxy.vip/"
    "https://gh-proxy.org/"
)

# 备份相关
TEMP_OLD_CONFIG_DATA="" # 临时文件用于存储旧配置
CURRENT_PROJECT_VERSION="unknown" # 用于备份文件名的版本号

# xiuxian_config.py 的正确路径 (相对路径)
XIUXIAN_CONFIG_PATH_REL="src/plugins/nonebot_plugin_xiuxian_2/infrastructure/config/main.py"
XIUXIAN_CONFIG_PATH_ABS="" # 运行时会根据 $DIR 赋值

# Linux 安装/运行默认保持历史环境；命令行 --venv 优先于显式环境变量。
DEFAULT_VENV_PATH="/root/myenv"
VENV_PATH="${XIUXIAN_VENV_PATH:-${VENV_PATH:-$DEFAULT_VENV_PATH}}"

# 需要直接通过 pip 拉取当前索引最新版本的核心依赖。
# 不通过 nb-cli 安装适配器，避免 nb-cli 的适配器版本映射落后于 PyPI。
CORE_PIP_PACKAGES=(
    "nb-cli"
    "nonebot2[fastapi,httpx,websockets,aiohttp]"
    "nonebot-adapter-onebot"
    "nonebot-adapter-qq"
    "nonebot_plugin_apscheduler"
)

PINNED_PYTHON_VERSION=3.13

# 带颜色的输出函数
ui_print() {
    local color=$1
    shift
    case $color in
        red) echo -e "${RED}$*${NC}" ;;
        green) echo -e "${GREEN}$*${NC}" ;;
        yellow) echo -e "${YELLOW}$*${NC}" ;;
        blue) echo -e "${BLUE}$*${NC}" ;;
        purple) echo -e "${PURPLE}$*${NC}" ;;
        cyan) echo -e "${CYAN}$*${NC}" ;;
        white) echo -e "${WHITE}$*${NC}" ;;
        *) echo -e "$*" ;;
    esac
}

# 显示操作状态
show_status() {
    local operation=$1
    local status=$2
    if [ "$status" = "success" ]; then
        ui_print "green" "✓ $operation 成功"
    else
        ui_print "red" "✗ $operation 失败"
    fi
}

# 显示进度
show_progress() {
    ui_print "blue" "正在 $1..."
}

# 读取输入（带默认值）
read_or() {
    local var_name="$1"
    local prompt="$2"
    local default_value="$3"
    local input

    if [[ -r /dev/tty ]] && { true < /dev/tty; } 2>/dev/null; then
        printf "%s (默认: %s): " "$prompt" "$default_value" > /dev/tty
        read -r input < /dev/tty || input=""
    else
        printf "%s (默认: %s): " "$prompt" "$default_value"
        read -r input || input=""
    fi
    if [[ -z "$input" ]]; then
        input="$default_value"
    fi
    eval "$var_name=\"\$input\""
}

# 安全创建目录
ensure_dir() {
    local d="$1"
    mkdir -p "$d" || return 1
    return 0
}

project_venv_matches313() {
    local python_cmd="$1"
    local version
    [[ -x "$python_cmd" ]] || return 1
    version="$("$python_cmd" -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")' 2>/dev/null || true)"
    [[ "$version" == "$PINNED_PYTHON_VERSION" ]]
}

# Generate a prebuilt-runtime installer. No compiler or source build is used.
python313_bootstrap_source() {
    local os machine release python_version
    case "$(uname -s)" in
        Linux) os=unknown-linux-gnu ;;
        Darwin) os=apple-darwin ;;
        *) echo "不支持的预编译 Python 平台: $(uname -s)" >&2; return 1 ;;
    esac
    case "$(uname -m)" in
        x86_64|amd64) machine=x86_64 ;;
        aarch64|arm64) machine=aarch64 ;;
        *) echo "不支持的预编译 Python 架构: $(uname -m)" >&2; return 1 ;;
    esac
    release="${PYTHON313_RELEASE_TAG:-20261208}"
    python_version="${PYTHON313_VERSION:-3.13.18}"
    cat <<PY
set -e
tmp="\$(mktemp -d "\${TMPDIR:-/tmp}/xiuxian-python313.XXXXXX")"
trap 'rm -rf "\$tmp"' EXIT HUP INT TERM
asset="cpython-$python_version+$release-$machine-$os-install_only.tar.gz"
for base in \
  https://github.com/astral-sh/python-build-standalone/releases/download \\
  https://gh-proxy.com/https://github.com/astral-sh/python-build-standalone/releases/download \\
  https://ghfast.top/https://github.com/astral-sh/python-build-standalone/releases/download
do
    echo "正在下载预编译 Python $python_version: \$base" >&2
    if curl -4 -fL --http1.1 --retry 3 --connect-timeout 10 --max-time 420 "\$base/$release/\$asset" -o "\$tmp/python.tar.gz"; then
        break
    fi
done
test -s "\$tmp/python.tar.gz"
tar -xzf "\$tmp/python.tar.gz" -C "\$tmp"
"\$tmp/python/bin/python3" -c 'import ssl, sqlite3, venv'
"\$tmp/python/bin/python3" -m venv "\$tmp/venv"
"\$tmp/venv/bin/python" -c 'import ssl, sqlite3'
test ! -e /usr/local/python313
mv "\$tmp/python" /usr/local/python313
install -m 755 /usr/local/python313/bin/python3.13 /usr/local/bin/python3.13
ln -sfn python3.13 /usr/local/bin/python3
export PATH="/usr/local/bin:\$PATH"
/usr/local/bin/python3.13 -c 'import ssl, sqlite3, venv; assert __import__("sys").version_info[:2] == (3, 13)'
echo "Python 3.13 已安装到 /usr/local/python313" >&2
PY
}

find_python313() {
    local candidate base version seen="" candidates=()
    candidates+=("/usr/local/bin/python3.13" "${XIUXIAN_PYTHON:+$XIUXIAN_PYTHON/bin/python3.13}")
    if command -v python3.13 >/dev/null 2>&1; then
        candidates+=("$(command -v python3.13)")
    fi
    while IFS= read -r candidate; do
        [[ -n "$candidate" ]] && candidates+=("$candidate")
    done < <(find /root -maxdepth 6 -type f -path '*/bin/python3.13' -print 2>/dev/null | sort)

    for candidate in "${candidates[@]}"; do
        [[ -n "$candidate" && -x "$candidate" ]] || continue
        base="$(readlink -f "$candidate" 2>/dev/null || printf '%s' "$candidate")"
        case " $seen " in *" $base "*) continue ;; esac
        seen="$seen $base"
        version="$("$candidate" -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")' 2>/dev/null || true)"
        if [[ "$version" == "$PINNED_PYTHON_VERSION" ]]; then
            printf '%s\n' "$candidate"
            return 0
        fi
    done
    return 1
}

ensure_python313() {
    local python bootstrap
    if python="$(find_python313)"; then
        PYTHON313="$python"
        export PYTHON313
        return 0
    fi

    if [[ "${XIUXIAN_PYTHON_INSTALL:-1}" != 1 ]]; then
        echo "未找到 Python 3.13；请设置 XIUXIAN_PYTHON 指向包含 bin/python3.13 的环境" >&2
        return 1
    fi
    if [[ "$(id -u)" != 0 ]]; then
        echo "安装 Python 3.13 需要 root；也可设置 XIUXIAN_PYTHON 指向已有 3.13" >&2
        return 1
    fi

    bootstrap="$(mktemp "${TMPDIR:-/tmp}/xiuxian-python313-bootstrap.XXXXXX")" || return 1
    if ! python313_bootstrap_source > "$bootstrap" || ! bash -n "$bootstrap"; then
        rm -f "$bootstrap"
        return 1
    fi
    bash "$bootstrap"
    rm -f "$bootstrap"
    python="$(find_python313)" || {
        echo "预编译 Python 3.13 安装后仍无法运行" >&2
        return 1
    }
    PYTHON313="$python"
    export PYTHON313
}

ensure_project_venv313() {
    local venv_dir="$1" use_system_site="${2:-0}"
    local python_cmd
    ensure_python313 || return 1
    project_venv_matches313 "$venv_dir/bin/python" && return 0

    if [[ -e "$venv_dir" && ! -d "$venv_dir" ]]; then
        echo "虚拟环境路径存在且不是目录: $venv_dir" >&2
        return 1
    fi
    if [[ -d "$venv_dir" && -n "$(ls -A "$venv_dir" 2>/dev/null || true)" ]]; then
        echo "检测到旧版或不可用虚拟环境，确认完整重建: $venv_dir" >&2
    fi

    rm -rf "$venv_dir"
    python_cmd="$PYTHON313"
    if [[ "$use_system_site" == 1 ]]; then
        "$python_cmd" -m venv --system-site-packages "$venv_dir" || return 1
    else
        "$python_cmd" -m venv "$venv_dir" || return 1
    fi
    project_venv_matches313 "$venv_dir/bin/python" || return 1
    "$venv_dir/bin/python" -m pip --version >/dev/null 2>&1
}

ensure_default_env_files() {
    ensure_dir "$DIR" || return 1

    if [[ ! -f "$DIR/.env" ]]; then
        cat <<'EOF' > "$DIR/.env"
ENVIRONMENT=dev
DRIVER=~fastapi+~httpx+~websockets+~aiohttp
EOF
        show_status "创建默认 .env" "success"
    fi

    if [[ ! -f "$DIR/.env.dev" ]]; then
        cat <<'EOF' > "$DIR/.env.dev"
LOG_LEVEL=INFO

SUPERUSERS = ["123456"]
COMMAND_START = [""]
NICKNAME = ["堂堂"]
DEBUG = False
HOST = 0.0.0.0
PORT = 8080
EOF
        show_status "创建默认 .env.dev" "success"
    fi
}

print_installed_dependency_versions() {
    local python_cmd="$1"
    "$python_cmd" - <<'PY' 2>/dev/null || true
import importlib.util
from importlib import metadata

packages = {
    "nb-cli": "nb_cli",
    "nonebot2": "nonebot",
    "nonebot-adapter-onebot": "nonebot.adapters.onebot.v11",
    "nonebot-adapter-qq": "nonebot.adapters.qq",
    "nonebot-plugin-apscheduler": "nonebot_plugin_apscheduler",
}

def module_location(module_name: str) -> str:
    spec = importlib.util.find_spec(module_name)
    if spec is None:
        return "未找到模块"
    if spec.submodule_search_locations:
        return next(iter(spec.submodule_search_locations))
    return spec.origin or "未知路径"

print("当前核心依赖版本和安装路径：")
for package, module_name in packages.items():
    try:
        version = metadata.version(package)
    except metadata.PackageNotFoundError:
        continue
    print(f"  {package}: {version}")
    print(f"    {module_name}: {module_location(module_name)}")
PY
}

# 直接使用 pip 更新核心依赖和 requirements.txt。
# pip 会从当前配置的索引源拉取最新可用版本，例如 nonebot-adapter-qq 1.7.1。
reinstall_packages_without_record() {
    local python_cmd="$1"
    shift
    local -a missing=()
    local requirement package
    for requirement in "$@"; do
        package="${requirement%%[<>=!~ ]*}"
        if ! "$python_cmd" -c 'import importlib.metadata as m, sys; d=m.distribution(sys.argv[1]); assert d.version and any(str(p).endswith(".dist-info/RECORD") for p in (d.files or []))' "$package" >/dev/null 2>&1; then
            # Pin the currently visible version. An unconstrained download may
            # select a newer wheel while the local simple index serves an old one.
            missing+=("$("$python_cmd" -c 'import importlib.metadata as m, sys; print(f"{sys.argv[1]}=={m.version(sys.argv[1])}")' "$package")")
        fi
    done
    ((${#missing[@]} == 0)) && return 0
    ui_print "yellow" "检测到无 RECORD 的包，原位重装以修复依赖元数据：${missing[*]}"
    local wheel_dir
    wheel_dir="$(mktemp -d)"
    if ! "$python_cmd" -m pip download --no-deps --only-binary=:all: --dest "$wheel_dir" "${missing[@]}" >/dev/null 2>&1; then
        rm -rf "$wheel_dir"
        return 1
    fi
    if ! "$python_cmd" -m pip install --no-cache-dir --ignore-installed --no-deps --force-reinstall "$wheel_dir"/*.whl >/dev/null 2>&1; then
        rm -rf "$wheel_dir"
        return 1
    fi
    rm -rf "$wheel_dir"
    for requirement in "${missing[@]}"; do
        package="${requirement%%==*}"
        "$python_cmd" -c 'import importlib.metadata as m, sys; d=m.distribution(sys.argv[1]); assert d.version and any(str(p).endswith(".dist-info/RECORD") for p in (d.files or []))' "$package" >/dev/null 2>&1 || return 1
    done
}

upgrade_python_dependencies() {
    local python_cmd="$VENV_PATH/bin/python"

    ensure_install_venv || return 1
    if ! project_venv_matches313 "$python_cmd"; then
        ui_print "red" "虚拟环境不是 Python 3.13：$python_cmd"
        return 1
    fi
    show_status "检测 Python 3.13 虚拟环境 $VENV_PATH" "success"

    "$python_cmd" -m pip --version > /dev/null 2>&1 || {
        ui_print "red" "当前 Python 未安装 pip：$python_cmd"
        return 1
    }

    "$python_cmd" -m pip config set global.index-url https://mirrors.tuna.tsinghua.edu.cn/pypi/web/simple > /dev/null 2>&1 || true
    show_status "设置 pip 镜像源为清华源" "success"

    show_progress "升级 pip"
    "$python_cmd" -m pip install -U pip > /dev/null 2>&1 || {
        show_status "升级 pip" "failure"
        return 1
    }
    show_status "升级 pip" "success"

    show_progress "升级 NoneBot 核心、驱动、适配器和常用插件"
    local -a core_packages=()
    local core_package
    for core_package in "${CORE_PIP_PACKAGES[@]}"; do
        core_packages+=("${core_package%%[[]*}")
    done
    reinstall_packages_without_record "$python_cmd" "${core_packages[@]}" || {
        show_status "修复核心依赖元数据" "failure"
        return 1
    }
    if ! "$python_cmd" -m pip install -U --upgrade-strategy eager "${CORE_PIP_PACKAGES[@]}" >/dev/null 2>&1; then
        ui_print "red" "核心依赖升级失败；常见原因是共享环境缺少 RECORD 或某个依赖约束冲突。"
        show_status "升级核心依赖" "failure"
        return 1
    fi
    show_status "升级核心依赖" "success"

    if [[ -f "$DIR/requirements.txt" ]]; then
        show_progress "升级项目依赖（requirements.txt）"
        local -a required_packages=()
        mapfile -t required_packages < <(sed -E '/^[[:space:]]*(#|$)/d; s/^[[:space:]]*([^=<>!~ \[%]+).*/\1/' "$DIR/requirements.txt")
        reinstall_packages_without_record "$python_cmd" "${required_packages[@]}" || {
            show_status "修复依赖元数据" "failure"
            return 1
        }
        "$python_cmd" -m pip install -U --upgrade-strategy eager -r "$DIR/requirements.txt" > /dev/null 2>&1 || {
            show_status "升级项目依赖（requirements.txt）" "failure"
            return 1
        }
        show_status "升级项目依赖（requirements.txt）" "success"
    else
        ui_print "yellow" "未找到 requirements.txt，跳过项目依赖更新"
    fi

    print_installed_dependency_versions "$python_cmd"
    return 0
}

ensure_install_venv() {
    local python_cmd="$VENV_PATH/bin/python"
    if project_venv_matches313 "$python_cmd"; then
        show_status "复用 Python 3.13 虚拟环境 $VENV_PATH" "success"
        return 0
    fi
    if [[ -e "$VENV_PATH" ]]; then
        if [[ "${INSTALL_YES:-1}" != 1 ]]; then
            read_or PYTHON313_REBUILD "将旧版虚拟环境重建为 Python 3.13 并重新安装依赖，输入 YES 确认" "YES"
            [[ "$PYTHON313_REBUILD" == YES ]] || return 1
        fi
        show_progress "将旧版虚拟环境重建为 Python 3.13：$VENV_PATH"
    fi
    ensure_project_venv313 "$VENV_PATH" || {
        ui_print "red" "无法创建 Python 3.13 虚拟环境：$VENV_PATH"
        ui_print "yellow" "可设置 XIUXIAN_PYTHON=PATH（PATH 内有 bin/python3.13）；缺失时会下载预编译运行时，不会编译。"
        return 1
    }
    show_status "创建 Python 3.13 虚拟环境" "success"
}

# 检查 bc，如果不存在则退回 awk
check_bc_command() {
    if ! command -v bc &> /dev/null; then
        ui_print "yellow" "检测到bc命令不可用，正在尝试安装..."
        if command -v apt &> /dev/null; then
            apt update > /dev/null 2>&1 && apt install -y bc > /dev/null 2>&1
        elif command -v yum &> /dev/null; then
            yum install -y bc > /dev/null 2>&1
        elif command -v dnf &> /dev/null; then
            dnf install -y bc > /dev/null 2>&1
        else
            ui_print "yellow" "无法自动安装bc，将使用awk进行数值比较"
            return 1
        fi

        if command -v bc &> /dev/null; then
            ui_print "green" "✓ bc安装成功"
            return 0
        else
            ui_print "yellow" "bc安装失败，将使用awk进行数值比较"
            return 1
        fi
    fi
    return 0
}

# 数值比较（兼容无bc）
compare_numbers() {
    local num1=$1
    local op=$2
    local num2=$3
    if command -v bc &> /dev/null; then
        echo "$num1 $op $num2" | bc -l
    else
        awk "BEGIN {print ($num1 $op $num2)}"
    fi
}

# 测试代理
test_proxy() {
    local proxy_url="$1"
    local test_url="${2:-https://github.com/$REPO_OWNER/$REPO_NAME/releases/$RELEASE_TAG/download/$RELEASE_ASSET}"
    local full_url="${proxy_url}${test_url}"
    local temp_file
    local cost
    local magic=""

    if ! command -v curl &> /dev/null; then
        echo "999999"
        return 1
    fi

    temp_file="$(mktemp)" || {
        echo "999999"
        return 1
    }

    cost="$(
        curl -fL -r 0-4095 --connect-timeout 5 --max-time 12 -o "$temp_file" -s -w '%{time_total}' "$full_url" 2>/dev/null || true
    )"

    if [[ -s "$temp_file" ]]; then
        magic="$(head -c 2 "$temp_file" | od -An -tx1 | tr -d ' \n')"
    fi
    rm -f "$temp_file"

    if [[ -n "$cost" && "$magic" == "1f8b" ]]; then
        awk -v n="$cost" 'BEGIN { printf "%d", n * 1000 }'
        return 0
    fi

    echo "999999"
    return 1
}

# 获取可用代理列表
get_available_proxies() {
    local proxies=("${ACCELERATED_PROXIES[@]}")

    local proxy_latency=()
    local total=${#proxies[@]}
    local current=0

    ui_print "yellow" "正在测试代理服务器拼接下载可用性和延迟..."
    for proxy in "${proxies[@]}"; do
        current=$((current + 1))
        printf "\r${BLUE}进度: %d/%d - 测试 %s${NC}" "$current" "$total" "$proxy"
        latency=$(test_proxy "$proxy")
        proxy_latency+=("$latency:$proxy")

        if (( $(compare_numbers "$latency" "<" "999999") )); then
            ui_print "green" "\n✓ $proxy 可达 (延迟: ${latency}ms)"
        else
            ui_print "red" "\n✗ $proxy 不可达"
        fi
    done
    echo # 确保最后有一个换行

    local available_proxies_with_latency=()
    for item in "${proxy_latency[@]}"; do
        latency=$(echo "$item" | cut -d':' -f1)
        if (( $(compare_numbers "$latency" "<" "999999") )); then
            available_proxies_with_latency+=("$item")
        fi
    done

    # 按延迟排序
    IFS=$'\n' sorted_proxies_with_latency=($(sort -t: -k1 -n <<< "${available_proxies_with_latency[*]}"))
    unset IFS

    if [ ${#sorted_proxies_with_latency[@]} -eq 0 ]; then
        ui_print "red" "没有找到可用代理服务器"
        return 1
    fi

    ui_print "green" "找到 ${#sorted_proxies_with_latency[@]} 个可用代理（按延迟排序）："
    for i in "${!sorted_proxies_with_latency[@]}"; do
        latency=$(echo "${sorted_proxies_with_latency[$i]}" | cut -d':' -f1)
        proxy=$(echo "${sorted_proxies_with_latency[$i]}" | cut -d':' -f2-)
        ui_print "cyan" "  $((i+1)). $proxy (延迟: ${latency}ms)"
    done
    echo

    AVAILABLE_PROXIES=()
    for item in "${sorted_proxies_with_latency[@]}"; do
        proxy=$(echo "$item" | cut -d':' -f2-)
        AVAILABLE_PROXIES+=("$proxy")
    done

    return 0
}

# 选择代理
get_proxy_choice() {
    PROXY=""
    case "${MIRROR_MODE:-auto}" in
        direct) return 0 ;;
        accelerated)
            PROXY="${ACCELERATED_PROXIES[0]}"
            return 0
            ;;
        custom)
            PROXY="$MIRROR_URL"
            return 0
            ;;
        auto) ;;
    esac

    ui_print "yellow" "请选择是否使用下载代理："
    ui_print "white" "1：自动选择最低延迟可用代理（默认）"
    ui_print "white" "2：手动选择可用代理"
    ui_print "white" "3：不使用代理"
    ui_print "white" "4：自定义代理"
    echo

    read_or PROXY_CHOICE "请选择代理选项 (1-4)" "1"

    case "$PROXY_CHOICE" in
        1)
            check_bc_command # 确保bc或awk可用
            if get_available_proxies; then
                PROXY="${AVAILABLE_PROXIES[0]}"
                latency=$(echo "${sorted_proxies_with_latency[0]}" | cut -d':' -f1)
                ui_print "green" "✓ 自动选择代理：$PROXY (延迟: ${latency}ms)"
            else
                ui_print "yellow" "未找到可用代理，将直连"
            fi
            ;;
        2)
            check_bc_command
            if get_available_proxies; then
                read_or PROXY_INDEX "请选择代理编号 (1-${#AVAILABLE_PROXIES[@]})" "1"
                if [[ "$PROXY_INDEX" =~ ^[0-9]+$ ]] && [ "$PROXY_INDEX" -ge 1 ] && [ "$PROXY_INDEX" -le "${#AVAILABLE_PROXIES[@]}" ]; then
                    PROXY="${AVAILABLE_PROXIES[$((PROXY_INDEX-1))]}"
                    ui_print "green" "✓ 已选择代理：$PROXY"
                else
                    ui_print "yellow" "无效编号，将直连"
                fi
            else
                ui_print "yellow" "未找到可用代理，将直连"
            fi
            ;;
        3)
            ui_print "green" "✓ 不使用代理"
            ;;
        4)
            read_or CUSTOM_PROXY "请输入自定义代理地址(如 https://xxx/)" ""
            if [[ -n "$CUSTOM_PROXY" ]]; then
                check_bc_command
                latency=$(test_proxy "$CUSTOM_PROXY")
                if (( $(compare_numbers "$latency" "<" "999999") )); then
                    PROXY="$CUSTOM_PROXY"
                    ui_print "green" "✓ 自定义代理可用：$PROXY"
                else
                    ui_print "yellow" "自定义代理不可达，将直连"
                fi
            else
                ui_print "yellow" "未输入代理地址，将直连"
            fi
            ;;
        *)
            ui_print "yellow" "无效选项，将直连"
            ;;
    esac
}

# 下载release资源（支持代理重试）
download_release_resource() {
    local release_url="$1"
    local download_path="$2"
    local proxy_urls="$3"

    show_progress "下载release资源文件"

    local proxy_array=()
    if [[ -n "$proxy_urls" && "$proxy_urls" != " " ]]; then
        proxy_array=("$proxy_urls" "")
    else
        proxy_array=("")
    fi

    for proxy_url in "${proxy_array[@]}"; do
        local download_full_url
        if [[ -n "$proxy_url" ]]; then
            download_full_url="${proxy_url}${release_url}"
            ui_print "cyan" "尝试代理下载: $download_full_url"
        else
            download_full_url="$release_url"
            ui_print "cyan" "尝试直连下载: $download_full_url"
        fi

        if command -v wget &> /dev/null; then
            if wget -q -O "$download_path" "$download_full_url" \
                && tar -tzf "$download_path" >/dev/null 2>&1; then
                return 0
            fi
        elif command -v curl &> /dev/null; then
            if curl -sSfL -o "$download_path" "$download_full_url" \
                && tar -tzf "$download_path" >/dev/null 2>&1; then
                return 0
            fi
        else
            ui_print "red" "错误: 未找到wget或curl命令用于下载"
            return 1
        fi

        rm -f "$download_path" 2>/dev/null
        ui_print "yellow" "下载失败，尝试下一个方式..."
    done

    return 1 # 所有方式都失败
}

validate_release_reference() {
    if [[ "$RELEASE_TAG" != "latest" && ! "$RELEASE_TAG" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
        ui_print "red" "无效 release tag：$RELEASE_TAG"
        return 1
    fi
    [[ "$RELEASE_ASSET" == "project.tar.gz" ]]
}

# 解压资源
extract_release_resource() {
    local archive_path="$1"
    local extract_dir="$2"
    local wrapper_dir
    local top_level_dirs=()

    show_progress "解压release资源文件"
    rm -rf "$extract_dir"
    ensure_dir "$extract_dir" || return 1

    if [[ "$archive_path" == *.tar.gz ]]; then
        tar -xzf "$archive_path" -C "$extract_dir" || return 1
    elif [[ "$archive_path" == *.zip ]]; then
        if command -v unzip &> /dev/null; then
            unzip -q "$archive_path" -d "$extract_dir" || return 1
        else
            ui_print "red" "错误: 未找到unzip命令用于解压zip文件"
            return 1
        fi
    else
        ui_print "red" "错误: 不支持的压缩格式（仅支持 .tar.gz 或 .zip）"
        return 1
    fi

    # Release 可能是仓库根目录，也可能额外包了一层目录，统一成固定布局。
    if [[ ! -d "$extract_dir/nonebot_plugin_xiuxian_2" ]]; then
        while IFS= read -r -d "" wrapper_dir; do
            top_level_dirs+=("$wrapper_dir")
        done < <(find "$extract_dir" -mindepth 1 -maxdepth 1 -type d -print0)

        if [[ ${#top_level_dirs[@]} -eq 1 && -d "${top_level_dirs[0]}/nonebot_plugin_xiuxian_2" ]]; then
            wrapper_dir="${top_level_dirs[0]}"
            cp -a "$wrapper_dir/." "$extract_dir/" || return 1
            rm -rf "$wrapper_dir"
        fi
    fi

    if [[ ! -f "$extract_dir/nonebot_plugin_xiuxian_2/__init__.py" ]]; then
        ui_print "red" "错误: Release 包缺少 nonebot_plugin_xiuxian_2/__init__.py，拒绝覆盖现有安装。"
        return 1
    fi

    return 0
}

replace_plugin_source() {
    local source_dir="$1"
    local target_dir="$DIR/src/plugins/nonebot_plugin_xiuxian_2"
    local staging_dir="$DIR/src/plugins/.nonebot_plugin_xiuxian_2.new.$$"
    local previous_dir="$DIR/src/plugins/.nonebot_plugin_xiuxian_2.old.$$"

    rm -rf "$staging_dir" "$previous_dir"
    ensure_dir "$staging_dir" || return 1
    cp -a "$source_dir/." "$staging_dir/" || { rm -rf "$staging_dir"; return 1; }

    if [[ -d "$target_dir" && -f "$staging_dir/infrastructure/filesystem/layout_upgrade.py" ]]; then
        "$VENV_PATH/bin/python" "$staging_dir/infrastructure/filesystem/layout_upgrade.py" \
            "$target_dir" "$staging_dir" || { rm -rf "$staging_dir"; return 1; }
    fi
    if [[ -d "$target_dir" ]]; then
        mv "$target_dir" "$previous_dir" || { rm -rf "$staging_dir"; return 1; }
    fi
    if ! mv "$staging_dir" "$target_dir"; then
        [[ -d "$previous_dir" ]] && mv "$previous_dir" "$target_dir"
        return 1
    fi
    rm -rf "$previous_dir"
}

validate_deployment() {
    local plugin_dir="$DIR/src/plugins/nonebot_plugin_xiuxian_2"

    [[ -f "$plugin_dir/__init__.py" ]] || {
        ui_print "red" "错误: 部署后缺少插件入口文件。"
        return 1
    }
    # Shipped tests/ fixtures legitimately import the package by its absolute
    # name (they run from the repository root, never under src/plugins), so
    # only runtime modules are scanned here.
    if grep -R -n -E "(^|[[:space:]])(from|import)[[:space:]]+nonebot_plugin_xiuxian_2([[:space:].]|$)" \
        --include="*.py" --exclude-dir=tests "$plugin_dir" > /dev/null; then
        ui_print "red" "错误: 部署代码仍包含不兼容 src.plugins 命名空间的绝对导入。"
        return 1
    fi
    return 0
}

# 写入/覆盖日志轮转配置 + cron任务
setup_logrotate_and_cron() {
    ensure_dir "$DIR/logs" || return 1
    ensure_dir "/etc/logrotate.d" || { show_status "创建目录 /etc/logrotate.d" "failure"; return 1; }
    ensure_dir "/etc/cron.d" || { show_status "创建目录 /etc/cron.d" "failure"; return 1; }
    ensure_dir "/var/lib/logrotate" || true

    # logrotate 配置文件
    cat <<EOF > "/etc/logrotate.d/$PROJECT_NAME"
"$DIR/${PROJECT_NAME}.log" {
    size 10M
    rotate 10
    compress
    missingok
    notifempty
    copytruncate
    dateext
    dateformat -%Y%m%d-%H%M%S
    olddir $DIR/logs
}
EOF
    if [[ $? -eq 0 ]]; then
        show_status "创建 logrotate 配置 /etc/logrotate.d/$PROJECT_NAME" "success"
    else
        show_status "创建 logrotate 配置 /etc/logrotate.d/$PROJECT_NAME" "failure"
        return 1
    fi

    # cron 配置：每10分钟检查一次日志轮转
    cat <<EOF > "/etc/cron.d/${PROJECT_NAME}_logrotate"
SHELL=/bin/bash
PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
*/10 * * * * root /usr/sbin/logrotate -s /var/lib/logrotate/status /etc/logrotate.d/$PROJECT_NAME >/dev/null 2>&1
EOF
    chmod 644 "/etc/cron.d/${PROJECT_NAME}_logrotate"

    if [[ $? -eq 0 ]]; then
        show_status "创建定时轮转任务 /etc/cron.d/${PROJECT_NAME}_logrotate" "success"
    else
        show_status "创建定时轮转任务 /etc/cron.d/${PROJECT_NAME}_logrotate" "failure"
        return 1
    fi

    return 0
}

# --- 备份/恢复相关函数 ---

backup_before_update() {
    ui_print "yellow" "正在执行更新前自动备份..."

    local TIMESTAMP=$(date +%Y%m%d_%H%M%S)
    local BACKUP_ROOT_DIR="$DIR/data/xiuxian/backups"
    local CONFIG_BACKUP_DIR="$BACKUP_ROOT_DIR/config_backups"

    ensure_dir "$BACKUP_ROOT_DIR" || { ui_print "red" "无法创建备份目录 $BACKUP_ROOT_DIR"; return 1; }
    ensure_dir "$CONFIG_BACKUP_DIR" || { ui_print "red" "无法创建备份目录 $CONFIG_BACKUP_DIR"; return 1; }

    if [ -f "$DIR/data/xiuxian/version.txt" ]; then
        CURRENT_PROJECT_VERSION=$(cat "$DIR/data/xiuxian/version.txt" | tr -d '[:space:]')
    fi

    # 1. 插件文件备份 (模仿 Python enhanced_backup_current_version)
    local PLUGIN_BACKUP_NAME="backup_${TIMESTAMP}_${CURRENT_PROJECT_VERSION}.zip"
    show_progress "创建插件文件备份: ${PLUGIN_BACKUP_NAME}"

    # 排除项 (路径相对于 $DIR)
    local EXCLUDES_ZIP=(
        ".git/*"           # Git 版本控制文件
        ".mypy_cache/*"    # MyPy 类型检查缓存
        ".pytest_cache/*"  # Pytest 测试缓存
        "*/__pycache__/*"  # 所有 __pycache__ 目录
        "*.pyc"            # 编译后的 Python 文件
        "*.bak"            # 备份文件
        "*.tmp"            # 临时文件
        "*.temp"           # 临时文件
        "logs/*"           # 日志目录

        # data/xiuxian 目录下的特定排除项
        "data/xiuxian/backups/*"
        "data/xiuxian/backups/config_backups/*"
        "data/xiuxian/backups/db_backup/*"
        "data/xiuxian/cache/*"
        "data/xiuxian/boss_img/*"
        "data/xiuxian/font/*"
        "data/xiuxian/卡图/*"
        "data/xiuxian/message.db*"
        "data/xiuxian/.message.db.*.migrating"
        "data/xiuxian/activity/activity.db*"
    )

    # 切换到项目根目录执行 zip 命令，确保备份的相对路径正确
    # -x 参数的模式是文件路径相对于 zip 命令执行的当前目录
    ( cd "$DIR" && zip -r -q "${BACKUP_ROOT_DIR}/${PLUGIN_BACKUP_NAME}" \
        "data/xiuxian" \
        "src/plugins/nonebot_plugin_xiuxian_2" \
        -x "${EXCLUDES_ZIP[@]}"
    )
    if [ $? -eq 0 ]; then
        show_status "插件文件备份" "success"
    else
        ui_print "yellow" "警告: 插件文件备份过程中可能出现异常，请检查！"
    fi

    # 2. xiuxian_config.py 配置备份 (模仿 Python backup_all_configs)
    local CONFIG_FILE_PATH
    CONFIG_FILE_PATH="$(current_config_path)"
    local CONFIG_BACKUP_NAME="config_backup_${TIMESTAMP}.json"
    show_progress "创建 xiuxian_config.py 配置快照: ${CONFIG_BACKUP_NAME}"

    if [ -f "$CONFIG_FILE_PATH" ]; then
        echo "{" > "${CONFIG_BACKUP_DIR}/${CONFIG_BACKUP_NAME}"
        grep -E "^[[:space:]]+self\.[a-zA-Z0-9_]+[[:space:]]*=" "$CONFIG_FILE_PATH" | \
        while IFS= read -r line; do
            local var_name=$(echo "$line" | sed -E 's/^[[:space:]]*self\.([a-zA-Z0-9_]+)[[:space:]]*=.*/\1/')
            local var_value_raw=$(echo "$line" | sed -E 's/^[[:space:]]*self\.[a-zA-Z0-9_]+[[:space:]]*=(.*)/\1/')
            # 去除首尾空格
            local var_value=$(echo "$var_value_raw" | sed -E 's/^[[:space:]]*//;s/[[:space:]]*$//')

            # 对值进行 JSON 格式转换和转义
            if [[ "$var_value" =~ ^(True|False)$ ]]; then
                var_value=$(echo "$var_value" | tr '[:upper:]' '[:lower:]')
            elif [[ "$var_value" =~ ^[0-9]+(\.[0-9]+)?$ ]]; then
                : # 数字，保持不变
            elif [[ "$var_value" =~ ^\[.*\]$ ]]; then
                # 对于列表，确保内部引号和转义
                var_value=$(echo "$var_value" | sed -E 's/\"/\\\"/g') # 转义内部双引号
            elif [[ "$var_value" =~ ^\".*\"$ ]] || [[ "$var_value" =~ ^\'.*\'$ ]]; then
                var_value=$(echo "$var_value" | sed -E 's/^[\x27"]|[\x27"]$//g') # 去掉原有引号
                var_value="\"$(echo "$var_value" | sed -E 's/\"/\\\"/g')\"" # 加上双引号并转义
            else
                var_value="\"$(echo "$var_value" | sed -E 's/\"/\\\"/g')\""
            fi
            echo "  \"$var_name\": $var_value,"
        done | sed '$ s/,$//' >> "${CONFIG_BACKUP_DIR}/${CONFIG_BACKUP_NAME}"
        echo "}" >> "${CONFIG_BACKUP_DIR}/${CONFIG_BACKUP_NAME}"

        show_status "xiuxian_config.py 配置快照" "success"
    else
        ui_print "yellow" "警告: 未找到 xiuxian_config.py，跳过配置快照。"
    fi
}

# 提取当前 xiuxian_config.py 中的配置项，以便更新后恢复
current_config_path() {
    local current="${XIUXIAN_CONFIG_PATH_ABS:-$DIR/src/plugins/nonebot_plugin_xiuxian_2/infrastructure/config/main.py}"
    local historical="$DIR/src/plugins/nonebot_plugin_xiuxian_2/xiuxian/xiuxian_config.py"
    # A running pre-migration updater may have merged both layouts while its
    # cached config writer still owns the historical file.
    if [[ -f "$historical" ]]; then
        printf '%s\n' "$historical"
    else
        printf '%s\n' "$current"
    fi
}

extract_old_config_values() {
    local config_file
    config_file="$(current_config_path)"
    if [ -f "$config_file" ]; then
        TEMP_OLD_CONFIG_DATA=$(mktemp)
        cp -- "$config_file" "$TEMP_OLD_CONFIG_DATA" || return 1
        ui_print "green" "✓ 旧配置值已提取到临时文件。"
    else
        ui_print "yellow" "警告: 未找到 xiuxian_config.py，跳过旧配置提取。"
    fi
}

# 将之前提取的配置项写入新的 xiuxian_config.py 文件
apply_old_config_values() {
    local new_config_file="${XIUXIAN_CONFIG_PATH_ABS:-$DIR/src/plugins/nonebot_plugin_xiuxian_2/infrastructure/config/main.py}"
    local migrator="$DIR/src/plugins/nonebot_plugin_xiuxian_2/infrastructure/config/upgrade.py"
    if [[ -n "${TEMP_OLD_CONFIG_DATA:-}" && -f "$TEMP_OLD_CONFIG_DATA" ]]; then
        [[ -f "$new_config_file" && -f "$migrator" ]] || return 1
        show_progress "应用旧配置到新的 xiuxian_config.py"

        "$VENV_PATH/bin/python" "$migrator" "$TEMP_OLD_CONFIG_DATA" "$new_config_file" || return 1

        rm -f "$TEMP_OLD_CONFIG_DATA"
        show_status "旧配置应用" "success"
    else
        ui_print "yellow" "警告: 无法应用旧配置，可能是临时文件或新配置文件不存在。"
    fi
}

# 测试可只加载函数，不执行安装主流程。
if [[ "${XIUXIAN_INSTALLER_LIBRARY_ONLY:-0}" == "1" ]]; then
    return 0 2>/dev/null || exit 0
fi

validate_release_reference || exit 2

# --- 主流程开始 ---

# ---------------- 参数解析 ----------------
DEFAULT_PROJECT_NAME="xiu2"
ACTION="install"
TARGET_INPUT="$DEFAULT_PROJECT_NAME"
SOURCE_MODE="release"
SOURCE_DIR=""
MIRROR_MODE="auto"
MIRROR_URL=""
INSTALL_YES=0
LOG_LINES=80
MANAGER_ARGS=()

usage() {
    cat <<EOF
用法: $0 [install|update|uninstall|start|stop|restart|status|logs|login] [--target PATH] [选项]

选项:
  --source-mode release|source  Release 下载或本地 Git 源码（默认 release）
  --source PATH                 本地源码 checkout 目录
  --mirror auto|direct|accelerated|custom
  --mirror-url URL              custom 镜像前缀
  --target PATH                 安装目录
  --venv PATH                   Python 虚拟环境目录（默认 /root/myenv；也可由 XIUXIAN_VENV_PATH 指定）
  --yes                         确认卸载
  --help                        显示帮助
EOF
}

show_main_menu() {
    ui_print "green" "========================================"
    ui_print "green" "请选择要执行的操作"
    ui_print "white" "1. 安装"
    ui_print "white" "2. 重装（删除目标安装目录后重新安装）"
    ui_print "white" "3. 更新"
    ui_print "white" "4. 更新依赖"
    ui_print "white" "5. 退出"
    ui_print "green" "========================================"

    local choice
    read_or choice "请输入编号" "1"
    case "$choice" in
        1)
            ACTION="install"
            ;;
        2)
            ACTION="reinstall"
            ;;
        3)
            ACTION="update"
            ;;
        4)
            ACTION="update-deps"
            ;;
        5)
            ui_print "yellow" "已退出。"
            exit 0
            ;;
        *)
            ui_print "red" "无效选择：$choice"
            exit 127
            ;;
    esac

    read_or TARGET_INPUT "请输入项目名或绝对路径" "$DEFAULT_PROJECT_NAME"
}

if (($# == 0)); then
    show_main_menu
else
    ACTION_SET=0
    while (($#)); do
        case "$1" in
            install|reinstall|update|update-deps|deps|upgrade-deps|uninstall|start|stop|restart|status|logs|login)
                ((ACTION_SET == 0)) || { ui_print red "只能指定一个动作"; exit 2; }
                ACTION=$1
                ACTION_SET=1
                shift
                ;;
            --target|--directory)
                (($# >= 2)) || { ui_print red "$1 需要路径"; exit 2; }
                TARGET_INPUT=$2
                shift 2
                ;;
            --venv)
                (($# >= 2)) || { ui_print red "--venv 需要路径"; exit 2; }
                VENV_PATH=$2
                shift 2
                ;;
            --source-mode)
                (($# >= 2)) || { ui_print red "--source-mode 需要值"; exit 2; }
                SOURCE_MODE=$2
                shift 2
                ;;
            --source)
                (($# >= 2)) || { ui_print red "--source 需要路径"; exit 2; }
                SOURCE_DIR=$2
                shift 2
                ;;
            --mirror)
                (($# >= 2)) || { ui_print red "--mirror 需要值"; exit 2; }
                MIRROR_MODE=$2
                shift 2
                ;;
            --mirror-url)
                (($# >= 2)) || { ui_print red "--mirror-url 需要 URL"; exit 2; }
                MIRROR_URL=$2
                shift 2
                ;;
            --lines)
                (($# >= 2)) || { ui_print red "--lines 需要正整数"; exit 2; }
                [[ $2 =~ ^[1-9][0-9]*$ ]] || { ui_print red "--lines 需要正整数"; exit 2; }
                LOG_LINES=$2
                shift 2
                ;;
            --yes) INSTALL_YES=1; shift ;;
            -h|--help|help) usage; exit 0 ;;
            install|reinstall|update|update-deps|deps|upgrade-deps|uninstall|start|stop|restart|status|logs|login)
                ui_print red "动作只能放在参数开头"; exit 2
                ;;
            -*) ui_print red "未知选项: $1"; usage; exit 2 ;;
            *)
                [[ "$TARGET_INPUT" == "$DEFAULT_PROJECT_NAME" ]] || { ui_print red "只能指定一个目标目录"; exit 2; }
                TARGET_INPUT=$1
                shift
                ;;
        esac
    done
fi

case "$SOURCE_MODE" in release|source) ;; *) ui_print red "--source-mode 必须是 release 或 source"; exit 2 ;; esac
case "$MIRROR_MODE" in auto|direct|accelerated|custom) ;; *) ui_print red "无效 --mirror: $MIRROR_MODE"; exit 2 ;; esac
if [[ "$MIRROR_MODE" == custom && -z "$MIRROR_URL" ]]; then
    ui_print red "--mirror custom 必须同时指定 --mirror-url"
    exit 2
fi
if [[ "$SOURCE_MODE" == source && -z "$SOURCE_DIR" ]]; then
    ui_print red "--source-mode source 必须同时指定 --source PATH"
    exit 2
fi

# 确定安装目录和项目名称
if [[ "$TARGET_INPUT" == /* ]]; then # 如果是绝对路径
    DIR="$TARGET_INPUT"
    PROJECT_NAME="$(basename "$DIR")"
else # 如果是项目名
    PROJECT_NAME="$TARGET_INPUT"
    DIR="/root/$PROJECT_NAME"
fi

# 如果项目名为空，使用默认值
if [[ -z "$PROJECT_NAME" ]]; then
    PROJECT_NAME="$DEFAULT_PROJECT_NAME"
fi

if [[ "$ACTION" == start || "$ACTION" == stop || "$ACTION" == restart || "$ACTION" == status || "$ACTION" == logs || "$ACTION" == login ]]; then
    manager="/bin/$PROJECT_NAME"
    [[ -x "$manager" ]] || { ui_print red "未找到管理命令: $manager"; exit 1; }
    MANAGER_ARGS=(--target "$DIR" --venv "$VENV_PATH" --source-mode "$SOURCE_MODE" --mirror "$MIRROR_MODE" --lines "$LOG_LINES")
    [[ -z "$SOURCE_DIR" ]] || MANAGER_ARGS+=(--source "$SOURCE_DIR")
    [[ "$MIRROR_MODE" != custom ]] || MANAGER_ARGS+=(--mirror-url "$MIRROR_URL")
    ((INSTALL_YES == 0)) || MANAGER_ARGS+=(--yes)
    exec "$manager" "$ACTION" "${MANAGER_ARGS[@]}"
fi

if [[ "$ACTION" == uninstall ]]; then
    [[ "$DIR" != / && "$DIR" != /root && "$DIR" != "$HOME" ]] || {
        ui_print red "拒绝卸载危险目录: $DIR"
        exit 2
    }
    [[ -d "$DIR/src/plugins/nonebot_plugin_xiuxian_2" ]] || {
        ui_print red "未找到受管理的修仙2安装: $DIR"
        exit 1
    }
    if ((INSTALL_YES == 0)); then
        [[ -t 0 ]] || { ui_print red "非交互卸载必须指定 --yes"; exit 2; }
        read_or uninstall_confirm "卸载将删除安装目录及其中的数据；输入 YES 确认" "NO"
        [[ "$uninstall_confirm" == YES ]] || { ui_print yellow "已取消卸载"; exit 0; }
    fi
    "/bin/$PROJECT_NAME" stop >/dev/null 2>&1 || true
    [[ ! -f "/etc/logrotate.d/$PROJECT_NAME" ]] || rm -f "/etc/logrotate.d/$PROJECT_NAME"
    [[ ! -f "/etc/cron.d/${PROJECT_NAME}_logrotate" ]] || rm -f "/etc/cron.d/${PROJECT_NAME}_logrotate"
    rm -f "/bin/$PROJECT_NAME" "/bin/${PROJECT_NAME}_start"
    rm -rf -- "$DIR"
    ui_print green "已卸载: $DIR"
    exit 0
fi

# 设置 xiuxian_config.py 的绝对路径
XIUXIAN_CONFIG_PATH_ABS="$DIR/$XIUXIAN_CONFIG_PATH_REL"

ui_print "green" "执行模式: $ACTION"
ui_print "green" "项目名称: $PROJECT_NAME"
ui_print "green" "安装目录: $DIR"
ui_print "green" "修仙配置路径: $XIUXIAN_CONFIG_PATH_ABS"

if [[ "$ACTION" == "reinstall" ]]; then
    if [[ -d "$DIR" ]]; then
        ui_print "red" "重装会删除目标安装目录：$DIR"
        ui_print "yellow" "如需保留数据，请先手动备份 data/xiuxian。"
        read_or REINSTALL_CONFIRM "确认重装请输入 YES" "NO"
        if [[ "$REINSTALL_CONFIRM" != "YES" ]]; then
            ui_print "yellow" "已取消重装。"
            exit 0
        fi
        rm -rf "$DIR" || { show_status "删除旧安装目录 $DIR" "failure"; exit 127; }
        show_status "删除旧安装目录 $DIR" "success"
    fi
    ACTION="install"
fi

if [[ "$ACTION" == "update-deps" ]]; then
    ensure_python313 || exit 127
    upgrade_python_dependencies || exit 127
    ui_print "green" "========================================"
    ui_print "green" "✓ 依赖更新完成！"
    ui_print "green" "项目名称: $PROJECT_NAME"
    ui_print "green" "安装目录: $DIR"
    ui_print "green" "========================================"
    exit 0
fi

# 检查目录状态并决定下一步操作
if [[ "$ACTION" == "install" ]]; then
    if [[ -d "$DIR" ]]; then
        ui_print "red" "安装目录已存在，请使用 'update' 命令或先删除旧目录：$DIR"
        exit 127
    fi
    # 创建所有必要的目录
    ensure_dir "$DIR" || { show_status "创建安装主目录 $DIR" "failure"; exit 127; }
    show_status "创建安装主目录 $DIR" "success"
    ensure_dir "$DIR/src/plugins" || { show_status "创建插件目录 $DIR/src/plugins" "failure"; exit 127; }
    show_status "创建插件目录 $DIR/src/plugins" "success"
    ensure_dir "$DIR/data/xiuxian" || { show_status "创建修仙数据目录 $DIR/data/xiuxian" "failure"; exit 127; }
    show_status "创建修仙数据目录 $DIR/data/xiuxian" "success"
    ensure_dir "$DIR/logs" || { show_status "创建日志目录 $DIR/logs" "failure"; exit 127; }
    show_status "创建日志目录 $DIR/logs" "success"
else # ACTION == "update"
    if [[ ! -d "$DIR" ]]; then
        ui_print "yellow" "目录 $DIR 不存在，自动切换到 install 模式。"
        ACTION="install"
        # 切换到 install 模式后，再次创建目录
        ensure_dir "$DIR" || { show_status "创建安装主目录 $DIR" "failure"; exit 127; }
        ensure_dir "$DIR/src/plugins" || { show_status "创建插件目录 $DIR/src/plugins" "failure"; exit 127; }
        ensure_dir "$DIR/data/xiuxian" || { show_status "创建修仙数据目录 $DIR/data/xiuxian" "failure"; exit 127; }
        ensure_dir "$DIR/logs" || { show_status "创建日志目录 $DIR/logs" "failure"; exit 127; }
    else
        ui_print "green" "检测到安装目录，执行更新：$DIR"
        ensure_dir "$DIR/src/plugins" || { show_status "创建插件目录 $DIR/src/plugins" "failure"; }
        ensure_dir "$DIR/data/xiuxian" || { show_status "创建修仙数据目录 $DIR/data/xiuxian" "failure"; }
        ensure_dir "$DIR/logs" || { show_status "创建日志目录 $DIR/logs" "failure"; }
    fi
fi


if [[ "$ACTION" == "install" ]]; then
    ensure_python313 || {
        show_status "准备 Python 3.13" "failure"
        exit 127
    }
    show_status "Python 3.13: $("$PYTHON313" -c 'import sys; print(sys.version.split()[0])')" "success"
    show_progress "更新系统及安装依赖 (screen, curl, wget, git, bc, tar, unzip, logrotate, zip)"
    if command -v apt &> /dev/null; then
        apt update > /dev/null 2>&1 && apt upgrade -y > /dev/null 2>&1 && apt install -y screen curl wget git python3 python3-pip python3-venv bc tar unzip logrotate cron zip > /dev/null 2>&1
    elif command -v yum &> /dev/null; then
        yum update -y > /dev/null 2>&1 && yum install -y screen curl wget git python3 python3-pip python3-virtualenv bc tar unzip logrotate cronie zip > /dev/null 2>&1
    elif command -v dnf &> /dev/null; then
        dnf update -y > /dev/null 2>&1 && dnf install -y screen curl wget git python3 python3-pip python3-virtualenv bc tar unzip logrotate cronie zip > /dev/null 2>&1
    else
        ui_print "red" "不支持的包管理器，请手动安装依赖: screen, curl, wget, git, python3, python3-pip, python3-venv (或 python3-virtualenv), bc, tar, unzip, logrotate, cron/cronie, zip"
        exit 127
    fi
    [ $? -eq 0 ] && show_status "系统更新及依赖安装" "success" || { show_status "系统更新及依赖安装" "failure"; exit 127; }

    # 生成 pyproject.toml 文件
    cat <<EOF > "$DIR/pyproject.toml"
[project]
name = "$PROJECT_NAME"
version = "0.1.0"
description = "$PROJECT_NAME"
readme = "README.md"
requires-python = ">=3.13, <4.0"
dependencies = [
    "nonebot2[fastapi]>=2.4.4",
    "nonebot2[httpx]>=2.4.4",
    "nonebot2[websockets]>=2.4.4",
    "nonebot2[aiohttp]>=2.4.4",
    "nonebot-adapter-onebot>=2.4.6",
    "nonebot-adapter-qq>=1.7.1"
]

[project.optional-dependencies]
dev = []

[tool.nonebot]
plugin_dirs = ["src/plugins"]
builtin_plugins = []

[tool.nonebot.adapters]
nonebot-adapter-onebot = [
    { name = "OneBot V11", module_name = "nonebot.adapters.onebot.v11" }
]
"@local" = []
nonebot-adapter-qq = [{name = "QQ", module_name = "nonebot.adapters.qq"}]

[tool.nonebot.plugins]
"@local" = []
EOF

    # 设置时区
    ln -sf /usr/share/zoneinfo/Asia/Shanghai /etc/localtime
    show_status "设置系统时区为 Asia/Shanghai" "success"
fi

# 获取代理选择
PROXY=""
if [[ "$SOURCE_MODE" == release ]]; then
    get_proxy_choice
fi

# 如果是更新模式，先进行备份和旧配置提取
if [[ "$ACTION" == "update" ]]; then
    ensure_install_venv || exit 127
    backup_before_update || ui_print "yellow" "警告: 更新前备份可能不完整。"
    # 只有在配置文件存在时才尝试提取旧配置
    if [ -f "$(current_config_path)" ]; then
        extract_old_config_values || { ui_print "red" "旧配置快照失败，停止更新。"; exit 127; }
    else
        ui_print "yellow" "警告: xiuxian_config.py 不存在，跳过旧配置提取。"
    fi
fi

# --- 下载和解压 Release ---
LOCAL_RELEASE_TEMP_PATH="$DIR/${REPO_NAME}_${RELEASE_ASSET}"
TEMP_EXTRACT_DIR="$DIR/temp_extract"

# PROXY 变量在 get_proxy_choice 中设置
if [[ "$SOURCE_MODE" == source ]]; then
    [[ -d "$SOURCE_DIR/.git" ]] || { ui_print red "--source 必须指向 Git checkout: $SOURCE_DIR"; exit 2; }
    [[ -z "$(git -C "$SOURCE_DIR" status --porcelain --untracked-files=no)" ]] || {
        ui_print red "源码 checkout 存在未提交的跟踪文件修改，拒绝打包: $SOURCE_DIR"
        exit 2
    }
    rm -rf -- "$TEMP_EXTRACT_DIR"
    ensure_dir "$TEMP_EXTRACT_DIR" || exit 127
    git -C "$SOURCE_DIR" archive --format=tar HEAD | tar -xf - -C "$TEMP_EXTRACT_DIR" || {
        ui_print red "无法从源码 checkout 构建安装文件: $SOURCE_DIR"
        exit 127
    }
    [[ -f "$TEMP_EXTRACT_DIR/nonebot_plugin_xiuxian_2/__init__.py" ]] || {
        ui_print red "源码 checkout 缺少 nonebot_plugin_xiuxian_2/__init__.py"
        exit 127
    }
    show_status "从本地 checkout 准备源码" "success"
else
    if download_release_resource "https://github.com/$REPO_OWNER/$REPO_NAME/releases/$RELEASE_TAG/download/$RELEASE_ASSET" "$LOCAL_RELEASE_TEMP_PATH" "$PROXY"; then
        show_status "下载 release 资源文件" "success"
    else
        show_status "下载 release 资源文件" "failure"
        exit 127
    fi

    if extract_release_resource "$LOCAL_RELEASE_TEMP_PATH" "$TEMP_EXTRACT_DIR"; then
        show_status "解压 release 资源文件" "success"
    else
        show_status "解压 release 资源文件" "failure"
        exit 127
    fi
fi

# --- 移动文件到安装目录 (覆盖安装或更新) ---
show_progress "移动文件到安装目录"

# 完整替换插件源码，避免上游已删除的旧文件残留；用户数据仍按目录合并保留。
replace_plugin_source "$TEMP_EXTRACT_DIR/nonebot_plugin_xiuxian_2" || { show_status "替换插件文件" "failure"; exit 127; }
show_status "替换插件文件" "success"

# 移动 data 目录 (例如字体、图片等)
if [[ -d "$TEMP_EXTRACT_DIR/data" ]]; then
    ensure_dir "$DIR/data"
    cp -a "$TEMP_EXTRACT_DIR/data/." "$DIR/data/" || { show_status "移动data目录" "failure"; exit 127; }
    show_status "移动data目录" "success"
fi

# 移动 requirements.txt
if [[ -f "$TEMP_EXTRACT_DIR/requirements.txt" ]]; then
    mv "$TEMP_EXTRACT_DIR/requirements.txt" "$DIR/" || { show_status "移动requirements.txt" "failure"; exit 127; }
    show_status "移动requirements.txt" "success"
fi

# 更新 version.txt
if [[ -f "$TEMP_EXTRACT_DIR/version.txt" ]]; then
    ensure_dir "$DIR/data/xiuxian"
    mv "$TEMP_EXTRACT_DIR/version.txt" "$DIR/data/xiuxian/" || { show_status "更新版本文件" "failure"; exit 127; }
    show_status "更新版本文件" "success"
    CURRENT_PROJECT_VERSION=$(cat "$DIR/data/xiuxian/version.txt" | tr -d '[:space:]')
fi

# --- 清理临时文件 ---
rm -rf "$LOCAL_RELEASE_TEMP_PATH" "$TEMP_EXTRACT_DIR" > /dev/null 2>&1
show_status "清理临时文件" "success"

# Existing installations can carry the older Python declaration. Keep the
# project contract at 3.13 even when package contents are updated in place.
if [[ -f "$DIR/pyproject.toml" ]]; then
    sed -i -E 's/^requires-python[[:space:]]*=.*/requires-python = ">=3.13, <4.0"/' "$DIR/pyproject.toml"
fi

# 如果是更新模式，应用之前提取的旧配置
if [[ "$ACTION" == "update" ]]; then
    ensure_install_venv || exit 127
    apply_old_config_values || { ui_print "red" "错误: 恢复旧配置失败，请手动检查 $XIUXIAN_CONFIG_PATH_ABS"; exit 127; }
fi

validate_deployment || { show_status "验证部署代码" "failure"; exit 127; }
show_status "验证部署代码" "success"


# --- 虚拟环境和 Bot 配置 (仅限 install 模式) ---
if [[ "$ACTION" == "install" ]]; then
    ensure_install_venv || exit 127

    # 创建启动脚本
    cat <<EOF > "/bin/${PROJECT_NAME}_start"
#!/bin/bash
export TZ=Asia/Shanghai
if [ -f "$DIR/runtime.env" ]; then
    set -a
    source "$DIR/runtime.env"
    set +a
fi

# 启动时自动确保 logrotate + cron 存在
if [ ! -d "$DIR/logs" ]; then
    mkdir -p "$DIR/logs"
fi
mkdir -p /etc/logrotate.d /etc/cron.d /var/lib/logrotate

# 如果 logrotate 配置不存在，则创建
if [ ! -f "/etc/logrotate.d/$PROJECT_NAME" ]; then
cat <<'LR_EOF' > "/etc/logrotate.d/$PROJECT_NAME"
"$DIR/${PROJECT_NAME}.log" {
    size 10M
    rotate 10
    compress
    missingok
    notifempty
    copytruncate
    dateext
    dateformat -%Y%m%d-%H%M%S
    olddir $DIR/logs
}
LR_EOF
fi

# 如果 cron 任务不存在，则创建
if [ ! -f "/etc/cron.d/${PROJECT_NAME}_logrotate" ]; then
cat <<'CRON_EOF' > "/etc/cron.d/${PROJECT_NAME}_logrotate"
SHELL=/bin/bash
PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
*/10 * * * * root /usr/sbin/logrotate -s /var/lib/logrotate/status /etc/logrotate.d/$PROJECT_NAME >/dev/null 2>&1
CRON_EOF
chmod 644 "/etc/cron.d/${PROJECT_NAME}_logrotate"
fi

VENV_RUNTIME_PATH="\${XIUXIAN_VENV_PATH:-$VENV_PATH}"
if [ ! -x "\$VENV_RUNTIME_PATH/bin/python" ]; then
    echo "错误：未找到可执行的虚拟环境 Python: \$VENV_RUNTIME_PATH/bin/python" >&2
    echo "请先创建该环境，或设置 XIUXIAN_VENV_PATH=PATH / --venv PATH；不会删除现有环境。" >&2
    exit 1
fi
source "\$VENV_RUNTIME_PATH/bin/activate"
cd "$DIR" || exit 1
exec nb --python "\$VENV_RUNTIME_PATH/bin/python" run
EOF

    # 激活虚拟环境并配置 pip 镜像
    source "$VENV_PATH/bin/activate" > /dev/null 2>&1
    [ $? -eq 0 ] && show_status "激活 Python 虚拟环境" "success" || { show_status "激活 Python 虚拟环境" "failure"; exit 127; }

    cd "$DIR" || { show_status "进入安装目录 $DIR" "failure"; exit 127; }
    show_status "进入安装目录 $DIR" "success"

    upgrade_python_dependencies || { show_status "安装/升级 Python 依赖" "failure"; exit 127; }

    show_progress "获取用户配置信息"
    read_or SUPERUSERS "请输入主人QQ号（SUPERUSERS），多个用英文逗号分隔" "123456"
    read_or NICKNAME "请输入机器人昵称（NICKNAME），多个用英文逗号分隔" "堂堂"
    read_or PORT "请输入NoneBot监听端口号（PORT）" "8080"

    # 生成 .env 文件
    cat <<EOF > "$DIR/.env"
ENVIRONMENT=dev
DRIVER=~fastapi+~httpx+~websockets+~aiohttp
EOF

    # 生成 .env.dev 文件
    SUPERUSERS_LIST=$(echo "$SUPERUSERS" | sed -E 's/, */", "/g' | sed -E 's/^/"/' | sed -E 's/$/"/' | sed 's/"",""/","/g')
    NICKNAME_LIST=$(echo "$NICKNAME" | sed -E 's/, */", "/g' | sed -E 's/^/"/' | sed -E 's/$/"/' | sed 's/"",""/","/g')

    cat <<EOF > "$DIR/.env.dev"
LOG_LEVEL=INFO

SUPERUSERS = [$SUPERUSERS_LIST]
COMMAND_START = [""]
NICKNAME = [$NICKNAME_LIST]
DEBUG = False
HOST = 0.0.0.0
PORT = $PORT
EOF
    if [ ! -f "$DIR/runtime.env" ]; then
        cat <<'EOF' > "$DIR/runtime.env"
XIUXIAN_WEB_STATUS=true
XIUXIAN_WEB_PORT=5888
EOF
    fi
    show_status "生成 NoneBot2 配置文件和插件运行环境文件" "success"

    # 创建管理脚本
    cat <<EOF > "/bin/$PROJECT_NAME"
#!/bin/bash
PROJECT_DIR="$DIR"
VENV_DIR="\${XIUXIAN_VENV_PATH:-$VENV_PATH}"
SOURCE_MODE="release"
SOURCE_DIR=""
MIRROR_MODE="auto"
MIRROR_URL=""
YES=0
LOG_LINES=80
FORMAT_LOG=""
MIRROR_ARGS=()
YES_ARGS=()
RUN_ARGS=()

formatlog() {
    local LOG_FILE="\$1"
    awk '{
        gsub(/\033\[[0-9;]*m/, "")
        if (/#[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}/ || /[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}/) {
            print "\n" \$0
        } else {
            print "  " \$0
        }
    }' "\$LOG_FILE" > "\$LOG_FILE.format.log"
}

ACTION=\${1:-start}
if [ "\$#" -gt 0 ]; then shift; fi
while [ "\$#" -gt 0 ]; do
    case "\$1" in
        --target|--directory) PROJECT_DIR=\${2:?--target 需要路径}; shift 2 ;;
        --venv) VENV_DIR=\${2:?--venv 需要路径}; shift 2 ;;
        --source-mode) SOURCE_MODE=\${2:?--source-mode 需要值}; shift 2 ;;
        --source) SOURCE_DIR=\${2:?--source 需要路径}; shift 2 ;;
        --mirror) MIRROR_MODE=\${2:?--mirror 需要值}; shift 2 ;;
        --mirror-url) MIRROR_URL=\${2:?--mirror-url 需要 URL}; shift 2 ;;
        --yes) YES=1; shift ;;
        --lines)
            LOG_LINES=\${2:?--lines 需要正整数}
            [[ "\$LOG_LINES" =~ ^[1-9][0-9]*\$ ]] || { echo "--lines 需要正整数" >&2; exit 2; }
            shift 2
            ;;
        *) FORMAT_LOG=\$1; shift ;;
    esac
done
LOG_FILE="\$PROJECT_DIR/${PROJECT_NAME}.log"

run_installer() {
    local action="\$1" installer temporary result
    shift
    if [ "\$SOURCE_MODE" = source ]; then
        [ -n "\$SOURCE_DIR" ] || { echo "--source-mode source requires --source PATH" >&2; return 2; }
        installer="\$SOURCE_DIR/scripts/install.sh"
        [ -f "\$installer" ] || { echo "installer not found: \$installer" >&2; return 2; }
        bash "\$installer" "\$action" --target "\$PROJECT_DIR" --venv "\$VENV_DIR" \\
            --source-mode source --source "\$SOURCE_DIR" --mirror "\$MIRROR_MODE" \\
            "\${MIRROR_ARGS[@]}" "\${YES_ARGS[@]}" "\${RUN_ARGS[@]}" "\$@"
    else
        temporary=\$(mktemp)
        if ! curl -fsSL "https://raw.githubusercontent.com/$REPO_OWNER/$REPO_NAME/main/scripts/install.sh" -o "\$temporary"; then
            rm -f "\$temporary"
            echo "无法获取官方安装器" >&2
            return 1
        fi
        bash "\$temporary" "\$action" --target "\$PROJECT_DIR" --venv "\$VENV_DIR" \\
            --source-mode release --mirror "\$MIRROR_MODE" \\
            "\${MIRROR_ARGS[@]}" "\${YES_ARGS[@]}" "\${RUN_ARGS[@]}" "\$@"
        result=\$?
        rm -f "\$temporary"
        return "\$result"
    fi
}

case "\$SOURCE_MODE" in release|source) ;; *) echo "invalid --source-mode: \$SOURCE_MODE" >&2; exit 2 ;; esac
case "\$MIRROR_MODE" in auto|direct|accelerated|custom) ;; *) echo "invalid --mirror: \$MIRROR_MODE" >&2; exit 2 ;; esac
if [ "\$MIRROR_MODE" = custom ] && [ -z "\$MIRROR_URL" ]; then
    echo "--mirror custom requires --mirror-url" >&2
    exit 2
fi
[ "\$MIRROR_MODE" != custom ] || MIRROR_ARGS+=(--mirror-url "\$MIRROR_URL")
[ "\$YES" != 1 ] || YES_ARGS+=(--yes)
[ "\$ACTION" != logs ] || RUN_ARGS+=(--lines "\$LOG_LINES")

case "\$ACTION" in
    start)
        if [ ! -x "\$VENV_DIR/bin/python" ]; then
            echo "错误：未找到可执行的虚拟环境 Python: \$VENV_DIR/bin/python" >&2
            echo "请先创建该环境，或设置 XIUXIAN_VENV_PATH=PATH / --venv PATH；不会删除现有环境。" >&2
            exit 1
        fi
        if [ ! -d "\$PROJECT_DIR/logs" ]; then
            mkdir -p "\$PROJECT_DIR/logs"
        fi
        mkdir -p /etc/logrotate.d /etc/cron.d /var/lib/logrotate
        if [ ! -f "/etc/logrotate.d/$PROJECT_NAME" ]; then
cat <<'LR_EOF' > "/etc/logrotate.d/$PROJECT_NAME"
"$DIR/${PROJECT_NAME}.log" {
    size 10M
    rotate 10
    compress
    missingok
    notifempty
    copytruncate
    dateext
    dateformat -%Y%m%d-%H%M%S
    olddir $DIR/logs
}
LR_EOF
        fi
        if [ ! -f "/etc/cron.d/${PROJECT_NAME}_logrotate" ]; then
cat <<'CRON_EOF' > "/etc/cron.d/${PROJECT_NAME}_logrotate"
SHELL=/bin/bash
PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
*/10 * * * * root /usr/sbin/logrotate -s /var/lib/logrotate/status /etc/logrotate.d/$PROJECT_NAME >/dev/null 2>&1
CRON_EOF
            chmod 644 "/etc/cron.d/${PROJECT_NAME}_logrotate"
        fi

        if screen -list | grep -q "\b$PROJECT_NAME\b"; then
            echo "$PROJECT_NAME 已在后台运行"
        else
            echo "正在后台启动 $PROJECT_NAME..."
            XIUXIAN_VENV_PATH="\$VENV_DIR" screen -U -dmS "$PROJECT_NAME" -L -Logfile "\$LOG_FILE" bash -c '${PROJECT_NAME}_start'
            echo "已后台启动，使用 '$PROJECT_NAME status' 查看日志或管理"
        fi
        ;;
    stop)
        if screen -list | grep -q "\b$PROJECT_NAME\b"; then
            screen -X -S "$PROJECT_NAME" quit
            echo "$PROJECT_NAME 已停止"
        else
            echo "$PROJECT_NAME 未在运行"
        fi
        ;;
    restart)
        "\$0" stop || true
        sleep 1
        "\$0" start
        ;;
    status)
        if screen -list | grep -q "\b$PROJECT_NAME\b"; then
            echo "$PROJECT_NAME 正在运行"
            echo "日志: \$LOG_FILE"
        else
            echo "$PROJECT_NAME 未在运行"
        fi
        ;;
    logs)
        [[ "\$LOG_LINES" =~ ^[1-9][0-9]*\$ ]] || { echo "--lines 必须是正整数" >&2; exit 2; }
        if [ -f "\$LOG_FILE" ]; then tail -n "\$LOG_LINES" "\$LOG_FILE"; else echo "日志尚不存在: \$LOG_FILE"; fi
        ;;
    login)
        echo "QQ 官方机器人配置入口: http://127.0.0.1:5888/config"
        echo "请在登录后的 Web 管理面板完成扫码绑定；OneBot 登录仍由 NapCat 客户端处理。"
        ;;
    install|reinstall|update|uninstall)
        if [ "\$ACTION" = uninstall ] && [ "\$YES" != 1 ]; then
            echo "uninstall 会删除安装目录和其中的数据；请确认备份后添加 --yes。" >&2
            exit 2
        fi
        run_installer "\$ACTION" "\${YES_ARGS[@]}"
        ;;
    update-deps|deps|upgrade-deps)
        PYTHON_BIN="\$VENV_DIR/bin/python"
        if [ ! -x "\$PYTHON_BIN" ]; then
            echo "错误：未找到可执行的虚拟环境 Python: \$PYTHON_BIN" >&2
            echo "请先创建该环境，或设置 XIUXIAN_VENV_PATH=PATH / --venv PATH；不会删除现有环境。" >&2
            exit 1
        fi
        "\$PYTHON_BIN" -m pip config set global.index-url https://mirrors.tuna.tsinghua.edu.cn/pypi/web/simple >/dev/null 2>&1 || true
        "\$PYTHON_BIN" -m pip install -U pip || exit 1
        "\$PYTHON_BIN" -m pip install -U --upgrade-strategy eager \
            "nb-cli" \
            "nonebot2[fastapi,httpx,websockets,aiohttp]" \
            "nonebot-adapter-onebot" \
            "nonebot-adapter-qq" \
            "nonebot_plugin_apscheduler" || exit 1
        if [ -f "\$PROJECT_DIR/requirements.txt" ]; then
            "\$PYTHON_BIN" -m pip install -U --upgrade-strategy eager -r "\$PROJECT_DIR/requirements.txt" || exit 1
        fi
        "\$PYTHON_BIN" - <<'PY'
import importlib.util
from importlib import metadata

packages = {
    "nb-cli": "nb_cli",
    "nonebot2": "nonebot",
    "nonebot-adapter-onebot": "nonebot.adapters.onebot.v11",
    "nonebot-adapter-qq": "nonebot.adapters.qq",
    "nonebot-plugin-apscheduler": "nonebot_plugin_apscheduler",
}

def module_location(module_name: str) -> str:
    spec = importlib.util.find_spec(module_name)
    if spec is None:
        return "未找到模块"
    if spec.submodule_search_locations:
        return next(iter(spec.submodule_search_locations))
    return spec.origin or "未知路径"

print("当前核心依赖版本和安装路径：")
for package, module_name in packages.items():
    try:
        version = metadata.version(package)
    except metadata.PackageNotFoundError:
        continue
    print(f"  {package}: {version}")
    print(f"    {module_name}: {module_location(module_name)}")
PY
        ;;
    format)
        if [ -n "\$FORMAT_LOG" ]; then
            if [ -f "\$FORMAT_LOG" ]; then
                formatlog "\$FORMAT_LOG"
                echo "已输出格式化日志到: \$FORMAT_LOG.format.log"
            else
                echo "错误：日志文件不存在: \$FORMAT_LOG"
            fi
        else
            if [ -f "\$LOG_FILE" ]; then
                formatlog "\$LOG_FILE"
                echo "已输出格式化日志到: \$LOG_FILE.format.log"
            else
                echo "错误：默认日志文件不存在: \$LOG_FILE"
            fi
        fi
        ;;
    *)
        echo "用法: $PROJECT_NAME [install|update|uninstall|start|stop|restart|status|logs|login|update-deps|format [log_file]] [--source-mode release|source] [--source PATH] [--mirror MODE] [--target PATH] [--venv PATH]"
        ;;
esac
EOF

    # 赋予脚本执行权限
    chmod +x "/bin/${PROJECT_NAME}_start" "/bin/$PROJECT_NAME"
    show_status "创建启动脚本 /bin/${PROJECT_NAME}_start 和管理脚本 /bin/$PROJECT_NAME" "success"

    # 在 install 模式下也设置 logrotate 和 cron
    setup_logrotate_and_cron || exit 127

else # ACTION == "update" 模式下
    upgrade_python_dependencies || { show_status "更新 Python 依赖" "failure"; exit 127; }

    if [[ ! -f "$DIR/.env.dev" ]]; then
        ui_print "yellow" "未找到 $DIR/.env.dev，将创建默认配置。"
        ensure_default_env_files || { show_status "创建默认配置文件" "failure"; exit 127; }
    fi

    # 强制覆盖 logrotate 和 cron 任务，确保最新
    setup_logrotate_and_cron || exit 127
fi


# --- 最终信息输出 ---
IPV4=$(curl -s ifconfig.me 2>/dev/null)
PORT_SHOW=$(grep -E '^PORT *= *' "$DIR/.env.dev" 2>/dev/null | sed -E 's/.*= *//')
[[ -z "$PORT_SHOW" ]] && PORT_SHOW="8080"

ui_print "green" "========================================"
ui_print "green" "✓ ${ACTION} 完成！"
ui_print "green" "项目名称: $PROJECT_NAME"
ui_print "green" "安装目录: $DIR"
ui_print "green" "日志文件:"
ui_print "white" "    当前日志: $DIR/${PROJECT_NAME}.log"
ui_print "white" "    历史日志: $DIR/logs (日志轮转后移入)"
ui_print "green" "数据库: SQLite（默认本地 data/xiuxian/*.db）"
ui_print "green" "OneBot V11 协议地址（用于连接 go-cqhttp 或其他适配器）："
ui_print "white" "    ws://${IPV4}:${PORT_SHOW}/onebot/v11/ws"
ui_print "white" "    ws://127.0.0.1:${PORT_SHOW}/onebot/v11/ws"
ui_print "green" "可用管理命令（直接在命令行输入）："
ui_print "white" "    ${PROJECT_NAME} start   -> 后台启动机器人"
ui_print "white" "    ${PROJECT_NAME} stop    -> 停止机器人"
ui_print "white" "    ${PROJECT_NAME} status  -> 查看机器人运行日志 (按 Ctrl+A+D 退出)"
ui_print "white" "    ${PROJECT_NAME} update-deps -> 更新 Python 依赖到当前索引最新版本"
ui_print "white" "    ${PROJECT_NAME} format [log_file] -> 格式化机器人日志文件，输出到 .format.log"
ui_print "green" "========================================"
