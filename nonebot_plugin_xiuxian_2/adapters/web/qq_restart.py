from __future__ import annotations

import logging
import os
import shlex
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any
from uuid import uuid4

logger = logging.getLogger(__name__)


def _restart_argv(command: Path) -> list[str]:
    if not command.is_file() or not os.access(command, os.X_OK):
        raise ValueError("重启管理器不存在或不可执行")
    try:
        source = command.read_text(encoding="utf-8")
    except (OSError, UnicodeError) as exc:
        raise ValueError("重启管理器无法读取为脚本") from exc
    if "restart)" not in source:
        raise ValueError("管理脚本没有 restart 分支")
    if source.startswith("#!"):
        interpreter = shlex.split(source.splitlines()[0][2:])
        if (not interpreter or not Path(interpreter[0]).is_absolute()
                or not Path(interpreter[0]).is_file() or not os.access(interpreter[0], os.X_OK)):
            raise ValueError("重启管理器的 shebang 解释器不可执行")
        if Path(interpreter[0]).name == "env":
            if len(interpreter) != 2 or interpreter[1].startswith("-") or not shutil.which(interpreter[1]):
                raise ValueError("重启管理器的 env 解释器无法确认")
        return [str(command), "restart"]

    # Only the old installer-generated Bash manager gets an implicit interpreter.
    markers = ('PROJECT_DIR=', 'VENV_DIR=', 'run_installer()', 'case "$ACTION" in')
    if not all(marker in source for marker in markers):
        raise ValueError("无 shebang 且无法确认为项目生成的 Bash 管理器")
    bash = shutil.which("bash")
    if not bash:
        raise ValueError("旧版管理器需要 Bash，但未找到可执行的 bash；请安装 Bash 或手动重启")
    return [bash, str(command), "restart"]


def detect_restart(project_dir: Path | None = None) -> dict[str, Any]:
    root = Path(project_dir or Path.cwd()).resolve()
    if sys.platform.startswith("win"):
        return {
            "automatic": False,
            "mode": "windows",
            "message": "请关闭当前窗口后重新运行“启动修仙.bat”。",
        }
    if Path("/.dockerenv").exists():
        return {
            "automatic": False,
            "mode": "docker",
            "message": "请在宿主机执行 Docker 安装脚本的 start，或 docker restart 当前容器。",
        }

    candidates = [root / "manage.sh"]
    project_name = root.name
    managed = shutil.which(project_name)
    if managed:
        candidates.append(Path(managed))
    errors = []
    for command in candidates:
        if not command.exists():
            continue
        try:
            _restart_argv(command)
        except ValueError as exc:
            errors.append(f"{command.name}: {exc}")
            continue
        return {
            "automatic": True,
            "mode": "manager",
            "command": str(command.resolve()),
            "message": f"将通过 {command.name} restart 提交重启请求。",
        }
    return {
        "automatic": False,
        "mode": "manual",
        "reason": "invalid_restart_manager" if errors else "restart_manager_missing",
        "message": "；".join(errors) if errors else "当前启动方式没有可验证的外部重启管理器，请在终端停止后重新运行 nb run。",
    }


def schedule_restart(capability: dict[str, Any], delay: float = 1.0) -> bool:
    if not capability.get("automatic"):
        return False
    command = str(capability.get("command") or "")
    if not command:
        return False
    try:
        _restart_argv(Path(command))
    except ValueError as exc:
        capability.update(automatic=False, reason="invalid_restart_manager", message=str(exc))
        return False

    def failed() -> None:
        reference = uuid4().hex[:12]
        logger.exception("Web restart launch failed [%s]: %s", reference, command)
        capability.update(automatic=False, reason="restart_launch_failed",
                          message=f"无法启动重启管理器，定位号：{reference}")

    def launch() -> None:
        try:
            time.sleep(max(0.1, float(delay)))
            argv = _restart_argv(Path(command))
            with open(os.devnull, "rb") as stdin, open(os.devnull, "ab") as output:
                subprocess.Popen(
                    argv,
                    stdin=stdin,
                    stdout=output,
                    stderr=output,
                    close_fds=True,
                    start_new_session=True,
                )
        except Exception:
            failed()

    try:
        threading.Thread(target=launch, name="xiuxian-web-restart", daemon=True).start()
    except RuntimeError:
        failed()
        return False
    return True
