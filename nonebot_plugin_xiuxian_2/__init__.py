from pathlib import Path
import os
import sys


def _bootstrap_test_data_dir() -> None:
    """Load the package-level test bootstrap before discovery imports us.

    Root-level ``unittest discover -s .`` can import this package while it is
    walking packages, before it reaches ``tests/__init__.py``.  Importing the
    stdlib-only test bootstrap here keeps that entry point isolated too.
    """
    if "unittest" not in sys.modules or not any(
        token in {"discover", "-q", "-v"} or token.startswith("test")
        for token in sys.argv[1:]
    ):
        return
    if "XIUXIAN_DATA_DIR" in os.environ:
        return
    try:
        __import__("tests")
    except Exception:
        # Test discovery must remain able to report its own import failures;
        # production plugin loading is unaffected by this best-effort hook.
        return


_bootstrap_test_data_dir()

from nonebot import get_driver, load_all_plugins, require

from .paths import configure_paths_from_nonebot


def _recover_config_layout_before_imports() -> None:
    try:
        config = get_driver().config
    except ValueError:
        config = type("Config", (), {})()
    paths = configure_paths_from_nonebot(config)
    from .infrastructure.filesystem.startup_upgrade import recover_legacy_layout

    try:
        snapshot = recover_legacy_layout(paths.package_root, paths.backups)
    except Exception as exc:
        raise RuntimeError("旧源码配置迁移失败，已停止插件加载；请保留旧目录并检查迁移备份") from exc
    if snapshot is not None:
        from nonebot.log import logger

        logger.warning("旧源码配置及运行态迁移完成，恢复备份位于 {}", snapshot)


_recover_config_layout_before_imports()


def _force_builtin_qq_early() -> None:
    """Inject the bundled transport before importing framework adapters."""
    import importlib.util

    early = Path(__file__).resolve().parent / "adapters" / "nonebot" / "transport" / "early_inject.py"
    if not early.is_file():
        return
    spec = importlib.util.spec_from_file_location(
        "nonebot_plugin_xiuxian_2_early_inject",
        early,
    )
    if spec is None or spec.loader is None:
        return
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    force = getattr(mod, "force_builtin_qq_adapter", None)
    if callable(force):
        force()


# 插件包一加载就强制内置 QQ 能力（intent/成员事件），不依赖启动脚本
# CLI commands do not open a NoneBot transport. Skipping the adapter patch
# keeps every CLI response machine-readable and leaves transport setup to the
# real driver process.
_CLI_COMMANDS = {"manifest", "health", "migrate", "reconcile", "backup", "restore", "serve"}
if not (len(sys.argv) > 1 and sys.argv[1] in _CLI_COMMANDS):
    try:
        _force_builtin_qq_early()
    except Exception:
        pass

def _load_feature_plugins_if_initialized() -> None:
    """Register feature commands only when a NoneBot driver exists."""
    try:
        driver = get_driver()
    except ValueError:
        configure_paths_from_nonebot(type("Config", (), {})())
        return

    configure_paths_from_nonebot(driver.config)
    if getattr(driver, "_xiuxian_feature_plugins_loaded", False):
        return
    from .bootstrap.entrypoints import feature_plugin_modules

    plugin_modules = feature_plugin_modules(__name__)
    apscheduler = require("nonebot_plugin_apscheduler")
    from .compatibility.scheduler import install_scheduler_bridge

    install_scheduler_bridge(apscheduler)
    from .adapters.nonebot import events  # noqa: F401

    loaded = load_all_plugins(plugin_modules, [])
    missing = set(plugin_modules) - {plugin.module_name for plugin in loaded}
    if missing:
        raise RuntimeError("Failed to load feature commands: " + ", ".join(sorted(missing)))
    from .adapters.web import server  # noqa: F401
    from .plugin import install_driver_hooks

    install_driver_hooks(driver)
    driver._xiuxian_feature_plugins_loaded = True


_load_feature_plugins_if_initialized()
