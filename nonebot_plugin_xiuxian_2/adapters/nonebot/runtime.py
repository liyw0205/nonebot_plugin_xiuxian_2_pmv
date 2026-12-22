from __future__ import annotations

import importlib.util
from pathlib import Path

from ...bootstrap.context import RuntimeContext
from ...bootstrap.legacy import run_legacy_shutdown, run_legacy_startup
from ...bootstrap.runtime import configure_runtime_hooks
from ...compatibility.scheduler import activate_scheduler_bridge


def _prepare_transport() -> None:
    early = Path(__file__).resolve().parent / "transport" / "early_inject.py"
    spec = importlib.util.spec_from_file_location("nonebot_plugin_xiuxian_2_early_inject_startup", early)
    if spec and spec.loader:
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        force = getattr(module, "force_builtin_qq_adapter", None)
        if callable(force):
            force()


def _warmup_help() -> int:
    from .markdown import warmup_help_command_cache

    return int(warmup_help_command_cache() or 0)


def configure_nonebot_runtime() -> None:
    configure_runtime_hooks(prepare_transport=_prepare_transport, warmup_help=_warmup_help)


class NoneBotRuntimeLifecycle:
    async def start(self):
        await run_legacy_startup()

    async def shutdown(self):
        await run_legacy_shutdown()


def configure_runtime_context(context: RuntimeContext) -> None:
    configure_nonebot_runtime()
    context.activate_scheduler = activate_scheduler_bridge
    context.host_lifecycle = NoneBotRuntimeLifecycle()
