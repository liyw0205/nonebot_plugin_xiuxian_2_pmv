from __future__ import annotations

import asyncio
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest

from nonebot_plugin_xiuxian_2.bootstrap import LifecyclePhase, build_runtime_context
from nonebot_plugin_xiuxian_2.bootstrap import runtime
from nonebot_plugin_xiuxian_2.plugin import build_lifecycle
from tests.bootstrap import copy_static_data
from tests.test_scheduler_port import FakeJobScheduler


@pytest.fixture
def runtime_hooks(monkeypatch):
    for name in ("_prepare_transport_hook", "_warmup_help_hook"):
        monkeypatch.setattr(runtime, name, getattr(runtime, name))


def context_for_host(tmp_path, **kwargs):
    data = tmp_path / "data"
    copy_static_data(Path(__file__).resolve().parents[1] / "data" / "xiuxian", data)
    return build_runtime_context(data_dir=data, settings={}, legacy_startup=False, **kwargs)


def test_maintenance_context_does_not_activate_an_unrelated_global_scheduler(tmp_path):
    from nonebot_plugin_xiuxian_2.compatibility import scheduler as legacy

    context = context_for_host(tmp_path)
    with patch.object(legacy, "activate_scheduler_bridge", side_effect=AssertionError("read a different host")), patch(
        "nonebot.get_driver", side_effect=ValueError("isolated host")
    ):
        lifecycle, readiness, context = build_lifecycle(context)
        state = asyncio.run(lifecycle.start())
        try:
            assert state.phase is LifecyclePhase.READY, state.error
            assert readiness.is_ready() and context.job_scheduler is None
        finally:
            asyncio.run(lifecycle.shutdown())


@pytest.mark.parametrize("failure_stage", [None, "registration", "startup"])
def test_injected_host_job_phase_preserves_failure_cleanup_and_retry(tmp_path, failure_stage):
    scheduler = FakeJobScheduler()
    original = RuntimeError("isolated host startup unavailable")
    host = SimpleNamespace(start=AsyncMock(), shutdown=AsyncMock())
    if failure_stage == "registration":
        scheduler.fail_id = "daily.cleanup"
    if failure_stage == "startup":
        host.start.side_effect = original
    context = context_for_host(tmp_path, job_scheduler=scheduler, host_lifecycle=host)
    with patch("nonebot.get_driver", side_effect=ValueError("isolated host")):
        lifecycle, readiness, context = build_lifecycle(context)
        state = asyncio.run(lifecycle.start())
        if failure_stage is not None:
            assert state.phase is LifecyclePhase.NOT_READY and state.failed_phase is LifecyclePhase.JOBS
            assert not readiness.report().checks["jobs"] and scheduler.jobs == {}
            assert set(scheduler.removed) == {
                "daily.recover", "daily.cleanup", "growth.project", "base.season_rewards", "dungeon.cooperative",
            }
            if failure_stage == "startup":
                with pytest.raises(RuntimeError) as raised:
                    lifecycle.raise_startup_error()
                assert raised.value is original and "_execute_mock_call" in state.error_traceback
            host.shutdown.assert_awaited_once()
            scheduler.fail_id, host.start.side_effect = None, None
            state = asyncio.run(lifecycle.start())
        assert state.phase is LifecyclePhase.READY, state.error
        assert len(scheduler.jobs) == 5 and readiness.is_ready()
        before = host.start.await_count
        assert asyncio.run(lifecycle.start()) is state
        assert host.start.await_count == before
        asyncio.run(lifecycle.shutdown())
        assert not scheduler.jobs
        before = host.shutdown.await_count
        asyncio.run(lifecycle.shutdown())
        assert host.shutdown.await_count == before


def test_nonebot_runtime_binds_host_hooks_without_executing_them(runtime_hooks, monkeypatch):
    from nonebot_plugin_xiuxian_2.adapters.nonebot import runtime as adapter

    prepare, warmup = Mock(), Mock(return_value=17)
    monkeypatch.setattr(adapter, "_prepare_transport", prepare)
    monkeypatch.setattr(adapter, "_warmup_help", warmup)
    context = SimpleNamespace()
    adapter.configure_runtime_context(context)
    prepare.assert_not_called()
    warmup.assert_not_called()
    assert runtime._prepare_transport_hook is prepare
    assert runtime._warmup_help_commands() == 17
    assert context.activate_scheduler is adapter.activate_scheduler_bridge
    assert isinstance(context.host_lifecycle, adapter.NoneBotRuntimeLifecycle)


def test_nonebot_transport_and_help_hooks_delegate_only_inside_the_adapter(monkeypatch):
    from nonebot_plugin_xiuxian_2.adapters.nonebot import markdown
    from nonebot_plugin_xiuxian_2.adapters.nonebot import runtime as adapter

    module = SimpleNamespace(force_builtin_qq_adapter=Mock())
    loader = SimpleNamespace(exec_module=Mock())
    spec = SimpleNamespace(loader=loader)
    with patch.object(adapter.importlib.util, "spec_from_file_location", return_value=spec) as load_spec, \
         patch.object(adapter.importlib.util, "module_from_spec", return_value=module), \
         patch.object(markdown, "warmup_help_command_cache", return_value=19) as warmup:
        adapter._prepare_transport()
        assert adapter._warmup_help() == 19
    assert load_spec.call_args.args[0] == "nonebot_plugin_xiuxian_2_early_inject_startup"
    assert load_spec.call_args.args[1].name == "early_inject.py"
    loader.exec_module.assert_called_once_with(module)
    module.force_builtin_qq_adapter.assert_called_once_with()
    warmup.assert_called_once_with()


def test_nonebot_runtime_lifecycle_uses_the_same_injected_job_phase(tmp_path, runtime_hooks, monkeypatch):
    from apscheduler.schedulers.asyncio import AsyncIOScheduler

    from nonebot_plugin_xiuxian_2.adapters.nonebot import runtime as adapter
    from nonebot_plugin_xiuxian_2.infrastructure.scheduler.deferred import DeferredScheduler

    scheduler = AsyncIOScheduler()
    bridge = DeferredScheduler(scheduler)
    start, shutdown = AsyncMock(), AsyncMock()
    monkeypatch.setattr(adapter, "run_legacy_startup", start)
    monkeypatch.setattr(adapter, "run_legacy_shutdown", shutdown)

    def activate():
        bridge.activate()
        return bridge

    monkeypatch.setattr(adapter, "activate_scheduler_bridge", activate)
    context = context_for_host(tmp_path)
    adapter.configure_runtime_context(context)

    async def run():
        lifecycle, _, _ = build_lifecycle(context)
        state = await lifecycle.start()
        assert state.phase is LifecyclePhase.READY, state.error
        assert context.job_scheduler is bridge and len(scheduler.get_jobs()) == 5
        assert not scheduler.running
        await lifecycle.start()
        start.assert_awaited_once()
        await lifecycle.shutdown()
        shutdown.assert_awaited_once()
        assert not scheduler.get_jobs() and not scheduler.running
        await lifecycle.shutdown()
        shutdown.assert_awaited_once()

    with patch("nonebot.get_driver", side_effect=ValueError("isolated host")):
        asyncio.run(run())


def test_host_shutdown_failure_still_removes_jobs_and_restores_the_clock(tmp_path):
    from nonebot_plugin_xiuxian_2.features.sign_in.clock import (
        reset_sign_in_clock, set_sign_in_clock, sign_in_clock,
    )

    scheduler = FakeJobScheduler()
    original = RuntimeError("isolated host shutdown unavailable")
    host = SimpleNamespace(start=AsyncMock(), shutdown=AsyncMock(side_effect=original))
    context = context_for_host(tmp_path, job_scheduler=scheduler, host_lifecycle=host)

    async def run():
        previous_clock = object()
        token = set_sign_in_clock(previous_clock)
        try:
            lifecycle, readiness, _ = build_lifecycle(context)
            state = await lifecycle.start()
            assert state.phase is LifecyclePhase.READY, state.error
            assert sign_in_clock() is context.clock
            with pytest.raises(RuntimeError) as raised:
                await lifecycle._shutdown_callbacks[LifecyclePhase.JOBS]()
            assert raised.value is original
            assert not scheduler.jobs and sign_in_clock() is previous_clock
            assert "sign_in_clock_token" not in context.services
            assert "void_realm_worker" not in context.services
            assert "void_realm_daily_worker" not in context.services
            assert not readiness.report().checks["jobs"]
            host.shutdown.assert_awaited_once()
            host.shutdown.side_effect = None
            await lifecycle.shutdown()
        finally:
            reset_sign_in_clock(token)

    with patch("nonebot.get_driver", side_effect=ValueError("isolated host")):
        asyncio.run(run())


def test_neutral_runtime_hooks_keep_order_and_best_effort_host_failures(runtime_hooks, monkeypatch):
    observed = []

    def prepare():
        observed.append("prepare")
        raise RuntimeError("transport preparation failed")

    def warmup():
        observed.append("warmup")
        raise RuntimeError("help preparation failed")

    background = SimpleNamespace(start=AsyncMock(), stop=AsyncMock(), submit=AsyncMock(return_value=True))
    critical = SimpleNamespace(start=AsyncMock(), stop=AsyncMock())
    monkeypatch.setattr(runtime, "background_jobs", background)
    monkeypatch.setattr(runtime, "critical_jobs", critical)
    monkeypatch.setattr(runtime, "_config_bool", lambda name, default: False)
    monkeypatch.setattr(runtime, "_initialize_database", lambda: observed.append("database"))
    monkeypatch.setattr(runtime, "_download_resources", Mock(side_effect=AssertionError("downloaded resources")))
    monkeypatch.setattr(runtime, "_install_dependencies", Mock(side_effect=AssertionError("modified Python environment")))
    with patch("nonebot_plugin_xiuxian_2.infrastructure.config.literal.heal_config_file", return_value=(False, "fixture")):
        runtime.configure_runtime_hooks(prepare_transport=prepare, warmup_help=warmup)
        asyncio.run(runtime.initialize_xiuxian_runtime())
        asyncio.run(runtime.shutdown_xiuxian_runtime())
    assert observed == ["prepare", "database", "warmup"]
    background.start.assert_awaited_once()
    critical.start.assert_awaited_once()
    background.stop.assert_awaited_once_with(drain=True)
    critical.stop.assert_awaited_once_with(drain=True)
    background.submit.assert_awaited_once_with(runtime.media_resolver.cleanup, max_retries=0)


def test_runtime_and_scheduler_modules_import_without_host_or_database():
    script = r'''
import importlib.abc
import sqlite3
import sys
import types
from pathlib import Path

package = types.ModuleType("nonebot_plugin_xiuxian_2")
package.__path__ = [str(Path.cwd() / "nonebot_plugin_xiuxian_2")]
sys.modules[package.__name__] = package

class NoHostImports(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split(".", 1)[0] in {"nonebot", "flask", "astrbot"} or fullname.startswith(
            ("nonebot_plugin_xiuxian_2.adapters", "nonebot_plugin_xiuxian_2.compatibility")
        ):
            raise AssertionError("unexpected host import: " + fullname)
        return None

def no_database(*args, **kwargs):
    raise AssertionError("runtime import opened a database")

sys.meta_path.insert(0, NoHostImports())
sqlite3.connect = no_database
from nonebot_plugin_xiuxian_2.bootstrap import runtime
from nonebot_plugin_xiuxian_2.bootstrap.context import RuntimeContext
from nonebot_plugin_xiuxian_2.infrastructure.scheduler.deferred import DeferredScheduler
from nonebot_plugin_xiuxian_2.core.ports import JobScheduler, LifecyclePort
assert runtime._warmup_help_commands() == 0
runtime.configure_runtime_hooks(warmup_help=lambda: 5)
assert runtime._warmup_help_commands() == 5
assert "nonebot" not in sys.modules
'''
    result = subprocess.run([sys.executable, "-c", script], cwd=Path(__file__).resolve().parents[1],
                            capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr
