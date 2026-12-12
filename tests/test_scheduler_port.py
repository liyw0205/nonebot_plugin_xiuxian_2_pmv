from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import Mock
from zoneinfo import ZoneInfo

import pytest
from apscheduler.schedulers.asyncio import AsyncIOScheduler

from nonebot_plugin_xiuxian_2.core.ports import JobScheduler
from nonebot_plugin_xiuxian_2.infrastructure.scheduler.deferred import DeferredScheduler
from nonebot_plugin_xiuxian_2.features.daily.maintenance import register_daily_jobs
from nonebot_plugin_xiuxian_2.features.growth.jobs import register_growth_job
from nonebot_plugin_xiuxian_2.features.base.season_reward_jobs import register_season_reward_job
from nonebot_plugin_xiuxian_2.features.dungeon.cooperative_jobs import register_cooperative_job


class FakeJobScheduler:
    def __init__(self):
        self.jobs = {}
        self.removed = []
        self.fail_id = None

    def schedule(self, job_id, callback, *, trigger):
        if job_id == self.fail_id:
            raise RuntimeError("isolated scheduling failure: " + job_id)
        self.jobs.setdefault(job_id, (callback, dict(trigger)))

    def remove(self, job_id):
        self.removed.append(job_id)
        return self.jobs.pop(job_id, None) is not None


def register_maintenance(scheduler: JobScheduler):
    maintenance = SimpleNamespace(recover=Mock(return_value=7), cleanup=Mock(return_value=3))
    application = SimpleNamespace(recover=Mock(return_value=1))
    handlers = register_daily_jobs(scheduler, maintenance)
    handlers["growth.project"] = register_growth_job(scheduler, application)
    handlers["base.season_rewards"] = register_season_reward_job(scheduler, application)
    handlers["dungeon.cooperative"] = register_cooperative_job(scheduler, application)
    return handlers


@pytest.mark.parametrize("zone", ["Asia/Shanghai", "Europe/Paris"])
def test_fake_and_apscheduler_hosts_run_the_same_neutral_maintenance_callbacks(zone):
    fake = FakeJobScheduler()
    fake_handlers = register_maintenance(fake)
    real = AsyncIOScheduler(timezone=ZoneInfo(zone))
    real.start = Mock(side_effect=AssertionError("plugin started the host scheduler"))
    real.shutdown = Mock(side_effect=AssertionError("plugin stopped the host scheduler"))
    bridge = DeferredScheduler(real)
    bridge.activate()
    real_handlers = register_maintenance(bridge)
    assert fake.jobs.keys() == real_handlers.keys() == fake_handlers.keys()
    for job_id, (fake_callback, options) in tuple(fake.jobs.items()):
        job = real.get_job(job_id)
        assert job.func is real_handlers[job_id]
        assert job.trigger.interval.total_seconds() == options["seconds"]
        assert job.trigger.timezone == ZoneInfo(zone)
        assert job.max_instances == options["max_instances"] == 1
        assert job.coalesce is options["coalesce"] is True
        assert job.misfire_grace_time == options["misfire_grace_time"] == 60
        assert asyncio.run(job.func()) == asyncio.run(fake_callback())
        assert bridge.remove(job_id)
        assert fake.remove(job_id)
    assert not bridge.registered_ids and not real.get_jobs()
    register_maintenance(bridge)
    assert len(real.get_jobs()) == 5
    for job_id in real_handlers:
        assert bridge.remove(job_id)
    real.start.assert_not_called()
    real.shutdown.assert_not_called()


def test_port_preserves_trigger_mapping_and_explicit_timezone():
    real = AsyncIOScheduler(timezone=ZoneInfo("Europe/Paris"))
    bridge = DeferredScheduler(real)
    bridge.activate()
    trigger = {"type": "cron", "hour": 8, "timezone": ZoneInfo("UTC")}
    snapshot = dict(trigger)
    job = bridge.schedule("clock", lambda: None, trigger=trigger)
    assert job.trigger.timezone == ZoneInfo("UTC") and trigger == snapshot
    assert bridge.remove("clock") and not bridge.remove("clock")


def test_port_removes_pending_and_stale_owned_jobs_but_not_foreign_jobs():
    real = AsyncIOScheduler()
    foreign = real.add_job(lambda: None, "interval", id="foreign", seconds=1)
    bridge = DeferredScheduler(real)
    assert not bridge.remove("foreign")
    assert real.get_job("foreign") is foreign
    bridge.schedule("pending", lambda: None, trigger={"type": "interval", "seconds": 1})
    assert bridge.pending_ids == ("pending",)
    assert bridge.remove("pending") and not bridge.pending_ids
    bridge.activate()
    with pytest.raises(RuntimeError, match="duplicate legacy scheduler job id: foreign"):
        bridge.schedule("foreign", lambda: None, trigger={"type": "interval", "seconds": 1})
    bridge.schedule("owned", lambda: None, trigger={"type": "interval", "seconds": 1})
    real.remove_job("owned")
    assert not bridge.remove("owned") and not bridge.registered_ids
    real.remove_job("foreign")


@pytest.mark.parametrize("job_id", ["", " ", None, 3])
def test_port_rejects_missing_stable_job_id_before_registration(job_id):
    bridge = DeferredScheduler(Mock())
    with pytest.raises(ValueError):
        bridge.schedule(job_id, lambda: None, trigger={"type": "interval", "seconds": 1})
    assert not bridge.pending_ids
    bridge._scheduler.add_job.assert_not_called()


@pytest.mark.parametrize("trigger", [{}, {"type": "unknown"}, {"type": ["interval"]}, {"type": "interval", "id": "other"}])
def test_port_rejects_invalid_trigger_without_mutating_it(trigger):
    bridge = DeferredScheduler(Mock())
    snapshot = dict(trigger)
    with pytest.raises(ValueError):
        bridge.schedule("job", lambda: None, trigger=trigger)
    assert trigger == snapshot and not bridge.pending_ids


def test_legacy_install_entrypoint_and_adapter_share_one_bridge(monkeypatch):
    from nonebot_plugin_xiuxian_2.compatibility import scheduler as legacy
    from nonebot_plugin_xiuxian_2.adapters.nonebot.scheduler import install_nonebot_scheduler

    monkeypatch.setattr(legacy, "_bridge", legacy._bridge)
    module = SimpleNamespace(scheduler=AsyncIOScheduler())
    bridge = legacy.install_scheduler_bridge(module)
    assert install_nonebot_scheduler(module) is bridge is legacy.scheduler_bridge()
    assert legacy.DeferredScheduler is DeferredScheduler
    assert module.scheduler is module._xiuxian_scheduler_bridge is bridge
    assert module._xiuxian_real_scheduler is bridge._scheduler
    second = SimpleNamespace(scheduler=AsyncIOScheduler())
    other = install_nonebot_scheduler(second)
    assert other is not bridge and legacy.scheduler_bridge() is other
