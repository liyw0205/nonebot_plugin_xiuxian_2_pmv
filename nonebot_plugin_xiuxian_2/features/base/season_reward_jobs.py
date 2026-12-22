from ...core.ports import JobScheduler


def register_season_reward_job(bridge: JobScheduler | None, application):
    import asyncio

    async def recover(scheduled_at=None):
        return await asyncio.to_thread(application.recover)

    if bridge is not None:
        bridge.schedule("base.season_rewards", recover, trigger={
            "type": "interval", "seconds": 60,
            "max_instances": 1, "coalesce": True, "misfire_grace_time": 60,
        })
    return recover
