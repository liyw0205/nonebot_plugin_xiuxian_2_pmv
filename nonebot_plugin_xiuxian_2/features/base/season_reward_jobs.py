def register_season_reward_job(bridge, application):
    import asyncio

    async def recover(scheduled_at=None):
        return await asyncio.to_thread(application.recover)

    if bridge is not None:
        bridge.add_job(recover, "interval", id="base.season_rewards", seconds=60,
                       max_instances=1, coalesce=True, misfire_grace_time=60)
    return recover
