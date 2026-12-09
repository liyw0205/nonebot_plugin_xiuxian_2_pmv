def register_growth_job(bridge, application):
    import asyncio

    async def project(scheduled_at=None):
        return await asyncio.to_thread(application.recover)

    if bridge is not None:
        bridge.add_job(project, "interval", id="growth.project", seconds=60,
                       max_instances=1, coalesce=True, misfire_grace_time=60)
    return project
