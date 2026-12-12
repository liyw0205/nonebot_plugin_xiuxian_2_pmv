from ...core.ports import JobScheduler


def register_growth_job(bridge: JobScheduler | None, application):
    import asyncio

    async def project(scheduled_at=None):
        return await asyncio.to_thread(application.recover)

    if bridge is not None:
        bridge.schedule("growth.project", project, trigger={
            "type": "interval", "seconds": 60,
            "max_instances": 1, "coalesce": True, "misfire_grace_time": 60,
        })
    return project
