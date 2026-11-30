'This owner declares no job. Cache eviction is owned by other slices: the only cache-cleaning\nscheduler job, ``cleanup_media_parser_cache_job``\n(``features/scheduler/presentation/scheduler_commands.py:343-352``), calls\n``entertainment_application.media_parser.cleanup_cache`` and belongs to the entertainment owner.\n'

JOBS = ()

__all__ = ["JOBS"]
