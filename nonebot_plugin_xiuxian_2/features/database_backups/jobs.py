'This owner declares no job.\n\nRetention is applied inside ``create_backup``, but ``create_backup`` is not only\nweb-driven: ``legacy_scheduler`` owns the APScheduler job ``backup_database_files``\n(cron ``hour="*/4" minute=10``, ``features/scheduler/presentation/scheduler_commands.py:523-544``)\nwhich reaches this slice through ``UpdateManager.backup_db_files``.  The job stays\ndeclared in ``compatibility/legacy_manifest.py`` until the scheduler owner moves.\n'

JOBS = ()

__all__ = ["JOBS"]
