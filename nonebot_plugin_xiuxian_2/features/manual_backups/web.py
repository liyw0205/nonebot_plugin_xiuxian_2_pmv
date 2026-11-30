'Web surface of the manual-backup owner.\n\n``POST /manual_backup`` is still registered by the legacy Flask module\n``adapters/web/backups.py`` with its admin and CSRF guards, so no new\nadapter route is declared yet.\n'

ROUTES = ()
LEGACY_ROUTES = (
    ("POST", "/manual_backup", "ManualBackupApplication.create_backup"),
)

__all__ = ["LEGACY_ROUTES", "ROUTES"]
