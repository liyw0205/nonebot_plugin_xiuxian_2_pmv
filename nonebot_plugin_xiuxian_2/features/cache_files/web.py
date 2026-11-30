'Web surface of the cache-file download owner.\n\n``ROUTES`` stays empty: the path below is still registered by the legacy Flask\nmodule ``adapters/web/system.py:165`` behind the admin session, which\nmaps ``CacheFileOutsideRoot``/``CacheFileNotRegular`` to ``403`` and\n``CacheFileNotFound`` to ``404`` before delegating to this owner.\n'

ROUTES = ()
LEGACY_ROUTES = (
    ("GET", "/download/<path:filepath>", "CacheFileApplication.resolve_download"),
)

__all__ = ["LEGACY_ROUTES", "ROUTES"]
