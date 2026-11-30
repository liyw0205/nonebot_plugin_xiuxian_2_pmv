'Web surface of the release-check and upgrade owner.\n\n``ROUTES`` stays empty: the three paths below are still registered by the legacy\nFlask module ``adapters/web/pages.py`` behind ``WebPermission.UPDATE``, and\n``/pages/update`` plus the ``/api/v1/**`` equivalents belong to the ``runtime_web``\nmanifest.  ``GET /update`` only renders ``update.html``, so it delegates nothing\nand is not listed.\n'

ROUTES = ()
LEGACY_ROUTES = (
    ("GET", "/check_update", "UpdateApplication.check_update"),
    ("GET", "/get_releases", "UpdateApplication.latest_releases"),
    ("POST", "/perform_update", "UpdateApplication.perform_update_with_backup"),
)

__all__ = ["LEGACY_ROUTES", "ROUTES"]
