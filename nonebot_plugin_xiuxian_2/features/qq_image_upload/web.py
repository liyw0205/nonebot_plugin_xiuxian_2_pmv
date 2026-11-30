'Web surface of the QQ image-upload owner.\n\n``ROUTES`` is empty: ``POST /upload_image`` is still registered by the legacy\nFlask module ``adapters/web/system.py:254``.  That handler keeps the\nloopback-only gate for itself, reads the uploaded part, picks a QQ bot with\n``QqImageUploadApplication.select_qq_bot`` and then delegates the upload to\n``QqImageUploadApplication.upload_image``.\n'

ROUTES = ()
LEGACY_ROUTES = (
    ("POST", "/upload_image", "QqImageUploadApplication.upload_image"),
)

__all__ = ["LEGACY_ROUTES", "ROUTES"]
