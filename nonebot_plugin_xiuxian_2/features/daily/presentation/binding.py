_application = None


def configure_daily_application(application):
    global _application
    _application = application


def daily_application():
    if _application is None:
        raise RuntimeError("daily application is not ready")
    return _application
