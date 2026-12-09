_application = None


def configure_growth_application(application):
    global _application
    _application = application


def growth_application():
    if _application is None:
        raise RuntimeError("growth application is not configured")
    return _application
