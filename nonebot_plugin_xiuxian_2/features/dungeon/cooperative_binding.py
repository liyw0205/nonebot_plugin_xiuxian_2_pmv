_application = None


def configure_cooperative_application(application):
    global _application
    _application = application


def cooperative_application():
    if _application is None:
        raise RuntimeError("cooperative trial application is not configured")
    return _application
