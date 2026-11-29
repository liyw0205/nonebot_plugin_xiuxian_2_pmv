"""The realm is operated through chat commands and exposes no HTTP routes."""


def blueprint(application, *, permission):
    return None
