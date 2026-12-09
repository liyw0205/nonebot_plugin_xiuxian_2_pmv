_application = None


def configure_season_reward_application(application):
    global _application
    _application = application


def season_reward_application():
    if _application is None:
        raise RuntimeError("season reward application is not configured")
    return _application


def score_reward_rules():
    return _application.rule_settings() if _application is not None and _application.enabled() else None
