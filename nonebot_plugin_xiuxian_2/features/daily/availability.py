from __future__ import annotations

import logging

logger = logging.getLogger(__name__)


class DailyAvailabilityReader:
    def __init__(self, context, command_control, *, namespace="server"):
        self.context = context
        self.command_control = command_control
        self.namespace = namespace

    def __call__(self, uow, namespace):
        if namespace != self.namespace:
            return {key: None for key in ("work", "sect", "map")}
        try:
            entries = self.command_control.read_entries()
        except Exception:
            logger.exception("daily availability command registry could not be read")
            return {key: None for key in ("work", "sect", "map")}
        registry = getattr(self.context, "registry", None)
        registered = {feature.key for feature in getattr(registry, "features", ())}
        services = self.context.services or {}
        settings = self.context.settings
        result = {}
        for key, flag, command, method in (
            ("work", "work_claim_enabled", "悬赏令", "claim"),
            ("sect", "sect_enabled", "宗门任务接取", "settle_task"),
            ("map", "map_enabled", "接取委托", "mission_claim"),
        ):
            try:
                primary = self.command_control.resolve_primary_name(command)
                entry = entries.get(primary)
                if entry is None:
                    result[key] = None
                elif entry.get("disabled") is True:
                    result[key] = False
                else:
                    service = services.get(key)
                    enabled = settings.get(flag) if settings is not None else None
                    ready = key in registered and enabled is True and callable(getattr(service, method, None))
                    if key == "work":
                        ready = ready and getattr(service, "settlement_application", None) is not None
                    result[key] = True if ready else None
            except Exception:
                logger.exception("daily availability could not be checked source=%s", key)
                result[key] = None
        return result
