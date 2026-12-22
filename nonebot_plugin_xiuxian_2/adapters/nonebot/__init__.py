from .context import CommandContext, NoneBotCommandContext, context_from_event
from .gateway import NoneBotMessageGateway
from .capabilities import AdapterCapabilities, CapabilityRegistry, DEFAULT_CAPABILITIES

__all__ = ["AdapterCapabilities", "CapabilityRegistry", "CommandContext", "DEFAULT_CAPABILITIES", "NoneBotCommandContext", "NoneBotMessageGateway", "context_from_event", "register_bank_first_use_extended_matchers", "register_bank_first_use_matcher", "register_migrated_matchers"]


def __getattr__(name: str):
    if name in {"register_bank_first_use_extended_matchers", "register_bank_first_use_matcher", "register_migrated_matchers"}:
        from . import commands

        return getattr(commands, name)
    raise AttributeError(name)
