'No NoneBot matcher belongs to this slice.\n\nThe three operator commands ``版本查询``, ``版本更新`` and ``检测更新`` are registered by the\nlegacy status module (``features/status/presentation/status_commands.py:90-92``) and reach the\nregistry through ``compatibility.command_inventory.commands_for("status")``, so the\n``status`` manifest is their only owner.  Declaring any of them here would raise a\nduplicate-command error in ``FeatureRegistry.validate()``.\n'

COMMANDS = ()

__all__ = ["COMMANDS"]
