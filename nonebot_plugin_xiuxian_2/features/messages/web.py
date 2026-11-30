"Web surface of the Web message-send owner.\n\n``ROUTES`` is empty: ``POST /api/messages/send`` is still registered by the\nlegacy Flask module ``adapters/web/messages.py:487`` behind the admin\nsession, which accepts JSON or multipart and returns the owner's envelope\nverbatim.  The sibling ``/api/messages/*`` paths are not this owner's: history\nand revoke belong to the logs slice, group remark/session pin/config to the\nadmin slice, and ``/api/messages/broadcast*`` still runs through the legacy\n``xiuxian/broadcast_manager``.\n"

ROUTES = ()
LEGACY_ROUTES = (
    ("POST", "/api/messages/send", "WebMessageSendApplication.send"),
)

__all__ = ["LEGACY_ROUTES", "ROUTES"]
