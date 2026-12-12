"""Application-independent contracts for the refactored plugin.

The legacy ``xiuxian`` package remains available during migration.  New code
should depend on this package instead of importing NoneBot, Flask or a database
driver from a domain module.
"""

from .errors import ConflictError, DomainError, ForbiddenError, ValidationError
from .messaging import DeliveryOutcome, SendRequest, SendResult, TextReply
from .result import DeliveryResult, OperationOutcome, ReplyPlan
from .application import OperationRunner

__all__ = [
    "ConflictError",
    "DeliveryOutcome",
    "DeliveryResult",
    "DomainError",
    "ForbiddenError",
    "OperationOutcome",
    "OperationRunner",
    "ReplyPlan",
    "SendRequest",
    "SendResult",
    "TextReply",
    "ValidationError",
]
