"""Optional display-only name port; never reads main-game combat or assets."""

import logging
from hashlib import sha256
from pathlib import Path

from ...infrastructure.database import DatabaseUnitOfWork

logger = logging.getLogger(__name__)


class DisplayNames:
    def __init__(self, player_database):
        self.database = Path(player_database)

    def __call__(self, owner, fallback=""):
        default = fallback or "旅人·" + sha256(owner.encode()).hexdigest()[:6]
        if not self.database.is_file():
            return default
        try:
            with DatabaseUnitOfWork(self.database, read_only=True, require_exists=True, timeout=2) as uow:
                if not uow.query_one("SELECT 1 FROM sqlite_master WHERE type='table' AND name='user_xiuxian'"):
                    return default
                row = uow.query_one("SELECT user_name FROM user_xiuxian WHERE user_id=? ORDER BY rowid LIMIT 1", (owner.split(":", 2)[-1],))
                return str(row["user_name"] or default)[:64] if row else default
        except Exception:
            logger.warning("void_realm optional display name unavailable", exc_info=True)
            return default

    def many(self, owners):
        owners = tuple(dict.fromkeys(owners))
        defaults = {owner: "旅人·" + sha256(owner.encode()).hexdigest()[:6] for owner in owners}
        if not owners or not self.database.is_file():
            return defaults
        user_ids = tuple(dict.fromkeys(owner.split(":", 2)[-1] for owner in owners))
        names = {}
        try:
            with DatabaseUnitOfWork(self.database, read_only=True, require_exists=True, timeout=2) as uow:
                if not uow.query_one("SELECT 1 FROM sqlite_master WHERE type='table' AND name='user_xiuxian'"):
                    return defaults
                for offset in range(0, len(user_ids), 400):
                    batch = user_ids[offset:offset + 400]
                    rows = uow.query_all("SELECT user_id,user_name FROM user_xiuxian WHERE user_id IN (" +
                                         ",".join("?" for _ in batch) + ") ORDER BY rowid", batch)
                    for row in rows:
                        names.setdefault(str(row["user_id"]), row["user_name"])
            return {owner: str(names.get(owner.split(":", 2)[-1]) or default)[:64] for owner, default in defaults.items()}
        except Exception:
            logger.warning("void_realm optional display names unavailable", exc_info=True)
            return defaults
