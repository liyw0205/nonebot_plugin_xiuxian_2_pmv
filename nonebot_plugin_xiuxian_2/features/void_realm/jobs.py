"""Bounded, restartable automatic matches with durable per-version receipts."""

import asyncio
import logging

from .schemas import Rejection

logger = logging.getLogger(__name__)


def advance_pending(application, scheduled_at=None):
    results = []
    for match in application.pending():
        try:
            results.append(application.execute(
                match["owner"], f"auto:{match['id']}:{match['version']}", "tick",
                {"match": match["id"]}, version=match["version"],
            ))
        except Rejection as exc:
            if exc.reason not in ("pvp_match_stale", "pvp_match_terminal"):
                logger.warning("void_realm.pvp rejected: reason=%s match=%s", exc.reason, match["id"])
        except Exception:
            logger.exception("void_realm.pvp failed: match=%s", match["id"])
    return results


async def automatic_worker(application):
    while True:
        batch = asyncio.create_task(asyncio.to_thread(advance_pending, application))
        try:
            await asyncio.shield(batch)
        except asyncio.CancelledError:
            await batch
            raise
        except Exception:
            logger.exception("void_realm.pvp pending query failed")
        await asyncio.sleep(3)


async def daily_worker(application):
    while True:
        batch = asyncio.create_task(asyncio.to_thread(application.expire_due))
        try:
            await asyncio.shield(batch)
        except asyncio.CancelledError:
            await batch
            raise
        except Exception:
            logger.exception("void_realm.daily expiration query failed")
        await asyncio.sleep(60)
