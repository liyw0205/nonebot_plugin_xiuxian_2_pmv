from __future__ import annotations

import logging
import sqlite3
import uuid
from collections import Counter
from contextlib import ExitStack

from ...core.errors import DomainError
from ...infrastructure.database import DatabaseUnitOfWork
from .overview_domain import CATEGORIES, DETAIL_COMMANDS, ENTRY_STATES, OVERVIEW_SOURCES, DailyEntry, DailyOverview


logger = logging.getLogger(__name__)


class OverviewReadError(ValueError):
    def __init__(self, reason, subject):
        super().__init__(f"{reason}: {subject}")
        self.reason, self.subject = reason, subject


class OverviewRequest:
    def __init__(self, application, actor, now, profile=None):
        self.application, self.actor, self.now = application, actor, now
        self.stack = ExitStack()
        self.units = {}
        self._profile = profile
        self.metadata = {}

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return self.stack.__exit__(*args)

    def uow(self, key):
        if key not in self.units:
            self.units[key] = self.stack.enter_context(DatabaseUnitOfWork(
                self.application.databases[key], read_only=True, require_exists=True, timeout=3,
            ))
        return self.units[key]

    def require(self, database, table, fields):
        key = (database, table)
        if key not in self.metadata:
            self.metadata[key] = {row["name"] for row in self.uow(database).query_all(f'PRAGMA table_info("{table}")')}
        if not set(fields).issubset(self.metadata[key]):
            raise OverviewReadError("source_schema_missing", table)
        return self.uow(database)

    def one(self, database, table, fields, where="user_id=?", params=None):
        unit = self.require(database, table, fields)
        rows = unit.query_all(f'SELECT {",".join(fields)} FROM "{table}" WHERE {where} LIMIT 2',
                              params if params is not None else (self.actor.user_id,))
        if len(rows) > 1:
            raise OverviewReadError("source_duplicate_record", table)
        return rows[0] if rows else None

    @property
    def profile(self):
        if self._profile is None:
            self._profile = self.one("game_db", "user_xiuxian", ("user_id", "sect_id", "level"))
            if self._profile is None:
                raise OverviewReadError("user_missing", "profile")
        return self._profile


class EntryCollection:
    def __init__(self, entries):
        self.entries = tuple(sorted(entries, key=lambda item: item.instance_key))
        if len({item.instance_key for item in self.entries}) != len(self.entries):
            raise OverviewReadError("source_duplicate_record", "instance")

    def counts(self):
        return Counter(item.state for item in self.entries)

    def page(self, state, offset, limit):
        return tuple(item for item in self.entries if item.state == state)[offset:offset + limit]


class DailyOverviewApplication:
    def __init__(self, databases, providers, *, clock, enabled=None):
        if tuple(providers) != OVERVIEW_SOURCES:
            raise ValueError("daily overview requires all eight ordered providers")
        self.databases, self.providers, self.clock = databases, providers, clock
        self.enabled = enabled or (lambda source: True)

    def read(self, actor, category=None, page=1, *, profile=None):
        if category is not None and category not in CATEGORIES:
            raise ValueError("unknown daily overview category")
        if type(page) is not int or not 1 <= page <= 10000:
            raise ValueError("daily overview page must be from 1 to 10000")
        now = self.clock()
        if now.tzinfo is None or now.utcoffset() is None:
            raise ValueError("daily overview clock must be timezone-aware")
        sources = (CATEGORIES[category],) if category else OVERVIEW_SOURCES
        with OverviewRequest(self, actor, now, profile) as request:
            collections, counts = {}, {}
            for source in sources:
                try:
                    if not self.enabled(source):
                        raise OverviewReadError("source_disabled", source)
                    collection = self.providers[source](request)
                    collections[source] = collection
                    counts[source] = collection.counts()
                except Exception as exc:
                    collections[source] = self._failure(source, exc)
                    counts[source] = collections[source].counts()
            entries = self._page(sources, collections, counts, page)
            total = sum(sum(value.values()) for value in counts.values())
            return DailyOverview(actor, category, page, tuple(entries), total,
                                 sum(value.get("claimable", 0) for value in counts.values()),
                                 tuple((source, sum(counts[source].values())) for source in sources))

    def _page(self, sources, collections, counts, page):
        # A late read failure changes global offsets; retry with that source replaced once.
        for _ in range(len(sources) + 1):
            offset, remaining, entries, failed = (page - 1) * 8, 8, [], False
            for state in ENTRY_STATES:
                for source in sources:
                    count = counts[source].get(state, 0)
                    if offset >= count:
                        offset -= count
                        continue
                    if remaining:
                        try:
                            selected = collections[source].page(state, offset, min(remaining, count - offset))
                        except Exception as exc:
                            collections[source] = self._failure(source, exc)
                            counts[source] = collections[source].counts()
                            failed = True
                            break
                        entries.extend(selected)
                        remaining -= len(selected)
                        offset = 0
                if failed:
                    break
            if not failed:
                return entries
        raise RuntimeError("daily overview failure entry could not be paginated")

    @staticmethod
    def _failure(source, exc):
        reference = uuid.uuid4().hex[:12]
        if isinstance(exc, OverviewReadError):
            reason, subject = exc.reason, exc.subject
        elif isinstance(exc, DomainError):
            reason, subject = exc.details.get("reason", exc.code), exc.details.get("subject", source)
        elif isinstance(exc, sqlite3.OperationalError) and "no such" in str(exc):
            reason, subject = "source_schema_missing", source
        elif isinstance(exc, (ValueError, TypeError, KeyError)):
            reason, subject = "source_data_invalid", source
        else:
            reason, subject = "source_unavailable", source
        logger.warning("Daily overview source failed: source=%s reason=%s subject=%s reference=%s",
                       source, reason, subject, reference, exc_info=reason != "source_disabled")
        title = next(name for name, key in CATEGORIES.items() if key == source)
        return EntryCollection((DailyEntry(source, "unavailable", title, "unavailable", reason=str(reason),
                                          subject=str(subject), detail_command=DETAIL_COMMANDS[source], reference=reference),))
